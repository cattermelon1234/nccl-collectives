#include "rdma.h"

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <exception>
#include <mutex>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace {
[[noreturn]] void throwError(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}

struct EndpointDeleter {
    void operator()(rdma_cm_id* id) const noexcept { rdma_destroy_ep(id); }
};
using Endpoint = std::unique_ptr<rdma_cm_id, EndpointDeleter>;
using AddressInfo = std::unique_ptr<rdma_addrinfo, decltype(&rdma_freeaddrinfo)>;

Endpoint createEndpoint(const std::string& ip, uint16_t port, bool passive) {
    if (!passive && (ip.empty() || port == 0))
        throw std::invalid_argument("RDMA connect requires an address and nonzero port");

    rdma_addrinfo hints{};
    hints.ai_flags = passive ? RAI_PASSIVE : 0;
    hints.ai_port_space = RDMA_PS_TCP;
    hints.ai_qp_type = IBV_QPT_RC;
    rdma_addrinfo* rawInfo = nullptr;
    const std::string service = std::to_string(port);
    int result = rdma_getaddrinfo(ip.empty() ? nullptr : ip.c_str(),
                                  service.c_str(), &hints, &rawInfo);
    if (result != 0) {
        if (result == EAI_SYSTEM)
            throwError("rdma_getaddrinfo");
        throw std::runtime_error(std::string("rdma_getaddrinfo: ") + gai_strerror(result));
    }
    AddressInfo info(rawInfo, rdma_freeaddrinfo);

    // Let librdmacm allocate independent CQs. Sharing a CQ would let a receiver
    // consume its concurrent sender's completion (or vice versa).
    ibv_qp_init_attr attributes{};
    attributes.qp_type = IBV_QPT_RC;
    attributes.cap.max_send_wr = RDMATransport::NUM_SLOTS;
    attributes.cap.max_recv_wr = RDMATransport::NUM_SLOTS;
    attributes.cap.max_send_sge = 1;
    attributes.cap.max_recv_sge = 1;
    rdma_cm_id* id = nullptr;
    if (rdma_create_ep(&id, info.get(), nullptr, &attributes) != 0)
        throwError("rdma_create_ep");
    return Endpoint(id);
}

rdma_conn_param connectionParameters() {
    rdma_conn_param parameters{};
    parameters.retry_count = 7;
    // A live peer may take arbitrarily long to consume/repost its receive.
    // shutdown() still interrupts the local completion wait during RNR retries.
    parameters.rnr_retry_count = 7;
    return parameters;
}
} // namespace

struct RDMATransport::Request::State {
    mutable std::mutex mutex;
    std::condition_variable changed;
    bool done = false;
    std::exception_ptr error;

    void finish(std::exception_ptr failure = {}) {
        std::lock_guard<std::mutex> lock(mutex);
        if (done)
            return;
        error = std::move(failure);
        done = true;
        changed.notify_all();
    }
};

RDMATransport::Request::Request(std::shared_ptr<State> state) : state_(std::move(state)) {}

bool RDMATransport::Request::test() const {
    if (!state_)
        throw std::logic_error("Moved-from RDMA request");
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->error)
        std::rethrow_exception(state_->error);
    return state_->done;
}

void RDMATransport::Request::wait() const {
    if (!state_)
        throw std::logic_error("Moved-from RDMA request");
    std::unique_lock<std::mutex> lock(state_->mutex);
    state_->changed.wait(lock, [&] { return state_->done; });
    if (state_->error)
        std::rethrow_exception(state_->error);
}

struct RDMATransport::Impl {
    struct Send {
        std::shared_ptr<Request::State> request;
        const char* data;
        size_t bytes;
        size_t posted = 0;
        size_t completed = 0;
    };
    struct Receive {
        std::shared_ptr<Request::State> request;
        char* data;
        size_t bytes;
        size_t completed = 0;
    };
    struct SendSlot {
        std::shared_ptr<Send> operation;
        size_t bytes = 0;
    };
    struct ReceiveSlot {
        bool posted = false;
        size_t offset = 0;
        size_t bytes = 0;
    };

    rdma_cm_id* id;
    std::vector<char> sendBuf_;
    std::vector<char> recvBuf_;
    ibv_mr* sendMR = nullptr;
    ibv_mr* recvMR = nullptr;
    std::array<SendSlot, NUM_SLOTS> sendSlots{};
    std::array<ReceiveSlot, NUM_SLOTS> recvSlots{};
    std::deque<std::shared_ptr<Send>> sends;
    std::deque<Receive> receives;
    std::deque<size_t> readyReceives;
    size_t sendsInFlight = 0;
    std::mutex mutex;
    std::condition_variable work;
    std::thread worker;
    bool stopped = false;
    std::exception_ptr failure;

    explicit Impl(rdma_cm_id* endpoint) : id(endpoint) {
        try {
            if (!id || !id->qp || !id->pd || !id->channel ||
                id->qp_type != IBV_QPT_RC || id->srq ||
                !id->send_cq || !id->recv_cq || id->send_cq == id->recv_cq)
                throw std::invalid_argument("RDMA endpoint requires an RC QP and separate private CQs");
            sendBuf_.resize(NUM_SLOTS * SLOT_SIZE);
            recvBuf_.resize(NUM_SLOTS * SLOT_SIZE);
            sendMR = rdma_reg_msgs(id, sendBuf_.data(), sendBuf_.size());
            if (!sendMR)
                throwError("rdma_reg_msgs send");
            recvMR = rdma_reg_msgs(id, recvBuf_.data(), recvBuf_.size());
            if (!recvMR)
                throwError("rdma_reg_msgs recv");
            for (size_t slot = 0; slot < NUM_SLOTS; ++slot)
                postReceive(slot);
        } catch (...) {
            // The outer constructor's endpoint guard still owns the CM ID.
            releaseBuffers();
            throw;
        }
    }

    ~Impl() {
        shutdown();
        if (worker.joinable())
            worker.join();
        releaseBuffers();
        rdma_destroy_ep(id);
    }

    void releaseBuffers() noexcept {
        if (id && id->qp)
            rdma_destroy_qp(id);
        if (recvMR)
            rdma_dereg_mr(recvMR);
        if (sendMR)
            rdma_dereg_mr(sendMR);
        recvMR = sendMR = nullptr;
    }

    // All engine state and verbs calls are serialized by mutex. Request state
    // has its own mutex so test()/wait() do not contend with buffer copies.
    void stopLocked(std::exception_ptr error) noexcept {
        if (stopped)
            return;
        stopped = true;
        failure = std::move(error);
        int flags = ::fcntl(id->channel->fd, F_GETFL, 0);
        if (flags >= 0 && ::fcntl(id->channel->fd, F_SETFL, flags | O_NONBLOCK) == 0)
            rdma_disconnect(id);
        ibv_qp_attr attributes{};
        attributes.qp_state = IBV_QPS_ERR;
        ibv_modify_qp(id->qp, &attributes, IBV_QP_STATE);

        // The NIC only references staging memory, and no worker can copy user
        // memory under this lock. Failed requests may now release user buffers.
        for (const auto& operation : sends)
            operation->request->finish(failure);
        for (const auto& operation : receives)
            operation.request->finish(failure);
        for (auto& slot : sendSlots) {
            if (slot.operation)
                slot.operation->request->finish(failure);
            slot.operation.reset();
        }
        sends.clear();
        receives.clear();
        sendsInFlight = 0;
        work.notify_all();
    }

    void shutdown() noexcept {
        std::lock_guard<std::mutex> lock(mutex);
        if (stopped)
            return;
        try {
            throw std::runtime_error("RDMA transport is shut down");
        } catch (...) {
            stopLocked(std::current_exception());
        }
    }

    void startWorker() {
        if (!worker.joinable())
            worker = std::thread([this] { run(); });
        work.notify_one();
    }

    std::shared_ptr<Request::State> sendAsync(const void* buf, size_t bytes) {
        if (bytes && !buf)
            throw std::invalid_argument("Null RDMA send buffer");
        auto state = std::make_shared<Request::State>();
        if (!bytes) {
            state->finish();
            return state;
        }
        auto operation = std::make_shared<Send>(Send{state, static_cast<const char*>(buf), bytes});
        std::lock_guard<std::mutex> lock(mutex);
        if (stopped) {
            state->finish(failure);
            return state;
        }
        sends.push_back(std::move(operation));
        try { startWorker(); } catch (...) { sends.pop_back(); throw; }
        return state;
    }

    std::shared_ptr<Request::State> recvAsync(void* buf, size_t bytes) {
        if (bytes && !buf)
            throw std::invalid_argument("Null RDMA receive buffer");
        auto state = std::make_shared<Request::State>();
        if (!bytes) {
            state->finish();
            return state;
        }
        std::lock_guard<std::mutex> lock(mutex);
        if (stopped) {
            state->finish(failure);
            return state;
        }
        receives.push_back({state, static_cast<char*>(buf), bytes});
        try { startWorker(); } catch (...) { receives.pop_back(); throw; }
        return state;
    }

    static void* context(size_t slot) {
        return reinterpret_cast<void*>(static_cast<uintptr_t>(slot + 1));
    }

    void postReceive(size_t slot) {
        if (rdma_post_recv(id, context(slot), recvBuf_.data() + slot * SLOT_SIZE,
                           SLOT_SIZE, recvMR) != 0)
            throwError("rdma_post_recv");
        recvSlots[slot] = {true, 0, 0};
    }

    // Poll at most one full window per iteration, then service both directions.
    void pollCompletions(ibv_cq* cq, bool sending) {
        for (int i = 0; i < NUM_SLOTS; ++i) {
            ibv_wc completion{};
            int count = ibv_poll_cq(cq, 1, &completion);
            if (count < 0)
                throw std::runtime_error("ibv_poll_cq failed");
            if (!count)
                break;
            if (completion.status != IBV_WC_SUCCESS)
                throw std::runtime_error(std::string("RDMA completion failed: ") +
                                         ibv_wc_status_str(completion.status));
            if (completion.wr_id < 1 || completion.wr_id > NUM_SLOTS)
                throw std::runtime_error("Invalid RDMA completion slot");
            size_t index = static_cast<size_t>(completion.wr_id - 1);
            if (sending) {
                auto& slot = sendSlots[index];
                if (completion.opcode != IBV_WC_SEND || !slot.operation)
                    throw std::runtime_error("Unexpected RDMA send completion");
                auto operation = std::move(slot.operation);
                operation->completed += slot.bytes;
                --sendsInFlight;
                if (operation->completed == operation->bytes)
                    operation->request->finish();
            } else {
                auto& slot = recvSlots[index];
                if (completion.opcode != IBV_WC_RECV || !slot.posted ||
                    completion.byte_len == 0 || completion.byte_len > SLOT_SIZE)
                    throw std::runtime_error("Invalid RDMA receive completion");
                slot = {false, 0, completion.byte_len};
                readyReceives.push_back(index);
                // Deliver successful receives before inspecting a later error
                // CQE (for example, flushed receives after the peer closes).
                consumeReceives();
            }
        }
    }

    void consumeReceives() {
        // Each slot stays unreposted until every byte is consumed. The FIFO of
        // completed receive slots preserves stream order through slot wraparound.
        while (!receives.empty() && !readyReceives.empty()) {
            auto& operation = receives.front();
            size_t index = readyReceives.front();
            auto& slot = recvSlots[index];
            size_t amount = std::min(operation.bytes - operation.completed, slot.bytes);
            std::memcpy(operation.data + operation.completed,
                        recvBuf_.data() + index * SLOT_SIZE + slot.offset, amount);
            operation.completed += amount;
            slot.offset += amount;
            slot.bytes -= amount;
            if (operation.completed == operation.bytes) {
                operation.request->finish();
                receives.pop_front();
            }
            if (!slot.bytes) {
                readyReceives.pop_front();
                postReceive(index);
            }
        }
    }

    void postSends() {
        for (size_t index = 0; index < NUM_SLOTS && !sends.empty(); ++index) {
            auto& slot = sendSlots[index];
            if (slot.operation)
                continue;
            auto& operation = sends.front();
            size_t amount = std::min(SLOT_SIZE, operation->bytes - operation->posted);
            char* buffer = sendBuf_.data() + index * SLOT_SIZE;
            std::memcpy(buffer, operation->data + operation->posted, amount);
            if (rdma_post_send(id, context(index), buffer, amount, sendMR, IBV_SEND_SIGNALED) != 0)
                throwError("rdma_post_send");
            slot.operation = operation;
            slot.bytes = amount;
            ++sendsInFlight;
            operation->posted += amount;
            if (operation->posted == operation->bytes)
                sends.pop_front();
        }
    }

    void checkConnection() {
        // Setup is synchronous. Any later CM event invalidates the connection.
        // Leaving events queued also avoids racing synchronous disconnect.
        pollfd descriptor{id->channel->fd, POLLIN, 0};
        int ready = ::poll(&descriptor, 1, 0);
        if (ready < 0 && errno != EINTR)
            throwError("poll RDMA connection");
        if (ready > 0)
            throw std::runtime_error("RDMA peer disconnected or connection changed");
    }

    void run() noexcept {
        std::unique_lock<std::mutex> lock(mutex);
        while (!stopped) {
            try {
                consumeReceives();
                pollCompletions(id->send_cq, true);
                pollCompletions(id->recv_cq, false);
                postSends();
                checkConnection();
                if (sends.empty() && receives.empty() && !sendsInFlight) {
                    // At most NUM_SLOTS unsolicited receive CQEs can accumulate.
                    work.wait(lock, [&] { return stopped || !sends.empty() || !receives.empty(); });
                } else {
                    // Release the lock between bounded progress iterations so
                    // submissions and shutdown never wait for network progress.
                    work.wait_for(lock, std::chrono::microseconds(50));
                }
            } catch (...) {
                stopLocked(std::current_exception());
            }
        }
    }
};

RDMATransport::RDMATransport(rdma_cm_id* id) {
    // Guard ownership even if allocation of the engine or its queues throws.
    Endpoint endpoint(id);
    impl_ = std::make_unique<Impl>(id);
    endpoint.release();
}

RDMATransport::~RDMATransport() = default;

RDMATransport::Request RDMATransport::sendAsync(const void* buf, size_t bytes) {
    return Request(impl_->sendAsync(buf, bytes));
}

RDMATransport::Request RDMATransport::recvAsync(void* buf, size_t bytes) {
    return Request(impl_->recvAsync(buf, bytes));
}

void RDMATransport::send(const void* buf, size_t bytes) { sendAsync(buf, bytes).wait(); }
void RDMATransport::recv(void* buf, size_t bytes) { recvAsync(buf, bytes).wait(); }
void RDMATransport::shutdown() noexcept { impl_->shutdown(); }

RDMAListener::RDMAListener(const std::string& ip, uint16_t port) {
    Endpoint endpoint = createEndpoint(ip, port, true);
    if (rdma_listen(endpoint.get(), SOMAXCONN) != 0)
        throwError("rdma_listen");
    listener_ = endpoint.release();
}

RDMAListener::~RDMAListener() {
    if (listener_)
        rdma_destroy_ep(listener_);
}

std::unique_ptr<RDMATransport> RDMAListener::accept() {
    rdma_cm_id* id = nullptr;
    if (rdma_get_request(listener_, &id) != 0)
        throwError("rdma_get_request");
    Endpoint endpoint(id);
    // new allocates before releasing the endpoint; the constructor owns it even
    // when registration fails. make_unique would release it before allocating.
    auto transport = std::unique_ptr<RDMATransport>(new RDMATransport(endpoint.release()));
    rdma_conn_param parameters = connectionParameters();
    if (rdma_accept(id, &parameters) != 0)
        throwError("rdma_accept");
    return transport;
}

std::unique_ptr<RDMATransport> connectRDMA(const std::string& ip, uint16_t port) {
    Endpoint endpoint = createEndpoint(ip, port, false);
    rdma_cm_id* id = endpoint.get();
    auto transport = std::unique_ptr<RDMATransport>(new RDMATransport(endpoint.release()));
    rdma_conn_param parameters = connectionParameters();
    if (rdma_connect(id, &parameters) != 0)
        throwError("rdma_connect");
    return transport;
}
