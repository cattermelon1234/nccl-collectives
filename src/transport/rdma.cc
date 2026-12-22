#include "rdma.h"
#include "../duplex_helper.h"

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>

#include <algorithm>
#include <array>
#include <atomic>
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
// Work-request contexts: 1..NUM_SLOTS are data slots; two control contexts follow.
constexpr uint64_t HELLO_CONTEXT = RDMATransport::NUM_SLOTS + 1;
constexpr uint64_t CREDIT_CONTEXT = RDMATransport::NUM_SLOTS + 2;
constexpr uint32_t HELLO_MAGIC = 0x52444d43; // "RDMC"
// Spin this long after the engine goes idle before blocking: long enough to
// cover computation between collective steps (waking a sleeping core is slow).
constexpr std::chrono::microseconds IDLE_SPIN{2000};
// Spin this long in Request::wait() before blocking.
constexpr std::chrono::microseconds WAIT_SPIN{2000};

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
    // Data slots plus one hello send and one in-flight credit write.
    attributes.cap.max_send_wr = RDMATransport::NUM_SLOTS + 2;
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
    // Credits prevent RNR with a conforming peer. Infinite RNR retries remain a
    // safety net; shutdown() still interrupts the local completion wait.
    parameters.rnr_retry_count = 7;
    return parameters;
}

// rdma_cm leaves the responder's RNR NAK delay at its default (often 655 ms).
// Lower it once the QP reaches RTS; RC permits this RTS->RTS modification.
void shortenRnrTimer(rdma_cm_id* id) {
    ibv_qp_attr attributes{};
    attributes.min_rnr_timer = RDMATransport::MIN_RNR_TIMER;
    if (int result = ibv_modify_qp(id->qp, &attributes, IBV_QP_MIN_RNR_TIMER)) {
        errno = result > 0 ? result : errno;
        throwError("ibv_modify_qp min_rnr_timer");
    }
}
} // namespace

struct RDMATransport::Request::State {
    mutable std::mutex mutex;
    std::condition_variable changed;
    std::atomic<bool> done{false};
    std::exception_ptr error;

    void finish(std::exception_ptr failure = {}) {
        std::lock_guard<std::mutex> lock(mutex);
        if (done.load(std::memory_order_relaxed))
            return;
        error = std::move(failure);
        done.store(true, std::memory_order_release);
        changed.notify_all();
    }
};

RDMATransport::Request::Request(std::shared_ptr<State> state) : state_(std::move(state)) {}

bool RDMATransport::Request::test() const {
    if (!state_)
        throw std::logic_error("Moved-from RDMA request");
    // Lock-free fast path: error is published before done.
    if (!state_->done.load(std::memory_order_acquire))
        return false;
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->error)
        std::rethrow_exception(state_->error);
    return true;
}

void RDMATransport::Request::wait() const {
    if (!state_)
        throw std::logic_error("Moved-from RDMA request");
    const auto done = [&] { return state_->done.load(std::memory_order_acquire); };
    detail::spinUntil(done, WAIT_SPIN);
    std::unique_lock<std::mutex> lock(state_->mutex);
    state_->changed.wait(lock, done);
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
    // The first message in each direction tells the receiver where to RDMA
    // write credit updates back to the sender.
    struct Hello {
        uint64_t creditAddress;
        uint32_t creditKey;
        uint32_t magic;
    };
    // Registered for remote write. The peer writes `granted`: the number of
    // receive slots it has (re)posted after consuming one of our messages.
    struct alignas(64) Control {
        uint64_t granted = 0;
        uint64_t creditSource = 0; // Local source of our own credit writes.
        Hello hello{};
    };

    rdma_cm_id* id;
    std::vector<char> sendBuf_;
    std::vector<char> recvBuf_;
    std::unique_ptr<Control> control_ = std::make_unique<Control>();
    ibv_mr* sendMR = nullptr;
    ibv_mr* recvMR = nullptr;
    ibv_mr* controlMR = nullptr;
    std::array<SendSlot, NUM_SLOTS> sendSlots{};
    std::array<ReceiveSlot, NUM_SLOTS> recvSlots{};
    std::deque<std::shared_ptr<Send>> sends;
    std::deque<Receive> receives;
    std::deque<size_t> readyReceives;
    size_t sendsInFlight = 0;

    // Sender side of credit flow control. The peer posts NUM_SLOTS receives
    // before connecting, so messagesSent may run NUM_SLOTS ahead of granted.
    uint64_t messagesSent = 0;
    bool helloSent = false;
    bool helloInFlight = false;
    // Receiver side: slots reposted so far, and the last value written back.
    bool peerKnown = false;
    uint64_t peerCreditAddress = 0;
    uint32_t peerCreditKey = 0;
    uint64_t creditsReposted = 0;
    uint64_t creditsWritten = 0;
    bool creditWriteInFlight = false;

    std::mutex mutex;
    // External callers waiting for `mutex`; the spinning worker yields to them.
    std::atomic<int> waiters{0};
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
            controlMR = rdma_reg_write(id, control_.get(), sizeof(Control));
            if (!controlMR)
                throwError("rdma_reg_write control");
            control_->hello = {reinterpret_cast<uintptr_t>(&control_->granted),
                               controlMR->rkey, HELLO_MAGIC};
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
        if (controlMR)
            rdma_dereg_mr(controlMR);
        if (recvMR)
            rdma_dereg_mr(recvMR);
        if (sendMR)
            rdma_dereg_mr(sendMR);
        controlMR = recvMR = sendMR = nullptr;
    }

    // Lock for application-facing calls; announces itself so the busy-polling
    // worker releases the mutex instead of immediately re-acquiring it.
    std::unique_lock<std::mutex> lockExternal() {
        waiters.fetch_add(1, std::memory_order_acq_rel);
        std::unique_lock<std::mutex> lock(mutex);
        waiters.fetch_sub(1, std::memory_order_acq_rel);
        return lock;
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
        auto lock = lockExternal();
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
        auto lock = lockExternal();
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
        auto lock = lockExternal();
        if (stopped) {
            state->finish(failure);
            return state;
        }
        receives.push_back({state, static_cast<char*>(buf), bytes});
        try { startWorker(); } catch (...) { receives.pop_back(); throw; }
        return state;
    }

    static void* context(uint64_t value) {
        return reinterpret_cast<void*>(static_cast<uintptr_t>(value));
    }

    void postReceive(size_t slot) {
        if (rdma_post_recv(id, context(slot + 1), recvBuf_.data() + slot * SLOT_SIZE,
                           SLOT_SIZE, recvMR) != 0)
            throwError("rdma_post_recv");
        recvSlots[slot] = {true, 0, 0};
    }

    // A consumed slot is reposted and owed back to the sender as a credit.
    void repostAndCredit(size_t slot) {
        postReceive(slot);
        ++creditsReposted;
    }

    // Credits the peer has advertised but we have not used.
    uint64_t availableCredits() const {
        // The NIC writes `granted` directly; read it atomically each time.
        uint64_t granted = __atomic_load_n(&control_->granted, __ATOMIC_ACQUIRE);
        return NUM_SLOTS + granted - messagesSent;
    }

    // Poll at most one full window per iteration, then service both directions.
    void pollCompletions(ibv_cq* cq, bool sending) {
        for (int i = 0; i < NUM_SLOTS + 2; ++i) {
            ibv_wc completion{};
            int count = ibv_poll_cq(cq, 1, &completion);
            if (count < 0)
                throw std::runtime_error("ibv_poll_cq failed");
            if (!count)
                break;
            if (completion.status != IBV_WC_SUCCESS)
                throw std::runtime_error(std::string("RDMA completion failed: ") +
                                         ibv_wc_status_str(completion.status));
            if (sending)
                sendCompleted(completion);
            else
                receiveCompleted(completion);
        }
    }

    void sendCompleted(const ibv_wc& completion) {
        if (completion.wr_id == HELLO_CONTEXT) {
            if (completion.opcode != IBV_WC_SEND || !helloInFlight)
                throw std::runtime_error("Unexpected RDMA hello completion");
            helloInFlight = false;
            return;
        }
        if (completion.wr_id == CREDIT_CONTEXT) {
            if (completion.opcode != IBV_WC_RDMA_WRITE || !creditWriteInFlight)
                throw std::runtime_error("Unexpected RDMA credit completion");
            creditWriteInFlight = false;
            return;
        }
        if (completion.wr_id < 1 || completion.wr_id > NUM_SLOTS)
            throw std::runtime_error("Invalid RDMA completion slot");
        auto& slot = sendSlots[static_cast<size_t>(completion.wr_id - 1)];
        if (completion.opcode != IBV_WC_SEND || !slot.operation)
            throw std::runtime_error("Unexpected RDMA send completion");
        auto operation = std::move(slot.operation);
        operation->completed += slot.bytes;
        --sendsInFlight;
        if (operation->completed == operation->bytes)
            operation->request->finish();
    }

    void receiveCompleted(const ibv_wc& completion) {
        if (completion.wr_id < 1 || completion.wr_id > NUM_SLOTS)
            throw std::runtime_error("Invalid RDMA completion slot");
        size_t index = static_cast<size_t>(completion.wr_id - 1);
        auto& slot = recvSlots[index];
        if (completion.opcode != IBV_WC_RECV || !slot.posted ||
            completion.byte_len == 0 || completion.byte_len > SLOT_SIZE)
            throw std::runtime_error("Invalid RDMA receive completion");
        if (!peerKnown) {
            // The peer's first message is always its hello, never stream data.
            Hello hello;
            if (completion.byte_len != sizeof(hello))
                throw std::runtime_error("Invalid RDMA hello");
            std::memcpy(&hello, recvBuf_.data() + index * SLOT_SIZE, sizeof(hello));
            if (hello.magic != HELLO_MAGIC)
                throw std::runtime_error("Invalid RDMA hello");
            peerKnown = true;
            peerCreditAddress = hello.creditAddress;
            peerCreditKey = hello.creditKey;
            slot.posted = false;
            repostAndCredit(index);
            return;
        }
        slot = {false, 0, completion.byte_len};
        readyReceives.push_back(index);
        // Deliver successful receives before inspecting a later error
        // CQE (for example, flushed receives after the peer closes).
        consumeReceives();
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
                repostAndCredit(index);
            }
        }
    }

    void postSends() {
        if (sends.empty())
            return;
        uint64_t credits = availableCredits();
        if (!helloSent) {
            // Every direction starts with a hello; it consumes one receive slot.
            if (!credits)
                return;
            if (rdma_post_send(id, context(HELLO_CONTEXT), &control_->hello, sizeof(Hello),
                               controlMR, IBV_SEND_SIGNALED) != 0)
                throwError("rdma_post_send hello");
            helloSent = helloInFlight = true;
            ++messagesSent;
            --credits;
        }
        for (size_t index = 0; index < NUM_SLOTS && !sends.empty() && credits; ++index) {
            auto& slot = sendSlots[index];
            if (slot.operation)
                continue;
            auto& operation = sends.front();
            size_t amount = std::min(SLOT_SIZE, operation->bytes - operation->posted);
            char* buffer = sendBuf_.data() + index * SLOT_SIZE;
            std::memcpy(buffer, operation->data + operation->posted, amount);
            if (rdma_post_send(id, context(index + 1), buffer, amount, sendMR, IBV_SEND_SIGNALED) != 0)
                throwError("rdma_post_send");
            slot.operation = operation;
            slot.bytes = amount;
            ++sendsInFlight;
            ++messagesSent;
            --credits;
            operation->posted += amount;
            if (operation->posted == operation->bytes)
                sends.pop_front();
        }
    }

    // Return reposted slots to the sender with an RDMA write of the running
    // total. Writes use no receive slot, so credit traffic cannot cause RNR.
    void postCredits() {
        if (!peerKnown || creditWriteInFlight || creditsWritten == creditsReposted)
            return;
        control_->creditSource = creditsReposted;
        if (rdma_post_write(id, context(CREDIT_CONTEXT), &control_->creditSource,
                            sizeof(uint64_t), controlMR, IBV_SEND_SIGNALED,
                            peerCreditAddress, peerCreditKey) != 0)
            throwError("rdma_post_write credits");
        creditsWritten = creditsReposted;
        creditWriteInFlight = true;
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

    bool idle() const {
        return sends.empty() && receives.empty() && !sendsInFlight && !helloInFlight &&
               !creditWriteInFlight && (!peerKnown || creditsWritten == creditsReposted);
    }

    void run() noexcept {
        using Clock = std::chrono::steady_clock;
        std::unique_lock<std::mutex> lock(mutex);
        Clock::time_point idleSince{};
        for (unsigned iteration = 0; !stopped; ++iteration) {
            try {
                consumeReceives();
                pollCompletions(id->send_cq, true);
                pollCompletions(id->recv_cq, false);
                postSends();
                postCredits();
                // A poll(2) per iteration would dominate small-message latency.
                if (iteration % 64 == 0)
                    checkConnection();
                if (idle()) {
                    auto now = Clock::now();
                    if (idleSince == Clock::time_point{}) {
                        idleSince = now;
                    } else if (now - idleSince >= IDLE_SPIN) {
                        // At most NUM_SLOTS unsolicited receive CQEs can accumulate.
                        work.wait(lock, [&] { return stopped || !sends.empty() || !receives.empty(); });
                        idleSince = {};
                        iteration = 0; // Check the connection right after waking.
                        continue;
                    }
                } else {
                    idleSince = {};
                }
                // Busy poll, but let submissions and shutdown take the lock.
                lock.unlock();
                while (waiters.load(std::memory_order_acquire))
                    detail::cpuRelax();
                if (iteration % 64 == 63)
                    std::this_thread::yield();
                lock.lock();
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

namespace {
class RDMAOperation final : public Transport::Operation {
public:
    explicit RDMAOperation(RDMATransport::Request request) : request_(std::move(request)) {}
    bool test() override { return request_.test(); }
    void wait() override { request_.wait(); }

private:
    RDMATransport::Request request_;
};
} // namespace

std::unique_ptr<Transport::Operation> RDMATransport::startSend(const void* buf, size_t bytes) {
    return std::make_unique<RDMAOperation>(sendAsync(buf, bytes));
}

std::unique_ptr<Transport::Operation> RDMATransport::startRecv(void* buf, size_t bytes) {
    return std::make_unique<RDMAOperation>(recvAsync(buf, bytes));
}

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
    shortenRnrTimer(id);
    return transport;
}

std::unique_ptr<RDMATransport> connectRDMA(const std::string& ip, uint16_t port) {
    Endpoint endpoint = createEndpoint(ip, port, false);
    rdma_cm_id* id = endpoint.get();
    auto transport = std::unique_ptr<RDMATransport>(new RDMATransport(endpoint.release()));
    rdma_conn_param parameters = connectionParameters();
    if (rdma_connect(id, &parameters) != 0)
        throwError("rdma_connect");
    shortenRnrTimer(id);
    return transport;
}
