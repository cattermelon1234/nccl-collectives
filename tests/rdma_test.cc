#include "rdma.h"
#include "tcp.h" // Both transports must be includable in one translation unit.
#include "collective_checks.h"

#include <fcntl.h>
#include <netdb.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <deque>
#include <exception>
#include <future>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <set>
#include <thread>
#include <utility>
#include <vector>

namespace fake { struct Endpoint; }
struct ibv_pd {};
struct ibv_qp { fake::Endpoint* owner; };
struct ibv_cq { fake::Endpoint* owner; bool sending; std::deque<ibv_wc> completions; };

namespace fake {
std::mutex mutex;
int endpoints = 0, registrations = 0, addresses = 0;
// Sends that reached a receiver with no posted receive (RNR on real hardware).
int rnrEvents = 0;
int rnrTimerSets = 0;
uint32_t nextKey = 1;
std::atomic<unsigned> polls{0};
std::mutex failureMutex;
std::string failOperation;
int failRegistration = 0;

void check(bool condition, const char* message) {
    if (!condition)
        throw std::runtime_error(message);
}

void inject(const char* operation) {
    std::lock_guard<std::mutex> lock(failureMutex);
    failOperation = operation;
}

bool fail(const char* operation) {
    std::lock_guard<std::mutex> lock(failureMutex);
    if (failOperation != operation)
        return false;
    failOperation.clear();
    errno = EIO;
    return true;
}

struct Link { std::array<Endpoint*, 2> peers{}; };
struct Endpoint {
    rdma_cm_id id{};
    ibv_pd pd;
    ibv_qp qp{this};
    ibv_cq sendCQ{this, true, {}}, recvCQ{this, false, {}};
    rdma_event_channel channel{};
    int pipeFDs[2]{};
    bool qpAlive;
    bool connected = false;
    bool stopped = false;
    bool holdSendCompletions = false;
    int regions = 0;
    struct Work {
        void* addr;
        size_t bytes;
        void* context;
        std::vector<char> snapshot;
        bool write = false;
        uint64_t remoteAddress = 0;
        uint32_t remoteKey = 0;
    };
    std::deque<Work> postedReceives;
    std::deque<Work> pendingSends;
    std::set<void*> receiveContexts, sendContexts;
    std::set<ibv_mr*> writable;
    // Maximum outstanding sends from data slots (contexts 1..NUM_SLOTS).
    size_t maxSendsOutstanding = 0;
    uint8_t minRnrTimer = 0;
    std::shared_ptr<Link> link;

    explicit Endpoint(bool withQP = true) : qpAlive(withQP) {
        check(::pipe(pipeFDs) == 0, "fake CM pipe");
        channel.fd = pipeFDs[0];
        id.channel = &channel;
        id.context = this;
        id.qp = withQP ? &qp : nullptr;
        id.pd = &pd;
        id.send_cq = &sendCQ;
        id.recv_cq = &recvCQ;
        id.qp_type = IBV_QPT_RC;
        ++endpoints;
    }

    Endpoint* peer() const {
        if (!link)
            return nullptr;
        return link->peers[link->peers[0] == this ? 1 : 0];
    }

    void pump() {
        Endpoint* receiver = peer();
        while (!pendingSends.empty() && receiver && !stopped && !receiver->stopped) {
            auto& send = pendingSends.front();
            if (send.write) {
                // RDMA write: lands in the peer's registered memory, no receive.
                bool valid = false;
                for (ibv_mr* mr : receiver->writable) {
                    uintptr_t base = reinterpret_cast<uintptr_t>(mr->addr);
                    valid |= mr->rkey == send.remoteKey && send.remoteAddress >= base &&
                             send.remoteAddress - base <= mr->length - send.bytes;
                }
                check(valid && send.bytes == sizeof(uint64_t) && send.remoteAddress % 8 == 0,
                      "invalid RDMA write target");
                uint64_t value;
                std::memcpy(&value, send.addr, sizeof(value));
                __atomic_store_n(reinterpret_cast<uint64_t*>(send.remoteAddress), value, __ATOMIC_RELEASE);
                sendCQ.completions.push_back({reinterpret_cast<uintptr_t>(send.context),
                                             IBV_WC_SUCCESS, IBV_WC_RDMA_WRITE, 0});
                pendingSends.pop_front();
                continue;
            }
            if (receiver->postedReceives.empty()) {
                ++rnrEvents;
                break;
            }
            auto& receive = receiver->postedReceives.front();
            check(send.bytes <= receive.bytes, "send exceeds posted receive");
            check(std::memcmp(send.addr, send.snapshot.data(), send.bytes) == 0,
                  "in-flight send slot was overwritten");
            std::memcpy(receive.addr, send.addr, send.bytes);
            receiver->recvCQ.completions.push_back({
                reinterpret_cast<uintptr_t>(receive.context), IBV_WC_SUCCESS,
                IBV_WC_RECV, static_cast<uint32_t>(send.bytes)});
            sendCQ.completions.push_back({reinterpret_cast<uintptr_t>(send.context),
                                         IBV_WC_SUCCESS, IBV_WC_SEND, 0});
            check(receiver->recvCQ.completions.size() <= RDMATransport::NUM_SLOTS &&
                  sendCQ.completions.size() <= RDMATransport::NUM_SLOTS + 2, "CQ overflow");
            receiver->postedReceives.pop_front();
            pendingSends.pop_front();
        }
    }

    void flush() {
        stopped = true;
        for (const auto& receive : postedReceives)
            recvCQ.completions.push_back({reinterpret_cast<uintptr_t>(receive.context),
                                         IBV_WC_WR_FLUSH_ERR, IBV_WC_RECV, 0});
        for (const auto& send : pendingSends)
            sendCQ.completions.push_back({reinterpret_cast<uintptr_t>(send.context),
                                         IBV_WC_WR_FLUSH_ERR, IBV_WC_SEND, 0});
        postedReceives.clear();
        pendingSends.clear();
    }

};

Endpoint& state(rdma_cm_id* id) { return *static_cast<Endpoint*>(id->context); }

void noLeaks() {
    check(endpoints == 0 && registrations == 0 && addresses == 0, "RDMA resource leak");
    check(rnrEvents == 0, "send reached a receiver without a posted receive (credit violation)");
    check(failOperation.empty() && failRegistration == 0, "failure injection not exercised");
}
} // namespace fake

// Fake verbs model ownership and SEND/RECV semantics, including a stalled send
// when the receiver has no posted buffer. All NIC state is protected by mutex.
int rdma_getaddrinfo(const char*, const char*, const rdma_addrinfo* hints,
                     rdma_addrinfo** result) {
    if (fake::fail("address"))
        return EAI_SYSTEM;
    fake::check(hints->ai_port_space == RDMA_PS_TCP && hints->ai_qp_type == IBV_QPT_RC,
                "wrong address hints");
    *result = new rdma_addrinfo(*hints);
    ++fake::addresses;
    return 0;
}
void rdma_freeaddrinfo(rdma_addrinfo* info) { delete info; --fake::addresses; }
int rdma_create_ep(rdma_cm_id** id, rdma_addrinfo* info, ibv_pd*, ibv_qp_init_attr* attr) {
    if (fake::fail("create"))
        return -1;
    fake::check(attr->qp_type == IBV_QPT_RC && !attr->send_cq && !attr->recv_cq &&
                attr->cap.max_send_wr >= RDMATransport::NUM_SLOTS + 2 &&
                attr->cap.max_recv_wr >= RDMATransport::NUM_SLOTS &&
                attr->cap.max_send_sge >= 1 && attr->cap.max_recv_sge >= 1,
                "invalid QP attributes");
    *id = &(new fake::Endpoint(!(info->ai_flags & RAI_PASSIVE)))->id;
    return 0;
}
void rdma_destroy_qp(rdma_cm_id* id) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    auto& endpoint = fake::state(id);
    endpoint.flush();
    endpoint.qpAlive = false;
    id->qp = nullptr;
}
void rdma_destroy_ep(rdma_cm_id* id) {
    if (id->qp)
        rdma_destroy_qp(id);
    std::lock_guard<std::mutex> lock(fake::mutex);
    auto& endpoint = fake::state(id);
    fake::check(endpoint.regions == 0, "endpoint destroyed with registered MRs");
    if (endpoint.link)
        for (auto& peer : endpoint.link->peers)
            if (peer == &endpoint)
                peer = nullptr;
    ::close(endpoint.pipeFDs[0]);
    ::close(endpoint.pipeFDs[1]);
    delete &endpoint;
    --fake::endpoints;
}
int rdma_listen(rdma_cm_id* id, int) {
    fake::check(!id->qp, "listener should not have a data QP");
    return fake::fail("listen") ? -1 : 0;
}
int rdma_get_request(rdma_cm_id*, rdma_cm_id** id) {
    if (fake::fail("request"))
        return -1;
    *id = &(new fake::Endpoint)->id;
    return 0;
}
int rdma_connect(rdma_cm_id* id, rdma_conn_param* params) {
    auto& endpoint = fake::state(id);
    fake::check(endpoint.postedReceives.size() == RDMATransport::NUM_SLOTS && endpoint.regions == 3, "receive not posted before connect");
    fake::check(params->rnr_retry_count == 7, "RNR retries must allow delayed receivers");
    if (fake::fail("connect"))
        return -1;
    endpoint.connected = true;
    return 0;
}
int rdma_accept(rdma_cm_id* id, rdma_conn_param* params) {
    if (fake::fail("accept"))
        return -1;
    return rdma_connect(id, params);
}
int rdma_disconnect(rdma_cm_id* id) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    auto& endpoint = fake::state(id);
    fake::check(::fcntl(id->channel->fd, F_GETFL) & O_NONBLOCK, "blocking disconnect");
    endpoint.flush();
    if (auto* peer = endpoint.peer()) {
        const char byte = 1;
        fake::check(::write(peer->pipeFDs[1], &byte, 1) == 1, "fake CM disconnect event");
    }
    errno = EAGAIN; // No synchronous disconnect response available yet.
    return -1;
}
int ibv_modify_qp(ibv_qp* qp, ibv_qp_attr* attr, int mask) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    if (mask == IBV_QP_MIN_RNR_TIMER) {
        fake::check(qp->owner->connected, "RNR timer must be set after connection");
        qp->owner->minRnrTimer = attr->min_rnr_timer;
        ++fake::rnrTimerSets;
        return 0;
    }
    fake::check(attr->qp_state == IBV_QPS_ERR && mask == IBV_QP_STATE, "expected QP error");
    qp->owner->flush();
    return 0;
}
ibv_mr* rdma_reg_msgs(rdma_cm_id* id, void* addr, size_t length) {
    if (fake::failRegistration && --fake::failRegistration == 0) {
        errno = ENOMEM;
        return nullptr;
    }
    auto& endpoint = fake::state(id);
    ++endpoint.regions;
    ++fake::registrations;
    return new ibv_mr{&endpoint, addr, length, fake::nextKey++, false};
}
ibv_mr* rdma_reg_write(rdma_cm_id* id, void* addr, size_t length) {
    ibv_mr* mr = rdma_reg_msgs(id, addr, length);
    if (mr) {
        std::lock_guard<std::mutex> lock(fake::mutex);
        mr->remoteWrite = true;
        mr->owner->writable.insert(mr);
    }
    return mr;
}
int rdma_dereg_mr(ibv_mr* mr) {
    fake::check(!mr->owner->qpAlive, "MR unpinned while QP still alive");
    --mr->owner->regions;
    --fake::registrations;
    {
        std::lock_guard<std::mutex> lock(fake::mutex);
        mr->owner->writable.erase(mr);
    }
    delete mr;
    return 0;
}
bool contains(ibv_mr* mr, void* addr, size_t bytes) {
    uintptr_t base = reinterpret_cast<uintptr_t>(mr->addr);
    uintptr_t start = reinterpret_cast<uintptr_t>(addr);
    return start >= base && bytes <= mr->length && start - base <= mr->length - bytes;
}
int rdma_post_recv(rdma_cm_id* id, void* context, void* addr, size_t length, ibv_mr* mr) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    if (fake::fail("receive"))
        return -1;
    auto& endpoint = fake::state(id);
    fake::check(contains(mr, addr, length) && length == RDMATransport::SLOT_SIZE &&
                endpoint.receiveContexts.insert(context).second, "invalid receive slot");
    fake::check(endpoint.receiveContexts.size() <= RDMATransport::NUM_SLOTS, "receive queue overflow");
    if (endpoint.stopped) { errno = EIO; return -1; }
    endpoint.postedReceives.push_back({addr, length, context, {}});
    if (auto* peer = endpoint.peer())
        peer->pump();
    return 0;
}
int rdma_post_send(rdma_cm_id* id, void* context, void* addr, size_t length, ibv_mr* mr, int flags) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    if (fake::fail("send"))
        return -1;
    auto& endpoint = fake::state(id);
    fake::check(contains(mr, addr, length) && length <= RDMATransport::SLOT_SIZE &&
                (flags & IBV_SEND_SIGNALED) && endpoint.sendContexts.insert(context).second,
                "invalid send slot or premature reuse");
    fake::check(endpoint.sendContexts.size() <= RDMATransport::NUM_SLOTS + 2, "send queue overflow");
    size_t dataSends = std::count_if(endpoint.sendContexts.begin(), endpoint.sendContexts.end(),
        [](void* c) { return reinterpret_cast<uintptr_t>(c) <= RDMATransport::NUM_SLOTS; });
    endpoint.maxSendsOutstanding = std::max(endpoint.maxSendsOutstanding, dataSends);
    if (endpoint.stopped) { errno = EIO; return -1; }
    const char* begin = static_cast<const char*>(addr);
    endpoint.pendingSends.push_back({addr, length, context, std::vector<char>(begin, begin + length)});
    endpoint.pump();
    return 0;
}
int rdma_post_write(rdma_cm_id* id, void* context, void* addr, size_t length, ibv_mr* mr,
                    int flags, uint64_t remoteAddress, uint32_t remoteKey) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    if (fake::fail("write"))
        return -1;
    auto& endpoint = fake::state(id);
    fake::check(contains(mr, addr, length) && (flags & IBV_SEND_SIGNALED) &&
                endpoint.sendContexts.insert(context).second, "invalid RDMA write");
    fake::check(endpoint.sendContexts.size() <= RDMATransport::NUM_SLOTS + 2, "send queue overflow");
    if (endpoint.stopped) { errno = EIO; return -1; }
    const char* begin = static_cast<const char*>(addr);
    endpoint.pendingSends.push_back({addr, length, context, std::vector<char>(begin, begin + length),
                                     true, remoteAddress, remoteKey});
    endpoint.pump();
    return 0;
}
int ibv_poll_cq(ibv_cq* cq, int count, ibv_wc* completion) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    ++fake::polls;
    fake::check(count == 1, "unexpected poll batch");
    if (fake::fail("poll"))
        return -1;
    if (cq->sending && cq->owner->holdSendCompletions)
        return 0;
    if (cq->completions.empty())
        return 0;
    *completion = cq->completions.front();
    cq->completions.pop_front();
    void* context = reinterpret_cast<void*>(static_cast<uintptr_t>(completion->wr_id));
    if (cq->sending)
        cq->owner->sendContexts.erase(context);
    else
        cq->owner->receiveContexts.erase(context);
    return 1;
}
const char* ibv_wc_status_str(ibv_wc_status) { return "fake WC failure"; }

namespace {
template <class Function>
void expectFailure(Function&& function) {
    bool failed = false;
    try { function(); } catch (const std::exception&) { failed = true; }
    fake::check(failed, "expected RDMA failure");
}

template <class Predicate>
void waitUntil(Predicate&& predicate) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!predicate()) {
        fake::check(std::chrono::steady_clock::now() < deadline, "RDMA operation did not start");
        std::this_thread::yield();
    }
}

using Pair = std::pair<std::unique_ptr<RDMATransport>, std::unique_ptr<RDMATransport>>;
Pair makePair(fake::Endpoint** firstState = nullptr) {
    auto* first = new fake::Endpoint;
    auto* second = new fake::Endpoint;
    auto link = std::make_shared<fake::Link>();
    link->peers = {first, second};
    first->link = second->link = link;
    first->connected = second->connected = true;
    if (firstState)
        *firstState = first;
    return {std::make_unique<RDMATransport>(&first->id),
            std::make_unique<RDMATransport>(&second->id)};
}

template <class First, class Second>
void concurrently(Pair& pair, First&& first, Second&& second) {
    std::exception_ptr error;
    std::thread thread([&] {
        try { first(); } catch (...) {
            error = std::current_exception();
            pair.first->shutdown();
            pair.second->shutdown();
        }
    });
    try { second(); } catch (...) {
        pair.first->shutdown();
        pair.second->shutdown();
        thread.join();
        throw;
    }
    thread.join();
    if (error)
        std::rethrow_exception(error);
}

void lifecycleAndFailures() {
    expectFailure([] { RDMATransport transport(nullptr); });
    expectFailure([] { connectRDMA("", 1234); });
    expectFailure([] { connectRDMA("192.0.2.1", 0); });
    for (const char* operation : {"address", "create", "listen"}) {
        fake::inject(operation);
        expectFailure([] { RDMAListener listener("192.0.2.1", 1234); });
        fake::noLeaks();
    }
    for (const char* operation : {"address", "create", "receive", "connect"}) {
        fake::inject(operation);
        expectFailure([] { connectRDMA("192.0.2.1", 1234); });
        fake::noLeaks();
    }
    for (int index : {1, 2, 3}) {
        fake::failRegistration = index;
        expectFailure([] { connectRDMA("192.0.2.1", 1234); });
        fake::noLeaks();
    }
    {
        RDMAListener listener("", 1234);
        for (const char* operation : {"request", "receive", "accept"}) {
            fake::inject(operation);
            expectFailure([&] { listener.accept(); });
            fake::check(fake::endpoints == 1 && fake::registrations == 0,
                        "failed accept leaked an endpoint");
        }
        int before = fake::rnrTimerSets;
        auto accepted = listener.accept();
        auto connected = connectRDMA("192.0.2.1", 1234);
        fake::check(fake::rnrTimerSets == before + 2, "accept/connect must shorten the RNR timer");
        connected->shutdown();
        connected->shutdown();
        connected->send(nullptr, 0);
        connected->recv(nullptr, 0);
        char byte{};
        expectFailure([&] { connected->send(&byte, 1); });
        expectFailure([&] { connected->recv(&byte, 1); });
    }
    fake::noLeaks();
}

void streamsAndDuplex() {
    auto pair = makePair();
    std::vector<char> input(2 * RDMATransport::BUFFER_SIZE + 123), output(input.size());
    for (size_t i = 0; i < input.size(); ++i)
        input[i] = static_cast<char>(i % 251);
    concurrently(pair, [&] {
        pair.first->send(input.data(), 31);
        pair.first->send(input.data() + 31, input.size() - 31);
    }, [&] {
        pair.second->recv(output.data(), 7);
        pair.second->recv(output.data() + 7, 53);
        pair.second->recv(output.data() + 60, output.size() - 60);
    });
    fake::check(input == output, "RDMA stream split/coalescing or chunking corrupted data");

    std::vector<char> reply(input.size(), 'z'), received(input.size());
    concurrently(pair, [&] {
        sendRecv(*pair.first, input.data(), input.size(), *pair.first, received.data(), received.size());
    }, [&] {
        sendRecv(*pair.second, reply.data(), reply.size(), *pair.second, output.data(), output.size());
    });
    fake::check(received == reply && output == input, "RDMA full-duplex transfer corrupted data");
    pair.first->send(nullptr, 0);
    pair.second->recv(nullptr, 0);
    expectFailure([&] { pair.first->send(nullptr, 1); });
    expectFailure([&] { pair.second->recv(nullptr, 1); });
}

void asyncProgressAndSlots() {
    fake::Endpoint* endpoint;
    auto pair = makePair(&endpoint);
    std::vector<char> input(3 * RDMATransport::BUFFER_SIZE + RDMATransport::SLOT_SIZE + 17);
    std::vector<char> output(input.size());
    for (size_t i = 0; i < input.size(); ++i)
        input[i] = static_cast<char>((i * 17 + i / RDMATransport::SLOT_SIZE) % 251);
    endpoint->holdSendCompletions = true;
    auto receive = pair.second->recvAsync(output.data(), output.size());
    auto send = pair.first->sendAsync(input.data(), input.size());
    auto copiedHandle = send;
    waitUntil([&] {
        std::lock_guard<std::mutex> lock(fake::mutex);
        return endpoint->maxSendsOutstanding == RDMATransport::NUM_SLOTS;
    });
    fake::check(!send.test() && !receive.test(), "async submission completed before its CQEs");
    {
        std::lock_guard<std::mutex> lock(fake::mutex);
        fake::check(endpoint->maxSendsOutstanding == RDMATransport::NUM_SLOTS,
                    "RDMA did not fill its 16-slot window");
        endpoint->holdSendCompletions = false;
    }
    // test() only reads request state: no caller-driven progress is needed to
    // move several windows, including a short final slot, in both directions.
    waitUntil([&] { return send.test() && receive.test(); });
    copiedHandle.wait();
    receive.wait();
    fake::check(input == output, "async slot wraparound corrupted data");

    const size_t messages = 3 * RDMATransport::NUM_SLOTS + 1;
    const size_t messageSize = RDMATransport::SLOT_SIZE / 8 + 13;
    input.resize(messages * messageSize + 7);
    output.assign(input.size(), 0);
    for (size_t i = 0; i < input.size(); ++i)
        input[i] = static_cast<char>((i + i / messageSize) % 253);
    std::vector<RDMATransport::Request> requests;
    requests.push_back(pair.second->recvAsync(output.data(), 7));
    requests.push_back(pair.second->recvAsync(output.data() + 7, RDMATransport::SLOT_SIZE + 3));
    const size_t prefix = RDMATransport::SLOT_SIZE + 10;
    requests.push_back(pair.second->recvAsync(output.data() + prefix, output.size() - prefix));
    for (size_t i = 0; i < messages; ++i)
        requests.push_back(pair.first->sendAsync(input.data() + i * messageSize, messageSize));
    // A blocking operation shares the same FIFO as the queued async operations.
    pair.first->send(input.data() + messages * messageSize, 7);
    for (const auto& request : requests)
        request.wait();
    fake::check(input == output, "queued async operations lost byte-stream order");
    fake::check(pair.first->sendAsync(nullptr, 0).test() && pair.second->recvAsync(nullptr, 0).test(),
                "zero-byte async operations must complete immediately");
    expectFailure([&] { (void)pair.first->sendAsync(nullptr, 1); });
    expectFailure([&] { (void)pair.second->recvAsync(nullptr, 1); });
}

void creditFlowControl() {
    fake::Endpoint* endpoint;
    auto pair = makePair(&endpoint);
    // Several windows sent before the receiver asks: like all-reduce computing
    // between steps. Credits must hold sends back (noLeaks() checks for RNR).
    std::vector<char> input(5 * RDMATransport::BUFFER_SIZE + 99), output(input.size());
    for (size_t i = 0; i < input.size(); ++i)
        input[i] = static_cast<char>((i * 7 + 3) % 251);
    auto send = pair.first->sendAsync(input.data(), input.size());
    waitUntil([&] {
        std::lock_guard<std::mutex> lock(fake::mutex);
        return endpoint->peer()->postedReceives.empty();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    fake::check(!send.test(), "send completed without receiver credits");
    pair.second->recv(output.data(), output.size());
    send.wait();
    fake::check(input == output, "credit-limited transfer corrupted data");
    // Both directions, each with its own credits and hello.
    std::vector<char> back(input.size()), echoed(input.size());
    concurrently(pair, [&] {
        sendRecv(*pair.first, input.data(), input.size(), *pair.first, back.data(), back.size());
    }, [&] {
        sendRecv(*pair.second, output.data(), output.size(), *pair.second, echoed.data(), echoed.size());
    });
    fake::check(back == input && echoed == input, "duplex credit transfer corrupted data");
}

void asyncDestruction() {
    fake::Endpoint* endpoint;
    auto pair = makePair(&endpoint);
    std::vector<char> input(3 * RDMATransport::BUFFER_SIZE, 'x');
    char byte{};
    auto receive = pair.first->recvAsync(&byte, 1);
    auto send = pair.first->sendAsync(input.data(), input.size());
    // The idle peer's receive window fills; credits then hold the rest back.
    waitUntil([&] {
        std::lock_guard<std::mutex> lock(fake::mutex);
        return endpoint->peer()->postedReceives.empty();
    });
    auto queued = pair.first->sendAsync(&byte, 1); // Submission must not wait for a free slot.
    fake::check(!send.test() && !queued.test() && !receive.test(), "expected pending async requests");
    pair.first.reset(); // Must cancel every request and join its progress thread.
    expectFailure([&] { send.wait(); });
    expectFailure([&] { send.test(); });
    expectFailure([&] { queued.wait(); });
    expectFailure([&] { receive.wait(); });
}

void collectiveRing(int world) {
    std::vector<std::unique_ptr<RDMATransport>> previous(world), next(world);
    for (int rank = 0; rank < world; ++rank) {
        auto pair = makePair();
        next[rank] = std::move(pair.first);
        previous[(rank + 1) % world] = std::move(pair.second);
    }
    auto cancel = [&] {
        for (int rank = 0; rank < world; ++rank) {
            previous[rank]->shutdown();
            next[rank]->shutdown();
        }
    };
    std::vector<std::exception_ptr> errors(world);
    std::vector<std::thread> ranks;
    try {
        for (int rank = 0; rank < world; ++rank) {
            ranks.emplace_back([&, rank] {
                try {
                    TransportCommunicationInfo comm{world, rank, *previous[rank], *next[rank]};
                    test::checkCollectives(comm);
                } catch (...) {
                    errors[rank] = std::current_exception();
                    cancel();
                }
            });
        }
    } catch (...) {
        cancel();
        for (auto& rank : ranks)
            rank.join();
        throw;
    }
    for (auto& rank : ranks)
        rank.join();
    for (const auto& error : errors)
        if (error)
            std::rethrow_exception(error);
    std::cout << "PASS: " << world << " ranks over fake RDMA: all-gather/in-place and all-reduce\n";
}

void cancellationAndErrors() {
    for (const char* operation : {"send", "poll"}) {
        auto pair = makePair();
        char byte = 1;
        fake::inject(operation);
        // A send failure must cancel a receive waiting for an idle peer.
        expectFailure([&] { sendRecv(*pair.first, &byte, 1, *pair.first, &byte, 1); });
    }
    {
        fake::Endpoint* endpoint;
        auto pair = makePair(&endpoint);
        std::vector<char> large(2 * RDMATransport::BUFFER_SIZE, 'x');
        char byte{};
        auto transfer = std::async(std::launch::async, [&] {
            expectFailure([&] {
                sendRecv(*pair.first, large.data(), large.size(), *pair.first, &byte, 1);
            });
        });
        // Wait until all 16 remote receive slots are full and credits stall the sender.
        waitUntil([&] {
            std::lock_guard<std::mutex> lock(fake::mutex);
            return endpoint->peer()->postedReceives.empty();
        });
        {
            std::lock_guard<std::mutex> lock(fake::mutex);
            endpoint->recvCQ.completions.push_back({0, IBV_WC_LOC_LEN_ERR, IBV_WC_RECV, 0});
        }
        fake::check(transfer.wait_for(std::chrono::seconds(1)) == std::future_status::ready,
                    "receive failure did not cancel a stalled send");
        transfer.get();
    }
    {
        auto pair = makePair();
        char byte = 1;
        // Exchange once so the hello slot is already reposted.
        pair.first->send(&byte, 1);
        pair.second->recv(&byte, 1);
        pair.first->send(&byte, 1);
        fake::inject("receive");
        pair.second->recv(&byte, 1); // Delivered bytes complete before a repost failure.
        expectFailure([&] { pair.second->recv(&byte, 1); });
    }
    for (uint32_t length : {0u, static_cast<uint32_t>(RDMATransport::SLOT_SIZE + 1)}) {
        fake::Endpoint* endpoint;
        auto pair = makePair(&endpoint);
        endpoint->recvCQ.completions.push_back({1, IBV_WC_SUCCESS, IBV_WC_RECV, length});
        char byte{};
        expectFailure([&] { pair.first->recv(&byte, 1); });
    }
    {
        auto pair = makePair();
        unsigned before = fake::polls;
        auto waiter = std::async(std::launch::async, [&] {
            char byte{};
            expectFailure([&] { pair.first->recv(&byte, 1); });
        });
        waitUntil([&] { return fake::polls != before; });
        pair.first->shutdown();
        fake::check(waiter.wait_for(std::chrono::seconds(1)) == std::future_status::ready,
                    "shutdown did not wake a blocked receive");
        waiter.get();
    }
    {
        auto pair = makePair();
        pair.second->shutdown();
        char byte{};
        // Only the CM event signals disconnection: no receive CQE is generated.
        expectFailure([&] { pair.first->recv(&byte, 1); });
    }
}
} // namespace

int main() {
    try {
        lifecycleAndFailures();
        streamsAndDuplex();
        fake::noLeaks();
        asyncProgressAndSlots();
        fake::noLeaks();
        creditFlowControl();
        fake::noLeaks();
        asyncDestruction();
        fake::noLeaks();
        cancellationAndErrors();
        fake::noLeaks();
        for (int world : {2, 8}) {
            collectiveRing(world);
            fake::noLeaks();
        }
        std::cout << "PASS: RDMA native endpoints, 16 slots, async progress/FIFO, duplex, cancellation, cleanup\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
