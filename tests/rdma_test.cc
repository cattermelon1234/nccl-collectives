#include "rdma.h"
#include "tcp.h" // Both transports must be includable in one translation unit.

#include <fcntl.h>
#include <netdb.h>
#include <unistd.h>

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
#include <thread>
#include <utility>

namespace fake { struct Endpoint; }
struct ibv_pd {};
struct ibv_qp { fake::Endpoint* owner; };
struct ibv_cq { std::deque<ibv_wc> completions; };
struct ibv_mr { fake::Endpoint* owner; void* addr; size_t length; };

namespace fake {
std::mutex mutex;
int endpoints = 0, registrations = 0, addresses = 0;
std::atomic<unsigned> polls{0};
std::string failOperation;
int failRegistration = 0;

void check(bool condition, const char* message) {
    if (!condition)
        throw std::runtime_error(message);
}

bool fail(const char* operation) {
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
    ibv_cq sendCQ, recvCQ;
    rdma_event_channel channel{};
    int pipeFDs[2]{};
    bool qpAlive;
    bool connected = false;
    bool stopped = false;
    int regions = 0;
    void* recv = nullptr;
    size_t recvCapacity = 0;
    void* recvContext = nullptr;
    void* pendingSend = nullptr;
    size_t sendBytes = 0;
    void* sendContext = nullptr;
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
        if (!pendingSend || !receiver || !receiver->recv || stopped || receiver->stopped)
            return;
        check(sendBytes <= receiver->recvCapacity, "send exceeds posted receive");
        std::memcpy(receiver->recv, pendingSend, sendBytes);
        receiver->recvCQ.completions.push_back({
            reinterpret_cast<uintptr_t>(receiver->recvContext), IBV_WC_SUCCESS,
            IBV_WC_RECV, static_cast<uint32_t>(sendBytes)});
        sendCQ.completions.push_back({reinterpret_cast<uintptr_t>(sendContext),
                                     IBV_WC_SUCCESS, IBV_WC_SEND, 0});
        receiver->recv = nullptr;
        pendingSend = nullptr;
    }

    void flush() {
        stopped = true;
        if (recv)
            recvCQ.completions.push_back({0, IBV_WC_WR_FLUSH_ERR, IBV_WC_RECV, 0});
        if (pendingSend)
            sendCQ.completions.push_back({0, IBV_WC_WR_FLUSH_ERR, IBV_WC_SEND, 0});
        recv = pendingSend = nullptr;
    }
};

Endpoint& state(rdma_cm_id* id) { return *static_cast<Endpoint*>(id->context); }

void noLeaks() {
    check(endpoints == 0 && registrations == 0 && addresses == 0, "RDMA resource leak");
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
                attr->cap.max_send_wr >= 1 && attr->cap.max_recv_wr >= 1 &&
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
    fake::check(endpoint.recv && endpoint.regions == 2, "receive not posted before connect");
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
    return new ibv_mr{&endpoint, addr, length};
}
int rdma_dereg_mr(ibv_mr* mr) {
    fake::check(!mr->owner->qpAlive, "MR unpinned while QP still alive");
    --mr->owner->regions;
    --fake::registrations;
    delete mr;
    return 0;
}
int rdma_post_recv(rdma_cm_id* id, void* context, void* addr, size_t length, ibv_mr* mr) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    if (fake::fail("receive"))
        return -1;
    auto& endpoint = fake::state(id);
    fake::check(!endpoint.recv && mr->addr == addr && mr->length >= length, "invalid receive WR");
    if (endpoint.stopped) { errno = EIO; return -1; }
    endpoint.recv = addr;
    endpoint.recvCapacity = length;
    endpoint.recvContext = context;
    if (auto* peer = endpoint.peer())
        peer->pump();
    return 0;
}
int rdma_post_send(rdma_cm_id* id, void* context, void* addr, size_t length, ibv_mr* mr, int flags) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    if (fake::fail("send"))
        return -1;
    auto& endpoint = fake::state(id);
    fake::check(!endpoint.pendingSend && mr->addr == addr && mr->length >= length &&
                (flags & IBV_SEND_SIGNALED), "invalid send WR");
    if (endpoint.stopped) { errno = EIO; return -1; }
    endpoint.pendingSend = addr;
    endpoint.sendBytes = length;
    endpoint.sendContext = context;
    endpoint.pump();
    return 0;
}
int ibv_poll_cq(ibv_cq* cq, int count, ibv_wc* completion) {
    std::lock_guard<std::mutex> lock(fake::mutex);
    ++fake::polls;
    fake::check(count == 1, "unexpected poll batch");
    if (fake::fail("poll"))
        return -1;
    if (cq->completions.empty())
        return 0;
    *completion = cq->completions.front();
    cq->completions.pop_front();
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
        fake::failOperation = operation;
        expectFailure([] { RDMAListener listener("192.0.2.1", 1234); });
        fake::noLeaks();
    }
    for (const char* operation : {"address", "create", "receive", "connect"}) {
        fake::failOperation = operation;
        expectFailure([] { connectRDMA("192.0.2.1", 1234); });
        fake::noLeaks();
    }
    for (int index : {1, 2}) {
        fake::failRegistration = index;
        expectFailure([] { connectRDMA("192.0.2.1", 1234); });
        fake::noLeaks();
    }
    {
        RDMAListener listener("", 1234);
        for (const char* operation : {"request", "receive", "accept"}) {
            fake::failOperation = operation;
            expectFailure([&] { listener.accept(); });
            fake::check(fake::endpoints == 1 && fake::registrations == 0,
                        "failed accept leaked an endpoint");
        }
        auto accepted = listener.accept();
        auto connected = connectRDMA("192.0.2.1", 1234);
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

void cancellationAndErrors() {
    for (const char* operation : {"send", "poll"}) {
        auto pair = makePair();
        char byte = 1;
        fake::failOperation = operation;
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
        // Wait until the second chunk is stalled on the peer's unreposted receive.
        waitUntil([&] {
            std::lock_guard<std::mutex> lock(fake::mutex);
            return endpoint->pendingSend != nullptr;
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
        pair.first->send(&byte, 1);
        fake::failOperation = "receive";
        expectFailure([&] { pair.second->recv(&byte, 1); }); // Repost failure.
    }
    for (uint32_t length : {0u, static_cast<uint32_t>(RDMATransport::BUFFER_SIZE + 1)}) {
        fake::Endpoint* endpoint;
        auto pair = makePair(&endpoint);
        endpoint->recvCQ.completions.push_back({0, IBV_WC_SUCCESS, IBV_WC_RECV, length});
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
        cancellationAndErrors();
        fake::noLeaks();
        std::cout << "PASS: RDMA native endpoint lifecycle, streams, duplex, cancellation, failures, cleanup\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
