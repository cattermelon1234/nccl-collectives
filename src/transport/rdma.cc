#include "rdma.h"

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <system_error>
#include <thread>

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
    attributes.cap.max_send_wr = 1;
    attributes.cap.max_recv_wr = 1;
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

RDMATransport::RDMATransport(rdma_cm_id* id) : id_(id) {
    try {
        if (!id_ || !id_->qp || !id_->pd || !id_->channel ||
            id_->qp_type != IBV_QPT_RC || id_->srq ||
            !id_->send_cq || !id_->recv_cq || id_->send_cq == id_->recv_cq)
            throw std::invalid_argument("RDMA endpoint requires an RC QP and separate private CQs");

        sendBuf_.resize(BUFFER_SIZE);
        recvBuf_.resize(BUFFER_SIZE);
        sendMR_ = rdma_reg_msgs(id_, sendBuf_.data(), sendBuf_.size());
        if (!sendMR_)
            throwError("rdma_reg_msgs send");
        recvMR_ = rdma_reg_msgs(id_, recvBuf_.data(), recvBuf_.size());
        if (!recvMR_)
            throwError("rdma_reg_msgs recv");
        // Post before connect/accept so the peer can send as soon as connected.
        postReceive();
    } catch (...) {
        releaseResources();
        throw;
    }
}

RDMATransport::~RDMATransport() {
    shutdown();
    releaseResources();
}

void RDMATransport::releaseResources() noexcept {
    if (!id_)
        return;
    // Destroy the QP before unpinning buffers: even a flushed WR may still refer
    // to its MR until the QP has been destroyed. Keep the PD alive for deregistration.
    if (id_->qp)
        rdma_destroy_qp(id_);
    if (recvMR_)
        rdma_dereg_mr(recvMR_);
    if (sendMR_)
        rdma_dereg_mr(sendMR_);
    recvMR_ = sendMR_ = nullptr;
    rdma_destroy_ep(id_);
    id_ = nullptr;
}

void RDMATransport::shutdown() noexcept {
    if (stopped_.exchange(true) || !id_)
        return;

    // Synchronous rdma_disconnect normally waits for a CM event. Make its event
    // channel nonblocking so shutdown cannot hang while cancelling another I/O.
    int flags = ::fcntl(id_->channel->fd, F_GETFL, 0);
    if (flags >= 0 && ::fcntl(id_->channel->fd, F_SETFL, flags | O_NONBLOCK) == 0)
        rdma_disconnect(id_);

    // Also flush if disconnect failed, or if an iWARP provider only moved to SQD.
    if (id_->qp) {
        ibv_qp_attr attributes{};
        attributes.qp_state = IBV_QPS_ERR;
        ibv_modify_qp(id_->qp, &attributes, IBV_QP_STATE);
    }
}

void RDMATransport::postReceive() {
    if (stopped_.load())
        throw std::runtime_error("RDMA transport is shut down");
    if (rdma_post_recv(id_, this, recvBuf_.data(), recvBuf_.size(), recvMR_) != 0)
        throwError("rdma_post_recv");
}

ibv_wc RDMATransport::pollCompletion(ibv_cq* cq) {
    for (;;) {
        if (stopped_.load())
            throw std::runtime_error("RDMA transport is shut down");
        ibv_wc completion{};
        int count = ibv_poll_cq(cq, 1, &completion);
        if (count < 0)
            throw std::runtime_error("ibv_poll_cq failed");
        if (count > 0) {
            if (completion.status != IBV_WC_SUCCESS)
                throw std::runtime_error(std::string("RDMA completion failed: ") +
                                         ibv_wc_status_str(completion.status));
            return completion;
        }

        // A disconnected idle peer need not produce a receive completion. The
        // synchronous handshake consumed all setup events; subsequent CM events
        // invalidate this connection. Leave them queued for endpoint cleanup.
        pollfd descriptor{id_->channel->fd, POLLIN, 0};
        int ready = ::poll(&descriptor, 1, 0);
        if (ready < 0 && errno != EINTR)
            throwError("poll RDMA connection");
        if (ready > 0)
            throw std::runtime_error("RDMA peer disconnected or connection changed");
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
}

void RDMATransport::send(const void* buf, size_t bytes) {
    if (bytes == 0)
        return;
    if (!buf)
        throw std::invalid_argument("Null RDMA send buffer");
    std::lock_guard<std::mutex> lock(sendMutex_);
    try {
        const char* data = static_cast<const char*>(buf);
        while (bytes > 0) {
            if (stopped_.load())
                throw std::runtime_error("RDMA transport is shut down");
            const size_t amount = std::min(bytes, sendBuf_.size());
            std::memcpy(sendBuf_.data(), data, amount);
            if (rdma_post_send(id_, this, sendBuf_.data(), amount,
                               sendMR_, IBV_SEND_SIGNALED) != 0)
                throwError("rdma_post_send");
            ibv_wc completion = pollCompletion(id_->send_cq);
            if (completion.opcode != IBV_WC_SEND)
                throw std::runtime_error("Unexpected RDMA send completion");
            // The NIC is finished reading the registered buffer; it can be reused.
            data += amount;
            bytes -= amount;
        }
    } catch (...) {
        shutdown();
        throw;
    }
}

void RDMATransport::recv(void* buf, size_t bytes) {
    if (bytes == 0)
        return;
    if (!buf)
        throw std::invalid_argument("Null RDMA receive buffer");
    std::lock_guard<std::mutex> lock(recvMutex_);
    try {
        char* data = static_cast<char*>(buf);
        while (bytes > 0) {
            if (stopped_.load())
                throw std::runtime_error("RDMA transport is shut down");
            if (recvBytes_ == 0) {
                ibv_wc completion = pollCompletion(id_->recv_cq);
                if (completion.opcode != IBV_WC_RECV || completion.byte_len == 0 ||
                    completion.byte_len > recvBuf_.size())
                    throw std::runtime_error("Invalid RDMA receive completion");
                recvOffset_ = 0;
                recvBytes_ = completion.byte_len;
            }
            // Preserve unread bytes when callers use different send/recv sizes.
            const size_t amount = std::min(bytes, recvBytes_);
            std::memcpy(data, recvBuf_.data() + recvOffset_, amount);
            data += amount;
            bytes -= amount;
            recvOffset_ += amount;
            recvBytes_ -= amount;
            if (recvBytes_ == 0)
                postReceive();
        }
    } catch (...) {
        shutdown();
        throw;
    }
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
