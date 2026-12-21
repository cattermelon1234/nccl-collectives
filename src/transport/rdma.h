#pragma once

#include "transport.h"

#include <rdma/rdma_cma.h>
#include <rdma/rdma_verbs.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

class RDMATransport final : public Transport {
public:
    static constexpr size_t BUFFER_SIZE = 4 * 1024 * 1024;

    // Takes ownership, including on constructor failure. The endpoint must have
    // a synchronous CM channel, an RC QP, and private, separate send/receive CQs
    // (as rdma_create_ep supplies). The CM channel must also be private.
    // Registers buffers and posts a receive; connect/accept may follow this call.
    explicit RDMATransport(rdma_cm_id* id);
    ~RDMATransport() override;

    RDMATransport(const RDMATransport&) = delete;
    RDMATransport& operator=(const RDMATransport&) = delete;

    // Blocking byte-stream I/O, usable after connection establishment. Calls in
    // each direction are serialized; a send and a receive can run concurrently.
    void send(const void* buf, size_t bytes) override;
    void recv(void* buf, size_t bytes) override;
    // Interrupts I/O. Join all I/O threads before destroying this transport.
    void shutdown() noexcept override;

private:
    rdma_cm_id* id_; // userspace struct containing refs to RDMA metadata (queue pairs, completion q, etc.)

    std::vector<char> sendBuf_; // nic reads from sendBuf
    std::vector<char> recvBuf_; // nic writes to recvBuf

    // specially mapped send/recv virtual mem regions for RDMA, pinned 
    ibv_mr* sendMR_ = nullptr;
    ibv_mr* recvMR_ = nullptr;

    std::atomic<bool> stopped_{false}; // stopped bool to prevent send from hanging if recv fails in sendRecv

    std::mutex sendMutex_;
    std::mutex recvMutex_;
    size_t recvOffset_ = 0;
    size_t recvBytes_ = 0;

    void postReceive();
    ibv_wc pollCompletion(ibv_cq* cq);
    void releaseResources() noexcept;
};

class RDMAListener {
public:
    // An empty IP binds to all local addresses. accept() blocks.
    RDMAListener(const std::string& ip, uint16_t port);
    ~RDMAListener();

    RDMAListener(const RDMAListener&) = delete;
    RDMAListener& operator=(const RDMAListener&) = delete;

    std::unique_ptr<RDMATransport> accept();

private:
    rdma_cm_id* listener_ = nullptr;
};

std::unique_ptr<RDMATransport> connectRDMA(
    const std::string& ip,
    uint16_t port
);
