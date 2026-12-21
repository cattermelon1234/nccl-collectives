#pragma once

#include "transport.h"

#include <rdma/rdma_cma.h>
#include <rdma/rdma_verbs.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

class RDMATransport final : public Transport {
public:
    static constexpr int NUM_SLOTS = 16;
    static constexpr size_t SLOT_SIZE = 256 * 1024;
    static constexpr size_t BUFFER_SIZE = NUM_SLOTS * SLOT_SIZE;

    class Request {
    public:
        // test() never waits for communication. Both methods rethrow I/O errors.
        bool test() const;
        void wait() const;

    private:
        struct State;
        explicit Request(std::shared_ptr<State> state);
        std::shared_ptr<State> state_;
        friend class RDMATransport;
    };

    // Takes ownership, including on constructor failure. The endpoint must have
    // a synchronous CM channel, an RC QP, and private, separate send/receive CQs
    // (as rdma_create_ep supplies). The CM channel must also be private.
    // The QP and CQs must support NUM_SLOTS work requests in each direction.
    // Registers buffers and posts all receive slots; connect/accept may follow.
    explicit RDMATransport(rdma_cm_id* id);
    ~RDMATransport() override;

    RDMATransport(const RDMATransport&) = delete;
    RDMATransport& operator=(const RDMATransport&) = delete;

    // Async submissions return without waiting for network I/O. A background
    // progress thread starts on first use. Operations are FIFO in each direction.
    // Keep source bytes unchanged and do not access destination bytes until the
    // request completes (successfully or with an error). Dropping a handle does
    // not cancel the operation. Request handles may outlive this transport.
    [[nodiscard]] Request sendAsync(const void* buf, size_t bytes);
    [[nodiscard]] Request recvAsync(void* buf, size_t bytes);

    // Blocking byte-stream wrappers around the same async engine.
    void send(const void* buf, size_t bytes) override;
    void recv(void* buf, size_t bytes) override;
    // Fails outstanding requests. Destruction also joins the progress thread.
    // Join application threads calling transport methods before destruction.
    void shutdown() noexcept override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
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
