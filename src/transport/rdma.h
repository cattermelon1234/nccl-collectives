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
    // Responder RNR NAK delay code (1 = 0.01 ms). Credit-based flow control
    // means a correct peer never triggers RNR; this bounds the cost if one does.
    static constexpr uint8_t MIN_RNR_TIMER = 1;

    class Request {
    public:
        // test() never waits for communication. Both methods rethrow I/O errors.
        bool test() const;
        // Spins briefly, then blocks.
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
    // progress thread starts on first use; it busy-polls while work is pending
    // and sleeps after a short idle spin. Operations are FIFO in each direction.
    // Sends are credit flow controlled: data is only posted into receive slots
    // the peer has advertised as free, so the NIC never sees receiver-not-ready.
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

    // Native async hooks used by sendRecv (no helper thread).
    bool supportsAsync() const override { return true; }
    std::unique_ptr<Operation> startSend(const void* buf, size_t bytes) override;
    std::unique_ptr<Operation> startRecv(void* buf, size_t bytes) override;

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
