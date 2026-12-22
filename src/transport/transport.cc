#include "transport.h"
#include "../spin.h"

#include <exception>
#include <stdexcept>
#include <thread>

std::unique_ptr<Transport::Operation> Transport::startSend(const void*, std::size_t) {
    throw std::logic_error("Transport has no native asynchronous send");
}

std::unique_ptr<Transport::Operation> Transport::startRecv(void*, std::size_t) {
    throw std::logic_error("Transport has no native asynchronous receive");
}

namespace {
void settle(Transport::Operation* operation) noexcept {
    if (!operation)
        return;
    try { operation->wait(); } catch (...) {}
}

void asyncSendRecv(Transport& next, const void* sendBuf, std::size_t sendBytes,
                   Transport& prev, void* recvBuf, std::size_t recvBytes) {
    std::unique_ptr<Transport::Operation> sending, receiving;
    std::exception_ptr error;
    try {
        sending = next.startSend(sendBuf, sendBytes);
        receiving = prev.startRecv(recvBuf, recvBytes);
        // Spin on both: either side failing must cancel the other promptly.
        bool sent = false, received = false;
        for (unsigned spins = 1; !(sent && received); ++spins) {
            if (!sent)
                sent = sending->test();
            if (!received)
                received = receiving->test();
            detail::cpuRelax();
            if (spins % 64 == 0)
                std::this_thread::yield();
        }
        return;
    } catch (...) {
        error = std::current_exception();
    }
    next.shutdown();
    prev.shutdown();
    // Shutdown fails pending requests; wait so user buffers are released.
    settle(sending.get());
    settle(receiving.get());
    std::rethrow_exception(error);
}
} // namespace

void sendRecv(Transport& next, const void* sendBuf,
              size_t sendBytes, Transport& prev,
              void* recvBuf, size_t recvBytes) {
    if (next.supportsAsync() && prev.supportsAsync()) {
        asyncSendRecv(next, sendBuf, sendBytes, prev, recvBuf, recvBytes);
        return;
    }
    if (next.sendRecvDirect(sendBuf, sendBytes, prev, recvBuf, recvBytes))
        return;

    // Mixed or custom blocking transports: run the send on its own thread.
    std::exception_ptr sendError;
    std::thread sender([&] {
        try {
            next.send(sendBuf, sendBytes);
        } catch (...) {
            sendError = std::current_exception();
            next.shutdown();
            prev.shutdown();
        }
    });

    std::exception_ptr recvError;
    try {
        prev.recv(recvBuf, recvBytes);
    } catch (...) {
        recvError = std::current_exception();
        next.shutdown();
        prev.shutdown();
    }

    sender.join();

    if (sendError)
        std::rethrow_exception(sendError);
    if (recvError)
        std::rethrow_exception(recvError);
}
