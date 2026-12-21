#include "transport.h"

#include <exception>
#include <thread>

void sendRecv(Transport& next, const void* sendBuf,
              size_t sendBytes, Transport& prev,
              void* recvBuf, size_t recvBytes) {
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
