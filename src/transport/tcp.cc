#include "tcp.h"
#include <utility>

TCPTransport::TCPTransport(Socket&& socket)
    : socket_(std::move(socket)) {}

void TCPTransport::send(const void* buf, size_t bytes) {
    socket_.sendAll(buf, bytes);
}

void TCPTransport::recv(void* buf, size_t bytes) {
    socket_.recvAll(buf, bytes);
}

void TCPTransport::shutdown() noexcept {
    socket_.shutdown();
}

bool TCPTransport::sendRecvDirect(const void* sendBuf, size_t sendBytes, Transport& prev,
                                  void* recvBuf, size_t recvBytes) {
    auto* previous = dynamic_cast<TCPTransport*>(&prev);
    if (!previous)
        return false;
    // Shuts down both sockets on failure, matching sendRecv's contract.
    ::sendRecv(socket_, sendBuf, sendBytes, previous->socket_, recvBuf, recvBytes);
    return true;
}
