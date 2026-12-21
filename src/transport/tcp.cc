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
