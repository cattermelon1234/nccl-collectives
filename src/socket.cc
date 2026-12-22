#include "socket.h"
#include "duplex_helper.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <exception>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>

namespace {
[[noreturn]] void throwError(const char* msg) {
    throw std::system_error(errno, std::generic_category(), msg);
}

void suppressSigpipe(int fd) {
#ifdef SO_NOSIGPIPE
    int enabled = 1;
    if (::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled)) < 0)
        throwError("setsockopt SO_NOSIGPIPE");
#else
    (void)fd;
#endif
}

void waitReady(int fd, short events, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (remaining.count() <= 0)
            throw std::system_error(ETIMEDOUT, std::generic_category(), "socket timeout");
        pollfd descriptor{fd, events, 0};
        int milliseconds = static_cast<int>(std::min<std::int64_t>(
            remaining.count(), std::numeric_limits<int>::max()));
        int result = ::poll(&descriptor, 1, milliseconds);
        if (result > 0) {
            if (descriptor.revents & POLLNVAL)
                throw std::system_error(EBADF, std::generic_category(), "poll");
            return; // The subsequent syscall reports socket errors/hangups.
        }
        if (result < 0 && errno != EINTR)
            throwError("poll");
    }
}
} // namespace

Socket::Socket(int connectedFd) : fd(connectedFd) {
    if (fd < 0)
        throw std::invalid_argument("Invalid socket descriptor");
    try {
        suppressSigpipe(fd);
    } catch (...) {
        close();
        throw;
    }
}

Socket::~Socket() { close(); }

Socket::Socket(Socket&& other) noexcept : fd(std::exchange(other.fd, -1)) {}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        close();
        fd = std::exchange(other.fd, -1);
    }
    return *this;
}

void Socket::close() {
    if (fd != -1) {
        ::close(fd);
        fd = -1;
    }
}

void Socket::shutdown() noexcept {
    if (fd != -1)
        ::shutdown(fd, SHUT_RDWR);
}

void Socket::listen(uint16_t port) {
    close();
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        throwError("socket");
    try {
        suppressSigpipe(fd);
        int opt = 1;
        if (::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0)
            throwError("setsockopt SO_REUSEADDR");
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
            throwError("bind");
        if (::listen(fd, SOMAXCONN) < 0)
            throwError("listen");
    } catch (...) {
        close();
        throw;
    }
}

Socket Socket::accept(std::chrono::milliseconds timeout) {
    if (timeout.count() < 0)
        throw std::invalid_argument("Negative accept timeout");
    if (timeout.count() > 0)
        waitReady(fd, POLLIN, timeout);
    Socket client;
    do {
        client.fd = ::accept(fd, nullptr, nullptr);
    } while (client.fd < 0 && errno == EINTR);
    if (client.fd < 0)
        throwError("accept");
    suppressSigpipe(client.fd);
    return client;
}

void Socket::connect(const std::string& ip, uint16_t port,
                     std::chrono::milliseconds timeout) {
    if (timeout.count() <= 0)
        throw std::invalid_argument("Connect timeout must be positive");
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1)
        throw std::invalid_argument("Invalid IPv4 address");
    close();
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        throwError("socket");
    try {
        suppressSigpipe(fd);
        int flags = ::fcntl(fd, F_GETFL, 0);
        if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
            throwError("fcntl");
        if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            if (errno != EINPROGRESS && errno != EINTR)
                throwError("connect");
            waitReady(fd, POLLOUT, timeout);
            int error = 0;
            socklen_t len = sizeof(error);
            if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) < 0)
                throwError("getsockopt SO_ERROR");
            if (error != 0)
                throw std::system_error(error, std::generic_category(), "connect");
        }
        if (::fcntl(fd, F_SETFL, flags) < 0)
            throwError("fcntl");
    } catch (...) {
        close();
        throw;
    }
}

void Socket::setTimeout(std::chrono::milliseconds timeout) {
    if (timeout.count() < 0)
        throw std::invalid_argument("Negative I/O timeout");
    timeval value{};
    value.tv_sec = static_cast<decltype(value.tv_sec)>(timeout.count() / 1000);
    value.tv_usec = static_cast<decltype(value.tv_usec)>((timeout.count() % 1000) * 1000);
    if (::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &value, sizeof(value)) < 0 ||
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &value, sizeof(value)) < 0)
        throwError("setsockopt timeout");
}

void Socket::sendAll(const void* buf, size_t bytes) {
    const char* ptr = static_cast<const char*>(buf);
    while (bytes > 0) {
        const size_t amount = std::min(bytes, static_cast<size_t>(std::numeric_limits<ssize_t>::max()));
#ifdef MSG_NOSIGNAL
        ssize_t n = ::send(fd, ptr, amount, MSG_NOSIGNAL);
#else
        ssize_t n = ::send(fd, ptr, amount, 0);
#endif
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0)
            throwError("send");
        if (n == 0)
            throw std::runtime_error("send made no progress");
        ptr += n;
        bytes -= static_cast<size_t>(n);
    }
}

void Socket::recvAll(void* buf, size_t bytes) {
    char* ptr = static_cast<char*>(buf);
    while (bytes > 0) {
        const size_t amount = std::min(bytes, static_cast<size_t>(std::numeric_limits<ssize_t>::max()));
        ssize_t n = ::recv(fd, ptr, amount, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0)
            throwError("recv");
        if (n == 0)
            throw std::runtime_error("Peer disconnected");
        ptr += n;
        bytes -= static_cast<size_t>(n);
    }
}

void sendRecv(Socket& next, const void* sendBuf, size_t sendBytes,
              Socket& prev, void* recvBuf, size_t recvBytes) {
    std::exception_ptr sendError;
    auto& helper = detail::DuplexHelper::local();
    helper.start([&] {
        try {
            next.sendAll(sendBuf, sendBytes);
        } catch (...) {
            sendError = std::current_exception();
            next.shutdown();
            prev.shutdown();
        }
    });

    std::exception_ptr recvError;
    try {
        prev.recvAll(recvBuf, recvBytes);
    } catch (...) {
        recvError = std::current_exception();
        next.shutdown();
        prev.shutdown();
    }
    helper.wait();
    if (sendError)
        std::rethrow_exception(sendError);
    if (recvError)
        std::rethrow_exception(recvError);
}

void sendRecv(Socket& next, const void* sendBuf, Socket& prev,
              void* recvBuf, size_t bytes) {
    sendRecv(next, sendBuf, bytes, prev, recvBuf, bytes);
}

uint16_t Socket::getPort() const {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) < 0)
        throwError("getsockname");
    return ntohs(addr.sin_port);
}

std::string Socket::getIP() const {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) < 0)
        throwError("getsockname");
    char ip[INET_ADDRSTRLEN];
    if (!::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip)))
        throwError("inet_ntop");
    return ip;
}
