#include "socket.h"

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

void waitReady(int fd, short events, std::chrono::milliseconds timeout);

// Connected sockets stay non-blocking; every wait goes through poll(), which
// is what lets one thread drive both directions in sendRecv.
void setNonBlocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        throwError("fcntl O_NONBLOCK");
}

// Wait for readiness on a connected socket; a zero timeout waits forever.
void waitIO(int fd, short events, std::chrono::milliseconds timeout) {
    if (timeout.count() > 0) {
        waitReady(fd, events, timeout);
        return;
    }
    for (;;) {
        pollfd descriptor{fd, events, 0};
        int result = ::poll(&descriptor, 1, -1);
        if (result > 0) {
            if (descriptor.revents & POLLNVAL)
                throw std::system_error(EBADF, std::generic_category(), "poll");
            return;
        }
        if (result < 0 && errno != EINTR)
            throwError("poll");
    }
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
        setNonBlocking(fd);
    } catch (...) {
        close();
        throw;
    }
}

Socket::~Socket() { close(); }

Socket::Socket(Socket&& other) noexcept
    : fd(std::exchange(other.fd, -1)), timeout_(std::exchange(other.timeout_, std::chrono::milliseconds{0})) {}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        close();
        fd = std::exchange(other.fd, -1);
        timeout_ = std::exchange(other.timeout_, std::chrono::milliseconds{0});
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
    setNonBlocking(client.fd);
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
        setNonBlocking(fd);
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
        // Stay non-blocking: all I/O waits in poll().
    } catch (...) {
        close();
        throw;
    }
}

void Socket::setTimeout(std::chrono::milliseconds timeout) {
    if (timeout.count() < 0)
        throw std::invalid_argument("Negative I/O timeout");
    if (fd < 0)
        throw std::system_error(EBADF, std::generic_category(), "setTimeout");
    // Enforced by the poll() waits in sendAll, recvAll, and sendRecv.
    timeout_ = timeout;
}

namespace {
#ifdef MSG_NOSIGNAL
constexpr int SEND_FLAGS = MSG_DONTWAIT | MSG_NOSIGNAL;
#else
constexpr int SEND_FLAGS = MSG_DONTWAIT;
#endif

size_t chunk(size_t bytes) {
    return std::min(bytes, static_cast<size_t>(std::numeric_limits<ssize_t>::max()));
}

// One attempt on a non-blocking socket; returns the bytes moved, or 0 if it
// would block.
size_t trySend(int fd, const char* data, size_t bytes) {
    for (;;) {
        ssize_t n = ::send(fd, data, chunk(bytes), SEND_FLAGS);
        if (n > 0)
            return static_cast<size_t>(n);
        if (n == 0)
            throw std::runtime_error("send made no progress");
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        throwError("send");
    }
}

size_t tryRecv(int fd, char* data, size_t bytes) {
    for (;;) {
        ssize_t n = ::recv(fd, data, chunk(bytes), MSG_DONTWAIT);
        if (n > 0)
            return static_cast<size_t>(n);
        if (n == 0)
            throw std::runtime_error("Peer disconnected");
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        throwError("recv");
    }
}
} // namespace

void Socket::sendAll(const void* buf, size_t bytes) {
    const char* ptr = static_cast<const char*>(buf);
    while (bytes > 0) {
        size_t n = trySend(fd, ptr, bytes);
        if (!n) {
            waitIO(fd, POLLOUT, timeout_);
            continue;
        }
        ptr += n;
        bytes -= n;
    }
}

void Socket::recvAll(void* buf, size_t bytes) {
    char* ptr = static_cast<char*>(buf);
    while (bytes > 0) {
        size_t n = tryRecv(fd, ptr, bytes);
        if (!n) {
            waitIO(fd, POLLIN, timeout_);
            continue;
        }
        ptr += n;
        bytes -= n;
    }
}

void sendRecv(Socket& next, const void* sendBuf, size_t sendBytes,
              Socket& prev, void* recvBuf, size_t recvBytes) {
    using Clock = std::chrono::steady_clock;
    const char* out = static_cast<const char*>(sendBuf);
    char* in = static_cast<char*>(recvBuf);
    try {
        if ((sendBytes && next.fd < 0) || (recvBytes && prev.fd < 0))
            throw std::system_error(EBADF, std::generic_category(), "sendRecv");
        auto lastProgress = Clock::now();
        while (sendBytes || recvBytes) {
            size_t sent = sendBytes ? trySend(next.fd, out, sendBytes) : 0;
            out += sent;
            sendBytes -= sent;
            size_t received = recvBytes ? tryRecv(prev.fd, in, recvBytes) : 0;
            in += received;
            recvBytes -= received;
            if (sent || received) {
                lastProgress = Clock::now();
                continue;
            }

            // Neither direction can move: sleep until either socket is ready.
            pollfd descriptors[2];
            nfds_t count = 0;
            if (sendBytes)
                descriptors[count++] = {next.fd, POLLOUT, 0};
            if (recvBytes) {
                if (count && descriptors[0].fd == prev.fd)
                    descriptors[0].events |= POLLIN;
                else
                    descriptors[count++] = {prev.fd, POLLIN, 0};
            }
            // Honor setTimeout(): fail after that long without any progress.
            std::chrono::milliseconds limit{0};
            for (auto candidate : {sendBytes ? next.timeout_ : std::chrono::milliseconds{0},
                                   recvBytes ? prev.timeout_ : std::chrono::milliseconds{0}})
                if (candidate.count() > 0 && (limit.count() == 0 || candidate < limit))
                    limit = candidate;
            int wait = -1;
            if (limit.count() > 0) {
                auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
                    limit - (Clock::now() - lastProgress));
                if (remaining.count() <= 0)
                    throw std::system_error(ETIMEDOUT, std::generic_category(), "sendRecv timeout");
                wait = static_cast<int>(std::min<std::int64_t>(
                    remaining.count(), std::numeric_limits<int>::max()));
            }
            int ready = ::poll(descriptors, count, wait);
            if (ready < 0 && errno != EINTR)
                throwError("poll");
            for (nfds_t i = 0; ready > 0 && i < count; ++i)
                if (descriptors[i].revents & POLLNVAL)
                    throw std::system_error(EBADF, std::generic_category(), "poll");
            // Errors and hangups surface on the next send/recv attempt.
        }
    } catch (...) {
        // Wake any peer thread blocked on these sockets; discard the communicator.
        next.shutdown();
        prev.shutdown();
        throw;
    }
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
