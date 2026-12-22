#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

class Socket {
public:
    Socket() = default;
    // Take ownership of an existing connected stream socket descriptor.
    explicit Socket(int connectedFd);
    ~Socket();
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept;
    Socket& operator=(Socket&& other) noexcept;

    void listen(uint16_t port);
    void connect(const std::string& ip, uint16_t port,
                 std::chrono::milliseconds timeout = std::chrono::seconds(5));
    Socket accept(std::chrono::milliseconds timeout = std::chrono::milliseconds(0));
    // Fails send/recv after this long without progress; 0 waits forever.
    // sendRecv applies the same limit to its poll() loop.
    void setTimeout(std::chrono::milliseconds timeout);
    void sendAll(const void* buf, size_t bytes);
    void recvAll(void* buf, size_t bytes);
    void close();
    // Interrupt pending I/O without closing/reusing the descriptor under a thread.
    void shutdown() noexcept;
    uint16_t getPort() const;
    std::string getIP() const;

private:
    int fd = -1;
    std::chrono::milliseconds timeout_{0};
    friend void sendRecv(Socket&, const void*, size_t, Socket&, void*, size_t);
};

// Sends to `next` while receiving from `prev` on the calling thread: non-blocking
// attempts in both directions, sleeping in poll() when neither can progress.
// On failure both sockets are shut down; the communicator must be discarded.
void sendRecv(Socket& next, const void* sendBuf, size_t sendBytes,
              Socket& prev, void* recvBuf, size_t recvBytes);
void sendRecv(Socket& next, const void* sendBuf, Socket& prev,
              void* recvBuf, size_t bytes);
