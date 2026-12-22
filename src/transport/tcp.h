#pragma once

#include "transport.h"
#include "socket.h"

class TCPTransport : public Transport {
public:
    explicit TCPTransport(Socket&& socket);

    void send(const void* buf, size_t bytes) override;
    void recv(void* buf, size_t bytes) override;
    void shutdown() noexcept override;
    // With another TCPTransport as `prev`: one poll() loop, no extra thread.
    bool sendRecvDirect(const void* sendBuf, size_t sendBytes, Transport& prev,
                        void* recvBuf, size_t recvBytes) override;

private:
    Socket socket_;
};
