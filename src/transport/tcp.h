#pragma once

#include "transport.h"
#include "socket.h"

class TCPTransport : public Transport {
public:
    explicit TCPTransport(Socket&& socket);

    void send(const void* buf, size_t bytes) override;
    void recv(void* buf, size_t bytes) override;
    void shutdown() noexcept override;

private:
    Socket socket_;
};
