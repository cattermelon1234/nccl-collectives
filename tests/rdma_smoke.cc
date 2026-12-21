#include "rdma.h"

#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

// Run a server and client on RDMA-enabled addresses. Uses real librdmacm, never
// the fake headers. A watchdog such as `timeout 30s` is useful for provider issues.
int main(int argc, char** argv) {
    try {
        if (argc != 4 || (std::string(argv[1]) != "server" && std::string(argv[1]) != "client"))
            throw std::invalid_argument("Usage: rdma_smoke server|client IP PORT");
        size_t parsed = 0;
        const std::string portText(argv[3]);
        unsigned long port = std::stoul(portText, &parsed);
        if (parsed != portText.size() || port == 0 || port > 65535)
            throw std::invalid_argument("Port must be 1-65535");
        bool server = std::string(argv[1]) == "server";
        std::unique_ptr<RDMATransport> connection;
        if (server) {
            RDMAListener listener(argv[2], static_cast<uint16_t>(port));
            std::cout << "RDMA listener ready\n" << std::flush;
            connection = listener.accept();
        } else {
            connection = connectRDMA(argv[2], static_cast<uint16_t>(port));
        }

        std::vector<char> outgoing(2 * RDMATransport::BUFFER_SIZE + 123), incoming(outgoing.size());
        for (size_t i = 0; i < outgoing.size(); ++i)
            outgoing[i] = static_cast<char>((i + (server ? 17 : 0)) % 251);
        auto receive = connection->recvAsync(incoming.data(), incoming.size());
        auto send = connection->sendAsync(outgoing.data(), outgoing.size());
        // Independent computation can run here; the progress thread advances
        // transfers beyond the first 16 slots without polling from this thread.
        size_t checksum = 0;
        for (size_t i = 0; i < 100000; ++i)
            checksum += i % 251;
        send.wait();
        receive.wait();
        if (!send.test() || !receive.test() || checksum == 0)
            throw std::runtime_error("RDMA async completion check failed");
        for (size_t i = 0; i < incoming.size(); ++i)
            if (incoming[i] != static_cast<char>((i + (server ? 0 : 17)) % 251))
                throw std::runtime_error("RDMA transfer corrupted data");

        // Exercise byte-stream boundaries independently of RDMA message size.
        char message[8] = {'r', 'd', 'm', 'a', 't', 'e', 's', 't'};
        char received[8]{};
        if (server) {
            connection->recv(received, 3);
            connection->recv(received + 3, 5);
            connection->send(received, sizeof(received));
        } else {
            connection->send(message, sizeof(message));
            connection->recv(received, sizeof(received));
        }
        if (std::string(received, sizeof(received)) != std::string(message, sizeof(message)))
            throw std::runtime_error("RDMA stream boundary check failed");
        std::cout << "PASS: native RDMA async duplex, 16-slot transfer, stream boundaries\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
