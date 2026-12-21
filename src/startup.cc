#include "startup.h"

#include <arpa/inet.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace {
// Bootstrap currently assumes all ranks use the same native binary layout.
struct PeerInfo {
    int rank;
    int worldSize;
    char ip[64];
    uint16_t port;
};

void validateIP(const std::string& ip) {
    in_addr address{};
    if (::inet_pton(AF_INET, ip.c_str(), &address) != 1 || address.s_addr == INADDR_ANY)
        throw std::invalid_argument("Expected a reachable IPv4 address");
}

void validatePeer(const PeerInfo& peer, int worldSize) {
    if (peer.rank < 0 || peer.rank >= worldSize)
        throw std::invalid_argument("Peer rank is out of range");
    if (peer.worldSize != worldSize)
        throw std::invalid_argument("Peer world size does not match");
    if (peer.port == 0 || !std::memchr(peer.ip, '\0', sizeof(peer.ip)))
        throw std::invalid_argument("Invalid peer address");
    validateIP(peer.ip);
}

void connectBootstrap(Socket& connection, const std::string& ip, uint16_t port,
                      std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (remaining.count() <= 0)
            throw std::system_error(ETIMEDOUT, std::generic_category(), "bootstrap connect");
        try {
            connection.connect(ip, port, remaining);
            return;
        } catch (const std::system_error& error) {
            if (error.code().value() != ECONNREFUSED && error.code().value() != ETIMEDOUT &&
                error.code().value() != EINTR)
                throw;
        }
        std::this_thread::sleep_for(std::min(remaining, std::chrono::milliseconds(25)));
    }
}

std::vector<PeerInfo> registerPeer(const PeerInfo& self, const std::string& masterIP,
                                  uint16_t masterPort, std::chrono::milliseconds timeout) {
    Socket server;
    connectBootstrap(server, masterIP, masterPort, timeout);
    server.setTimeout(timeout);
    server.sendAll(&self, sizeof(self));
    std::vector<PeerInfo> peers(self.worldSize);
    server.recvAll(peers.data(), peers.size() * sizeof(PeerInfo));
    for (int rank = 0; rank < self.worldSize; ++rank) {
        validatePeer(peers[rank], self.worldSize);
        if (peers[rank].rank != rank)
            throw std::invalid_argument("Bootstrap peer list contains missing/duplicate ranks");
    }
    return peers;
}

std::vector<PeerInfo> runServer(Socket& listener, const PeerInfo& self,
                               std::chrono::milliseconds timeout) {
    std::vector<PeerInfo> peers(self.worldSize);
    std::vector<Socket> clients(self.worldSize);
    std::vector<bool> registered(self.worldSize, false);
    peers[self.rank] = self;
    registered[self.rank] = true;

    for (int i = 1; i < self.worldSize; ++i) {
        Socket client = listener.accept(timeout);
        client.setTimeout(timeout);
        PeerInfo info{};
        client.recvAll(&info, sizeof(info));
        validatePeer(info, self.worldSize);
        if (registered[info.rank])
            throw std::invalid_argument("Duplicate peer rank");
        registered[info.rank] = true;
        peers[info.rank] = info;
        clients[info.rank] = std::move(client);
    }
    for (int rank = 1; rank < self.worldSize; ++rank)
        clients[rank].sendAll(peers.data(), peers.size() * sizeof(PeerInfo));
    return peers;
}
} // namespace

CommunicationInfo startup(int rank, int worldSize, const std::string& masterIP,
                          uint16_t masterPort, const std::string& localIP,
                          std::chrono::milliseconds timeout) {
    if (worldSize <= 0 || rank < 0 || rank >= worldSize)
        throw std::invalid_argument("Require worldSize > 0 and 0 <= rank < worldSize");
    if (masterPort == 0 || timeout.count() <= 0)
        throw std::invalid_argument("Bootstrap port and timeout must be positive");
    validateIP(masterIP);
    validateIP(localIP);

    CommunicationInfo comm{worldSize, rank, Socket{}, Socket{}};
    if (worldSize == 1)
        return comm;

    Socket listener;
    listener.listen(0);
    PeerInfo self{};
    self.rank = rank;
    self.worldSize = worldSize;
    self.port = listener.getPort();
    std::strncpy(self.ip, localIP.c_str(), sizeof(self.ip) - 1);

    std::vector<PeerInfo> peers;
    if (rank == 0) {
        Socket bootstrapListener;
        bootstrapListener.listen(masterPort);
        peers = runServer(bootstrapListener, self, timeout);
    } else {
        peers = registerPeer(self, masterIP, masterPort, timeout);
    }

    const int nextRank = (rank + 1) % worldSize;
    comm.next.connect(peers[nextRank].ip, peers[nextRank].port, timeout);
    comm.prev = listener.accept(timeout);
    return comm;
}
