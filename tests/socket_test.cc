#include "socket.h"

#include <sys/socket.h>

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <utility>
#include <vector>

namespace {
std::pair<Socket, Socket> makePair() {
    int descriptors[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, descriptors) < 0)
        throw std::runtime_error("socketpair failed");
    return {Socket(descriptors[0]), Socket(descriptors[1])};
}

template <class Function>
void expectFailure(Function&& function) {
    bool failed = false;
    try {
        function();
    } catch (const std::exception&) {
        failed = true;
    }
    if (!failed)
        throw std::runtime_error("Expected an I/O failure");
}

void senderFailure() {
    auto outgoing = makePair();
    auto incoming = makePair();
    outgoing.first.shutdown();
    char byte = 1;
    // The receive side has a live but idle peer. Sender failure must wake it.
    expectFailure([&] {
        sendRecv(outgoing.first, &byte, incoming.first, &byte, 1);
    });
}

void receiverFailure() {
    auto outgoing = makePair();
    auto incoming = makePair();
    incoming.second.shutdown();
    std::vector<char> large(16 * 1024 * 1024, 'x');
    char byte = 0;
    // The outgoing peer never reads. Receive failure must interrupt a blocked send.
    expectFailure([&] {
        sendRecv(outgoing.first, large.data(), large.size(), incoming.first, &byte, 1);
    });
}

void timeoutAndMove() {
    auto sockets = makePair();
    sockets.first.setTimeout(std::chrono::milliseconds(50));
    Socket moved = std::move(sockets.first);
    char byte = 0;
    expectFailure([&] { moved.recvAll(&byte, 1); });
    moved.setTimeout(std::chrono::milliseconds(0));
    byte = 42;
    sockets.second.sendAll(&byte, 1);
    byte = 0;
    moved.recvAll(&byte, 1);
    if (byte != 42)
        throw std::runtime_error("Socket move lost the connection");
}
} // namespace

int main() {
    try {
        senderFailure();
        receiverFailure();
        timeoutAndMove();
        std::cout << "Socket failure handling passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
