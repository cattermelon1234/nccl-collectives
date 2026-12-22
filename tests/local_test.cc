#include "collective_checks.h"
#include "tcp.h"

#include <sys/socket.h>

#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <thread>
#include <vector>

namespace {
void checkRing(int worldSize) {
    std::vector<CommunicationInfo> comms;
    comms.reserve(worldSize);
    for (int rank = 0; rank < worldSize; ++rank)
        comms.push_back({worldSize, rank, Socket{}, Socket{}});
    if (worldSize > 1) {
        for (int rank = 0; rank < worldSize; ++rank) {
            int descriptors[2];
            if (::socketpair(AF_UNIX, SOCK_STREAM, 0, descriptors) < 0)
                throw std::runtime_error("socketpair failed");
            comms[rank].next = Socket(descriptors[0]);
            comms[(rank + 1) % worldSize].prev = Socket(descriptors[1]);
        }
    }

    auto cancel = [&] {
        for (auto& comm : comms) {
            comm.next.shutdown();
            comm.prev.shutdown();
        }
    };
    std::vector<std::exception_ptr> errors(worldSize);
    std::vector<std::thread> ranks;
    ranks.reserve(worldSize);
    try {
        for (int rank = 0; rank < worldSize; ++rank) {
            ranks.emplace_back([&, rank] {
                try {
                    test::checkCollectives(comms[rank]);
                } catch (...) {
                    errors[rank] = std::current_exception();
                    cancel();
                }
            });
        }
    } catch (...) {
        cancel();
        for (auto& rank : ranks)
            rank.join();
        throw;
    }
    for (auto& rank : ranks)
        rank.join();
    for (const auto& error : errors) {
        if (error)
            std::rethrow_exception(error);
    }
}

// The same collectives over TCPTransport, which sendRecv drives with one poll() loop.
void checkTransportRing(int worldSize) {
    std::vector<std::unique_ptr<TCPTransport>> previous(worldSize), next(worldSize);
    for (int rank = 0; rank < worldSize; ++rank) {
        int descriptors[2];
        if (::socketpair(AF_UNIX, SOCK_STREAM, 0, descriptors) < 0)
            throw std::runtime_error("socketpair failed");
        next[rank] = std::make_unique<TCPTransport>(Socket(descriptors[0]));
        previous[(rank + 1) % worldSize] = std::make_unique<TCPTransport>(Socket(descriptors[1]));
    }
    std::vector<std::exception_ptr> errors(worldSize);
    std::vector<std::thread> ranks;
    for (int rank = 0; rank < worldSize; ++rank) {
        ranks.emplace_back([&, rank] {
            try {
                TransportCommunicationInfo comm{worldSize, rank, *previous[rank], *next[rank]};
                test::checkCollectives(comm);
            } catch (...) {
                errors[rank] = std::current_exception();
                for (int peer = 0; peer < worldSize; ++peer) {
                    previous[peer]->shutdown();
                    next[peer]->shutdown();
                }
            }
        });
    }
    for (auto& rank : ranks)
        rank.join();
    for (const auto& error : errors)
        if (error)
            std::rethrow_exception(error);
}

template <class Function>
void expectInvalid(Function&& function) {
    try {
        function();
    } catch (const std::invalid_argument&) {
        return;
    } catch (const std::length_error&) {
        return;
    }
    throw std::runtime_error("Expected an argument/length error");
}

void checkArguments() {
    CommunicationInfo invalid{0, 0, Socket{}, Socket{}};
    expectInvalid([&] { allGather(nullptr, nullptr, 0, invalid); });
    expectInvalid([&] { allReduce(nullptr, 0, invalid); });
    CommunicationInfo single{1, 0, Socket{}, Socket{}};
    expectInvalid([&] { allGather(nullptr, nullptr, 1, single); });
    expectInvalid([&] { allReduce(nullptr, 1, single); });
    float value = 1.0f;
    const auto huge = std::numeric_limits<std::size_t>::max();
    expectInvalid([&] { allGather(&value, &value, huge, single); });
    expectInvalid([&] { allReduce(&value, huge, single); });
    expectInvalid([&] { startup(2, 2, "127.0.0.1", 5000, "127.0.0.1"); });
    expectInvalid([&] { startup(0, 0, "127.0.0.1", 5000, "127.0.0.1"); });
    expectInvalid([&] { startup(0, 1, "invalid", 5000, "127.0.0.1"); });
    expectInvalid([&] { startup(0, 1, "127.0.0.1", 5000, "0.0.0.0"); });
    expectInvalid([&] { startup(0, 1, "127.0.0.1", 0, "127.0.0.1"); });
}
} // namespace

int main() {
    try {
        checkArguments();
        for (int ranks : {1, 2, 3, 4, 5}) {
            checkRing(ranks);
            std::cout << "PASS: " << ranks << " ranks over local socket pairs: "
                      << "empty/tiny/uneven/large buffers, in-place all-gather, all-reduce\n"
                      << std::flush;
        }
        for (int ranks : {2, 5}) {
            checkTransportRing(ranks);
            std::cout << "PASS: " << ranks << " ranks over TCPTransport socket pairs\n" << std::flush;
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
