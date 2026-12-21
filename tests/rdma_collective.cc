#include "collective_checks.h"
#include "rdma.h"

#include <arpa/inet.h>

#include <chrono>
#include <exception>
#include <fstream>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
int integer(const std::string& text, int minimum, int maximum) {
    size_t parsed = 0;
    long value = std::stol(text, &parsed);
    if (parsed != text.size() || value < minimum || value > maximum)
        throw std::invalid_argument("Invalid numeric argument: " + text);
    return static_cast<int>(value);
}

void waitForStart(const std::string& gate) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (!std::ifstream(gate).good()) {
        if (std::chrono::steady_clock::now() >= deadline)
            throw std::runtime_error("Timed out waiting for launcher start gate");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void barrier(TransportCommunicationInfo& comm) {
    // A ring token cannot return until every rank has entered this barrier.
    char token = 1;
    if (comm.rank == 0) {
        comm.next.send(&token, 1);
        comm.prev.recv(&token, 1);
    } else {
        comm.prev.recv(&token, 1);
        comm.next.send(&token, 1);
    }
}
} // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 5)
            throw std::invalid_argument("Usage: rdma_collective RANK IP_FILE PORT START_GATE");
        int rank = integer(argv[1], 0, 1023);
        auto port = static_cast<uint16_t>(integer(argv[3], 1, 65535));
        std::ifstream hosts(argv[2]);
        if (!hosts)
            throw std::runtime_error("Cannot read RDMA IP file");
        std::vector<std::string> addresses;
        std::string line;
        while (hosts >> line) {
            in_addr address{};
            if (::inet_pton(AF_INET, line.c_str(), &address) != 1 ||
                address.s_addr == INADDR_ANY)
                throw std::invalid_argument("RDMA IP file requires reachable numeric IPv4 addresses");
            for (const auto& existing : addresses)
                if (existing == line)
                    throw std::invalid_argument("Duplicate RDMA IP address");
            addresses.push_back(line);
        }
        const int world = static_cast<int>(addresses.size());
        if (world < 2 || world > 1024 || rank >= world)
            throw std::invalid_argument("Require 2-1024 ranks and a valid rank index");

        RDMAListener listener(addresses[rank], port);
        std::cout << "RDMA_READY rank=" << rank << " ip=" << addresses[rank] << '\n' << std::flush;
        waitForStart(argv[4]);

        // Accept and connect concurrently: synchronous RDMA connection setup
        // waits for acceptance, so connecting around a ring sequentially deadlocks.
        std::unique_ptr<RDMATransport> previous;
        std::unique_ptr<RDMATransport> next;
        std::exception_ptr connectError;
        std::thread connector([&] {
            try { next = connectRDMA(addresses[(rank + 1) % world], port); }
            catch (...) { connectError = std::current_exception(); }
        });
        try {
            previous = listener.accept();
        } catch (...) {
            connector.join();
            throw;
        }
        connector.join();
        if (connectError)
            std::rethrow_exception(connectError);

        TransportCommunicationInfo comm{world, rank, *previous, *next};
        barrier(comm);
        auto start = std::chrono::steady_clock::now();
        test::checkCollectives(comm);
        // Exercise several complete slot windows in async ring I/O while the
        // application performs independent computation.
        std::vector<char> send(3 * RDMATransport::BUFFER_SIZE + 17);
        std::vector<char> received(send.size());
        for (size_t i = 0; i < send.size(); ++i)
            send[i] = static_cast<char>((rank + i % 251) % 251);
        auto receiving = previous->recvAsync(received.data(), received.size());
        auto sending = next->sendAsync(send.data(), send.size());
        volatile size_t checksum = 0;
        for (size_t i = 0; i < 100000; ++i)
            checksum += i % 251;
        sending.wait();
        receiving.wait();
        int previousRank = (rank + world - 1) % world;
        for (size_t i = 0; i < received.size(); ++i)
            if (received[i] != static_cast<char>((previousRank + i % 251) % 251))
                throw std::runtime_error("Async RDMA ring transfer corrupted data");
        if (checksum == 0)
            throw std::runtime_error("Independent computation failed");
        barrier(comm);
        double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        std::cout << "PASS rank=" << rank << " world=" << world
                  << " all-gather/in-place all-reduce async-ring seconds=" << seconds << '\n'
                  << std::flush;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
