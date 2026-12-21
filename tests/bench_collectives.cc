// Bandwidth/latency benchmark for ring all-gather and all-reduce over TCP and
// native RDMA. Launched one rank per node by tests/run_rdma_cluster.py --bench.
#include "collectives.h"
#include "rdma.h"

#include <arpa/inet.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <exception>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;

int integer(const std::string& text, int minimum, int maximum) {
    size_t parsed = 0;
    long value = std::stol(text, &parsed);
    if (parsed != text.size() || value < minimum || value > maximum)
        throw std::invalid_argument("Invalid numeric argument: " + text);
    return static_cast<int>(value);
}

void waitForStart(const std::string& gate) {
    const auto deadline = Clock::now() + std::chrono::seconds(60);
    while (!std::ifstream(gate).good()) {
        if (Clock::now() >= deadline)
            throw std::runtime_error("Timed out waiting for launcher start gate");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

template <class Comm>
void barrier(Comm& comm) {
    float token = 1;
    allReduce(&token, 1, comm);
}

// Run `iters` collectives between barriers; return max-over-ranks seconds/iter.
template <class Comm, class Op>
double timeLoop(Comm& comm, int iters, Op op) {
    barrier(comm);
    auto start = Clock::now();
    for (int i = 0; i < iters; ++i)
        op();
    float elapsed = static_cast<float>(std::chrono::duration<double>(Clock::now() - start).count());
    // Sum-only all-reduce: gather every rank's time, then take the maximum.
    std::vector<float> times(comm.worldSize, 0.0f);
    times[comm.rank] = elapsed;
    allReduce(times.data(), times.size(), comm);
    return *std::max_element(times.begin(), times.end()) / iters;
}

template <class Comm>
void benchmark(const char* transport, Comm& comm, const std::vector<size_t>& sizes) {
    const int n = comm.worldSize;
    for (const char* op : {"allgather", "allreduce"}) {
        const bool reduce = op[3] == 'r';
        for (size_t bytes : sizes) {
            // `bytes` is the full output buffer, as in nccl-tests.
            size_t count = bytes / sizeof(float);
            if (!reduce)
                count -= count % n;
            if (count == 0)
                continue;
            const size_t chunk = count / n;
            std::vector<float> data(count), input(chunk);
            const auto fill = [&] {
                if (reduce)
                    std::fill(data.begin(), data.end(), static_cast<float>(comm.rank + 1));
                else
                    std::fill(input.begin(), input.end(), static_cast<float>(comm.rank));
            };
            const auto run = [&] {
                if (reduce)
                    allReduce(data.data(), count, comm);
                else
                    allGather(input.data(), data.data(), chunk, comm);
            };

            // Correctness check once per size (values stay exact in float).
            fill();
            run();
            for (size_t i = 0; i < count; ++i) {
                float expected = reduce ? static_cast<float>(n * (n + 1) / 2)
                                        : static_cast<float>(i / chunk);
                if (data[i] != expected)
                    throw std::runtime_error(std::string(transport) + " " + op + " wrong result");
            }

            const size_t actual = count * sizeof(float);
            int iters = static_cast<int>(std::clamp<size_t>((512u << 20) / actual, 5, 200));
            if (std::string(transport) == "tcp" || actual >= (16u << 20))
                iters = std::max(5, iters / 2);
            timeLoop(comm, std::max(1, iters / 5), run); // warmup
            double seconds = timeLoop(comm, iters, run);
            double algbw = actual / seconds / 1e9;
            double factor = reduce ? 2.0 * (n - 1) / n : static_cast<double>(n - 1) / n;
            if (comm.rank == 0) {
                std::printf("BENCH transport=%s op=%s bytes=%zu iters=%d time_us=%.2f "
                            "algbw_GBps=%.4f busbw_GBps=%.4f\n",
                            transport, op, actual, iters, seconds * 1e6, algbw, algbw * factor);
                std::fflush(stdout);
            }
        }
    }
}
} // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 5)
            throw std::invalid_argument("Usage: bench_collectives RANK IP_FILE PORT START_GATE");
        int rank = integer(argv[1], 0, 1023);
        const int port = integer(argv[3], 1, 65534);
        std::ifstream hosts(argv[2]);
        if (!hosts)
            throw std::runtime_error("Cannot read IP file");
        std::vector<std::string> addresses;
        std::string line;
        while (hosts >> line) {
            in_addr address{};
            if (::inet_pton(AF_INET, line.c_str(), &address) != 1)
                throw std::invalid_argument("IP file requires numeric IPv4 addresses");
            addresses.push_back(line);
        }
        const int world = static_cast<int>(addresses.size());
        if (world < 2 || rank >= world)
            throw std::invalid_argument("Require >= 2 ranks and a valid rank index");

        RDMAListener listener(addresses[rank], static_cast<uint16_t>(port));
        std::cout << "RDMA_READY rank=" << rank << " ip=" << addresses[rank] << '\n' << std::flush;
        waitForStart(argv[4]);

        std::unique_ptr<RDMATransport> previous, next;
        std::exception_ptr connectError;
        std::thread connector([&] {
            try { next = connectRDMA(addresses[(rank + 1) % world], static_cast<uint16_t>(port)); }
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
        TransportCommunicationInfo rdma{world, rank, *previous, *next};

        // TCP ring over the same experiment interface; rank 0 hosts bootstrap.
        auto tcp = startup(rank, world, addresses[0], static_cast<uint16_t>(port + 1),
                           addresses[rank], std::chrono::seconds(30));

        std::vector<size_t> sizes;
        for (size_t bytes = 4096; bytes <= (64u << 20); bytes *= 4)
            sizes.push_back(bytes);
        if (rank == 0)
            std::cout << "BENCH_START world=" << world << '\n' << std::flush;
        benchmark("rdma", rdma, sizes);
        benchmark("tcp", tcp, sizes);
        barrier(rdma);
        std::cout << "PASS rank=" << rank << " world=" << world << " benchmark complete\n" << std::flush;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
