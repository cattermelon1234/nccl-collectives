#include "nccl.h"

#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
int parseInt(const char* text) {
    std::size_t end = 0;
    int value = std::stoi(text, &end);
    if (text[end] != '\0')
        throw std::invalid_argument("Expected an integer argument");
    return value;
}
} // namespace

int main(int argc, char** argv) {
    if (argc < 3 || argc > 4) {
        std::cerr << "Usage: " << argv[0] << " RANK WORLD_SIZE [MASTER_PORT]\n";
        return 1;
    }
    try {
        const int rank = parseInt(argv[1]);
        const int worldSize = parseInt(argv[2]);
        const int port = argc == 4 ? parseInt(argv[3]) : 5000;
        if (port <= 0 || port > 65535)
            throw std::invalid_argument("Port must be between 1 and 65535");
        auto comm = startup(rank, worldSize, "127.0.0.1", static_cast<uint16_t>(port), "127.0.0.1");
        std::vector<float> data(1024, static_cast<float>(rank));
        allReduce(data.data(), data.size(), comm);
        const float expected = static_cast<float>(
            static_cast<double>(worldSize) * (worldSize - 1) / 2);
        for (float value : data) {
            if (value != expected)
                throw std::runtime_error("All-reduce produced an incorrect result");
        }
        std::cout << "Rank " << rank << ": all-reduce passed (sum = " << data.front() << ")\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << '\n';
        return 1;
    }
}
