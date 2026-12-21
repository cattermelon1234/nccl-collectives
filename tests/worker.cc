#include "collective_checks.h"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>

int main(int argc, char** argv) {
    try {
        if (argc != 4 && argc != 5)
            throw std::invalid_argument("Expected rank, world size, port, and optional timeout");
        const int rank = std::stoi(argv[1]);
        const int worldSize = std::stoi(argv[2]);
        const auto timeout = std::chrono::milliseconds(argc == 5 ? std::stoi(argv[4]) : 3000);
        auto comm = startup(rank, worldSize, "127.0.0.1",
                            static_cast<uint16_t>(std::stoi(argv[3])), "127.0.0.1", timeout);
        test::checkCollectives(comm);
        std::cout << "Rank " << rank << " passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
