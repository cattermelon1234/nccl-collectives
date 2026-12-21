#pragma once

#include "nccl.h"

#include <stdexcept>
#include <vector>

namespace test {
inline float gatherValue(int rank, std::size_t index) {
    return static_cast<float>(rank * 1000 + static_cast<int>(index % 997));
}

template <class Communicator>
inline void checkGather(std::size_t count, Communicator& comm, bool inPlace) {
    std::vector<float> input(count);
    std::vector<float> output(count * comm.worldSize, -1.0f);
    for (std::size_t i = 0; i < count; ++i)
        input[i] = gatherValue(comm.rank, i);
    if (count == 0) {
        allGather(nullptr, nullptr, 0, comm);
    } else if (inPlace) {
        float* own = output.data() + comm.rank * count;
        for (std::size_t i = 0; i < count; ++i)
            own[i] = input[i];
        allGather(own, output.data(), count, comm);
    } else {
        allGather(input.data(), output.data(), count, comm);
    }
    for (int rank = 0; rank < comm.worldSize; ++rank) {
        for (std::size_t i = 0; i < count; ++i) {
            if (output[rank * count + i] != gatherValue(rank, i))
                throw std::runtime_error("All-gather returned incorrect data");
        }
    }
}

template <class Communicator>
inline void checkReduce(std::size_t count, Communicator& comm) {
    std::vector<float> data(count);
    for (std::size_t i = 0; i < count; ++i)
        data[i] = static_cast<float>(comm.rank * 100 + static_cast<int>(i % 97) - 48);
    allReduce(count == 0 ? nullptr : data.data(), count, comm);
    for (std::size_t i = 0; i < count; ++i) {
        const int expected = 100 * comm.worldSize * (comm.worldSize - 1) / 2 +
                             comm.worldSize * (static_cast<int>(i % 97) - 48);
        if (data[i] != static_cast<float>(expected))
            throw std::runtime_error("All-reduce returned incorrect data");
    }
}

template <class Communicator>
inline void checkCollectives(Communicator& comm) {
    for (std::size_t count : {std::size_t(0), std::size_t(1), std::size_t(7), std::size_t(1048583)}) {
        checkGather(count, comm, false);
        checkGather(count, comm, true);
    }
    for (std::size_t count : {std::size_t(0), std::size_t(1), std::size_t(2),
                              std::size_t(3), std::size_t(7), std::size_t(17),
                              std::size_t(1024), std::size_t(2097155)})
        checkReduce(count, comm);
    checkGather(11, comm, false);
    checkReduce(5, comm);
}
} // namespace test

