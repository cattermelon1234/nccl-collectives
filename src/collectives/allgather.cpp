#include "collectives.h"
#include "../transport/transport.h"

#include <cstring>
#include <limits>
#include <stdexcept>

namespace {
template <class Communicator>
void allGatherRing(const float* input, float* output, std::size_t chunkSize,
                   Communicator& comm) {
    if (comm.worldSize <= 0 || comm.rank < 0 || comm.rank >= comm.worldSize)
        throw std::invalid_argument("Invalid communicator");
    if (chunkSize > std::numeric_limits<std::size_t>::max() / sizeof(float) /
                        static_cast<std::size_t>(comm.worldSize))
        throw std::length_error("All-gather buffer size overflow");
    if (chunkSize == 0)
        return;
    if (!input || !output)
        throw std::invalid_argument("All-gather requires non-null buffers");

    const std::size_t bytes = chunkSize * sizeof(float);
    float* ownChunk = output + comm.rank * chunkSize;
    if (input != ownChunk)
        std::memcpy(ownChunk, input, bytes);

    int sendIdx = comm.rank;
    for (int step = 0; step < comm.worldSize - 1; ++step) {
        const int recvIdx = sendIdx == 0 ? comm.worldSize - 1 : sendIdx - 1;
        sendRecv(comm.next, output + sendIdx * chunkSize, bytes, comm.prev,
                 output + recvIdx * chunkSize, bytes);
        sendIdx = recvIdx;
    }
}
} // namespace

void allGather(const float* input, float* output, std::size_t chunkSize,
               CommunicationInfo& comm) {
    allGatherRing(input, output, chunkSize, comm);
}

void allGather(const float* input, float* output, std::size_t chunkSize,
               TransportCommunicationInfo& comm) {
    allGatherRing(input, output, chunkSize, comm);
}
