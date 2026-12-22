#include "../transport/transport.h"
#include "collectives.h"

#include <cstring>
#include <limits>
#include <stdexcept>
#include <vector>

namespace {
template <class Communicator>
void allToAllRing(const float *input, float *output, std::size_t chunkSize,
                  Communicator &comm) {
  // chunkSize is the # of elements transferred between ranks
  // output should be row-major output of new sharding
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
  float *ownChunk = output + comm.rank * chunkSize;

  const int n = comm.worldSize;
  const int rank = comm.rank;

  std::vector<float> sendBuf((n - 1) * chunkSize);
  std::vector<float> recvBuf((n - 1) * chunkSize);

  // Copy our own chunk directly into output
  std::copy_n(input + rank * chunkSize, chunkSize, output + rank * chunkSize);

  // Pack remaining chunks in cyclic destination order.
  for (int i = 0; i < n - 1; ++i) {
    int dst = (rank + i + 1) % n;
    std::copy_n(input + dst * chunkSize, chunkSize,
                sendBuf.data() + i * chunkSize);
  }

  // key in alltoall: if original sender is rank i, we write to idx/chunk i of
  // output think about why: if each node owned a row, every element in that row
  // is the first element of a column [1, 2, 3, 4], [5, 6, 7, 8] -> [1, 2, 5,
  // 6], [3, 4, 7, 8]
  int sendIdx = comm.rank;
  for (int step = 1; step < comm.worldSize; ++step) {
    const int recvIdx = (rank - step - 1 + n) % n;
    const std::size_t bytes = (n - step) * chunkSize * sizeof(float);
    sendRecv(comm.next, sendBuf.data() + (step == 1 ? 0 : chunkSize), bytes,
             comm.prev, recvBuf.data(), bytes);

    std::copy_n(recvBuf.data(), chunkSize, output + recvIdx * chunkSize);
    std::swap(sendBuf, recvBuf);
  }
}
} // namespace

void allToAll(const float *input, float *output, std::size_t chunkSize,
              CommunicationInfo &comm) {
  allToAllRing(input, output, chunkSize, comm);
}

void allToAll(const float *input, float *output, std::size_t chunkSize,
              TransportCommunicationInfo &comm) {
  allToAllRing(input, output, chunkSize, comm);
}
