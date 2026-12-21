#include "collectives.h"
#include "../transport/transport.h"

#include <limits>
#include <stdexcept>
#include <vector>

namespace {
template <class Communicator>
void allReduceRing(float *data, std::size_t count, Communicator &comm) {
  if (comm.worldSize <= 0 || comm.rank < 0 || comm.rank >= comm.worldSize)
    throw std::invalid_argument("Invalid communicator");
  if (count > std::numeric_limits<std::size_t>::max() / sizeof(float))
    throw std::length_error("All-reduce buffer size overflow");
  if (count == 0)
    return;
  if (!data)
    throw std::invalid_argument("All-reduce requires a non-null buffer");
  if (comm.worldSize == 1)
    return;

  const int n = comm.worldSize;

  // partition uneven chunks (assign extra to some nodes)
  std::vector<std::size_t> offsets(static_cast<std::size_t>(n) + 1, 0);
  for (int i = 0; i < n; ++i)
    offsets[i + 1] = offsets[i] + count / n +
                     (static_cast<std::size_t>(i) < count % n ? 1 : 0);
  const auto chunkCount = [&](int index) {
    return offsets[index + 1] - offsets[index];
  };
  std::vector<float> received(chunkCount(0));

  // reduce scatter, start sendIdx as prev idx to save 1 comm step
  int sendIdx = (comm.rank - 1 + n) % n;
  for (int step = 0; step < n - 1; ++step) {
    const int recvIdx = sendIdx == 0 ? n - 1 : sendIdx - 1;
    sendRecv(comm.next, data + offsets[sendIdx],
             chunkCount(sendIdx) * sizeof(float), comm.prev, received.data(),
             chunkCount(recvIdx) * sizeof(float));

    // sum the received chunk w/ existing, accumulate
    for (std::size_t i = 0; i < chunkCount(recvIdx); ++i)
      data[offsets[recvIdx] + i] += received[i];
    sendIdx = recvIdx;
  }

  // Each rank now owns its corresponding fully reduced chunk, we can allgather
  for (int step = 0; step < n - 1; ++step) {
    const int recvIdx = sendIdx == 0 ? n - 1 : sendIdx - 1;
    sendRecv(comm.next, data + offsets[sendIdx],
             chunkCount(sendIdx) * sizeof(float), comm.prev,
             data + offsets[recvIdx], chunkCount(recvIdx) * sizeof(float));
    sendIdx = recvIdx;
  }
}
} // namespace

void allReduce(float* data, std::size_t count, CommunicationInfo& comm) {
    allReduceRing(data, count, comm);
}

void allReduce(float* data, std::size_t count, TransportCommunicationInfo& comm) {
    allReduceRing(data, count, comm);
}
