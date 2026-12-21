#pragma once

#include <cstddef>

class Transport {
  public:
  virtual ~Transport() = default;
  virtual void send(const void* buf, std::size_t bytes) = 0;
  virtual void recv(void* buf, std::size_t bytes) = 0;
  virtual void shutdown() noexcept = 0;
};

// Transfer both directions concurrently. On failure, shut down both transports.
void sendRecv(Transport& next, const void* sendBuf, std::size_t sendBytes,
              Transport& prev, void* recvBuf, std::size_t recvBytes);

