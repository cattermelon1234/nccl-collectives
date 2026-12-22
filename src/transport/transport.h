#pragma once

#include <cstddef>
#include <memory>

class Transport {
  public:
  // A native asynchronous operation. test() never waits for communication;
  // test() and wait() rethrow transfer errors.
  class Operation {
    public:
    virtual ~Operation() = default;
    virtual bool test() = 0;
    virtual void wait() = 0;
  };

  virtual ~Transport() = default;
  virtual void send(const void* buf, std::size_t bytes) = 0;
  virtual void recv(void* buf, std::size_t bytes) = 0;
  virtual void shutdown() noexcept = 0;

  // Transports with native asynchronous I/O override all three. sendRecv then
  // submits both directions without a helper thread.
  virtual bool supportsAsync() const { return false; }
  virtual std::unique_ptr<Operation> startSend(const void* buf, std::size_t bytes);
  virtual std::unique_ptr<Operation> startRecv(void* buf, std::size_t bytes);

  // Perform the whole duplex transfer on the calling thread when `prev` is a
  // compatible transport (TCP: one poll() loop over both sockets). Returns
  // false, without transferring anything, when it cannot.
  virtual bool sendRecvDirect(const void* sendBuf, std::size_t sendBytes,
                              Transport& prev, void* recvBuf, std::size_t recvBytes) {
    (void)sendBuf, (void)sendBytes, (void)prev, (void)recvBuf, (void)recvBytes;
    return false;
  }
};

// Transfer both directions concurrently. On failure, shut down both transports.
// Native asynchronous transports are driven from the calling thread, as are
// transports with sendRecvDirect; any other pairing spawns a thread per call.
void sendRecv(Transport& next, const void* sendBuf, std::size_t sendBytes,
              Transport& prev, void* recvBuf, std::size_t recvBytes);
