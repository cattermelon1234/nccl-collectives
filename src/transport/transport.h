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
};

// Transfer both directions concurrently. On failure, shut down both transports.
// Native asynchronous transports are driven directly; others run the send on a
// persistent per-thread helper.
void sendRecv(Transport& next, const void* sendBuf, std::size_t sendBytes,
              Transport& prev, void* recvBuf, std::size_t recvBytes);
