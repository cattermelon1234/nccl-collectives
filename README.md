# Socket ring collectives

A small C++17 implementation of CPU float collectives over IPv4 TCP sockets.

Build and run two local ranks in separate terminals:

~~~sh
make
./build/nccl_demo 0 2
./build/nccl_demo 1 2
~~~

Rank 0 hosts bootstrap on port 5000. An optional third argument selects another
port; use the same port for all ranks. Workers may start first: bootstrap
connections retry for up to five seconds. All ranks must start within the startup
timeout. The demo validates the all-reduce result before reporting success.

~~~sh
make test
~~~

For environments that prohibit TCP listeners, run the local socket-pair checks:

~~~sh
make test-local
~~~

These exercise the same collective and transfer code without TCP bootstrap.

Tests cover 1–5 ranks, launch order, rank validation, duplicate registrations,
startup timeouts, sender/receiver failures, empty and uneven buffers, in-place
all-gather, and multi-megabyte messages.

## API

Public headers live in `include/`. Include everything through the umbrella header:

~~~cpp
#include <nccl.h>
~~~

Add `-Iinclude` to your compiler flags so it can find these headers; the Makefile
already does this. You can also include individual headers (`socket.h`,
`startup.h`, or `collectives.h`) when you only need part of the API.
Compile and link `src/socket.cc`, `src/startup.cc`,
`src/collectives/allgather.cpp`, and `src/collectives/allreduce.cpp` with your
program. Headers provide declarations; the `.cc`/`.cpp` files provide definitions.

- `startup(rank, worldSize, masterIP, masterPort, localIP, timeout)` returns a
  move-only communicator. Addresses must be numeric IPv4 addresses reachable by
  every rank. The optional timeout defaults to five seconds per startup operation.
- `allGather(input, output, chunkSize, comm)` gathers equal-sized chunks into
  rank order. Allocate `worldSize * chunkSize` floats for output. Exact in-place
  use with `input == output + rank * chunkSize` is supported.
- `allReduce(data, count, comm)` sums in place using ring reduce-scatter followed
  by all-gather. Counts need not divide evenly across ranks.

All ranks must call the same collectives in the same order with matching counts.
Zero counts allow null buffers. Other buffer overlap is unsupported. A transfer
error shuts down both ring connections and propagates an exception; discard that
communicator. Collective I/O is blocking without a default timeout, so an alive
peer that stops participating can stall a collective. Call `setTimeout` on both
ring sockets if the application needs I/O timeouts.

Bootstrap sends native records, so ranks currently need matching ABI and byte
order. The demo uses loopback; the startup API accepts addresses for other hosts.
All-to-all and the standalone reduce-scatter API remain unimplemented.

## Native RDMA transport

`src/transport/rdma.h` provides `RDMAListener`, `connectRDMA`, and
`RDMATransport`. The listener uses native `librdmacm` endpoints with
`rdma_create_ep`, `rdma_listen`, `rdma_get_request`, and `rdma_accept` from the
[librdmacm endpoint API](https://manpages.debian.org/trixie/librdmacm-dev/rdma_create_ep.3.en.html);
connections use `rdma_connect`. No TCP socket listener or out-of-band QP exchange
is needed. `RDMA_PS_TCP` selects reliable, connection-oriented RDMA.

On Linux, install the `librdmacm` and `libibverbs` development packages and configure
an RDMA provider (InfiniBand, RoCE, or a software RDMA device). Build the real
transport smoke test with:

~~~sh
make rdma
# On the server, using an address assigned to its RDMA interface:
./build/rdma_smoke server 192.0.2.10 7471
# On the client, using the same server address:
./build/rdma_smoke client 192.0.2.10 7471
~~~

Replace the example address with your RDMA interface address. The smoke test
checks asynchronous transfers in both directions, messages larger than the 4 MiB
slot window, and mismatched send/receive call boundaries.

~~~cpp
#include "rdma.h" // Add -Isrc/transport to the compiler flags.

// Server:
RDMAListener listener("192.0.2.10", 7471);
auto peer = listener.accept();
char request[8];
peer->recv(request, sizeof(request));
peer->send(request, sizeof(request));

// Client (in another process):
// auto peer = connectRDMA("192.0.2.10", 7471);
// peer->send("request!", 8);
// char reply[8];
// peer->recv(reply, sizeof(reply));
~~~

Compile `src/transport/rdma.cc` and `src/transport/transport.cc` with your program
and link `-lrdmacm -libverbs -pthread`. An empty listener IP binds all local
addresses. The transport registers two internal 4 MiB regions, each divided into
`NUM_SLOTS = 16` slots of `SLOT_SIZE = 256 * 1024` bytes. All 16 receive slots are
posted before connection establishment. Up to 16 signaled sends can be in flight;
a send slot is reused only after its completion is polled. A receive slot is
reposted after all its bytes have been consumed.

Send/receive calls act as a byte stream. Rebuild both peers with this slot-based
transport, or ensure external peers send RDMA messages no larger than 256 KiB.
Different send/receive call boundaries are supported. Requests are FIFO in each
direction, and both directions can progress simultaneously.

### Asynchronous transfers and computation overlap

`sendAsync` and `recvAsync` enqueue operations and return a `RDMATransport::Request`
without waiting for network I/O or an available slot. A single background progress
thread per transport starts on first nonempty submission. It polls both CQs,
copies data through the registered slots, completes requests, and refills the
window. Transfers larger than 4 MiB keep progressing while the application computes;
no application progress calls are required. Idle workers sleep. This uses a CPU
thread and staging copies; application buffers do not need registration.

~~~cpp
std::vector<char> input(8 * 1024 * 1024, 'x');
std::vector<char> output(input.size());
auto receive = peer->recvAsync(output.data(), output.size());
auto send = peer->sendAsync(input.data(), input.size());

// Compute here using other memory. Communication progresses in the background.
// receive.test() can check readiness without waiting for communication.
send.wait();
receive.wait();
// input may now be changed and output may now be read.
~~~

Keep the entire source range alive and unchanged until its send request finishes.
Keep the destination range alive and do not read or write it until its receive
request finishes. `test()` returns false while pending and true after successful
completion; `test()` and `wait()` both rethrow transfer errors. Either success or
failure makes the application's buffers safe to reuse. Send completion reports
local completion; it does not mean the remote application has consumed the data.
Request handles can be copied and safely tested or waited on by multiple threads.
Dropping a handle does not cancel its operation or release its buffer obligations.

The blocking `send` and `recv` methods submit to the same engine and wait on the
returned request. They can be mixed with asynchronous calls in FIFO order. The
`sendRecv(Transport&, ...)` helper remains available for blocking duplex transfers.

Zero-byte operations accept null buffers and return completed requests, including
after shutdown. Listener accept and connection establishment remain blocking.
Blocking I/O and request waits have no default timeout. `shutdown()` fails all
pending requests in both directions; a CM disconnect event also fails pending
receives. I/O failures stop the transport; discard it after an error. Destruction
cancels pending work and joins the progress thread. Request handles remain valid
after transport destruction and report cancellation. Finish all application
threads calling transport methods before destroying it.

The constructor takes ownership of its `rdma_cm_id`, even if it throws. Custom
endpoints must have an RC QP, a private synchronous CM channel, and separate
private send/receive CQs with capacity for at least 16 requests in each direction.

The existing collective startup and demo still use TCP sockets. The native RDMA
API is available separately. `make test-rdma-fake` runs hardware-independent
checks for endpoint failures, cleanup, slot reuse, asynchronous progress, FIFO
ordering, stream transfers, and cancellation; these checks also run with
`make test` and `make test-local`. Real provider behavior
requires running the smoke test on Linux with RDMA configured.
