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
checks simultaneous transfers in both directions, messages larger than 4 MiB,
and mismatched send/receive call boundaries.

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
addresses. The transport registers two internal 4 MiB buffers and splits larger
transfers. Send/receive calls act as a byte stream; both peers must use this
transport's chunking or send RDMA messages no larger than 4 MiB. Calls in each
direction are serialized, and one send can run alongside one receive. Use the
`sendRecv(Transport&, ...)` helper for simultaneous transfers in both directions.

Zero-byte operations accept null buffers. I/O and connection establishment are
blocking without application timeouts; `shutdown()` interrupts local pending
transfers. A CM disconnect event also fails an idle receive. I/O failures stop
the transport; discard it after an error. Finish all I/O threads before destroying
a transport. The constructor takes ownership of its `rdma_cm_id`, even if it
throws; custom endpoints must have an RC QP, a private synchronous CM channel, and separate
private send/receive CQs.

The existing collective startup and demo still use TCP sockets. The native RDMA
API is available separately. `make test-rdma-fake` runs hardware-independent
checks for endpoint failures, cleanup, stream transfers, and cancellation; these
checks also run with `make test` and `make test-local`. Real provider behavior
requires running the smoke test on Linux with RDMA configured.
