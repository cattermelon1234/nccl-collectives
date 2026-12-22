# Ring collectives over TCP and RDMA

A small C++17 implementation of CPU float collectives over TCP sockets and native
RDMA transports.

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
`src/collectives/allgather.cpp`, `src/collectives/allreduce.cpp`, and
`src/transport/transport.cc` with your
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
ring sockets if the application needs I/O timeouts: an operation fails after that
long without progress.

Connected sockets are non-blocking, and all waits go through `poll()`. Each ring
step's `sendRecv` runs on the calling thread: it alternates non-blocking sends to
the next rank with receives from the previous rank, and sleeps in `poll()` on both
sockets only when neither can progress. No extra threads are created.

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
`NUM_SLOTS = 16` slots of `SLOT_SIZE = 256 * 1024` bytes, plus a small control
region that the peer may RDMA-write. All 16 receive slots are posted before
connection establishment. Up to 16 signaled sends can be in flight; a send slot is
reused only after its completion is polled. A receive slot is reposted after all
its bytes have been consumed.

Sends use credit-based flow control. A sender only posts into receive slots the
peer has advertised as free, starting with the 16 posted before connecting. As
the receiver reposts consumed slots, it RDMA-writes its running repost count
into the sender's control region. These writes use no receive slot, so credit
traffic cannot itself exhaust the receive queue. The first message in each
direction is a 16-byte hello carrying that control region's address and key. A
sender facing a slow receiver (for example, one summing between all-reduce
steps) therefore waits locally instead of drawing receiver-not-ready (RNR) NAKs.
After connecting, both sides also lower the responder's RNR NAK delay to
`MIN_RNR_TIMER` (0.01 ms) from the rdma_cm default (often 655 ms), as a safety net.

Send/receive calls act as a byte stream. Both peers must use this transport,
since the hello and credit protocol are part of the wire format.
Different send/receive call boundaries are supported. Requests are FIFO in each
direction, and both directions can progress simultaneously.

### Asynchronous transfers and computation overlap

`sendAsync` and `recvAsync` enqueue operations and return a `RDMATransport::Request`
without waiting for network I/O or an available slot. A single background progress
thread per transport starts on first nonempty submission. It polls both CQs,
copies data through the registered slots, completes requests, and refills the
window. Transfers larger than 4 MiB keep progressing while the application computes;
no application progress calls are required. The worker busy-polls while work is
pending, keeps spinning for 2 ms after going idle, then sleeps until the next
submission. `Request::wait()` likewise spins for up to 2 ms before blocking. This
uses CPU cores and staging copies; application buffers do not need registration.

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
`sendRecv(Transport&, ...)` helper performs blocking duplex transfers. When both
transports support native asynchronous I/O, as `RDMATransport` does, it submits both
directions and spins on them on the calling thread. `TCPTransport` pairs use the
socket `poll()` loop, also on the calling thread. Only other combinations, such as
mixed or custom transports, run the send on a separate thread per call.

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
private send/receive CQs. The send queue and CQ need capacity for 18 requests (16
data slots, one hello, and one credit write). The receive side needs 16.

The original `startup()` and demo use TCP sockets. `TransportCommunicationInfo`
accepts existing transport endpoints for the same collective algorithms:

~~~cpp
TransportCommunicationInfo comm{worldSize, rank, *previous, *next};
allReduce(data.data(), data.size(), comm);
allGather(input.data(), output.data(), input.size(), comm);
~~~

Keep the two transport endpoints alive during collective calls. Collective calls
remain blocking; `sendAsync` / `recvAsync` provide asynchronous point-to-point I/O.
`make test-rdma-fake` runs hardware-independent
checks for endpoint failures, cleanup, slot reuse, asynchronous progress, FIFO
ordering, stream transfers, and cancellation; these checks also run with
`make test` and `make test-local`. Real provider behavior
requires running the smoke test on Linux with RDMA configured.

## Eight-node CloudLab collective test

The eight SSH destinations are listed in `tests/cloudlab_nodes.txt`, in rank order.
Run from this checkout on a machine with noninteractive SSH access to all nodes:

~~~sh
# Inspect all nodes without deploying code or starting a collective:
python3 tests/run_rdma_cluster.py --probe-only
# Build and run one rank per node:
python3 tests/run_rdma_cluster.py
~~~

The launcher discovers IPv4 addresses associated with active RDMA ports, selects
a common subnet, copies the sources into a fresh `/tmp/nccl-rdma-*` directory on
each node, and builds `rdma_smoke` and `rdma_collective` against real RDMA libraries.
It waits for every native RDMA listener to become ready before starting ring
connections. SSH handles deployment and launch; collective data uses native RDMA.
Each rank has a 180-second runtime watchdog, adjustable with `--timeout`.

The experiment must connect these nodes through a usable RDMA fabric. Configure
the experiment interfaces and addresses in your CloudLab profile; SSH reachability
alone does not establish that fabric. See the
[CloudLab networking documentation](https://docs.cloudlab.us/cloudlab-manual.html).
If several RDMA subnets are available, select one explicitly:

~~~sh
python3 tests/run_rdma_cluster.py --network 10.10.1.0/24
~~~

Alternatively, append each node's RDMA experiment IP to its line in
`tests/cloudlab_nodes.txt`, for example `bling212@hp034.utah.cloudlab.us 10.10.1.1`.
Explicit addresses are validated against active RDMA interfaces. The listed IPs
are examples; use addresses from your actual experiment. Use `--hosts PATH` for
another node list. Default RDMA listener port is 17471; `--port` changes it.

Each Linux node needs `c++`, `make`, `tar`, `timeout`, Python 3, RDMA headers and
libraries, an installed provider, and user access to its RDMA devices. On Ubuntu,
the usual development/tool packages are:

~~~sh
sudo apt-get update
sudo apt-get install build-essential python3 librdmacm-dev libibverbs-dev ibverbs-providers rdma-core ibverbs-utils iproute2
~~~

The hard locked-memory limit must allow at least 32 MiB per test process. Check
`ulimit -Sl` and `ulimit -Hl` in an SSH session (shell output is in KiB). The
launcher raises only its test process's soft limit to the existing hard limit.
It reports insufficient hard limits, missing dependencies, or inaccessible RDMA
devices without installing packages or changing system configuration.

Tests verify all-gather, in-place all-gather, and sum all-reduce using empty,
tiny, uneven, and multi-megabyte buffers. A further asynchronous ring transfer
exercises three full 4 MiB slot windows while the application performs independent
computation. All ranks must report `PASS`. The reported elapsed time is for the
correctness suite and is not a bandwidth benchmark.

For bandwidth and latency, `--bench` builds `bench_collectives` instead. It times
all-gather and all-reduce from 4 KiB to 64 MiB, first over the RDMA ring and then
over a TCP ring on the same experiment addresses (TCP bootstrap uses `--port + 1`).
Rank 0 prints `BENCH` lines with the maximum time per iteration across ranks,
along with algorithm and bus bandwidth computed as in nccl-tests:

~~~sh
python3 tests/run_rdma_cluster.py --network 10.10.1.0/24 --bench --timeout 900
~~~

Per-node probe JSON, build logs, selected addresses, and rank logs are saved under
`build/rdma-runs/<run-id>/`. Remote source/build directories are retained for
inspection. Interrupted or failed runs attempt to cancel their recorded test
watchdogs; a disconnected node's watchdog still bounds its process lifetime.
The hardware-independent test suite also checks these collectives over fake RDMA
rings of 2 and 8 ranks, plus launcher address-selection and packaging behavior.
