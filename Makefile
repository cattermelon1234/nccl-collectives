CXX ?= c++
CPPFLAGS += -Iinclude
CXXFLAGS ?= -O2 -g
CXXFLAGS += -std=c++17 -Wall -Wextra -Wpedantic -pthread
LDLIBS += -pthread

TRANSPORT_SOURCES := src/transport/transport.cc src/transport/tcp.cc
RDMA_SOURCES := src/transport/rdma.cc src/transport/transport.cc
RDMA_HEADERS := src/transport/rdma.h src/transport/transport.h src/spin.h
COLLECTIVE_SOURCES := src/collectives/allgather.cpp src/collectives/allreduce.cpp
LIB_SOURCES := src/socket.cc src/startup.cc $(COLLECTIVE_SOURCES) $(TRANSPORT_SOURCES)
HEADERS := $(wildcard include/*.h src/*.h src/transport/*.h)
RDMA_LDLIBS ?= -lrdmacm -libverbs

.PHONY: all rdma rdma-bench test test-local test-rdma-fake clean
all: build/nccl_demo

# Linux with librdmacm/libibverbs development headers and an RDMA provider.
rdma: build/rdma_smoke build/rdma_collective
rdma-bench: build/bench_collectives

build:
	mkdir -p build

build/nccl_demo: src/main.cc $(LIB_SOURCES) $(HEADERS) Makefile | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) src/main.cc $(LIB_SOURCES) $(LDFLAGS) $(LDLIBS) -o $@

build/test_worker: tests/worker.cc tests/collective_checks.h $(LIB_SOURCES) $(HEADERS) Makefile | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) tests/worker.cc $(LIB_SOURCES) $(LDFLAGS) $(LDLIBS) -o $@

build/socket_test: tests/socket_test.cc src/socket.cc include/socket.h Makefile | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) tests/socket_test.cc src/socket.cc $(LDFLAGS) $(LDLIBS) -o $@

build/local_test: tests/local_test.cc tests/collective_checks.h $(LIB_SOURCES) $(HEADERS) Makefile | build
	$(CXX) $(CPPFLAGS) -Isrc/transport $(CXXFLAGS) tests/local_test.cc $(LIB_SOURCES) $(LDFLAGS) $(LDLIBS) -o $@

build/rdma_smoke: tests/rdma_smoke.cc $(RDMA_SOURCES) $(RDMA_HEADERS) Makefile | build
	$(CXX) $(CPPFLAGS) -Isrc/transport $(CXXFLAGS) tests/rdma_smoke.cc $(RDMA_SOURCES) $(LDFLAGS) $(LDLIBS) $(RDMA_LDLIBS) -o $@

build/rdma_collective: tests/rdma_collective.cc tests/collective_checks.h src/transport/rdma.cc $(LIB_SOURCES) $(HEADERS) Makefile | build
	$(CXX) $(CPPFLAGS) -Isrc/transport $(CXXFLAGS) tests/rdma_collective.cc src/transport/rdma.cc $(LIB_SOURCES) $(LDFLAGS) $(LDLIBS) $(RDMA_LDLIBS) -o $@

build/bench_collectives: tests/bench_collectives.cc src/transport/rdma.cc $(LIB_SOURCES) $(HEADERS) Makefile | build
	$(CXX) $(CPPFLAGS) -Isrc/transport $(CXXFLAGS) tests/bench_collectives.cc src/transport/rdma.cc $(LIB_SOURCES) $(LDFLAGS) $(LDLIBS) $(RDMA_LDLIBS) -o $@

build/rdma_test: tests/rdma_test.cc tests/collective_checks.h tests/fake_rdma/rdma/rdma_cma.h tests/fake_rdma/rdma/rdma_verbs.h $(RDMA_SOURCES) $(RDMA_HEADERS) src/transport/tcp.h $(COLLECTIVE_SOURCES) src/socket.cc $(HEADERS) Makefile | build
	$(CXX) -Itests/fake_rdma $(CPPFLAGS) -Isrc/transport $(CXXFLAGS) tests/rdma_test.cc $(RDMA_SOURCES) src/socket.cc $(COLLECTIVE_SOURCES) $(LDFLAGS) $(LDLIBS) -o $@

test-rdma-fake: build/rdma_test
	python3 tests/rdma_launcher_test.py
	python3 -c 'import subprocess; subprocess.run(["./build/rdma_test"], check=True, timeout=60)'

test: build/nccl_demo build/test_worker build/socket_test build/local_test test-rdma-fake
	python3 tests/run.py

test-local: build/nccl_demo build/socket_test build/local_test test-rdma-fake
	python3 tests/run.py --local

clean:
	rm -rf build
