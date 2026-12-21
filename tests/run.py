#!/usr/bin/env python3
"""Loopback integration tests. Every subprocess has a watchdog."""
import ctypes
from pathlib import Path
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
WORKER = str(ROOT / "build/test_worker")
DEMO = str(ROOT / "build/nccl_demo")


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def stop(processes):
    for process in processes:
        if process.poll() is None:
            process.kill()
    for process in processes:
        process.communicate()


def start(args):
    return subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def finish(process, expected=0, timeout=20, message=None):
    output, error = process.communicate(timeout=timeout)
    if process.returncode != expected:
        raise AssertionError(
            f"{process.args}: exit {process.returncode}, expected {expected}\n{output}{error}"
        )
    if message is not None and message.lower() not in error.lower():
        raise AssertionError(f"Expected error containing {message!r}, got {error!r}")
    return output, error


def group(world_size, binary=WORKER):
    port = free_port()
    processes = []
    try:
        # Workers deliberately start before rank 0 to exercise connection retries.
        for rank in reversed(range(1, world_size)):
            processes.append(start([binary, str(rank), str(world_size), str(port)]))
        if world_size > 1:
            time.sleep(0.25)
        processes.append(start([binary, "0", str(world_size), str(port)]))
        deadline = time.monotonic() + 30
        for process in processes:
            finish(process, timeout=max(0.1, deadline - time.monotonic()))
    finally:
        stop(processes)


def connect_retry(port):
    deadline = time.monotonic() + 2
    while True:
        try:
            return socket.create_connection(("127.0.0.1", port), timeout=1)
        except ConnectionRefusedError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


# Mirrors the private native bootstrap record to inject invalid registrations.
class PeerInfo(ctypes.Structure):
    _fields_ = [
        ("rank", ctypes.c_int),
        ("world_size", ctypes.c_int),
        ("ip", ctypes.c_char * 64),
        ("port", ctypes.c_uint16),
    ]


def peer(rank, world_size=2, ip=b"127.0.0.1", port=12345):
    return bytes(PeerInfo(rank, world_size, ip, port))


def reject_registration(records, world_size, message):
    port = free_port()
    process = start([WORKER, "0", str(world_size), str(port), "500"])
    clients = []
    try:
        for record in records:
            client = connect_retry(port)
            clients.append(client)
            client.sendall(record)
        finish(process, expected=1, timeout=3, message=message)
        for client in clients:
            try:
                assert client.recv(1) == b""
            except ConnectionResetError:
                pass
    finally:
        for client in clients:
            client.close()
        stop([process])


def startup_failures():
    reject_registration([peer(-1)], 2, "rank")
    reject_registration([peer(2)], 2, "rank")
    reject_registration([peer(0)], 2, "duplicate")
    reject_registration([peer(1, world_size=3)], 2, "world size")
    reject_registration([peer(1, ip=b"invalid")], 2, "IPv4")
    reject_registration([peer(1, ip=b"x" * 64)], 2, "address")
    reject_registration([peer(1, port=0)], 2, "address")
    reject_registration([peer(1, 3), peer(1, 3)], 3, "duplicate")
    for rank in (0, 1):
        process = start([WORKER, str(rank), "2", str(free_port()), "150"])
        try:
            finish(process, expected=1, timeout=3, message="timed out")
        finally:
            stop([process])

    # A client that stops midway through registration must not strand rank 0.
    port = free_port()
    process = start([WORKER, "0", "2", str(port), "150"])
    try:
        with connect_retry(port) as client:
            client.sendall(b"\x00")
            finish(process, expected=1, timeout=3)
            assert client.recv(1) == b""
    finally:
        stop([process])

    # A bootstrap server that never returns the table must not strand a worker.
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen()
        server.settimeout(2)
        process = start([WORKER, "1", "2", str(server.getsockname()[1]), "150"])
        try:
            with server.accept()[0] as client:
                client.recv(4096)
                finish(process, expected=1, timeout=3)
        finally:
            stop([process])


def invalid_arguments():
    cases = [
        [], ["x", "2"], ["0x", "2"], ["-1", "2"], ["2", "2"],
        ["0", "0"], ["0", "-1"], ["0", "2", "0"], ["0", "2", "65536"],
        ["0", "2", "5000", "extra"],
    ]
    for args in cases:
        process = start([DEMO, *args])
        try:
            finish(process, expected=1, timeout=2)
        finally:
            stop([process])


def main():
    process = start([str(ROOT / "build/socket_test")])
    try:
        finish(process, timeout=5)
    finally:
        stop([process])
    print("PASS: send/receive failures, cancellation, moves, and socket timeouts", flush=True)
    process = start([str(ROOT / "build/local_test")])
    try:
        output, _ = finish(process, timeout=30)
        print(output, end="", flush=True)
    finally:
        stop([process])
    invalid_arguments()
    process = start([DEMO, "0", "1"])
    try:
        finish(process, timeout=2)
    finally:
        stop([process])
    print("PASS: CLI validation and single-rank demo", flush=True)
    if sys.argv[1:] == ["--local"]:
        return
    startup_failures()
    print("PASS: argument validation, invalid/duplicate peers, and startup timeouts", flush=True)
    for ranks in (1, 2, 3, 4, 5):
        group(ranks)
        print(
            f"PASS: {ranks} ranks, all-gather/in-place and all-reduce, "
            "empty/tiny/uneven/multi-megabyte buffers, workers launched first",
            flush=True,
        )
    group(3, DEMO)
    print("PASS: demo all-reduce across 3 ranks", flush=True)


if __name__ == "__main__":
    main()
