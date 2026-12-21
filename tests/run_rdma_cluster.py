#!/usr/bin/env python3
"""Probe, build, and test a native RDMA ring across SSH-accessible Linux nodes."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import io
import ipaddress
import json
from pathlib import Path
import re
import shlex
import subprocess
import tarfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=12",
       "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2"]

# Read only: inspect actual RDMA devices, active ports, and mapped IP interfaces.
PROBE = r'''
import ctypes.util, glob, json, os, pathlib, resource, shutil, socket, subprocess
def read(path):
    try: return pathlib.Path(path).read_text().strip()
    except OSError: return ""
ports, netdevs = [], set()
for device in sorted(glob.glob('/sys/class/infiniband/*')):
    for port in sorted(glob.glob(device + '/ports/*')):
        state = read(port + '/state')
        names = {read(p) for p in glob.glob(port + '/gid_attrs/ndevs/*')} - {''}
        if not names:
            names = {pathlib.Path(p).name for p in glob.glob(device + '/device/net/*')}
        ports.append(dict(device=pathlib.Path(device).name, port=pathlib.Path(port).name,
                          state=state, link_layer=read(port + '/link_layer'), interfaces=sorted(names)))
        if state.startswith('4:'):
            netdevs.update(names)
addresses = []
if shutil.which('ip'):
    for interface in json.loads(subprocess.check_output(['ip', '-j', '-4', 'addr', 'show'])):
        for address in interface.get('addr_info', []):
            if address.get('scope') == 'global' and address.get('family') == 'inet':
                addresses.append(dict(interface=interface['ifname'], ip=address['local'],
                                      prefixlen=address['prefixlen'], rdma=interface['ifname'] in netdevs))
soft, hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)
print(json.dumps(dict(hostname=socket.gethostname(), ports=ports, addresses=addresses,
    tools={name: bool(shutil.which(name)) for name in ('c++', 'make', 'timeout', 'tar', 'ip')},
    headers=pathlib.Path('/usr/include/rdma/rdma_cma.h').exists() and pathlib.Path('/usr/include/infiniband/verbs.h').exists(),
    libraries=bool(ctypes.util.find_library('rdmacm') and ctypes.util.find_library('ibverbs')),
    devices=bool(glob.glob('/sys/class/infiniband/*')),
    access=os.access('/dev/infiniband/rdma_cm', os.R_OK | os.W_OK) and
           any(os.access(p, os.R_OK | os.W_OK) for p in glob.glob('/dev/infiniband/uverbs*')),
    memlock_soft=soft, memlock_hard=hard)))
'''

# Raise only this process's soft memlock limit, without sudo or system changes.
START = r'''
import os, pathlib, resource, sys
directory, rank, port, seconds, binary = sys.argv[1:]
os.chdir(directory)
pathlib.Path('runner.pid').write_text(str(os.getpid()))
soft, hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)
resource.setrlimit(resource.RLIMIT_MEMLOCK, (hard, hard))
os.execvp('timeout', ['timeout', '--kill-after=5s', seconds + 's',
    './build/' + binary, rank, 'rdma_hosts.txt', port, 'start'])
'''

# Cancel only this run's recorded watchdog, after verifying its working directory.
CANCEL = r'''
import os, pathlib, signal, sys
directory = pathlib.Path(sys.argv[1])
try:
    pid = int((directory / 'runner.pid').read_text())
    if pathlib.Path('/proc/%d/cwd' % pid).resolve(strict=True) == directory:
        os.kill(pid, signal.SIGTERM)
except (OSError, ValueError):
    pass
'''


def remote(host, command, *, data=None, timeout=30, log_path=None):
    try:
        result = subprocess.run(SSH + [host, command], input=data, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=timeout)
    except subprocess.TimeoutExpired as error:
        if log_path:
            log_path.write_bytes((error.stdout or b"") + (error.stderr or b""))
        raise
    if log_path:
        log_path.write_bytes(result.stdout + result.stderr)
    if result.returncode:
        message = result.stderr.decode(errors="replace") + result.stdout.decode(errors="replace")
        raise RuntimeError(f"{host}: {message.strip() or 'SSH command failed'}")
    return result.stdout.decode()


def python_command(script, *args):
    return shlex.join(["python3", "-c", script, *map(str, args)])


def read_hosts(path):
    hosts = []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        fields = line.split("#", 1)[0].split()
        if not fields:
            continue
        if len(fields) > 2 or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@-]*", fields[0]):
            raise ValueError(f"{path}:{number}: expected SSH_HOST [RDMA_IPV4]")
        address = str(ipaddress.IPv4Address(fields[1])) if len(fields) == 2 else None
        if any(host == fields[0] for host, _ in hosts):
            raise ValueError(f"Duplicate SSH destination: {fields[0]}")
        hosts.append((fields[0], address))
    if not 2 <= len(hosts) <= 1024:
        raise ValueError("Provide 2-1024 distinct nodes")
    return hosts


def choose_addresses(hosts, probes, network=None):
    candidates = []
    for (host, explicit), probe in zip(hosts, probes):
        options = [a for a in probe["addresses"] if a["rdma"] and
                   (not explicit or a["ip"] == explicit) and
                   (not network or ipaddress.ip_address(a["ip"]) in network)]
        if not options:
            raise ValueError(f"{host}: no matching IPv4 address on an active RDMA interface; "
                             "configure the experiment network or specify its IP in the hosts file")
        candidates.append(options)
    if all(explicit for _, explicit in hosts):
        selected = [options[0]["ip"] for options in candidates]
    else:
        def subnet(address):
            return ipaddress.ip_interface(f"{address['ip']}/{address['prefixlen']}").network
        common = set.intersection(*[{subnet(a) for a in options} for options in candidates])
        if network:
            # Explicit network selection also supports mixed interface prefix lengths.
            selected = [options[0]["ip"] for options in candidates]
        elif len(common) == 1:
            shared = common.pop()
            selected = [next(a["ip"] for a in options if subnet(a) == shared) for options in candidates]
        else:
            raise ValueError("No unambiguous common RDMA subnet; use --network CIDR or add an "
                             "explicit RDMA IP after each SSH destination in the hosts file")
    if len(set(selected)) != len(selected):
        raise ValueError("Selected RDMA IPs must be distinct")
    return selected


def check_prerequisites(host, probe):
    missing = [name for name, present in probe["tools"].items() if not present]
    if missing or not probe["headers"] or not probe["libraries"]:
        raise ValueError(f"{host}: missing build/RDMA dependencies ({', '.join(missing) or 'headers/libraries'}); "
                         "see README.md for Linux packages")
    if not probe["access"]:
        raise ValueError(f"{host}: user needs read/write access to /dev/infiniband/rdma_cm and a uverbs device")
    if 0 <= probe["memlock_hard"] < 32 * 1024 * 1024:
        raise ValueError(f"{host}: hard locked-memory limit is below 32 MiB; raise it before this test")


def source_archive(addresses):
    content = io.BytesIO()
    with tarfile.open(fileobj=content, mode="w:gz") as archive:
        files = [ROOT / "Makefile"]
        for directory in ("include", "src"):
            files.extend(sorted((ROOT / directory).rglob("*")))
        files.extend(ROOT / "tests" / name for name in
                     ("rdma_collective.cc", "rdma_smoke.cc", "bench_collectives.cc", "collective_checks.h"))
        for path in files:
            if path.is_file() and not path.is_symlink() and path.suffix in (".h", ".cc", ".cpp", ""):
                archive.add(path, arcname=str(path.relative_to(ROOT)), recursive=False)
        data = ("\n".join(addresses) + "\n").encode()
        info = tarfile.TarInfo("rdma_hosts.txt")
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    return content.getvalue()


def launch(hosts, addresses, directory, logs, port, timeout, bench=False):
    binary, target = ("bench_collectives", "rdma-bench") if bench else ("rdma_collective", "rdma")
    archive = source_archive(addresses)

    def build(item):
        rank, (host, _) = item
        quoted = shlex.quote(directory)
        remote(host, f"mkdir -m 700 {quoted} && tar -xzf - -C {quoted}", data=archive)
        remote(host, f"timeout --kill-after=5s 110s make -C {quoted} -j2 {target}", timeout=120,
               log_path=logs / f"rank-{rank}-build.log")
        print(f"Built rank {rank}: {host}", flush=True)

    with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
        list(pool.map(build, enumerate(hosts)))

    processes, readers, ready = [], [], []
    def consume(rank, process, event):
        with (logs / f"rank-{rank}.log").open("w") as log:
            for line in process.stdout:
                log.write(line)
                log.flush()
                print(f"[{rank}] {line.rstrip()}", flush=True)
                if line.startswith(f"RDMA_READY rank={rank} "):
                    event.set()

    try:
        for rank, (host, _) in enumerate(hosts):
            process = subprocess.Popen(SSH + [host, python_command(START, directory, rank, port, timeout, binary)],
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            event = threading.Event()
            processes.append(process)
            ready.append(event)
            reader = threading.Thread(target=consume, args=(rank, process, event), daemon=True)
            readers.append(reader)
            reader.start()
        deadline = time.monotonic() + 45
        while not all(event.is_set() for event in ready):
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("A rank exited before its RDMA listener became ready; see rank logs")
            if time.monotonic() >= deadline:
                raise TimeoutError("RDMA listeners did not all become ready")
            time.sleep(0.05)
        with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
            list(pool.map(lambda item: remote(item[0], "touch " + shlex.quote(directory + "/start")), hosts))
        deadline = time.monotonic() + timeout + 10
        while any(p.poll() is None for p in processes):
            if any(p.poll() not in (None, 0) for p in processes):
                raise RuntimeError("An RDMA rank failed; see rank logs")
            if time.monotonic() >= deadline:
                raise TimeoutError("Collective test exceeded its watchdog")
            time.sleep(0.1)
        for reader in readers:
            reader.join(timeout=5)
        for rank, process in enumerate(processes):
            if process.returncode or f"PASS rank={rank} " not in (logs / f"rank-{rank}.log").read_text():
                raise RuntimeError(f"Rank {rank} did not report PASS")
        print(f"PASS: {len(hosts)} ranks over native RDMA", flush=True)
    finally:
        def cancel(item):
            try:
                remote(item[0], python_command(CANCEL, directory), timeout=20)
            except (RuntimeError, subprocess.TimeoutExpired, OSError):
                pass
        with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
            list(pool.map(cancel, hosts))
        for process in processes:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for reader in readers:
            reader.join(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hosts", type=Path, default=ROOT / "tests/cloudlab_nodes.txt")
    parser.add_argument("--network", type=ipaddress.IPv4Network, help="Select an RDMA experiment subnet")
    parser.add_argument("--probe-only", action="store_true", help="Read node state without deploying or running code")
    parser.add_argument("--port", type=int, default=17471)
    parser.add_argument("--timeout", type=int, default=180, help="Per-node runtime watchdog in seconds")
    parser.add_argument("--bench", action="store_true",
                        help="Run the TCP vs RDMA all-gather/all-reduce benchmark instead of the correctness suite")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or args.timeout < 60:
        parser.error("require port 1-65535 and timeout >= 60 seconds")
    hosts = read_hosts(args.hosts)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    logs = ROOT / "build/rdma-runs" / run_id
    logs.mkdir(parents=True)
    print(f"Logs: {logs}", flush=True)
    def probe(item):
        rank, (host, _) = item
        try:
            state = json.loads(remote(host, python_command(PROBE)))
        except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired) as error:
            (logs / f"rank-{rank}-probe-error.txt").write_text(str(error) + "\n")
            raise
        (logs / f"rank-{rank}-probe.json").write_text(json.dumps(state, indent=2) + "\n")
        candidates = [a["ip"] for a in state["addresses"] if a["rdma"]]
        print(f"Probe rank {rank}: {host}: RDMA addresses={candidates}, memlock={state['memlock_hard']}", flush=True)
        return state
    try:
        with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
            probes = list(pool.map(probe, enumerate(hosts)))
        addresses = choose_addresses(hosts, probes, args.network)
        (logs / "selected_hosts.txt").write_text("".join(f"{host} {ip}\n" for (host, _), ip in zip(hosts, addresses)))
        for (host, _), state in zip(hosts, probes):
            check_prerequisites(host, state)
        if args.probe_only:
            print("PASS: RDMA prerequisites and address selection; no code deployed", flush=True)
            return 0
        launch(hosts, addresses, "/tmp/nccl-rdma-" + run_id, logs, args.port, args.timeout, args.bench)
        return 0
    except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired) as error:
        print(f"FAIL: {error}\nLogs: {logs}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
