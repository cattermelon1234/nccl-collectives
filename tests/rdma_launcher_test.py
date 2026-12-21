#!/usr/bin/env python3
"""Offline checks for host parsing, RDMA address selection, and source packaging."""
import ipaddress
import io
from pathlib import Path
import tarfile
import tempfile
import unittest

import run_rdma_cluster as launcher


def address(ip, rdma=True):
    return {"ip": ip, "prefixlen": 24, "interface": "eth1" if rdma else "eth0", "rdma": rdma}


class LauncherChecks(unittest.TestCase):
    def test_default_nodes(self):
        hosts = launcher.read_hosts(launcher.ROOT / "tests/cloudlab_nodes.txt")
        self.assertEqual(len(hosts), 8)
        self.assertEqual(hosts[0], ("bling212@hp034.utah.cloudlab.us", None))

    def test_control_interface_is_excluded(self):
        hosts = [("node0", None), ("node1", None)]
        probes = [{"addresses": [address("192.0.2.1", False), address("10.1.0.1")]},
                  {"addresses": [address("192.0.2.2", False), address("10.1.0.2")]}]
        self.assertEqual(launcher.choose_addresses(hosts, probes), ["10.1.0.1", "10.1.0.2"])
        with self.assertRaises(ValueError):
            launcher.choose_addresses([("node0", "192.0.2.1"), ("node1", None)], probes)

    def test_multiple_fabrics_require_selection(self):
        hosts = [("node0", None), ("node1", None)]
        probes = [{"addresses": [address("10.1.0.1"), address("10.2.0.1")]},
                  {"addresses": [address("10.1.0.2"), address("10.2.0.2")]}]
        with self.assertRaises(ValueError):
            launcher.choose_addresses(hosts, probes)
        selected = launcher.choose_addresses(hosts, probes, ipaddress.ip_network("10.2.0.0/24"))
        self.assertEqual(selected, ["10.2.0.1", "10.2.0.2"])

    def test_explicit_routed_addresses(self):
        hosts = [("node0", "10.1.0.1"), ("node1", "10.2.0.2")]
        probes = [{"addresses": [address("10.1.0.1")]}, {"addresses": [address("10.2.0.2")]}]
        self.assertEqual(launcher.choose_addresses(hosts, probes), ["10.1.0.1", "10.2.0.2"])

    def test_bad_hosts(self):
        for text in ("-oProxyCommand=bad\nnode1\n", "node0\nnode0\n", "node0 invalid\nnode1\n"):
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "hosts"
                path.write_text(text)
                with self.assertRaises(ValueError):
                    launcher.read_hosts(path)

    def test_archive_contains_real_sources(self):
        payload = launcher.source_archive(["10.1.0.1", "10.1.0.2"])
        with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as archive:
            names = archive.getnames()
            self.assertIn("Makefile", names)
            self.assertIn("src/transport/rdma.cc", names)
            self.assertIn("tests/rdma_collective.cc", names)
            self.assertFalse(any("fake_rdma" in name or name.startswith("build/") for name in names))
            self.assertEqual(archive.extractfile("rdma_hosts.txt").read(), b"10.1.0.1\n10.1.0.2\n")


if __name__ == "__main__":
    unittest.main()
