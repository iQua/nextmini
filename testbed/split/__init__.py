"""Fixed chain used by the split-t1 example, separate from the normal testbed matrix."""

import ipaddress
import os
import re
import socket
import struct

from testbed.adapters import Direct
from testbed.lab import run
from testbed.split.redirect import APP_UID


def read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError(f"received only {len(data)} of {size} bytes")
        data.extend(chunk)
    return bytes(data)


class Split(Direct):
    def __init__(self, mode, size):
        self.mode, self.size = mode, size

    def start(self):
        super().start()
        run("cert-gen", cwd=self.lab.path)
        for i in (0, -1):
            self.hosts[i].run("ip", "addr", "add", self.address(i) + "/32", "dev", "lo")
            if self.size == 3:
                self.hosts[i].run(
                    "iptables", "-A", "OUTPUT", "-d", self.underlay[-1 - i], "-j", "DROP"
                )
        self.nodes = []
        downstream = []
        for i in reversed(range(self.size)):
            if i:
                args = ["hop", self.underlay[i] + ":0", self.underlay[i - 1], *downstream]
            else:
                args = ["entry", *downstream]
                if self.mode == "redirect":
                    args.append("--redirect")
            node = self.hosts[i].start(
                f"node{i + 1}",
                os.getenv("SPLIT_T1_BIN", "split-t1"),
                "--target",
                self.address(-1),
                *args,
                RUST_LOG="info",
            )
            self.nodes.insert(0, node)
            bound = node.wait_for(
                lambda: re.search(r"Listening on ([0-9.]+):(\d+)", node.logs()), "split listener"
            )
            downstream = [f"{bound[1]}:{bound[2]}"]
        self.entry = (bound[1], int(bound[2]))
        if self.mode == "redirect":
            # OUTPUT needs an initial route. No peer owns the VIP on this LAN.
            src = self.hosts[0]
            src.run(
                "ip", "route", "add", self.address(-1) + "/32", "dev", "eth0", "src", self.address(0)
            )
            watcher = src.start(
                "nft-owner",
                "python3",
                "/src/testbed/split/redirect.py",
                src.ns,
                str(self.nodes[0].process.pid),
                self.address(-1),
                str(self.entry[1]),
            )
            watcher.wait_for(lambda: "Redirect ready" in watcher.logs(), "redirect")
            self.lab.callback(self.stop_entry, watcher)

    def stop_entry(self, watcher):
        self.nodes[0].stop()
        if watcher.process.wait(timeout=5) != 0:
            raise RuntimeError(watcher.logs())

    def wait_ready(self):
        for node in self.nodes:
            node.running()

    def address(self, i):
        return f"10.0.0.{i % self.size + 1}"

    def client(self, kind=socket.SOCK_STREAM):
        if self.mode == "redirect":
            # The socket retains the UID and namespace of its creator. This application
            # needs neither a proxy setting nor a socket mark.
            uid = os.geteuid()
            with (
                open("/proc/thread-self/ns/net") as original,
                open(f"/run/netns/{self.hosts[0].ns}") as ns,
            ):
                os.setns(ns.fileno(), os.CLONE_NEWNET)
                try:
                    os.seteuid(APP_UID)
                    sock = socket.socket(socket.AF_INET, kind)
                finally:
                    os.seteuid(uid)
                    os.setns(original.fileno(), os.CLONE_NEWNET)
        else:
            sock = self.hosts[0].bind(kind=kind)
        sock.settimeout(12)
        return sock

    def socks(self, client, target):
        client.connect(self.entry)
        client.sendall(bytes([5, 1, 0]))
        assert read_exact(client, 2) == bytes([5, 0])
        request = struct.pack(
            "!BBBB4sH", 5, 1, 0, 1, ipaddress.IPv4Address(target[0]).packed, target[1]
        )
        client.sendall(request)
        reply = read_exact(client, 10)
        assert reply[0] == 5 and reply[2:4] == bytes([0, 1])
        return reply[1]

    def pair(self, stack, *, slow=False):
        with self.hosts[-1].bind(self.address(-1)) as listener:
            if slow:
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
            listener.listen()
            listener.settimeout(12)
            client = stack.enter_context(self.client())
            if self.mode == "socks":
                assert self.socks(client, listener.getsockname()) == 0
            else:
                client.connect(listener.getsockname())
            server, peer = listener.accept()
            stack.enter_context(server)
            assert peer[0] == self.address(-1)
            server.settimeout(12)
            return client, server
