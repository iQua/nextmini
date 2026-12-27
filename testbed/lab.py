"""One disposable network, with no link to the container's own namespace."""

import os
import re
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path


def run(*args, timeout=15, **kwargs):
    result = subprocess.run(
        args, check=False, text=True, capture_output=True, timeout=timeout, **kwargs
    )
    if result.returncode:
        raise RuntimeError(f"{args} exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout.strip()


def until(check, description, timeout=15):
    deadline = time.monotonic() + timeout
    while not (value := check()):
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {description}")
        # Poll conditions with no notification API, e.g. an interface appearing.
        time.sleep(0.05)
    return value


class Child:
    def __init__(self, name, path, args, env):
        self.name = name
        self.log = path / f"{name}.log"
        with self.log.open("w") as output:
            self.process = subprocess.Popen(
                args, cwd=path, env=os.environ | env, stdout=output, stderr=subprocess.STDOUT
            )

    def logs(self):
        with self.log.open("rb") as f:
            f.seek(max(0, self.log.stat().st_size - 8192))
            text = f.read().decode(errors="replace")
            return re.sub(r"[a-zA-Z0-9+/=_-]{32,}", "[redacted]", text)

    def running(self):
        if (rc := self.process.poll()) is not None:
            raise RuntimeError(f"{self.name} exited {rc}\n{self.logs()}")
        return True

    def wait_for(self, check, description, timeout=15):
        try:
            return until(lambda: self.running() and check(), description, timeout)
        except TimeoutError as e:
            raise TimeoutError(f"{self.name}: {e}\n{self.logs()}") from e

    def stop(self, *, kill=False):
        if self.process.poll() is None:
            if kill:
                self.process.kill()
            else:
                self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


class Lab(ExitStack):
    def __init__(self):
        super().__init__()
        if not Path("/.dockerenv").exists() or os.listdir("/sys/class/net") != ["lo"]:
            raise RuntimeError("Use testbed/run in an isolated Docker container (--network none)")
        self.path = Path(self.enter_context(tempfile.TemporaryDirectory(prefix="nm-")))
        self.children = []

    def host(self, name, *, router=False):
        ns = f"{self.path.name}-{name}"
        run("ip", "netns", "add", ns)
        self.callback(run, "ip", "netns", "del", ns)
        host = Host(self, ns)
        host.run("ip", "link", "set", "lo", "up")
        if router:
            host.run("sysctl", "-w", "net.ipv4.ip_forward=1")
        return host

    def segment(self, name):
        switch = self.host(name)
        switch.run("ip", "link", "add", "br0", "type", "bridge")
        switch.run("ip", "link", "set", "br0", "up")
        return switch


class Host:
    def __init__(self, lab, ns):
        self.lab = lab
        self.ns = ns
        self.prefix = ("ip", "netns", "exec", ns)
        self.ports = 0
        self._listener_ports = None

    def run(self, *args, **kwargs):
        return run(*self.prefix, *args, **kwargs)

    def start(self, name, *args, **env):
        child = Child(name, self.lab.path, (*self.prefix, *args), env)
        self.lab.callback(child.stop)
        self.lab.children.append(child)
        return child

    def bind(self, address="0.0.0.0", kind=socket.SOCK_STREAM, *, port=0):
        # Sockets keep their namespace when the calling thread switches back.
        with open("/proc/thread-self/ns/net") as original, open(f"/run/netns/{self.ns}") as ns:
            os.setns(ns.fileno(), os.CLONE_NEWNET)
            try:
                sock = socket.socket(socket.AF_INET, kind)
            finally:
                os.setns(original.fileno(), os.CLONE_NEWNET)
        sock.bind((address, port))
        return sock

    def port(self, kind=socket.SOCK_STREAM):
        # An outgoing connection can take an ephemeral port between this
        # probe and the listener starting. Assign each listener its own port.
        if self._listener_ports is None:
            low, high = map(int, self.run("cat", "/proc/sys/net/ipv4/ip_local_port_range").split())
            self._listener_ports = (p for p in range(65535, 1023, -1) if not low <= p <= high)
        port = next(self._listener_ports, None)
        if port is None:
            raise RuntimeError(f"No non-ephemeral listener ports left in {self.ns}")
        with self.bind(kind=kind, port=port):
            return port

    def ping(self, address):
        return (
            subprocess.run(
                [*self.prefix, "ping", "-n", "-c1", "-W1", address],
                check=False,
                stdout=subprocess.DEVNULL,
                timeout=3,
            ).returncode
            == 0
        )

    def connect(self, switch, cidr, *, mtu=1500, rate_mbit=None, delay_ms=0, loss_pct=0):
        dev, peer = f"eth{self.ports}", f"p{switch.ports}"
        self.ports += 1
        switch.ports += 1
        self.run("ip", "link", "add", dev, "type", "veth", "peer", "name", peer, "netns", switch.ns)
        switch.run("ip", "link", "set", peer, "master", "br0", "mtu", str(mtu), "up")
        self.run("ip", "addr", "add", cidr, "dev", dev)
        self.run("ip", "link", "set", dev, "mtu", str(mtu), "up")

        tc = ("tc", "qdisc", "add", "dev", dev)
        parent = ("root",)
        if rate_mbit:
            self.run(
                *tc,
                "root",
                "handle",
                "1:",
                "tbf",
                "rate",
                f"{rate_mbit}mbit",
                "burst",
                "32kb",
                "latency",
                "50ms",
            )
            parent = ("parent", "1:1")
        if delay_ms or loss_pct:
            self.run(*tc, *parent, "netem", "delay", f"{delay_ms}ms", "loss", f"{loss_pct}%")
        return dev

    def nat(self, uplink, mode):
        """Linux conntrack preserves the source port for easy NAT on an idle gateway."""
        rule = ("iptables", "-t", "nat", "-A", "POSTROUTING", "-o", uplink)
        if mode == "hard":
            self.run(*rule, "-j", "MASQUERADE", "--random-fully")
            return
        if mode == "udp-blocked":
            self.run("iptables", "-A", "FORWARD", "-p", "udp", "-j", "DROP")
        elif mode != "easy":
            raise ValueError(mode)
        self.run(*rule, "-j", "MASQUERADE")
