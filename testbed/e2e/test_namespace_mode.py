"""Run the real launcher and controller together on a host with no default route."""

import json
import os
import signal
import sys
from pathlib import Path
from threading import Barrier

import pytest

from testbed.e2e.test_nextmini import transfer
from testbed.e2e.test_split_tcp import exchange, pair
from testbed.lab import Host, Lab, run, until
from testbed.postgres import Postgres


def children(pid):
    return Path(f"/proc/{pid}/task/{pid}/children").read_text().split()


class Namespaces:
    def __init__(self, lab):
        self.host = lab.host("launcher")
        self.path = lab.path
        self.db = Postgres(self.host)
        with self.host.bind() as control, self.host.bind() as proxy:
            self.port = control.getsockname()[1]
            self.max_port = proxy.getsockname()[1]

    def start_controller(self):
        self.controller = self.host.start("controller", "controller")
        self.controller.wait_for(lambda: "now listening" in self.controller.logs(), "listener")

    def ready(self):
        self.controller.wait_for(
            lambda: self.launcher.running() and "Broadcasting topology-ready" in self.controller.log.read_text(),
            "all namespace nodes ready", timeout=30,
        )

    def start(self, controller, nodes, *, require_invite=False):
        if require_invite:
            controller = "require_invite = true\n" + controller
        (self.path / "config.toml").write_text(
            f"port = {self.port}\nmax_server_port = {self.max_port}\n{controller}\n{self.db.config}"
        )
        if require_invite:
            invite = self.host.run("controller", "invite", cwd=self.path)
            nodes = f'invite = "{invite}"\n{nodes}'
        self.start_controller()
        config = self.path / "nodes.toml"
        config.touch(mode=0o600)
        config.write_text(nodes)
        self.launcher = self.host.start(
            "launcher", "nextmini", "--config-path", config, RUST_LOG="info", NO_COLOR="1"
        )
        self.ready()

    def tun(self, mode, count=3):
        protocol = {"max": "tcp", "split": "quic"}.get(mode, mode)
        topology = 'n_nodes = 3\nedges = [[1, 2], [2, 3]]'
        if count != 3:
            topology = f'type = "ring"\nring_config = {{ n_nodes = {count} }}'
        controller = f'''protocol = "{protocol}"
flow_transport = "tcp"
[topology]
{topology}
[routing]
protocol = "shortest_path"
'''
        if mode == "max":
            for node in (1, 2, 3):
                controller += f'[[nodes]]\nnode_id = {node}\noperating_mode = "max"\n'
        if mode == "split":
            controller += '[[nodes]]\nnode_id = 1\nsplit_tcp = "proxy"\n'
        self.start(controller, f'''n_nodes = {count}
controller_addr = "127.0.0.1:{self.port}"
private_network_name = "ns"
enable_local_interface = true
tun_interface_name = "nm0"
num_packet_processors = 1
num_tun_queues = 1
interval_between_spawn = 1
child_start_delay_ms = 0
''', require_invite=mode == "tcp")
        supervisor, = children(self.launcher.process.pid)
        self.pids = children(supervisor)
        assert len(self.pids) == count
        self.hosts = []
        # Attach only the endpoints we need, verifying the launch order by TUN address.
        self.nodes = (1, 2, 3) if count == 3 else (1, count // 2 + 1)
        for node in self.nodes:
            name = f"{self.host.ns}-{node}"
            run("ip", "netns", "attach", name, self.pids[node - 1])
            self.host.lab.callback(run, "ip", "netns", "del", name)
            host = Host(self.host.lab, name)
            self.hosts.append(host)
            until(lambda: f"10.0.0.{node}/" in host.run("ip", "-4", "addr", "show", "label", "nm0"),
                  f"TUN address for node {node}")
        if count == 3:
            for src, dst in [(0, 2), (2, 0)]:
                self.hosts[src].run("iptables", "-A", "OUTPUT", "-d", f"172.16.8.{dst + 2}", "-j", "DROP")

    def address(self, index):
        return f"10.0.0.{self.nodes[index]}"

    def logs(self):
        return self.launcher.logs()


@pytest.fixture
def net():
    with Lab() as lab:
        yield Namespaces(lab)


@pytest.mark.parametrize("mode", ["tcp", "quic", "udp", "max", "split"])
def test_two_hops_across_controller_restart(net, mode):
    net.tun(mode)
    for restart in (False, True):
        if restart:
            net.controller.stop(kill=True)
            net.start_controller()
            net.ready()
        until(lambda: net.hosts[0].ping(net.address(-1)), "ping over node 2")
        if mode == "split":
            with pair(net) as endpoints:
                exchange(*endpoints)
        else:
            transfer(net, Barrier(1))
    if mode == "quic":
        for pid in net.pids:
            assert any(p.read_text().strip() == "quic" for p in Path(f"/proc/{pid}/task").glob("*/comm"))


@pytest.mark.parametrize("protocol", ["tcp", "quic"])
@pytest.mark.parametrize("trees", [1, 2])
def test_lossless_without_default_route(net, protocol, trees):
    case, mode, block, size = (
        ("plain-1r", "plain", 8192, 262144) if trees == 1 else ("fec-2r-block", "fec", 4096, 393216)
    )
    run(sys.executable, "examples/ns-lossless/generate.py", "--out-dir", net.path,
        "--case-name", case, "--mode", mode, "--trees", str(trees), "--receivers", str(trees),
        "--block-size", str(block), "--symbols-per-block", "32", "--payload-size", str(size),
        "--controller-addr", f"ws://127.0.0.1:{net.port}")
    controller = (net.path / "controller-config.toml").read_text().split("[db]")[0]
    net.start(controller.replace('"tcp"', f'"{protocol}"'), (net.path / "dataplane-config.toml").read_text())
    bridge = f"nm{net.launcher.process.pid:x}-br0"
    assert f"-i {bridge} -o {bridge}" in net.host.run("iptables", "-S", "FORWARD")
    assert "No default IPv4" in net.launcher.log.read_text()
    payload = (net.path / "payload.bin").read_bytes()
    for role in (["source-1", "receiver-4"] if trees == 1 else ["source-1", "receiver-6", "receiver-7"]):
        path = net.path / "artifacts" / role
        status = path.with_suffix(".status")
        result = net.launcher.wait_for(lambda: status.exists() and status.read_text().strip(), role, 30)
        assert result == "ok", net.logs()
        if role.startswith("receiver"):
            assert path.with_suffix(".bin").read_bytes() == payload


@pytest.mark.parametrize(("mode", "node", "sig", "reason"), [
    ("quic", 3, signal.SIGKILL, "on signal SIGKILL"),
    ("quic", 3, signal.SIGINT, "with code 0"),
    ("split", 1, signal.SIGINT, "with code 0"),
])
def test_dead_nodes_are_reported_and_reaped(net, mode, node, sig, reason):
    before = net.host.run("ip", "-br", "link")
    net.tun(mode)
    endpoints = net.host.lab.enter_context(pair(net)) if mode == "split" else None
    if endpoints:
        exchange(*endpoints)
    pid = net.pids[node - 1]
    os.kill(int(pid), sig)
    net.launcher.wait_for(
        lambda: f"node {node} exited {reason}" in net.launcher.log.read_text(), f"death of node {node}", 5
    )
    assert not Path(f"/proc/{pid}").exists()
    if endpoints:
        with pytest.raises(ConnectionResetError):
            endpoints[0].recv(1)
    src, dst = (i for i, child in enumerate(net.pids) if child != pid)
    until(lambda: net.hosts[src].ping(net.address(dst)), "traffic between surviving nodes")
    if sig == signal.SIGINT:
        for i in (src, dst):
            os.kill(int(net.pids[i]), signal.SIGKILL)
        assert net.launcher.process.wait(timeout=5) > 0
    else:
        net.launcher.stop()
        assert net.launcher.process.returncode == 0
    assert all(not Path(f"/proc/{pid}").exists() for pid in net.pids)
    assert net.host.run("ip", "-br", "link") == before


def test_ping_across_sixty_node_quic_ring(net):
    net.tun("quic", 60)
    bridge = f"nm{net.launcher.process.pid:x}-br0"

    def bridge_mac():
        return json.loads(net.host.run("ip", "-j", "link", "show", bridge))[0]["address"]

    mac = bridge_mac()
    assert int(mac[:2], 16) & 3 == 2  # Locally administered unicast.
    for i in (2, 1):
        net.host.run("ip", "link", "add", f"low{i}", "address", f"00:00:00:00:00:0{i}",
                     "master", bridge, "type", "dummy")
        assert bridge_mac() == mac
    until(lambda: net.hosts[0].ping(net.address(-1)), "30-hop ping")


def test_namespace_manager_lifecycle():
    run(sys.executable, "utils/test-namespace.py", timeout=60, env=os.environ | {"NEXTMINI_BIN": "nextmini"})
