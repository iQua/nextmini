"""Run the real launcher and controller together on a host with no default route."""

import json
import os
import shutil
import signal
import sys
from pathlib import Path
from threading import Barrier

import pytest

from testbed.adapters import TRANSFER_PORT
from testbed.e2e.test_nextmini import transfer
from testbed.e2e.test_split_tcp import connection, exchange, pair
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

    def start(self, controller, nodes, *, require_invite=False, program=()):
        if require_invite:
            controller = "require_invite = true\n" + controller
        (self.path / "config.toml").write_text(
            f"port = {self.port}\nmax_server_port = {self.max_port}\ntransfer_port = {TRANSFER_PORT}\n{controller}\n{self.db.config}"
        )
        if require_invite:
            invite = self.host.run("controller", "invite", cwd=self.path)
            nodes = f'invite = "{invite}"\n{nodes}'
        self.start_controller()
        config = self.path / "nodes.toml"
        config.touch(mode=0o600)
        config.write_text(nodes)
        args = ("--", *program) if program else ()
        self.launcher = self.host.start(
            "launcher", "nextmini", "--config-path", config, *args, RUST_LOG="info", NO_COLOR="1"
        )
        if not program:
            self.ready()

    def tun(self, mode, count=3):
        protocol = {"max": "tcp", "split": "quic", "split-all": "quic", "split-wireguard": "wireguard"}.get(mode, mode)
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
        if mode.startswith("split"):
            value = "all" if mode == "split-all" else "proxy"
            for node in (1, 3) if mode == "split-all" else (1,):
                controller += f'[[nodes]]\nnode_id = {node}\nsplit_tcp = "{value}"\n'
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


@pytest.mark.parametrize("mode", ["tcp", "quic", "max", "split", "split-all", "split-wireguard", "wireguard"])
def test_two_hops_across_controller_restart(net, mode):
    net.tun(mode)
    for restart in (False, True):
        if restart:
            net.controller.stop(kill=True)
            net.start_controller()
            net.ready()
        until(lambda: net.hosts[0].ping(net.address(-1)), "ping over node 2")
        if mode == "split-all":
            with connection(net) as endpoints:
                exchange(*endpoints)
        elif mode.startswith("split"):
            with pair(net) as endpoints:
                exchange(*endpoints)
        else:
            transfer(net, Barrier(1))
    if mode == "quic":
        for pid in net.pids:
            assert any(p.read_text().strip() == "quic" for p in Path(f"/proc/{pid}/task").glob("*/comm"))


@pytest.mark.parametrize("protocol", ["tcp", "quic", "wireguard"])
def test_python_program_transfers_buffer_through_relay(net, protocol):
    extension = Path(shutil.which("nextmini")).with_name("libnextmini_py.so")
    (net.path / "nextmini_py.so").symlink_to(extension)
    # Only rendezvous information crosses the pipes. The buffer must travel over node 2.
    for name in ("group", "ready", "sent", "received"):
        os.mkfifo(net.path / name)
    (net.path / "worker.py").write_text("""
import os
import signal
import subprocess
import sys
import tomllib
from pathlib import Path

import nextmini_py

signal.alarm(40)
assert sys.argv[1:] == ["--label", "two hops"] and os.environ["NO_COLOR"] == "1"
node = int(os.environ["NEXTMINI_NODE_ID"])
path = Path(os.environ["NEXTMINI_CONFIG"]).resolve(strict=True)
assert path.parent.stat().st_mode & 0o777 == 0o700
Path(f"dir-{node}").write_text(str(path.parent))
expected = tomllib.loads(Path("nodes.toml").read_text())
addr = f"172.16.8.{node + 1}"
expected.update(node_id=node, n_nodes=1, subnet=22, private_network_addr=addr, public_network_addr=addr,
                controller_addr=expected["controller_addr"].replace("127.0.0.1", "172.16.8.1"))
assert tomllib.loads(path.read_text()) == expected
if node != 2:
    peer = {1: "172.16.8.4", 3: "172.16.8.2"}[node]
    subprocess.run(["iptables", "-A", "OUTPUT", "-d", peer, "-j", "DROP"], check=True, timeout=5)

dp = nextmini_py.Dataplane(str(path))
assert dp.node_id == node and dp.wait_for_topology_ready(timeout_ms=15000)
payload = bytes(range(256)) * 257
if node == 1:
    dp.create_group(sys.argv[2])
    group, ip, _ = dp.group_is_ready(timeout_ms=5000)
    dp.set_group_routes(group, [(1, 2), (2, 3)])
    assert dp.wait_for_group_routes(group, 1, timeout_ms=5000)
    Path("group").write_text(str(group))
    assert Path("ready").read_text() == "ok"
    session = dp.send_data(group, ip, [3], nextmini_py.PacketView(payload))
    assert dp.lossless_wait(session, timeout_ms=15000)
    Path("sent").write_text("ok")
elif node == 3:
    group = int(Path("group").read_text())
    dp.join_group(group)
    assert dp.wait_for_local_membership(group, timeout_ms=5000)
    session = dp.receive_data(group, 1)
    Path("ready").write_text("ok")
    assert dp.lossless_wait(session, timeout_ms=15000)
    assert dp.get_data_buffer(session).read() == payload
    assert Path("sent").read_text() == "ok"
    Path("received").write_text("ok")
else:
    assert Path("received").read_text() == "ok"
""")
    with net.host.bind() as sock:
        port = sock.getsockname()[1]
    net.start(f'''protocol = "{protocol}"
[topology]
n_nodes = 3
edges = [[1, 2], [2, 3]]
[routing]
protocol = "shortest_path"
''', f'''n_nodes = 3
controller_addr = "wss://127.0.0.1:{net.port}/"
private_network_name = "ns"
private_network_port = "{port}"
public_network_port = "{port}"
num_packet_processors = 1
[lossless_runtime_config]
ready_grace_ms = 3000
''', require_invite=True, program=(sys.executable, "worker.py", "--label", "two hops"))
    assert net.launcher.process.wait(timeout=45) == 0, net.logs()
    assert "exited with code 0" not in net.launcher.log.read_text()
    directory, = {Path((net.path / f"dir-{node}").read_text()) for node in (1, 2, 3)}
    assert not directory.exists()


@pytest.mark.parametrize("protocol", ["tcp", "quic", "wireguard"])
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
    nodes = (net.path / "dataplane-config.toml").read_text()
    if protocol == "wireguard":
        nodes = nodes.replace("channel_backpressure = true\n", "")  # refused on these links
    net.start(controller.replace('"tcp"', f'"{protocol}"'), nodes)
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


@pytest.mark.parametrize("mode", ["quic", "wireguard"])
def test_ping_across_sixty_node_ring(net, mode):
    net.tun(mode, 60)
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


def start_program(lab, *program, count=3):
    host = lab.host("launcher")
    with host.bind() as sock:
        controller = f"localhost:{sock.getsockname()[1]}"
    return host.start("launcher", "nextmini", controller, "--n-nodes", str(count),
                      "--node-id-offset", "10", "--", *program, RUST_LOG="info", TMPDIR=str(lab.path))


@pytest.mark.parametrize("program", [("true",), ()])
def test_program_requires_namespace_mode(program):
    with Lab() as lab:
        launcher = start_program(lab, *program, count=1)
        assert launcher.process.wait(timeout=5) > 0
        assert "n_nodes" in launcher.logs()


@pytest.mark.parametrize("status", [0, 7])
def test_short_lived_programs_finish_after_interface_setup(status):
    with Lab() as lab:
        launcher = start_program(lab, "sh", "-ec", """
            test -f "$NEXTMINI_CONFIG"
            echo "$NEXTMINI_CONFIG" > "path-$NEXTMINI_NODE_ID"
            if [ "$NEXTMINI_NODE_ID" = 12 ]; then exit "$1"; fi
        """, "worker", str(status))
        assert (launcher.process.wait(timeout=10) == 0) == (status == 0), launcher.logs()
        if status:
            assert "node 12 exited with code 7" in launcher.logs()
        assert "exited with code 0" not in launcher.logs()
        for node in (11, 12, 13):
            path = Path((lab.path / f"path-{node}").read_text().strip())
            assert not path.parent.exists()


def test_dead_program_is_reported_and_ctrl_c_stops_the_others():
    with Lab() as lab:
        launcher = start_program(lab, sys.executable, "-c", """
import os
import signal
from pathlib import Path

assert not signal.pthread_sigmask(signal.SIG_BLOCK, [])
Path(os.environ["NEXTMINI_NODE_ID"]).write_text(os.environ["NEXTMINI_CONFIG"])
signal.pause()
""")
        paths = [lab.path / str(node) for node in (11, 12, 13)]
        launcher.wait_for(lambda: all(p.exists() and p.stat().st_size for p in paths), "three workers")
        directory, = {Path(p.read_text()).parent for p in paths}
        assert directory.is_dir()
        supervisor, = children(launcher.process.pid)
        pids = children(supervisor)
        assert len(pids) == 3
        os.kill(int(pids[1]), signal.SIGKILL)
        launcher.wait_for(lambda: "node 12 exited on signal SIGKILL" in launcher.logs(), "worker death")
        assert children(supervisor) == [pids[0], pids[2]]
        launcher.process.send_signal(signal.SIGINT)
        assert launcher.process.wait(timeout=5) == 0, launcher.logs()
        assert not directory.exists()
        assert all(not Path(f"/proc/{pid}").exists() for pid in pids)


def test_cleanup_runs_when_nobody_reads_the_log():
    # As after Ctrl+C on `nextmini ... 2>&1 | tee log`, which ends tee too.
    with Lab() as lab:
        host = lab.host("launcher")
        with host.bind() as sock:
            controller = f"localhost:{sock.getsockname()[1]}"
        before = host.run("ip", "-br", "link")
        launcher = host.start("launcher", sys.executable, "-c", """
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

launcher = subprocess.Popen(sys.argv[1:], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
while len(pids := [p.read_text() for p in Path().glob("up-*") if p.stat().st_size]) < 3:
    time.sleep(0.05)
launcher.stdout.close()
# The supervisor logs this death, with nowhere to write it.
os.kill(int(pids[0]), signal.SIGKILL)
while Path(f"/proc/{int(pids[0])}").exists():
    time.sleep(0.05)
launcher.send_signal(signal.SIGINT)
sys.exit(launcher.wait(timeout=10))
""", "nextmini", controller, "--n-nodes", "3", "--",
            "sh", "-c", 'echo $$ > "up-$NEXTMINI_NODE_ID"; exec sleep 60')
        assert launcher.process.wait(timeout=20) == 0, launcher.logs()
        assert host.run("ip", "-br", "link") == before


def test_wrapper_children_are_stopped():
    with Lab() as lab:
        launcher = start_program(lab, sys.executable, "-c", """
import os
import signal
from pathlib import Path

node = os.environ["NEXTMINI_NODE_ID"]
reader, writer = os.pipe()
if os.fork():
    os.read(reader, 1)
else:
    signal.alarm(20)
    signal.signal(signal.SIGTERM, lambda *_: Path(f"term-{node}").touch())
    Path(node).write_text(str(os.getpid()))
    if node == "11":  # This wrapper exits on its own. The other waits for shutdown.
        os.write(writer, b"1")
    while True:
        signal.pause()
""", count=2)
        paths = [lab.path / str(node) for node in (11, 12)]
        launcher.wait_for(lambda: all(p.exists() and p.stat().st_size for p in paths), "wrapper children")
        pids = [int(p.read_text()) for p in paths]
        try:
            launcher.wait_for(lambda: (lab.path / "term-11").exists(), "first wrapper cleanup", 5)
            launcher.process.terminate()
            assert launcher.process.wait(timeout=6) == 0, launcher.logs()
            assert (lab.path / "term-12").exists()
            until(lambda: all(not Path(f"/proc/{pid}").exists() for pid in pids), "wrapper cleanup", 1)
        finally:
            for pid in pids:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
