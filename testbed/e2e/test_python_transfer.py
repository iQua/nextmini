"""Start a Python sender, two leaves and a relay that also receives."""

import os
import re
import shutil
import sys
from pathlib import Path

import pytest

from testbed.e2e.test_namespace_mode import Namespaces
from testbed.lab import Lab


WORKER = """
import asyncio
import os
import signal
import subprocess
from pathlib import Path

import nextmini_py as nm

signal.alarm(35)
node = int(os.environ["NEXTMINI_NODE_ID"])
if node in (3, 4):
    subprocess.run(["iptables", "-A", "OUTPUT", "-d", "172.16.8.2", "-j", "DROP"], check=True, timeout=5)
dp = nm.Dataplane(os.environ["NEXTMINI_CONFIG"])
assert dp.wait_for_topology_ready(timeout_ms=15000)
names = [2, 3, 4]
first = bytes(range(251)) * 999
second = bytes(range(256)) * 16385 + b"tail"

async def run():
    if node == 1:
        dp.create_group("buffers")
        group, ip, _ = dp.group_is_ready(timeout_ms=5000)
        dp.set_group_routes(group, [(1, 2), (2, 3), (2, 4)])
        assert dp.wait_for_group_routes(group, 1, timeout_ms=5000)
        for peer in names:
            Path(f"group-{peer}").write_text(str(group))
        for peer in names:
            assert Path(f"ready-{peer}").read_text() == "ok"
        one = dp.send_data(group, ip, names, nm.PacketView(first), block_size=131072)
        two = dp.send_data(group, ip, names, nm.PacketView(second), block_size=131072)
        assert one != two
        assert not await dp.lossless_wait_async(one, timeout_ms=8000)
        assert dp.lossless_receivers(one) == [2, 3]
        for peer in names:
            Path(f"next-{peer}").write_text("ok")
        assert dp.lossless_wait(two, timeout_ms=10000)
        assert dp.lossless_receivers(two) == names
        for peer in names:
            Path(f"end-{peer}").write_text("ok")
        three = dp.send_data(group, ip, names, nm.PacketView(second), block_size=131072)
        assert dp.lossless_wait(three, timeout_ms=10000)
    else:
        group = int(Path(f"group-{node}").read_text())
        dp.join_group(group)
        assert dp.wait_for_local_membership(group, timeout_ms=5000)
        if node != 4:
            one = await dp.receive_data_async(group, 1)
            try:
                dp.get_data_buffer(one)
            except RuntimeError:
                pass
            else:
                raise AssertionError("a running transfer exposed its buffer")
        Path(f"ready-{node}").write_text("ok")
        if node != 4:
            assert dp.lossless_wait(one, timeout_ms=8000)
            assert dp.get_data_buffer(one).read() == first
        assert Path(f"next-{node}").read_text() == "ok"
        two = dp.receive_data(group, 1)
        assert await dp.lossless_wait_async(two, timeout_ms=10000)
        assert dp.get_data_buffer(two, consume=False).read() == second
        assert dp.get_data_buffer(two).read() == second
        assert Path(f"end-{node}").read_text() == "ok"
        three = dp.receive_data_to_file(group, 1, f"file-{node}")
        assert dp.lossless_wait(three, timeout_ms=10000)
        assert Path(f"file-{node}").read_bytes() == second
        Path(f"session-{node}").write_text(str(three))

asyncio.run(run())
"""


@pytest.mark.parametrize("protocol", ["tcp", "quic", "wireguard"])
def test_named_receivers_and_a_late_leaf_in_python_namespaces(protocol):
    with Lab() as lab:
        net = Namespaces(lab)
        extension = Path(shutil.which("nextmini")).with_name("libnextmini_py.so")
        (net.path / "nextmini_py.so").symlink_to(extension)
        (net.path / "worker.py").write_text(WORKER)
        # Only control messages use these pipes. The buffers must cross the relay.
        for peer in (2, 3, 4):
            for label in ("group", "ready", "next", "end"):
                os.mkfifo(net.path / f"{label}-{peer}")
        with net.host.bind() as sock:
            port = sock.getsockname()[1]
        net.start(f'''protocol = "{protocol}"
[topology]
n_nodes = 4
edges = [[1, 2], [2, 3], [2, 4]]
[routing]
protocol = "shortest_path"
''', f'''n_nodes = 4
controller_addr = "ws://127.0.0.1:{net.port}"
private_network_name = "ns"
private_network_port = "{port}"
public_network_port = "{port}"
num_packet_processors = 1
[lossless_runtime_config]
ready_grace_ms = 1000
queue_records = 1
''', program=(sys.executable, "worker.py"))
        assert net.launcher.process.wait(timeout=40) == 0, net.logs()
        # A receiver that writes a file says how fast its bytes came in.
        log = re.sub(r"\x1b\[[0-9;]*m", "", net.launcher.log.read_text(errors="replace"))
        for peer in (2, 3, 4):
            session = (net.path / f"session-{peer}").read_text()
            rate = re.search(rf"transfer={session} receiver_mbps=([0-9.]+)", log)
            assert rate and float(rate[1]) > 0, net.logs()
