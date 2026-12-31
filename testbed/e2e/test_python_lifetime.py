"""Drop Python nodes, fork a program that has some, and let the controller refuse group calls.
Three nodes share one process."""

import shutil
import sys
from pathlib import Path

import pytest

from testbed.lab import Lab
from testbed.postgres import Postgres

WORKER = r"""
import asyncio
import gc
import os
import signal
import sys
import threading
import time

import nextmini_py as nm

signal.alarm(60)


def start(node):
    dp = nm.Dataplane(f"node{node}.toml")
    assert dp.wait_for_topology_ready(timeout_ms=15000)
    return dp


def exchange(src, dst):
    receiver = nodes[dst].register_receiver_from_node(src)
    for _ in range(75):
        nodes[src].send_to_node(dst, nm.PacketView(b"ping"))
        if delivery := receiver.recv(timeout_ms=200):
            assert delivery.payload == b"ping"
            return
    raise AssertionError(f"no packet from {src} to {dst}")


def fails(call):
    try:
        result = call()
    except RuntimeError as error:
        return str(error)
    raise AssertionError(f"returned {result!r}")


async def ends(future):
    try:
        # A QUIC receiver notices a dead relay when its idle timer of 30 seconds ends.
        return await asyncio.wait_for(future, 40)
    except RuntimeError as error:
        return error


def begin(label):
    # The settings hold the source to 1 MiB/s, so this object needs a minute.
    nodes[1].create_group(label)
    group, ip, _ = nodes[1].group_is_ready(timeout_ms=5000)
    nodes[1].set_group_routes(group, [(1, 2), (2, 3)])
    assert nodes[1].wait_for_group_routes(group, 1, timeout_ms=5000)
    nodes[3].join_group(group)
    assert nodes[3].wait_for_local_membership(group, timeout_ms=5000)
    receive = nodes[3].receive_data(group, 1)
    send = nodes[1].send_data(group, ip, [3], nm.PacketView(bytes(64 << 20)))
    return [asyncio.ensure_future(nodes[n].lossless_wait_async(sid)) for n, sid in ((1, send), (3, receive))]


async def running(waits):
    done, _ = await asyncio.wait(waits, timeout=1)
    assert not done, done


async def pending():
    sender, receiver = begin("source")
    await running([sender, receiver])
    threading.Thread(target=nodes.pop, args=(1,)).start()
    assert isinstance(await ends(sender), RuntimeError)
    receiver.cancel()
    nodes[1] = start(1)

    sender, receiver = begin("destination")
    await running([sender, receiver])
    packets = nodes[3].register_receiver_from_node(2, 1, 1)
    more = nodes[3].register_receiver_from_node(2, 2, 2)
    blocked = asyncio.ensure_future(asyncio.to_thread(fails, packets.recv))
    awaited = more.recv_async()
    await running([blocked, awaited])
    asyncio.get_running_loop().call_soon(nodes.pop, 3)
    assert isinstance(await ends(receiver), RuntimeError)
    assert isinstance(await ends(awaited), RuntimeError)
    assert "stopped" in await ends(blocked)
    assert "stopped" in fails(lambda: more.recv(timeout_ms=5000))
    assert await ends(sender) is not True


async def relay():
    waits = begin("relay")
    await running(waits)
    del nodes[2]
    for wait in waits:
        assert await ends(wait) is not True
    while "Connection closed for node 2." not in open("controller.log").read():
        await asyncio.sleep(0.05)


def rebuild():
    for _ in range(10):
        del nodes[1]
        nodes[1] = start(1)
        exchange(1, 2)
        exchange(2, 1)
        exchange(2, 3)


def fork():
    global nodes
    dp = nodes[1]
    packets = dp.register_receiver_from_node(2, 1, 1)
    child = os.fork()
    if not child:
        signal.alarm(10)
        view = nm.PacketView(b"x")
        for call in (
            lambda: dp.node_id,
            dp.get_network_info,
            lambda: dp.send_to_node(2, view),
            lambda: dp.register_receiver_from_node(2),
            lambda: dp.register_receiver_for_group(2, "224.0.0.1"),
            lambda: dp.send_data(1, "224.0.0.1", [2], view),
            lambda: dp.send_data_from_file(1, "224.0.0.1", [2], "node1.toml"),
            lambda: dp.receive_data(1, 2),
            lambda: dp.receive_data_async(1, 2),
            lambda: dp.receive_data_to_file(1, 2, "never"),
            lambda: dp.lossless_wait(1),
            lambda: dp.lossless_wait_async(1),
            lambda: dp.lossless_receivers(1),
            lambda: dp.get_data_buffer(1),
            lambda: dp.create_group("child"),
            lambda: dp.join_group(1),
            lambda: dp.leave_group(1),
            lambda: dp.set_group_routes(1, [(1, 2)]),
            lambda: dp.set_group_routes_multi(1, [(0, [(1, 2)])]),
            dp.group_is_ready,
            lambda: dp.wait_for_local_membership(1),
            lambda: dp.wait_for_group_routes(1, 1),
            dp.wait_for_topology_ready,
            packets.recv,
            packets.recv_async,
            lambda: nm.Dataplane("node1.toml"),
        ):
            assert "spawn" in fails(call)
        assert not os.path.exists("never")
        del dp, packets, call
        nodes = None
        gc.collect()
        sys.exit()
    assert os.waitpid(child, 0)[1] == 0
    for src, dst in ((1, 2), (2, 1), (2, 3), (3, 2)):
        exchange(src, dst)


def refused():
    one, two, three = nodes.values()
    one.create_group("same")
    group, _, _ = one.group_is_ready(timeout_ms=5000)
    two.create_group("same")
    two.create_group("other")
    # These waits have no limit. The two answers come in the order of the calls.
    assert 'create_group("same")' in fails(two.group_is_ready)
    other, _, _ = two.group_is_ready()
    tree = [(2, 3)]
    for call, wait in (
        (lambda: two.join_group(99), lambda: two.wait_for_local_membership(99)),
        (lambda: two.set_group_routes(99, tree), lambda: two.wait_for_group_routes(99, 2)),
        (lambda: two.set_group_routes(group, tree), lambda: two.wait_for_group_routes(group, 1)),
        (
            lambda: two.set_group_routes_multi(other, [(1, tree), (1, tree)]),
            lambda: two.wait_for_group_routes(other, 2),
        ),
    ):
        call()
        assert "refused" in fails(wait)
    two.leave_group(99)
    while "leave_group(99)" not in open("worker.log").read():
        time.sleep(0.05)
    # A good call after a refused one succeeds.
    two.set_group_routes(other, tree)
    assert two.wait_for_group_routes(other, 2, timeout_ms=5000)
    three.join_group(other)
    assert three.wait_for_local_membership(other, timeout_ms=5000)


nodes = {n: nm.Dataplane(f"node{n}.toml") for n in (1, 2, 3)}
for dp in nodes.values():
    assert dp.wait_for_topology_ready(timeout_ms=15000)
del dp
case = globals()[sys.argv[1]]
asyncio.run(case()) if asyncio.iscoroutinefunction(case) else case()
print("finished", flush=True)
"""

ENDING = r"""
import asyncio
import signal
import sys

import nextmini_py as nm

signal.alarm(20)


async def give_up(dp):
    receiver = dp.register_receiver_from_node(2)
    _, waiting = await asyncio.wait([receiver.recv_async()], timeout=0.05)
    assert waiting


async def cancelled(dp):
    async def read():
        await dp.register_receiver_from_node(2).recv_async()

    task = asyncio.create_task(read())
    await asyncio.sleep(0.05)
    assert not task.done()


async def inside():
    await give_up(nm.Dataplane("node1.toml"))


def around(program):
    dp = nm.Dataplane("node1.toml")
    asyncio.run(program(dp))


if sys.argv[1] == "inside":
    asyncio.run(inside())
else:
    around({"around": give_up, "cancelled": cancelled}[sys.argv[1]])
"""


def start_controller(lab, protocol):
    """Start a controller for a chain of three Python nodes on one host."""
    host = lab.host("python")
    db = Postgres(host)
    port, *links = (host.port() for _ in range(4))
    (lab.path / "config.toml").write_text(f'''port = {port}
max_server_port = 0
protocol = "{protocol}"
[topology]
n_nodes = 3
edges = [[1, 2], [2, 3]]
[routing]
protocol = "shortest_path"
{db.config}''')
    for node, link in enumerate(links, 1):
        (lab.path / f"node{node}.toml").write_text(f'''node_id = {node}
controller_addr = "ws://127.0.0.1:{port}"
private_network_addr = "127.0.0.1"
public_network_addr = "127.0.0.1"
private_network_name = "test"
private_network_port = "{link}"
public_network_port = "{link}"
num_packet_processors = 1
[lossless_runtime_config]
data_bucket = {{ rate = 1048576, bucket_size = 262144 }}
''')
    controller = host.start("controller", "controller")
    controller.wait_for(lambda: "now listening" in controller.logs(), "listener")
    extension = Path(shutil.which("nextmini")).with_name("libnextmini_py.so")
    (lab.path / "nextmini_py.so").symlink_to(extension)
    return host, controller


@pytest.mark.parametrize("protocol", ["tcp", "quic"])
@pytest.mark.parametrize("case", ["rebuild", "pending", "relay", "fork", "refused"])
def test_python_node_lifetime(case, protocol):
    with Lab() as lab:
        host, _ = start_controller(lab, protocol)
        (lab.path / "worker.py").write_text(WORKER)
        worker = host.start("worker", sys.executable, "worker.py", case, RUST_LOG="warn")
        assert worker.process.wait(timeout=70) == 0, worker.logs()
        assert worker.logs().endswith("finished\n"), worker.logs()


@pytest.mark.parametrize("case", ["around", "inside", "cancelled"])
def test_program_exits_cleanly_with_a_pending_receive(case):
    """The node stops just before the interpreter, and its pending calls with it."""
    with Lab() as lab:
        host, controller = start_controller(lab, "tcp")
        (lab.path / "ending.py").write_text(ENDING)
        for run in range(1, 4):  # A crash that is left is rare, so more runs would only fail by chance.
            program = host.start("ending", sys.executable, "ending.py", case, RUST_LOG="warn")
            assert program.process.wait(timeout=25) == 0, program.logs()
            controller.wait_for(
                lambda: controller.log.read_text().count("Connection closed for node 1.") == run, "node 1 to leave"
            )
