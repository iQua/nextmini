"""Exercise synthetic transfers across two relays with testbed/run e2e."""

import os
import signal
import time

import pytest

from testbed.adapters import Nextmini
from testbed.e2e.test_namespace_mode import Namespaces, children
from testbed.e2e.test_nextmini import reconnected
from testbed.e2e.test_restart_load import REJOIN_TIMEOUT, received_sizes
from testbed.lab import Lab, until

INSERT = "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes, flow_rate)"
RATE = 65_536
LONG = (REJOIN_TIMEOUT + 7) * RATE + 17  # Two seconds of initial credit, plus time to reconnect.


def namespace_chain(lab, mode):
    net = Namespaces(lab)
    protocol = "tcp" if mode == "max" else mode
    controller = f"""protocol = "{protocol}"
flow_transport = "lossless_unicast"
[topology]
n_nodes = 4
edges = [[1, 2], [2, 3], [3, 4]]
[routing]
protocol = "shortest_path"
"""
    if mode == "max":
        for node in range(1, 5):
            controller += f'[[nodes]]\nnode_id = {node}\noperating_mode = "max"\n'
    net.start(controller, f"""n_nodes = 4
controller_addr = "127.0.0.1:{net.port}"
private_network_name = "ns"
enable_local_interface = true
num_packet_processors = 1
num_tun_queues = 1
metrics_collection_interval = 1
interval_between_spawn = 1
child_start_delay_ms = 0
""")
    return net


@pytest.fixture(params=["ordinary", "namespace"])
def net(request, mode, monkeypatch):
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setenv("RUST_LOG", "info")
    if request.param == "namespace":
        with Lab() as lab:
            yield namespace_chain(lab, mode)
    else:
        with Nextmini(mode, 4, flow_transport="lossless_unicast",
                      extra_node_config="metrics_collection_interval = 1\n") as network:
            yield network


@pytest.mark.parametrize("mode", ["tcp", "quic", "wireguard"])
def test_transfer_after_restarting_a_relay_at_the_same_address(mode, monkeypatch):
    monkeypatch.setenv("RUST_LOG", "info")
    monkeypatch.setenv("NO_COLOR", "1")
    with Nextmini(mode, 3, flow_transport="lossless_unicast") as net:
        sender, _, receiver = net.nodes

        def send(size):
            net.query(f"{INSERT} VALUES (1, 3, 'bytes', {size}, NULL)")
            sender.wait_for(lambda: net.query("SELECT count(*) FROM flows WHERE NOT is_finished") == "0",
                            "transfer finish")

        def udp_sockets():
            return len(net.hosts[0].run("ss", "-Hlnu").splitlines())

        # The first transfer dials. Before it, only the listeners are open.
        idle = udp_sockets()
        assert idle == {"tcp": 0, "quic": 1, "wireguard": 2}[mode]
        send(100_001)
        assert udp_sockets() == idle + (mode != "tcp")
        address = "SELECT private_network_addr FROM nodes WHERE id = 2"
        before = net.query(address)
        announcements = sender.log.read_bytes().count(b"AddNode")
        start = time.monotonic()
        net.restart_node(1, port=int(before.rsplit(":", 1)[1]))
        assert net.query(address) == before
        sender.wait_for(lambda: sender.log.read_bytes().count(b"AddNode") > announcements,
                        "relay address announcement")
        send(100_002)
        assert time.monotonic() - start < 15  # Well before the old QUIC connection times out.
        receiver.wait_for(lambda: received_sizes(receiver, True) == [100_001, 100_002],
                          "both transfers delivered")


@pytest.mark.parametrize("mode", ["tcp", "quic", "max", "wireguard"])
def test_lossless_through_two_relays(net):
    namespace = isinstance(net, Namespaces)
    if namespace:
        sender = receiver = net.launcher
        switch, port = net.host, f"nm{net.launcher.process.pid:x}-3a"
    else:
        sender, receiver = net.nodes[0], net.nodes[-1]
        switch, port = net.lan, "p3"
    query = net.db.query

    def count(condition):
        return int(query(f"SELECT count(*) FROM flows WHERE {condition}"))

    def delivered(sizes):
        until(lambda: count("is_finished AND finish_time >= start_time") == len(sizes),
              "all transfer finishes", timeout=REJOIN_TIMEOUT + 15)
        until(lambda: received_sizes(receiver, True) == sorted(sizes), "receiver byte counts")
        assert sender.log.read_bytes().count(b"Lossless sender started") == len(sizes)

    def start_long_flow():
        # Wait for payload metrics on all three hops before interrupting a running flow.
        previous = int(query("SELECT max(id) FROM metrics"))
        query(f"{INSERT} VALUES (1, 4, 'bytes', {LONG}, {RATE})")
        until(lambda: query("SELECT count(DISTINCT local_node_id) FROM ("
                            f"SELECT local_node_id FROM metrics WHERE id > {previous} "
                            "GROUP BY local_node_id, flow_id "
                            f"HAVING sum(bytes) >= {2 * RATE}) AS hops") == "3",
              "bytes through both relays")
        assert count("start_time IS NOT NULL AND NOT is_finished") == 1

    sizes = [4 * RATE + i for i in range(1, 16)]
    query(f"{INSERT} SELECT 1, 4, 'bytes', {4 * RATE} + i, {RATE} FROM generate_series(1, 15) AS i")
    delivered(sizes)
    assert query("SELECT max(start_time) < min(finish_time) FROM flows") == "t"
    totals = "\n".join(f"{i}|{i + 1}|15|{sum(sizes)}" for i in range(1, 4))
    until(lambda: query("SELECT local_node_id, remote_node_id, count(DISTINCT flow_id), sum(bytes) "
                        "FROM metrics GROUP BY 1, 2 ORDER BY 1, 2") == totals, "payload counts at each hop")

    # The slow port would hold back ARP replies too, and the kernel would then drop the receiver's
    # answers. When it asks depends on the time of the first packet, so pin what it knows now.
    inside = ("nsenter", "-t", children(children(net.launcher.process.pid)[0])[3], "-n") if namespace else ()
    host = switch if namespace else net.hosts[-1]
    for entry in host.run(*inside, "ip", "-4", "neigh", "show").splitlines():
        address, _, dev, *rest = entry.split()
        if "lladdr" in rest:
            mac = rest[rest.index("lladdr") + 1]
            host.run(*inside, "ip", "neigh", "replace", address, "lladdr", mac, "dev", dev, "nud", "permanent")

    # Limit only the receiver's ingress. Its answers travel in the opposite direction.
    switch.run("tc", "qdisc", "replace", "dev", port, "root", "netem", "rate", "40kbit")
    try:
        start = time.monotonic()
        sizes.append(80_003)
        query(f"{INSERT} VALUES (1, 4, 'bytes', {sizes[-1]}, NULL)")
        delivered(sizes)
        assert time.monotonic() - start >= 15
    finally:
        switch.run("tc", "qdisc", "del", "dev", port, "root")

    start_long_flow()
    net.controller.stop(kill=True)
    net.start_controller()
    if namespace:
        net.ready()
    else:
        until(lambda: reconnected(net), "four reconnected nodes", timeout=REJOIN_TIMEOUT)
    assert count("NOT is_finished") == 1
    sizes.append(LONG)
    delivered(sizes)

    start_long_flow()
    start = time.monotonic()
    if namespace:
        supervisor, = children(net.launcher.process.pid)
        pids = children(supervisor)
        assert len(pids) == 4
        os.kill(int(pids[1]), signal.SIGKILL)
    else:
        net.nodes[1].stop(kill=True)
    sender.wait_for(lambda: b"Lossless transfer failed" in sender.log.read_bytes(),
                    "relay loss", timeout=15)
    assert time.monotonic() - start <= 15
    failures = [line for line in sender.log.read_text().splitlines() if "Lossless transfer failed" in line]
    assert len(failures) == 1 and "lost: {4}" in failures[0]
    assert count("start_time IS NOT NULL AND NOT is_finished AND finish_time IS NULL") == 1
    assert received_sizes(receiver, True) == sorted(sizes)
