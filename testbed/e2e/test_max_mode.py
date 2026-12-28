import hashlib
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from testbed.adapters import MAX_PORT, Nextmini
from testbed.e2e.test_nextmini import transfer
from testbed.e2e.test_restart_load import received_sizes
from testbed.lab import until


def open_files(net):
    return [len(os.listdir(f"/proc/{node.process.pid}/fd")) for node in net.nodes]


def exchange(net, server):
    """One short connection with a request and a reply."""
    with net.hosts[0].bind(net.address(0)) as client:
        client.settimeout(20)
        client.connect(server.getsockname())
        conn, _ = server.accept()
        with conn:
            conn.settimeout(20)
            client.sendall(b"ping")
            assert conn.recv(4) == b"ping"
            conn.sendall(b"pong")
            assert client.recv(4) == b"pong"


@pytest.mark.parametrize("size", [2, 3])
def test_short_connections_leave_no_open_sockets(size):
    with Nextmini("max", size) as net, net.hosts[-1].bind(net.address(-1)) as server:
        server.settimeout(20)
        server.listen(64)
        before = open_files(net)
        for _ in range(200):
            exchange(net, server)
        with ThreadPoolExecutor(max_workers=50) as pool:
            for result in [pool.submit(exchange, net, server) for _ in range(50)]:
                result.result()
        until(
            lambda: all(now <= start for now, start in zip(open_files(net), before)),
            f"open files to return to {before}, now {open_files(net)}",
            timeout=30,
        )


def test_an_unreachable_node_does_not_stop_flows_to_other_nodes():
    with Nextmini("max", 3, mesh=True) as net:
        net.hosts[2].run("ip", "link", "set", "eth0", "down")
        assert not net.hosts[0].ping(net.address(2))
        assert net.hosts[0].ping(net.address(1))
        with net.hosts[0].bind(net.address(0)) as client, net.hosts[1].bind(net.address(1)) as server:
            client.settimeout(5)
            server.listen()
            client.connect(server.getsockname())


def test_a_transfer_continues_after_its_relay_restarts():
    with Nextmini("max", 3) as net:
        # Both ends wait at the barrier with an open connection.
        barrier = Barrier(2)
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(transfer, net, barrier)
            until(lambda: barrier.n_waiting == 1, "the connection")
            net.restart_node(1)
            barrier.wait()
            result.result()


@pytest.mark.parametrize(("protocol", "listens"), [("tcp", False), ("max", True)])
def test_the_max_port_is_open_only_in_max_mode(protocol, listens):
    with Nextmini(protocol) as net:
        for host in net.hosts:
            assert bool(host.run("ss", "-Hlnt", "sport", "=", f":{MAX_PORT}")) == listens


def check_lossless_used_shared_links(net, max_node):
    def max_connections(host):
        return host.run("ss", "-Htn", "state", "established", "dport", "=", f":{net.max_port}")

    assert not any(max_connections(host) for host in net.hosts)
    # An ordinary flow from this same node must use the max port.
    assert net.hosts[max_node].ping(net.address(1))
    assert max_connections(net.hosts[max_node])


def test_max_receiver_completes_lossless_unicast(monkeypatch):
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setenv("RUST_LOG", "info,nextmini::node::session::receiver=debug")
    modes = ("normal", "normal", "max")
    with Nextmini("tcp", 3, modes=modes, flow_transport="lossless_unicast") as net:
        size = 8_500_001
        net.query(
            "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes) "
            f"VALUES (1, 3, 'bytes', {size})"
        )
        receiver = net.nodes[2]
        receiver.wait_for(lambda: received_sizes(receiver, True) == [size], "lossless delivery")
        net.controller.wait_for(
            lambda: net.query("SELECT count(*) FROM flows WHERE is_finished AND start_time IS NOT NULL") == "1",
            "sender finish",
        )
        check_lossless_used_shared_links(net, 2)


def test_max_source_delivers_lossless_over_two_trees(tmp_path):
    payload = tmp_path / "payload.bin"
    payload.write_bytes(os.urandom(8_500_001))
    digest = hashlib.sha256(payload.read_bytes()).digest()
    config = f"""num_packet_processors = 4
channel_backpressure = true
[lossless_runtime_config]
ready_grace_ms = 3000
session_mode = "fec"
fec_enabled = true
fec_default_tree_ids = [0, 1]
[integration_test]
enabled = true
case_name = "max_source"
group_label = "max_source"
source_node_id = 1
receiver_ids = [4, 5]
artifact_dir = "{tmp_path}"
payload_path = "{payload}"
block_size = 8500
[[integration_test.trees]]
tree_id = 0
edges = [[1, 2], [2, 4], [2, 5]]
[[integration_test.trees]]
tree_id = 1
edges = [[1, 3], [3, 4], [3, 5]]
"""
    modes = ("max", "normal", "normal", "normal", "normal")
    with Nextmini("tcp", 5, mesh=True, modes=modes, extra_node_config=config) as net:
        for name in ("source-1", "receiver-4", "receiver-5"):
            status = tmp_path / f"{name}.status"
            until(lambda: status.exists() and status.read_text().strip(), name, timeout=45)
            assert status.read_text().strip() == "ok", net.logs()
        for receiver in (4, 5):
            data = (tmp_path / f"receiver-{receiver}.bin").read_bytes()
            assert hashlib.sha256(data).digest() == digest
        check_lossless_used_shared_links(net, 0)
