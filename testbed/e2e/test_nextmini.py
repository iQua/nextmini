import hashlib
import json
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from itertools import combinations
from threading import Barrier

import pytest

from testbed.adapters import Nextmini
from testbed.lab import until

CASES = [(protocol, size) for protocol in ("tcp", "max", "udp", "quic") for size in (2, 3)]


@pytest.fixture(scope="module", params=CASES, ids=lambda p: f"{p[0]}-{p[1]}")
def network(request):
    with Nextmini(*request.param) as net:
        yield net


def test_ping(network):
    for src, dst in ((0, -1), (-1, 0)):
        assert network.hosts[src].ping(network.address(dst)), network.logs()


def test_udp(network):
    payload = os.urandom(1200)
    with (
        network.hosts[0].bind(network.address(0), socket.SOCK_DGRAM) as src,
        network.hosts[-1].bind(network.address(-1), socket.SOCK_DGRAM) as dst,
    ):
        src.settimeout(3)
        dst.settimeout(3)
        src.sendto(payload, dst.getsockname())
        assert dst.recvfrom(2048) == (payload, src.getsockname())
        dst.sendto(payload, src.getsockname())
        assert src.recvfrom(2048) == (payload, dst.getsockname())


def transfer(net, barrier):
    payload = os.urandom(1024 * 1024)
    with net.hosts[-1].bind(net.address(-1)) as dst, net.hosts[0].bind(net.address(0)) as src:
        dst.settimeout(10)
        src.settimeout(10)
        dst.listen()
        src.connect(dst.getsockname())
        conn, peer = dst.accept()
        with conn:
            conn.settimeout(10)
            assert peer == src.getsockname()
            barrier.wait(timeout=10)
            with ThreadPoolExecutor(max_workers=1) as pool:
                sent = pool.submit(src.sendall, payload)
                digest = hashlib.sha256()
                received = 0
                while received < len(payload):
                    data = conn.recv(65536)
                    assert data, f"unexpected EOF at {received}"
                    digest.update(data)
                    received += len(data)
                sent.result()
            assert digest.digest() == hashlib.sha256(payload).digest()


def test_tcp_checksum(network):
    transfer(network, Barrier(1))


def test_user_space_tcp(network):
    def query(sql):
        return network.control.run(
            "psql", "-h", "127.0.0.1", "-p", str(network.db_port), "-U", "postgres", "-qAtc", sql
        )

    flow_id = int(query(
        "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes) "
        f"VALUES (1, {network.size}, 'bytes', 5000000) RETURNING id"
    ))
    receiver = network.nodes[-1]
    receiver.wait_for(
        lambda: "User-space TCP server received 5000000 bytes" in receiver.logs(),
        "user-space delivery",
    )
    network.controller.wait_for(
        lambda: query(f"SELECT is_finished FROM flows WHERE id = {flow_id}") == "t",
        "user-space completion",
    )


def test_parallel_tcp_checksums(network):
    barrier = Barrier(4)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(transfer, network, barrier) for _ in range(4)]
        for future in futures:
            future.result()


def test_quic_relay_mixes_tcp_ping_and_fragmented_udp():
    with (
        Nextmini("quic", 3) as net,
        net.hosts[0].bind(net.address(0), socket.SOCK_DGRAM) as src,
        net.hosts[1].bind(net.address(1), socket.SOCK_DGRAM) as relay,
        net.hosts[2].bind(net.address(2), socket.SOCK_DGRAM) as dst,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        def reassembled():
            stats = net.hosts[2].run("nstat", "-aszj", "IpReasmOKs")
            return json.loads(stats)["kernel"]["IpReasmOKs"]

        for sock in (src, relay, dst):
            sock.settimeout(3)
        src.setsockopt(socket.IPPROTO_IP, 10, 0)  # Linux IP_MTU_DISCOVER = IP_PMTUDISC_DONT
        large, small = os.urandom(4096), os.urandom(1200)
        before = reassembled()
        start = Barrier(2)
        tcp = pool.submit(transfer, net, start)
        start.wait(timeout=10)

        # The relay forwards the fragments and sends its own datagram on the same link.
        src.sendto(large, dst.getsockname())
        relay.sendto(small, dst.getsockname())
        assert net.hosts[0].ping(net.address(2)), net.logs()
        assert {dst.recvfrom(65535) for _ in range(2)} == {
            (large, src.getsockname()),
            (small, relay.getsockname()),
        }
        assert reassembled() > before
        tcp.result()


@pytest.mark.parametrize(("protocol", "size"), CASES)
def test_killed_node_rejoins(protocol, size):
    with Nextmini(protocol, size) as net:
        assert net.hosts[0].ping(net.address(-1))
        net.restart_node(1)  # destination in a pair, only transit node in a chain
        until(lambda: net.hosts[0].ping(net.address(-1)), "ping after node restart", timeout=10)
        transfer(net, Barrier(1))


def check_every_pair(net):
    def answers(pair):
        src, dst = pair
        return any(net.hosts[src].ping(net.address(dst)) for _ in range(3))

    pairs = list(combinations(range(net.size), 2))
    with ThreadPoolExecutor(max_workers=8) as pool:
        dead = [(i + 1, j + 1) for (i, j), ok in zip(pairs, pool.map(answers, pairs)) if not ok]
    assert not dead, f"{len(dead)} of {len(pairs)} node pairs lost their link: {dead}"


def test_nodes_that_start_together_all_reach_each_other():
    # Neighbours that register together both dial. The delay lets the dials cross.
    with Nextmini("tcp", 10, mesh=True, delay_ms=10) as net:
        check_every_pair(net)


@pytest.mark.parametrize("protocol", ["tcp", "max", "udp", "quic"])
def test_second_run_with_new_node_ports_on_the_same_database(protocol):
    with Nextmini(protocol, 2) as net:
        assert net.hosts[0].ping(net.address(-1))
        net.restart_with_new_node_ports()
        net.wait_ready()
        assert net.hosts[0].ping(net.address(-1))


def test_second_run_where_nodes_start_together_on_the_same_database():
    with Nextmini("tcp", 10, mesh=True, delay_ms=10) as net:
        net.restart_with_new_node_ports()
        net.wait_ready()
        check_every_pair(net)


class NoReconnections(AssertionError):
    pass


@pytest.fixture(scope="module", params=CASES, ids=lambda p: f"{p[0]}-{p[1]}")
def restarted_controller(request):
    with Nextmini(*request.param) as net:
        assert net.hosts[0].ping(net.address(-1))
        assert net.registrations() == net.size
        assert net.registered_ids() == list(range(1, net.size + 1))
        net.restart_controller()
        yield net


def test_controller_restart_preserves_node_rows(restarted_controller):
    net = restarted_controller
    assert net.registered_ids() == list(range(1, net.size + 1))


@pytest.mark.xfail(
    strict=True,
    raises=NoReconnections,
    reason="Ping survives controller restart, but after 15 s no node has reconnected",
)
def test_controller_restart_restores_registration(restarted_controller):
    net = restarted_controller
    expected = list(range(1, net.size + 1))
    try:
        until(lambda: net.registrations() == net.size, "nodes reconnecting to the new controller")
    except TimeoutError:
        assert all(node.running() for node in net.nodes)
        assert net.hosts[0].ping(net.address(-1))
        if net.registrations() == 0 and net.registered_ids() == expected:
            raise NoReconnections(
                f"{net.protocol}: ping works after 15 s, but 0/{net.size} control sessions"
            ) from None
        raise
    assert net.hosts[0].ping(net.address(-1))
    until(lambda: net.registered_ids() == expected, "all nodes registered")
