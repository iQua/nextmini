import hashlib
import json
import os
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import combinations
from threading import Barrier

import pytest

from testbed.adapters import Nextmini
from testbed.lab import until

PROTOCOLS = ("tcp", "max", "udp", "quic", "quic-split", "wireguard", "wireguard-clear")
CASES = [(protocol, size) for protocol in PROTOCOLS for size in (2, 3)]


def nextmini(protocol, size):
    if protocol == "quic-split":
        return Nextmini("quic", size, split=True)
    return Nextmini(protocol, size)


@pytest.fixture(scope="module", params=CASES, ids=lambda p: f"{p[0]}-{p[1]}")
def network(request):
    with nextmini(*request.param) as net:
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


def transfer(net, barrier, sender=0, receiver=-1):
    payload = os.urandom(1024 * 1024)
    with (
        net.hosts[receiver].bind(net.address(receiver)) as dst,
        net.hosts[sender].bind(net.address(sender)) as src,
    ):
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


def test_timed_iperf_reports_all_four_streams_and_both_control_directions():
    with Nextmini("quic", 3) as net:
        src, dst, target = net.hosts[0], net.hosts[-1], net.address(-1)
        with dst.bind(target) as listener:
            port = str(listener.getsockname()[1])
        server = dst.start("iperf", "iperf3", "-s", "-1", "-B", target, "-p", port)
        server.wait_for(lambda: dst.run("ss", "-Hlnt", "sport", "=", f":{port}"), "iperf3")
        src.run("iperf3", "-c", target, "-p", port, "-P", "4", "-t", "3")
        assert server.process.wait(timeout=5) == 0, server.logs()
        counts = (
            "SELECT count(*), count(DISTINCT flow_id), "
            "count(*) FILTER (WHERE is_finished AND finish_time >= start_time) FROM app_flows"
        )
        net.controller.wait_for(lambda: net.query(counts) == "6|6|6", "all six flows to finish")


@pytest.mark.parametrize("modes", [("max", "max", "normal"), ("normal", "max", "max")], ids="-".join)
@pytest.mark.parametrize(("sender", "receiver"), [(0, 2), (2, 0)])
def test_max_relay_between_mixed_modes(modes, sender, receiver):
    with Nextmini("tcp", 3, modes=modes) as net:
        transfer(net, Barrier(1), sender, receiver)


def test_user_space_tcp(network):
    flow_id = int(network.query(
        "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes) "
        f"VALUES (1, {network.size}, 'bytes', 5000000) RETURNING id"
    ))
    receiver = network.nodes[-1]
    receiver.wait_for(
        lambda: "User-space TCP server received 5000000 bytes" in receiver.logs(),
        "user-space delivery",
    )
    network.controller.wait_for(
        lambda: network.query(f"SELECT is_finished FROM flows WHERE id = {flow_id}") == "t",
        "user-space completion",
    )


def test_parallel_tcp_checksums(network):
    barrier = Barrier(4)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(transfer, network, barrier) for _ in range(4)]
        for future in futures:
            future.result()


@pytest.mark.parametrize("split", [False, True], ids=["quic", "quic-split"])
def test_quic_relay_mixes_tcp_ping_and_fragmented_udp(split):
    with (
        Nextmini("quic", 3, split=split) as net,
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


@pytest.mark.parametrize("protocol", ["udp", "wireguard", "wireguard-clear"])
def test_only_relays_of_encrypted_wireguard_links_cannot_read_what_they_forward(protocol):
    record = """
import socket, sys
wire = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
wire.bind(("eth0", 0))
out = sys.stdout.buffer
out.write(b"recording")
while out.write(wire.recv(65535)):
    out.flush()
"""
    with (
        Nextmini(protocol, 4) as net,
        net.hosts[0].bind(net.address(0), socket.SOCK_DGRAM) as src,
        net.hosts[3].bind(net.address(3), socket.SOCK_DGRAM) as dst,
    ):
        relay = net.hosts[1].start("record", "python3", "-c", record)
        relay.wait_for(lambda: relay.log.read_bytes().startswith(b"recording"), "recorder")
        dst.settimeout(5)
        text, end = b"only for node 4".center(1200, b"."), os.urandom(32)
        src.sendto(text, dst.getsockname())
        assert dst.recvfrom(2048)[0] == text
        # This one goes past the nodes and shows that everything before it is recorded.
        with net.control.bind("192.0.2.254", socket.SOCK_DGRAM) as marker:
            marker.sendto(end, ("192.0.2.2", 9))
        relay.wait_for(lambda: end in relay.log.read_bytes(), "end of the recording")
        assert (text in relay.log.read_bytes()) == (protocol != "wireguard")
        for process in (net.controller, *net.nodes):
            warned = b"links run without encryption" in process.log.read_bytes()
            assert warned == (protocol == "wireguard-clear"), process.logs()
        assert f" mtu {1400 if protocol == 'udp' else 1280} " in net.hosts[0].run("ip", "link", "show", "nm0")


@pytest.mark.parametrize("protocol", ["wireguard", "wireguard-clear"])
def test_a_node_that_keeps_the_old_encryption_setting_is_cut_off(protocol):
    with Nextmini(protocol) as net:
        assert net.hosts[0].ping(net.address(1))
        port = re.search(r'public_network_port = "(\d+)"', (net.lab.path / "node2.toml").read_text())[1]
        config = net.lab.path / "config.toml"
        line, text = "wireguard_encryption = false\n", config.read_text()
        config.write_text(text.replace(line, "") if net.encryption else line + text)
        net.nodes[1].stop(kill=True)
        net.restart_controller()
        net.nodes[1] = net._node(1, port)
        old, new = net.nodes
        old.wait_for(lambda: "setting wireguard_encryption changed" in old.logs(), "refusal")
        assert not net.hosts[0].ping(net.address(1))
        new.wait_for(lambda: "not the same wireguard_encryption" in new.logs(), "dropped packets")


def test_a_wireguard_mtu_above_the_underlay_loses_only_large_packets_and_says_why():
    with Nextmini("wireguard", extra_node_config="mtu = 3000\n") as net:
        assert net.hosts[0].ping(net.address(1))
        with pytest.raises(RuntimeError):
            net.hosts[0].run("ping", "-c1", "-W1", "-s", "2000", net.address(1))
        assert "Failed to send a WireGuard message" in net.nodes[0].logs()
        assert net.hosts[0].ping(net.address(1))


@pytest.mark.parametrize(("protocol", "size"), CASES)
def test_killed_node_rejoins(protocol, size):
    with nextmini(protocol, size) as net:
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
    # Delayed links make simultaneous registrations and crossed dials easier to expose.
    with Nextmini("tcp", 10, mesh=True, delay_ms=10) as net:
        check_every_pair(net)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_second_run_with_new_node_ports_on_the_same_database(protocol):
    with nextmini(protocol, 2) as net:
        assert net.hosts[0].ping(net.address(-1))
        net.restart_with_new_node_ports()
        net.wait_ready()
        assert net.hosts[0].ping(net.address(-1))


def test_second_run_where_nodes_start_together_on_the_same_database():
    with Nextmini("tcp", 10, mesh=True, delay_ms=10) as net:
        net.restart_with_new_node_ports()
        net.wait_ready()
        check_every_pair(net)


@pytest.fixture(scope="module", params=CASES, ids=lambda p: f"{p[0]}-{p[1]}")
def restarted_controller(request):
    with nextmini(*request.param) as net:
        assert net.hosts[0].ping(net.address(-1))
        assert net.registrations() == net.size
        assert net.registered_ids() == list(range(1, net.size + 1))
        net.restart_controller()
        yield net


def test_controller_restart_preserves_node_rows(restarted_controller):
    net = restarted_controller
    assert net.registered_ids() == list(range(1, net.size + 1))


def ready_reports(node):
    # A ten-node mesh can push the initial report out of the log's 8 KiB tail.
    return node.log.read_bytes().count(b"Local topology ready on node")


def reconnected(net):
    # Established sockets alone can include a connection still waiting for StartUp.
    return net.registrations() == net.size and all(ready_reports(node) >= 2 for node in net.nodes)


def test_controller_restart_restores_registration(restarted_controller):
    net = restarted_controller
    expected = list(range(1, net.size + 1))
    until(lambda: reconnected(net), "nodes reconnecting to the new controller")
    assert all(node.running() for node in net.nodes)
    assert net.hosts[0].ping(net.address(-1))
    until(lambda: net.registered_ids() == expected, "all nodes registered")


@pytest.mark.parametrize("protocol", ["tcp", "quic", "wireguard"])
def test_invited_nodes_rejoin_after_restart_and_reset(protocol):
    with Nextmini(protocol, require_invite=True) as net:
        proof = net.invite.rsplit("-", 1)[1].encode()

        def check_pair():
            assert net.registered_ids() == [1, 2]
            transfer(net, Barrier(1))
            if any(proof in child.log.read_bytes() for child in [net.controller, *net.nodes]):
                pytest.fail("registration proof in logs")

        check_pair()
        with net.hosts[0].bind() as silent:
            silent.settimeout(3)
            silent.connect(("192.0.2.254", net.port))
            net.restart_node(1)
            check_pair()

        for args in [(), ("--reset-db",)]:
            before = [ready_reports(node) for node in net.nodes]
            net.restart_controller(*args)
            until(
                lambda: all(ready_reports(n) > last for n, last in zip(net.nodes, before)),
                "both invited nodes to reconnect",
            )
            check_pair()


def tcp_peers(host):
    # An unchanged address alone does not prove the same TCP socket survived.
    rows = host.run("ss", "-4HtnOe", "state", "established")
    for row in rows.splitlines():
        _, peer = re.findall(r"(\d+\.\d+\.\d+\.\d+):\d+", row)
        yield peer, re.search(r"\bino:(\d+)", row)[1]


def mesh_sockets(net):
    sockets = {}
    for local, host in zip(net.underlay, net.hosts):
        for peer, inode in tcp_peers(host):
            if peer in net.underlay:
                assert (local, peer) not in sockets, f"duplicate link {local} to {peer}"
                sockets[local, peer] = inode
    assert len(sockets) == net.size * (net.size - 1)
    return sockets


def test_controller_restart_keeps_mesh_sockets():
    with Nextmini("tcp", 10, mesh=True, delay_ms=10) as net:
        check_every_pair(net)
        before = mesh_sockets(net)
        net.restart_controller()
        # Wait until every node has handled its peer list, beyond the TCP handshake.
        until(
            lambda: reconnected(net),
            "all ten nodes applying the new controller's state",
        )
        assert net.registrations() == net.size
        assert net.registered_ids() == list(range(1, net.size + 1))
        check_every_pair(net)
        assert mesh_sockets(net) == before


def test_node_rejoins_once_and_starts_pending_flow_after_controller_cut():
    with Nextmini("tcp", 2) as net:
        def control_peers():
            return sorted(peer for peer, _ in tcp_peers(net.control) if peer in net.underlay)

        def filter_node(action):
            for chain, match in (("INPUT", "-s"), ("OUTPUT", "-d")):
                net.control.run("iptables", action, chain, match, net.underlay[0], "-j", "DROP")

        assert control_peers() == net.underlay
        filter_node("-A")
        # The first ping is immediate. The other 40 span the cut, including both timeouts.
        ping = net.hosts[0].start(
            "cut-ping", "ping", "-nq", "-c41", "-i1", "-W1", "-w50", net.address(1)
        )
        net.controller.wait_for(
            lambda: "Connection closed for node 1." in net.controller.logs(),
            "controller releasing the silent node",
            timeout=35,
        )
        flow_id = int(net.query(
            "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes) "
            "VALUES (1, 2, 'bytes', 1000000) RETURNING id"
        ))
        assert ping.process.wait(timeout=50) == 0, ping.logs()
        assert "41 packets transmitted, 41 received" in ping.logs()
        assert control_peers() == net.underlay[1:]
        assert [peer for peer, _ in tcp_peers(net.hosts[0])] == net.underlay[1:]
        assert net.query(f"SELECT start_time IS NULL FROM flows WHERE id = {flow_id}") == "t"

        restored_ms = time.time_ns() // 1_000_000
        filter_node("-D")
        net.controller.wait_for(
            lambda: net.query(f"SELECT is_finished FROM flows WHERE id = {flow_id}") == "t",
            "completion of the flow inserted during the cut",
        )
        assert int(net.query(f"SELECT start_time FROM flows WHERE id = {flow_id}")) >= restored_ms
        assert control_peers() == net.underlay
        assert net.registered_ids() == [1, 2]
        assert [ready_reports(node) for node in net.nodes] == [2, 1]
