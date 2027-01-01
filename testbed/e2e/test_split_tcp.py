import errno
import hashlib
import os
import re
import select
import socket
import struct
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path

import pytest

from testbed.adapters import MAX_PORT, Nextmini
from testbed.lab import until


@pytest.fixture(scope="module", params=[("quic", 2), ("quic", 3), ("wireguard", 3)],
                ids=lambda p: f"{p[0]}-{p[1]}")
def network(request):
    with Nextmini(*request.param, split=True, flow_transport="lossless_unicast") as net:
        yield net


def read_exact(sock, n):
    data = bytearray()
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        assert chunk, f"EOF after {len(data)} of {n} bytes"
        data.extend(chunk)
    return data


def connect(net, client, address):
    client.settimeout(12)
    client.connect(("127.0.0.1", net.max_port))
    client.sendall(b"\x05\x01\x00")
    assert read_exact(client, 2) == b"\x05\x00"
    ip, port = address
    client.sendall(struct.pack("!BBBB4sH", 5, 1, 0, 1, socket.inet_aton(ip), port))
    reply = read_exact(client, 10)
    assert reply == bytes([5, reply[1], 0, 1, 0, 0, 0, 0, 0, 0])
    return reply[1]


@contextmanager
def pair(net, *, slow=False):
    with net.hosts[-1].bind(net.address(-1)) as listener, net.hosts[0].bind("127.0.0.1") as client:
        if slow:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
        listener.settimeout(12)
        listener.listen()
        assert connect(net, client, listener.getsockname()) == 0
        server, peer = listener.accept()
        with server:
            assert peer[0] == net.address(-1)
            server.settimeout(12)
            yield client, server


def exchange(client, server):
    client.sendall(b"ping")
    assert read_exact(server, 4) == b"ping"
    server.sendall(b"pong")
    assert read_exact(client, 4) == b"pong"


def test_only_the_configured_node_listens_for_local_clients(network):
    for i, host in enumerate(network.hosts):
        port = f":{network.max_port}"
        assert host.run("ss", "-Hlnu", "sport", "=", port)
        tcp = host.run("ss", "-Hlnt", "sport", "=", port)
        if i == 0:
            assert f"127.0.0.1{port}" in tcp
        else:
            assert not tcp


@pytest.mark.parametrize("count", [1, 10])
def test_checksums_in_both_directions(network, count):
    with ExitStack() as stack, ThreadPoolExecutor(max_workers=count) as pool:
        pairs = [stack.enter_context(pair(network)) for _ in range(count)]
        for src, dst in [(0, 1), (1, 0)]:
            payloads = [os.urandom(1024 * 1024 + i) for i in range(count)]
            sends = [pool.submit(p[src].sendall, data) for p, data in zip(pairs, payloads)]
            for p, data, sent in zip(pairs, payloads, sends):
                received = read_exact(p[dst], len(data))
                sent.result()
                p[src].shutdown(socket.SHUT_WR)
                assert p[dst].recv(1) == b""
                assert hashlib.sha256(received).digest() == hashlib.sha256(data).digest()


@pytest.mark.parametrize("reverse", [False, True])
def test_half_close_preserves_the_reply(network, reverse):
    with pair(network) as (a, b):
        if reverse:
            a, b = b, a
        payload = os.urandom(128 * 1024 + 1)
        a.sendall(payload)
        a.shutdown(socket.SHUT_WR)
        assert read_exact(b, len(payload)) == payload
        assert b.recv(1) == b""
        b.sendall(b"ack")
        b.shutdown(socket.SHUT_WR)
        assert read_exact(a, 3) == b"ack"
        assert a.recv(1) == b""


@pytest.mark.parametrize("reverse", [False, True])
def test_reset_only_breaks_its_own_stream(network, reverse):
    with pair(network) as (a, b), pair(network) as other:
        if reverse:
            a, b = b, a
        exchange(a, b)
        a.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        a.close()
        with pytest.raises(ConnectionResetError):
            b.recv(1)
        exchange(*other)


def test_cancelled_downloads_release_their_stream_slots(network):
    # More than one send can hand over, so data is still queued when the client cancels.
    payload = b"x" * (4 * 1024 * 1024)
    for _ in range(512):
        with pair(network) as (client, server):
            # Cancel while data is still queued, then wait for the reset before starting another.
            server.setblocking(False)
            assert server.send(payload) > 1
            assert client.recv(1) == b"x"
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            client.close()
            server.settimeout(3)
            with pytest.raises(ConnectionResetError):
                server.recv(1)
    with pair(network) as fresh:
        exchange(*fresh)


def test_proxy_reports_refusal_and_rejects_nonvirtual_addresses(network):
    # A bound socket without listen() reserves a port that will refuse the connection.
    with network.hosts[-1].bind(network.address(-1)) as bound:
        with network.hosts[0].bind("127.0.0.1") as client:
            assert connect(network, client, bound.getsockname()) == 5
        with network.hosts[0].bind("127.0.0.1") as client:
            assert connect(network, client, ("127.0.0.1", network.max_port)) == 2


def test_stalled_reader_leaves_other_flows_transfers_and_the_tunnel_running(network):
    with pair(network, slow=True) as (src, stalled):
        src.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 128 * 1024)
        src.setblocking(False)
        payload = memoryview(os.urandom(12 * 1024 * 1024))
        sent = 0
        while sent < len(payload) and select.select([], [src], [], 0.5)[1]:
            sent += src.send(payload[sent:])
        assert 0 < sent < len(payload)
        with pair(network) as other:
            exchange(*other)
        assert network.hosts[0].ping(network.address(-1))
        network.query("INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes) "
                      f"VALUES (1, {network.size}, 'bytes', 50000000)")
        until(lambda: network.query("SELECT is_finished FROM flows") == "t", "transfer beside a stalled flow")
        src.shutdown(socket.SHUT_WR)
        assert read_exact(stalled, sent) == payload[:sent]
        assert stalled.recv(1) == b""


@pytest.mark.parametrize("broken", [0, 1], ids=["sender", "reader"])
def test_breaking_a_stalled_flow_leaves_its_neighbour_running(network, broken):
    with pair(network) as other, pair(network, slow=True) as ends:
        exchange(*other)
        src = ends[0]
        src.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 128 * 1024)
        src.setblocking(False)
        payload = memoryview(bytes(8 * 1024 * 1024))
        sent = 0
        while sent < len(payload) and select.select([], [src], [], 0.5)[1]:
            sent += src.send(payload[sent:])
        assert 0 < sent < len(payload)
        ends[broken].setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        ends[broken].close()
        remote = ends[1 - broken]
        remote.settimeout(6)
        if broken == 0:
            # The first node notices the lost client when it delivers a reply.
            remote.sendall(b"reply")
        exchange(*other)
        # The queued data may arrive first, but never a normal end.
        with pytest.raises(ConnectionResetError):
            while remote.recv(65536):
                pass
        exchange(*other)


@pytest.mark.parametrize("size", [2, 3])
@pytest.mark.parametrize("kill", [False, True], ids=["sigterm", "sigkill"])
@pytest.mark.parametrize("node", [-1, 0], ids=["upload", "download"])
def test_endpoint_death_resets_the_receiving_application(size, kill, node):
    with Nextmini("quic", size, split=True) as net, pair(net) as (client, server):
        sender, receiver = (client, server) if node == -1 else (server, client)
        prefix = b"incomplete transfer"
        sender.sendall(prefix)
        assert read_exact(receiver, len(prefix)) == prefix
        net.nodes[node].stop(kill=kill)
        with pytest.raises(ConnectionResetError):
            receiver.recv(1)


@pytest.mark.parametrize("protocol", ["quic", "wireguard"])
def test_relay_death_resets_both_ends_then_a_new_flow_works(protocol):
    with Nextmini(protocol, 3, split=True) as net:
        with pair(net) as endpoints:
            exchange(*endpoints)
            deadline = time.monotonic() + 35
            net.nodes[1].stop(kill=True)
            for sock in endpoints:
                remaining = deadline - time.monotonic()
                assert remaining > 0
                sock.settimeout(remaining)
                with pytest.raises(ConnectionResetError):
                    sock.recv(1)
        net.restart_node(1)
        with pair(net) as fresh:
            exchange(*fresh)


@pytest.mark.parametrize("protocol", ["quic", "wireguard"])
def test_restarting_a_relay_at_the_same_address_replaces_the_old_dial(protocol):
    with Nextmini(protocol, 3, split=True) as net, pair(net) as old:
        exchange(*old)
        address = "SELECT private_network_addr FROM nodes WHERE id = 2"
        before = net.query(address)
        # Rejoin while the old connection is still within its idle timeout.
        net.restart_node(1, port=int(before.rsplit(":", 1)[1]))
        assert net.query(address) == before
        with pair(net) as fresh:
            exchange(*fresh)


def test_forgotten_connection_survives_one_lost_fin_ack(monkeypatch):
    from testbed.e2e.test_nextmini import reconnected

    monkeypatch.setenv("RUST_LOG", "info,nextmini::node::network::flow_stream=debug")
    with Nextmini("quic", 2, split=True, delay_ms=25) as net, pair(net) as (client, server):
        exchange(client, server)
        net.restart_controller()
        net.controller.wait_for(lambda: reconnected(net), "reannounced neighbor")
        client.shutdown(socket.SHUT_WR)
        assert server.recv(1) == b""

        # Drop the first ACK for the server's FIN, then allow retransmissions.
        host = net.hosts[0]
        host.run(
            "iptables", "-I", "OUTPUT", "-p", "udp", "--dport", str(net.max_port),
            "-m", "limit", "--limit", "1/minute", "--limit-burst", "1", "-j", "DROP",
        )
        server.shutdown(socket.SHUT_WR)
        assert client.recv(1) == b""
        last = net.nodes[-1]
        last.wait_for(lambda: "Split TCP flow ended" in last.logs(), "last node's final ACK")
        rules = host.run("iptables", "-nvxL", "OUTPUT").splitlines()
        assert [line.split()[0] for line in rules if "DROP" in line] == ["1"]
        assert "both directions finished" in last.logs()


def test_idle_flow_outlives_the_quic_idle_timeout():
    with Nextmini("quic", 3, split=True) as net, pair(net) as endpoints:
        exchange(*endpoints)
        # Neither application sends data for longer than the 30-second idle timeout.
        assert not select.select(endpoints, [], [], 35)[0]
        exchange(*endpoints)


@pytest.mark.parametrize("size", [2, 3])
def test_existing_and_new_flows_work_without_the_controller(size):
    with Nextmini("quic", size, split=True) as net, pair(net) as running:
        exchange(*running)
        net.controller.stop(kill=True)
        with pair(net) as fresh:
            exchange(*running)
            exchange(*fresh)


def check_reports(net, src, dst, src_port, dst_port, size):
    src_ip = socket.inet_aton(net.address(src - 1))
    dst_ip = socket.inet_aton(net.address(dst - 1))
    flow_id = struct.pack("!4s4sHH4x", src_ip, dst_ip, src_port, dst_port).hex()
    step = 1 if src < dst else -1
    hops = {f"{i}|{i + step}" for i in range(src, dst, step)}

    def complete():
        rows = net.query(f"""
            SELECT m.local_node_id, m.remote_node_id
            FROM app_flows a
            JOIN routes USING (route_id, src_node_id, dst_node_id)
            JOIN metrics m ON m.flow_id = a.flow_id
            WHERE a.flow_id = decode('{flow_id}', 'hex')
              AND a.src_node_id = {src} AND a.dst_node_id = {dst}
              AND a.is_finished AND a.finish_time >= a.start_time
            GROUP BY m.local_node_id, m.remote_node_id
            HAVING SUM(m.bytes) >= {size}
        """)
        return set(rows.splitlines()) == hops

    net.controller.wait_for(complete, f"finished flow {flow_id} with a route and bytes on {hops}")


def test_reports_keep_the_virtual_source_and_count_each_hop(network):
    with pair(network) as (client, server):
        src_port = client.getsockname()[1]
        dst_port = server.getsockname()[1]
        request, response = os.urandom(100003), os.urandom(70001)
        for sender, receiver, data in [(client, server, request), (server, client, response)]:
            sender.sendall(data)
            sender.shutdown(socket.SHUT_WR)
            assert read_exact(receiver, len(data)) == data
            assert receiver.recv(1) == b""
    check_reports(network, 1, network.size, src_port, dst_port, len(request))
    check_reports(network, network.size, 1, dst_port, src_port, len(response))


@pytest.mark.parametrize(("protocol", "size"), [("quic", 2), ("quic", 3), ("wireguard", 3)])
def test_ports_that_are_off_add_no_sockets_or_threads(protocol, size, monkeypatch):
    monkeypatch.setenv("TOKIO_WORKER_THREADS", "2")
    with Nextmini(protocol, size, transfer_port=0) as net:
        for i, (host, node) in enumerate(zip(net.hosts, net.nodes)):
            assert not host.run("ss", "-Hlnut", "sport", "=", f":{MAX_PORT}")
            tasks = Path(f"/proc/{node.process.pid}/task")
            names = [path.read_text().strip() for path in tasks.glob("*/comm")]
            dials = protocol == "quic" and i > 0
            assert len(host.run("ss", "-Hlnu").splitlines()) == 1 + dials
            # Main, two Tokio workers, TUN, one thread for WireGuard or a QUIC listener, and
            # on QUIC links a dial to the preceding node.
            assert 0 < len(names) <= 5 + dials, names
            assert "quic-flow" not in names


RESET = struct.pack("ii", 1, 0)


@pytest.fixture(scope="module", params=[("quic", 2), ("quic", 3), ("wireguard", 3)],
                ids=lambda p: f"{p[0]}-{p[1]}")
def everywhere(request):
    """Every node splits the connections of its programs, which know nothing of a proxy."""
    with Nextmini(*request.param, split="all") as net:
        yield net


def is_split(source, client):
    """Linux ends a split connection at a second socket of the same node, which sees the server's
    address and the port of the program."""
    ip, _ = client.getpeername()
    port = client.getsockname()[1]
    return bool(source.run("ss", "-Htn", "src", client.getsockname()[0], "dst", ip, "dport", "=", f":{port}"))


def accept_from(listener, client):
    """Skips a split connection that came too late and has ended, and returns the one that lives."""
    client.sendall(b"hello")
    while True:
        server, peer = listener.accept()
        server.settimeout(12)
        try:
            if read_exact(server, 5) == b"hello":
                # A reset at the end frees the port for the next connection.
                server.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, RESET)
                return server, peer
        except (AssertionError, ConnectionResetError):
            server.close()


@contextmanager
def connection(net, source=0, target=-1, *, split=True, within=0.9, port=0, source_port=0, seen=None):
    """A program connects without a proxy. Checks the way, the time and the address that the server sees."""
    with (
        net.hosts[target].bind(net.address(target), port=port) as listener,
        net.hosts[source].bind(port=source_port) as client,
    ):
        for sock in (listener, client):
            sock.settimeout(12)
        listener.listen()
        started = time.monotonic()
        client.connect(listener.getsockname())
        took = time.monotonic() - started
        assert took < within, f"connected after {took:.2f} s"
        server, peer = accept_from(listener, client)
        with server:
            assert is_split(net.hosts[source], client) == split
            assert client.getpeername() == server.getsockname()
            assert peer == client.getsockname() if seen is None else peer[0] == seen
            yield client, server


@contextmanager
def dropping(host, *rule, answer=("DROP",)):
    """Drops what matches the rule, like a firewall, or answers it."""
    host.run("iptables", "-I", *rule, "-j", *answer)
    try:
        yield
    finally:
        host.run("iptables", "-D", *rule, "-j", *answer)


@pytest.mark.parametrize(("source", "target"), [(0, -1), (-1, 0)], ids=["forth", "back"])
def test_large_data_passes_both_ways_and_each_side_can_end_first(everywhere, source, target):
    with connection(everywhere, source, target) as ends, ThreadPoolExecutor(2) as pool:
        data = [os.urandom(8 * 1024 * 1024 + i) for i in range(2)]
        sends = [pool.submit(end.sendall, block) for end, block in zip(ends, data)]
        for end, block in zip(reversed(ends), data):
            assert hashlib.sha256(read_exact(end, len(block))).digest() == hashlib.sha256(block).digest()
        for send in sends:
            send.result()
    for first in (0, 1):
        with connection(everywhere, source, target) as ends:
            a, b = ends[first], ends[1 - first]
            a.sendall(b"question")
            a.shutdown(socket.SHUT_WR)
            assert read_exact(b, 8) == b"question" and b.recv(1) == b""
            b.sendall(b"x" * 300_000)
            b.shutdown(socket.SHUT_WR)
            assert len(read_exact(a, 300_000)) == 300_000 and a.recv(1) == b""


@pytest.mark.parametrize("reverse", [False, True])
def test_a_reset_reaches_the_other_program_and_no_other_connection(everywhere, reverse):
    with connection(everywhere) as (a, b), connection(everywhere) as other:
        if reverse:
            a, b = b, a
        exchange(a, b)
        a.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, RESET)
        a.close()
        with pytest.raises(ConnectionResetError):
            b.recv(1)
        exchange(*other)


def test_the_same_two_ports_can_connect_again_at_once(everywhere):
    # An entry that outlives its connection would catch or refuse the next one.
    client_port, server_port = (everywhere.hosts[i].port() for i in (0, -1))
    for _ in range(20):
        with connection(everywhere, port=server_port, source_port=client_port) as (client, server):
            exchange(client, server)
            for end in (server, client):
                end.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, RESET)
            # The program hears of the reset before it uses its port again.
            server.close()
            with pytest.raises(ConnectionResetError):
                client.recv(1)


def test_a_connection_that_meets_the_remains_of_an_old_one_is_split_too(everywhere):
    first, last = everywhere.hosts[0], everywhere.hosts[-1]
    source = first.port()
    with ExitStack() as stack:
        listeners = [stack.enter_context(last.bind(everywhere.address(-1), port=last.port())) for _ in range(2)]
        for listener in listeners:
            listener.settimeout(5)
            listener.listen()
        for listener in 10 * listeners:
            with first.bind(port=source) as client:
                client.settimeout(5)
                client.connect(listener.getsockname())
                server, peer = listener.accept()
                with server:
                    assert peer == client.getsockname() and is_split(first, client)
                    exchange(client, server)
                # As with HTTP/1.0, the server closes first. Linux remembers the connection for a minute.
                assert client.recv(1) == b""
            until(lambda: not first.run("ss", "-Htan", "sport", "=", f":{source}"), "the free port")


def test_a_closed_port_that_the_node_gets_for_itself_does_not_stop_it(everywhere):
    last = everywhere.hosts[-1]
    setting = "/proc/sys/net/ipv4/ip_local_port_range"
    before = last.run("cat", setting)
    port = 40001
    # The last node dials from a port that Linux chooses. Now there is only the one that the program asks for.
    last.run("sh", "-c", f"echo {port} {port} > {setting}")
    try:
        with everywhere.hosts[0].bind() as client, pytest.raises(ConnectionRefusedError):
            client.settimeout(5)
            client.connect((everywhere.address(-1), port))
    finally:
        last.run("sh", "-c", f"echo {before} > {setting}")
    assert last.ping(everywhere.address(0))
    with connection(everywhere) as ends:
        exchange(*ends)


def test_a_refusal_comes_from_the_server_and_is_not_remembered(everywhere):
    with everywhere.hosts[-1].bind(everywhere.address(-1)) as closed:
        port = closed.getsockname()[1]
        for _ in range(2):
            with everywhere.hosts[0].bind() as client, pytest.raises(ConnectionRefusedError):
                client.settimeout(0.9)
                client.connect(closed.getsockname())
    with connection(everywhere, port=port) as ends:
        exchange(*ends)


def test_a_server_that_does_not_answer_is_left_to_the_tunnel_for_a_minute(everywhere):
    last = everywhere.hosts[-1]
    port = last.port()
    with dropping(last, "INPUT", "-p", "tcp", "--dport", str(port)), everywhere.hosts[0].bind() as client:
        client.settimeout(3)
        with pytest.raises(TimeoutError):
            client.connect((everywhere.address(-1), port))
    with connection(everywhere, port=port, split=False) as ends:
        exchange(*ends)
    # That says nothing about another server on the same node.
    with connection(everywhere) as ends:
        exchange(*ends)


def test_without_a_split_path_the_tunnel_carries_the_connection(everywhere):
    port = everywhere.hosts[-1].port()
    # New streams get no answer, and the links go on.
    with dropping(everywhere.hosts[-1], "INPUT", "-p", "udp", "--dport", str(everywhere.max_port)):
        with connection(everywhere, port=port, split=False, within=2.5) as ends:
            exchange(*ends)
        with connection(everywhere, port=port, split=False, within=0.5) as ends:
            exchange(*ends)


@pytest.mark.parametrize("late", ["the server answers the last node too late", "the last node's answer is lost"])
def test_after_a_late_answer_the_same_connection_works_in_the_tunnel(everywhere, late):
    last = everywhere.hosts[-1]
    port = last.port()
    # The links between the nodes for split streams are open now.
    with connection(everywhere, port=port) as ends:
        exchange(*ends)
    port = last.port()
    with last.bind(everywhere.address(-1), port=port) as listener, everywhere.hosts[0].bind() as client:
        listener.listen()
        listener.settimeout(5)
        client.settimeout(5)
        rule = ("OUTPUT", "-p", "udp", "--sport", str(everywhere.max_port))
        if "server" in late:
            # The last node never gets through. Only the program's own packets have this mark.
            client.setsockopt(socket.IPPROTO_IP, socket.IP_TOS, 0x10)
            rule = ("INPUT", "-i", "nm0", "-p", "tcp", "--syn", "--dport", str(port),
                    "-m", "tos", "!", "--tos", "0x10")
        with dropping(last, *rule):
            started = time.monotonic()
            client.connect((everywhere.address(-1), port))
            took = time.monotonic() - started
            # TCP sends a SYN again after a second, in case one overtakes the end of the stream.
            assert 0.9 < took < 2.5, f"connected after {took:.2f} s"
            assert not is_split(everywhere.hosts[0], client)
            server, peer = accept_from(listener, client)
            with server:
                assert peer == client.getsockname()
                exchange(client, server)


@pytest.mark.parametrize("answer", [("DROP",), ("REJECT", "--reject-with", "tcp-reset")], ids=["drops", "resets"])
def test_a_firewall_that_stops_new_connections_does_not_stop_a_program(everywhere, answer):
    port = everywhere.hosts[-1].port()
    with dropping(everywhere.hosts[0], "INPUT", "-i", "nm0", "-p", "tcp", "--syn", answer=answer):
        with connection(everywhere, port=port, split=False, within=4) as ends:
            exchange(*ends)
        with connection(everywhere, port=port, split=False, within=0.5) as ends:
            exchange(*ends)


def test_ping_and_udp_keep_using_the_tunnel(everywhere):
    target = everywhere.address(-1)
    assert everywhere.hosts[0].ping(target)
    with (
        everywhere.hosts[-1].bind(target, socket.SOCK_DGRAM) as server,
        everywhere.hosts[0].bind(kind=socket.SOCK_DGRAM) as client,
    ):
        for sock in (server, client):
            sock.settimeout(5)
        client.sendto(b"x" * 1200, server.getsockname())
        data, peer = server.recvfrom(2000)
        server.sendto(data, peer)
        assert client.recv(2000) == data and peer[0] == everywhere.address(0)


def test_the_listener_serves_nobody_else(everywhere):
    (line,) = [l for l in everywhere.hosts[0].run("ss", "-Hlnt").splitlines() if everywhere.address(0) in l]
    port = int(re.search(rf"{re.escape(everywhere.address(0))}:(\d+)", line)[1])
    for host in everywhere.hosts:
        with host.bind() as stranger:
            stranger.settimeout(5)
            try:
                stranger.connect((everywhere.address(0), port))
                assert stranger.recv(1) == b""
            except OSError as error:
                assert error.errno in (errno.ECONNRESET, errno.ECONNREFUSED)
    with connection(everywhere) as ends:
        exchange(*ends)


@pytest.mark.parametrize("node", [1, 2], ids=["relay", "last"])
def test_a_node_that_dies_resets_the_programs_that_are_left(node):
    with Nextmini("quic", 3, split="all") as net, connection(net) as (client, server):
        exchange(client, server)
        net.nodes[node].stop(kill=True)
        for end in (client, server) if node == 1 else (client,):
            end.settimeout(35)
            with pytest.raises(ConnectionResetError):
                end.recv(1)


def test_a_last_node_without_the_setting_shows_its_own_address():
    with Nextmini("quic", 2, split={1: "all"}) as net:
        with connection(net, seen=net.address(1)) as ends:
            exchange(*ends)
        # The programs on node 2 use the tunnel, and their peer on node 1 answers there.
        with connection(net, 1, 0, split=False) as ends:
            exchange(*ends)


def test_the_controller_warns_and_the_node_refuses_what_cannot_work():
    with Nextmini("wireguard", 2, split="all") as net:
        log = net.controller.log.read_text()
        assert log.count("Relays can read the TCP connections") == 1
        assert "Rates, queues and weights" not in log
    with pytest.raises(RuntimeError, match="Set num_tun_queues = 1 here"):
        with Nextmini("quic", 2, split="all", extra_node_config="num_tun_queues = 2\n"):
            pass
