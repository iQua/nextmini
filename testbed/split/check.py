"""Run explicitly with pytest inside the isolated testbed image. See devel/testbed.md."""

import json
import os
import select
import socket
import struct
from contextlib import ExitStack, closing

import pytest

from testbed.lab import until
from testbed.split import Split, read_exact


@pytest.fixture(
    scope="module",
    ids=lambda arg: f"{arg[0]}-{arg[1]}",
    params=[("socks", 2), ("socks", 3), ("redirect", 2), ("redirect", 3)],
)
def network(request):
    with Split(*request.param) as net:
        yield net


@pytest.mark.parametrize("reverse", [False, True])
def test_half_close_still_carries_the_reply(network, reverse):
    with ExitStack() as stack:
        a, b = network.pair(stack)
        if reverse:
            a, b = b, a
        payload = os.urandom(128 * 1024)
        a.sendall(payload)
        a.shutdown(socket.SHUT_WR)
        assert read_exact(b, len(payload)) == payload
        assert b.recv(1) == b""
        b.sendall(b"ack")
        b.shutdown(socket.SHUT_WR)
        assert read_exact(a, 3) == b"ack"
        assert a.recv(1) == b""


@pytest.mark.parametrize("reverse", [False, True])
def test_reset_is_visible_and_only_breaks_one_stream(network, reverse):
    with ExitStack() as stack:
        a, b = network.pair(stack)
        if reverse:
            a, b = b, a
        pairs = [network.pair(stack) for _ in range(8)]
        a.sendall(b"start")
        assert read_exact(b, 5) == b"start"
        a.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        a.close()
        with pytest.raises(ConnectionResetError):
            b.recv(1)
        for i, (source, _) in enumerate(pairs):
            source.sendall(bytes([i]))
        for i, (_, dest) in enumerate(pairs):
            assert dest.recv(1) == bytes([i])


def test_stalled_receiver_bounds_one_flow_and_delivers_after_it_resumes(network):
    with ExitStack() as stack:
        source, stopped = network.pair(stack, slow=True)
        source.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 128 * 1024)
        source.setblocking(False)
        payload = memoryview(os.urandom(12 * 1024 * 1024))
        sent = 0
        while sent < len(payload) and select.select([], [source], [], 0.5)[1]:
            sent += source.send(payload[sent:])
        assert 0 < sent < len(payload), "the paused reader did not backpressure the writer"
        fast, other = network.pair(stack)
        fast.sendall(b"independent")
        assert read_exact(other, 11) == b"independent"
        source.shutdown(socket.SHUT_WR)
        assert read_exact(stopped, sent) == payload[:sent]
        assert stopped.recv(1) == b""


def test_refusal_reaches_the_client(network):
    with network.hosts[-1].bind(network.address(-1)) as bound:
        with network.client() as client:
            if network.mode == "socks":
                assert network.socks(client, bound.getsockname()) == 5
            else:
                client.connect(bound.getsockname())
                with pytest.raises(ConnectionResetError):
                    client.recv(1)


def test_silent_and_invalid_requests_do_not_block_a_valid_one():
    with Split("socks", 3) as net, ExitStack() as stack:
        idle = stack.enter_context(net.client())
        idle.connect(net.entry)
        idle.sendall(b"\x05")
        with net.client() as wrong:
            assert net.socks(wrong, ("127.0.0.1", net.entry[1])) == 2
        client, server = net.pair(stack)
        client.sendall(b"ok")
        assert read_exact(server, 2) == b"ok"


@pytest.mark.parametrize("mode", ["socks", "redirect"])
def test_killed_relay_resets_both_ends(mode):
    with Split(mode, 3) as net, ExitStack() as stack:
        a, b = net.pair(stack)
        a.sendall(b"request")
        assert read_exact(b, 7) == b"request"
        net.nodes[1].stop(kill=True)
        for peer in (a, b):
            with pytest.raises(ConnectionResetError):
                peer.recv(1)


@pytest.mark.parametrize("kill", [False, True])
def test_redirect_is_scoped_and_disappears_with_the_node(kill):
    with Split("redirect", 2) as net:
        src = net.hosts[0]

        def counters():
            rules = json.loads(src.run("nft", "-j", "list", "table", "ip", "nm_split_t1"))
            return [
                expr["counter"]["packets"]
                for row in rules["nftables"]
                for expr in row.get("rule", {}).get("expr", [])
                if "counter" in expr
            ]

        assert counters() == [0]
        with src.bind() as bypass, pytest.raises(ConnectionResetError):
            bypass.settimeout(3)
            bypass.connect(net.entry)
            bypass.recv(1)
        with src.bind("127.0.0.1") as local, net.client() as other:
            local.listen()
            local.settimeout(3)
            other.connect(local.getsockname())
            with closing(local.accept()[0]) as accepted:
                other.sendall(b"local")
                assert read_exact(accepted, 5) == b"local"
        with src.bind() as node, net.client(socket.SOCK_DGRAM) as udp:
            node.setblocking(False)
            node.connect_ex((net.address(-1), net.entry[1]))
            udp.sendto(b"udp", (net.address(-1), net.entry[1]))
        assert counters() == [0]
        with ExitStack() as stack:
            a, b = net.pair(stack)
            a.sendall(b"matched")
            assert read_exact(b, 7) == b"matched"
        assert counters() == [1]
        net.nodes[0].stop(kill=kill)
        until(lambda: "nm_split_t1" not in src.run("nft", "list", "tables"), "table removal", 3)


def test_saturated_entry_resets_unadmitted_connections():
    with Split("socks", 2) as net, ExitStack() as stack:
        for _ in range(64):
            source = stack.enter_context(net.client())
            source.connect(net.entry)
            source.sendall(bytes([5, 1, 0]))
            assert read_exact(source, 2) == bytes([5, 0])
        with net.client() as overflow:
            # On loopback the reset can race the return from connect.
            with pytest.raises(ConnectionResetError):
                overflow.connect(net.entry)
                overflow.recv(1)
