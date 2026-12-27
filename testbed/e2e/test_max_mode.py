import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from testbed.adapters import MAX_PORT, Nextmini
from testbed.e2e.test_nextmini import transfer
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
