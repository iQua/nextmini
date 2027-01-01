"""Links that end because a node was asleep, out of reach or restarted."""

import re
import signal
import time

import pytest

from testbed.adapters import Nextmini
from testbed.e2e.test_nextmini import mesh_sockets, reconnected
from testbed.lab import until

PAUSE = 15  # A QUIC link ends 10 to 13 seconds after the last answer.
DEAD = b"Lost the link to a neighbor"


@pytest.mark.parametrize("asleep", ["relay", "end", "network"])
def test_quic_links_come_back_after_a_pause(asleep):
    with Nextmini("quic", 3) as net:
        ping = lambda: net.hosts[0].ping(net.address(2))
        assert ping()
        if asleep == "network":
            # Node 2 hears nobody, not even the controller, and gets no error for what it sends.
            net.lan.run("ip", "link", "set", "p1", "nomaster")
            time.sleep(PAUSE)
            net.lan.run("ip", "link", "set", "p1", "master", "br0")
        else:
            node = net.nodes[1 if asleep == "relay" else 2].process
            node.send_signal(signal.SIGSTOP)
            time.sleep(PAUSE)
            node.send_signal(signal.SIGCONT)
        until(ping, "ping after the pause", timeout=8)
        assert any(DEAD in node.log.read_bytes() for node in net.nodes), "no link ended"


def test_a_reset_tcp_link_comes_back():
    with Nextmini("tcp", 3) as net:
        ping = lambda: net.hosts[0].ping(net.address(2))
        assert ping()
        reset = ("INPUT", "-p", "tcp", "-s", net.underlay[1], "-j", "REJECT",
                 "--reject-with", "tcp-reset")
        net.hosts[0].run("iptables", "-I", *reset)
        net.nodes[1].wait_for(lambda: ping() or DEAD in net.nodes[1].log.read_bytes(), "reset")
        net.hosts[0].run("iptables", "-D", *reset)
        until(ping, "ping after the reset", timeout=8)


def test_every_pair_has_one_link_after_restarts():
    with Nextmini("tcp", 3, mesh=True) as net:
        def links():
            try:
                return mesh_sockets(net)
            except AssertionError:
                return None

        # Every node dials or accepts at the same address as before, as with a fixed port.
        for i in (0, 1, 2):
            text = (net.lab.path / f"node{i + 1}.toml").read_text()
            net.restart_node(i, port=re.search(r'public_network_port = "(\d+)"', text)[1])
            until(links, f"one link per pair after a restart of node {i + 1}")
        time.sleep(4)  # A second dial would have replaced a link by now.
        before = links()
        assert before
        net.restart_controller()
        until(lambda: reconnected(net), "all nodes at the new controller")
        time.sleep(4)
        assert links() == before
        for i, j in ((0, 1), (1, 2), (2, 0)):
            assert net.hosts[i].ping(net.address(j))
