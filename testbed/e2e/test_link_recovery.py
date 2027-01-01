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


def old_port(net, i):
    text = (net.lab.path / f"node{i + 1}.toml").read_text()
    return re.search(r'public_network_port = "(\d+)"', text)[1]


def sockets(net):
    """Each QUIC link has one UDP socket of its own, at the node that dialed it."""
    option = "-Htn" if net.protocol == "tcp" else "-Huan"
    rows = [host.run("ss", option).splitlines() for host in net.hosts]
    return [len([row for row in rows if "192.0.2.254" not in row]) for rows in rows]


@pytest.mark.parametrize("backpressure", [False, True], ids=["drop", "backpressure"])
@pytest.mark.parametrize("protocol", ["tcp", "quic"])
def test_a_pair_keeps_one_link_when_a_node_restarts_while_the_other_redials(protocol, backpressure):
    config = f"channel_backpressure = {str(backpressure).lower()}\n"
    with Nextmini(protocol, extra_node_config=config, delay_ms=20) as net:
        def works():
            return all(net.hosts[i].ping(net.address(1 - i)) for i in (0, 1))

        assert works()
        count = sum(sockets(net))
        for step in range(8):
            # The other node redials one second after the stop, and the new process dials at about
            # the same time. With its old port, both can succeed.
            i = step % 2
            net.nodes[i].stop(kill=True)
            time.sleep(0.6 + step / 20)
            net.restart_node(i, port=old_port(net, i))
            until(works, f"both directions after a restart of node {i + 1}")
        until(lambda: sum(sockets(net)) == count, "one link")
        time.sleep(4)  # A second dial would have replaced the link by now.
        assert sum(sockets(net)) == count, sockets(net)
        assert works()


def test_a_node_and_the_controller_restart_together():
    with Nextmini("tcp", 3) as net:
        assert net.hosts[0].ping(net.address(2))
        net.nodes[0].stop(kill=True)
        net.controller.stop(kill=True)
        # Node 1 must register before node 2. Then node 2 has to dial it at the address that it
        # knows already.
        late = ("OUTPUT", "-d", "192.0.2.254", "-j", "REJECT")
        net.hosts[1].run("iptables", "-I", *late)
        net.start_controller()
        net.nodes[0] = net._node(0, old_port(net, 0))
        plain = lambda: re.sub(r"\x1b\[[\d;]*m", "", net.controller.logs())
        net.controller.wait_for(lambda: "Registered node node_id=1 " in plain(), "node 1")
        net.hosts[1].run("iptables", "-D", *late)
        for i, j in ((0, 2), (2, 0)):
            until(lambda: net.hosts[i].ping(net.address(j)), f"ping from node {i + 1}", timeout=12)


def test_every_pair_has_one_link_after_restarts():
    with Nextmini("tcp", 3, mesh=True) as net:
        def links():
            try:
                return mesh_sockets(net)
            except AssertionError:
                return None

        # Every node dials or accepts at the same address as before, as with a fixed port.
        for i in (0, 1, 2):
            net.restart_node(i, port=old_port(net, i))
            until(links, f"one link per pair after a restart of node {i + 1}")
        # Either end must find out by itself that the other one has gone.
        ends = lambda: [row for host in net.hosts for row in host.run("ss", "-Htno").splitlines()
                        if "192.0.2.254" not in row]
        until(lambda: all("timer:(keepalive" in end for end in ends()), "keepalive at each end")
        time.sleep(4)  # A second dial would have replaced a link by now.
        before = links()
        assert before
        net.restart_controller()
        until(lambda: reconnected(net), "all nodes at the new controller")
        time.sleep(4)
        assert links() == before
        for i, j in ((0, 1), (1, 2), (2, 0)):
            assert net.hosts[i].ping(net.address(j))
