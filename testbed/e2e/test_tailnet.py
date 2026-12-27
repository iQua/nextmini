"""Exercise the control service through unmodified Tailscale clients."""

import os
import signal
import time

import pytest

from testbed import tailscale
from testbed.control import Headscale, Nextmini
from testbed.lab import Lab, until

EPHEMERAL_LIMIT = 120


@pytest.fixture(scope="module")
def net():
    with Lab() as lab:
        yield tailscale.Tailnet(lab, lab.segment("lan"))


def host(net, number, nat=None):
    node = net.lab.host(f"node{number}")
    if nat:
        inside = net.lab.segment(f"inside{number}")
        gateway = net.lab.host(f"gateway{number}", router=True)
        gateway.connect(inside, f"192.168.{number}.1/24")
        uplink = gateway.connect(net.lan, f"192.0.2.{number}/24")
        gateway.nat(uplink, nat)
        # A probe that beats the outbound mapping must not open a local conntrack entry.
        gateway.run("iptables", "-I", "INPUT", "-i", uplink, "-p", "udp", "-j", "DROP")
        node.connect(inside, f"192.168.{number}.2/24")
        node.run("ip", "route", "add", "default", "via", f"192.168.{number}.1")
    else:
        node.connect(net.lan, f"192.0.2.{number}/24")
    return node


def wait_for_join(observers, newcomer, *, timeout=5):
    until(
        lambda: all((c.peer(newcomer) or {}).get("Online") for c in observers),
        f"both peers see {newcomer.name} online",
        timeout=timeout,
    )


@pytest.fixture(scope="module")
def members(net):
    clients = [net.client(host(net, i), f"node{i}") for i in (1, 2)]
    # Start the inactivity clock before the other cases. Headscale requires over 65 s.
    key = net.control.join_key(net.user, ephemeral=True)
    temporary = net.client(host(net, 12), "node12", key=key)
    for client in [*clients, temporary]:
        client.wait_ready()
    wait_for_join(clients, temporary, timeout=15)
    temporary.daemon.stop(kill=True)
    return clients, temporary, time.monotonic() + EPHEMERAL_LIMIT


@pytest.fixture
def pair(members):
    return members[0]


def test_clients_reach_each_other_directly(pair):
    a, b = pair
    assert a.ip != b.ip
    a.wait_direct(b, "192.0.2.2")
    b.wait_direct(a, "192.0.2.1")


def test_blocked_peers_use_relay_for_ping_and_tcp(net):
    left, right = host(net, 3), host(net, 4)
    # Block the direct path before either client can discover the other.
    tailscale.block_udp(left, "192.0.2.4")
    tailscale.block_udp(right, "192.0.2.3")
    a, b = net.client(left, "node3"), net.client(right, "node4")
    a.wait_ready()
    b.wait_ready()
    a.wait_relay(b)
    with left.bind(a.ip) as src, right.bind(b.ip) as dst:
        src.settimeout(15)
        dst.settimeout(15)
        dst.listen()
        src.connect(dst.getsockname())
        conn, peer = dst.accept()
        with conn:
            conn.settimeout(15)
            assert peer == src.getsockname()
            payload = os.urandom(8192)
            src.sendall(payload)
            with conn.makefile("rb") as stream:
                assert stream.read(len(payload)) == payload


def test_peers_notice_join_and_logout(net, pair):
    third = net.client(host(net, 5), "node5", locked=False)
    third.wait_ready()
    wait_for_join(pair, third)
    third.cli("logout")

    # Headscale retains the node and tells peers that its key expired.
    def logged_out(peer):
        return peer is None or (peer.get("Expired") and not peer["Online"])

    until(lambda: all(logged_out(c.peer(third)) for c in pair), "both peers see logout", timeout=5)
    a, b = pair
    assert a.peer(b) and b.peer(a)


def test_restart_with_used_key_keeps_address(pair):
    client, other = pair
    old_ip = client.ip
    client.restart()
    assert client.ip == old_ip
    client.wait_direct(other, "192.0.2.2")


def wait_for_refusal(client):
    def refused():
        if client.sock.is_socket():
            status = client.status()
            assert not status.get("TailscaleIPs"), "a used key admitted a new node"
            return any(client.net.control.used_key_error in issue for issue in status["Health"] or [])

    client.daemon.wait_for(refused, "key refusal")


def test_used_key_refuses_another_machine(net, pair):
    second = net.client(host(net, 6), "node6", key=pair[0].key)
    wait_for_refusal(second)
    second.daemon.stop()


def check_relay_denial(client, reason):
    # The stock diagnostic uses a fresh node key and reports success before admission.
    relay = client.net.relay.daemon
    offset = relay.log.stat().st_size
    client.cli("debug", "derp", "999")

    def refused():
        with relay.log.open() as log:
            log.seek(offset)
            return any(
                "derp: 192.0.2.1:" in line and " rejected: " in line and reason in line
                for line in log
            )

    relay.wait_for(refused, f"denied relay admission ({reason})")


def test_stranger_is_refused_by_relay(pair):
    check_relay_denial(pair[0], "not allowed")


def test_control_restart_preserves_ping_and_announces_new_peer():
    # Restarting the shared server would reset its ephemeral node timer.
    with tailscale.Tailscale() as network:
        net = network.net
        a, b = network.clients
        ping = a.host.start("ping", "ping", "-n", "-i", "0.1", "-w", "60", b.ip)

        def next_reply():
            replies = ping.log.read_text().count("bytes from")
            ping.wait_for(lambda: ping.log.read_text().count("bytes from") > replies, "ping reply")

        next_reply()
        net.control.stop()
        check_relay_denial(a, "connection refused")
        next_reply()
        net.control.start(net.relay)
        new = net.client(host(net, 7), "node7")
        new.wait_ready()
        until(lambda: a.peer(new) and b.peer(new), "both peers see post-restart join")
        next_reply()
        ping.process.send_signal(signal.SIGINT)
        assert ping.process.wait(timeout=3) == 0
        assert ", 0% packet loss" in ping.logs(), ping.logs()


@pytest.mark.parametrize("mode", ["easy", "hard"])
def test_both_peers_behind_nat(net, mode):
    i = 8 if mode == "easy" else 10
    a, b = [net.client(host(net, n, mode), f"node{n}") for n in (i, i + 1)]
    a.wait_ready()
    b.wait_ready()
    if mode == "easy":
        a.wait_direct(b, f"192.0.2.{i + 1}")
        b.wait_direct(a, f"192.0.2.{i}")
    else:
        a.wait_relay(b)
        b.wait_relay(a)


def test_stopped_ephemeral_client_disappears(members):
    clients, temporary, deadline = members
    until(
        lambda: all(not c.peer(temporary) for c in clients),
        "ephemeral removal",
        timeout=deadline - time.monotonic(),
    )
    # Losing the whole map must not count as removal.
    a, b = clients
    assert a.peer(b) and b.peer(a)


def wait_for_registration(client):
    client.daemon.wait_for(
        lambda: "machineAuthorized=true" in client.daemon.logs()
        and "initial fetch failed 501" in client.daemon.logs(),
        "successful registration followed by unsupported map",
    )
    assert client.net.control.query(
        "SELECT id, name, user_name FROM tailnet_nodes ORDER BY id"
    ) == "1|node1|testbed"


def test_nextmini_registers_a_fresh_client_without_a_map():
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=Nextmini)
        client = net.client(host(net, 1), "node1")
        wait_for_registration(client)
        # Without a first map, 1.104.7 generates a different node key on restart.
        client.stop()
        client.start()
        wait_for_refusal(client)
        assert "Generating a new nodekey." in client.daemon.logs()
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "1"


def test_nextmini_reconnect_with_spent_key_and_logout():
    with Lab() as lab:
        # Only the stock client writes its state. Give it a first map so it can save
        # its identity, then switch the same HTTPS endpoint to an empty controller.
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=Headscale)
        client = net.client(host(net, 1), "node1", locked=False)
        client.wait_ready()
        client.stop()
        net.control.stop()
        net.start(Nextmini)
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "0"
        net.control.join_key(net.user).replace(client.key)
        client.start()
        wait_for_registration(client)
        assert net.control.query("SELECT used_at IS NOT NULL FROM tailnet_auth_keys") == "t"

        client.stop()
        client.start()
        wait_for_registration(client)
        second = net.client(host(net, 2), "node2", key=client.key)
        wait_for_refusal(second)
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "1"
        client.cli("logout")
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "0"
