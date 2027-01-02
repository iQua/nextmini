"""Stock Tailscale clients reach Nextmini nodes through the entry node."""

import json
import re
import socket
import struct
import time
from contextlib import contextmanager
from functools import partial

import pytest

from testbed import tailscale
from testbed.control import Nextmini
from testbed.lab import Lab, until

from testbed.e2e.test_split_tcp import connect, exchange, is_split
from testbed.e2e.test_tailnet import host, move_key_deadline, start_resolver

ENTRY, RELAY, FAR = 1, 2, 3
# On QUIC links the clients need a port of their own.
LINKS = {
    "wireguard": 'protocol = "wireguard"',
    "wireguard-clear": 'protocol = "wireguard"\nwireguard_encryption = false',
    "tcp": 'protocol = "tcp"',
    "quic": 'protocol = "quic"',
    # Nodes 2 and 3 are in max mode. The entry can't be.
    "max": 'protocol = "tcp"',
}


def node_ip(number):
    return f"100.96.0.{number}"


def client_ip(client):
    # The first machine is 100.64.0.1 for its own user and 100.96.128.1 for the nodes.
    return f"100.96.128.{client.ip.split('.')[3]}"


class WithEntry(Nextmini):
    def __init__(self, endpoint, links):
        super().__init__(endpoint)
        mode = 'split_tcp = "proxy"'
        nodes = [] if links == "tcp" else [FAR]
        if links == "max":
            mode, nodes = 'operating_mode = "max"', [RELAY, FAR]
        nodes = "\n".join(f"[[nodes]]\nnode_id = {i}\n{mode}" for i in nodes)
        if links not in ("tcp", "max"):
            nodes += f'\n[[nodes]]\nnode_id = {RELAY}\nsplit_tcp = "all"'
        self.network_settings = f"""base_addr = "100.96.0.0"
{LINKS[links]}
[topology]
n_nodes = 3
edges = [[1, 2], [2, 3]]
[routing]
protocol = "shortest_path"
{nodes}
"""
        port = ""
        if links == "quic":
            with self.host.bind(kind=socket.SOCK_DGRAM) as sock:
                port = f"entry_port = {sock.getsockname()[1]}"
        self.tailnet_settings = f'entry = 1\nentry_user = "testbed"\n{port}'

    def start(self, relay):
        first = not self.port
        if first:
            self.port = self.host.port()
            self.arguments = ("--reset-db",)
        super().start(relay)
        # After a reset nobody has a key. The controller runs and says how to issue one.
        expected = first and "entry_user" in self.tailnet_settings
        assert ("controller tailnet-key --user" in self.server.logs()) == expected
        self.arguments = ()


class WithRules(WithEntry):
    def __init__(self, endpoint, links):
        super().__init__(endpoint, links)
        self.tailnet_settings = 'entry = 1\npolicy = "policy.json"'


def write_rules(lab, *grants):
    grants = [{"src": [src], "dst": [dst], "ip": [ip]} for src, dst, ip in grants]
    (lab.path / "policy.json").write_text(json.dumps({"grants": grants}))


class Network:
    """Nodes 1 - 2 - 3 in a line. Only node 1 can talk to the clients, and only through node 2."""

    max_port = 8081
    node_numbers = (ENTRY, RELAY, FAR)

    def __init__(self, lab, links, server=WithEntry):
        self.links = links
        self.lan = lab.segment("lan")
        self.net = tailscale.Tailnet(lab, self.lan, server=partial(server, links=links))
        self.control = self.net.control
        self.hosts = {}
        self.nodes = {}
        for i in self.node_numbers:
            self.hosts[i] = lab.host(f"nm{i}")
            self.connect(i)
        if FAR in self.hosts:
            self.block(self.hosts[ENTRY], FAR)
            self.block(self.hosts[FAR], ENTRY)
        for i in self.hosts:
            self.start_node(i)

    def connect(self, i):
        self.hosts[i].connect(self.lan, f"192.0.2.{100 + i}/24")

    def block(self, machine, *nodes):
        for i in nodes:
            machine.run("iptables", "-A", "OUTPUT", "-d", f"192.0.2.{100 + i}", "-j", "DROP")

    def start_node(self, i, settings=""):
        machine = self.hosts[i]
        port = machine.port(socket.SOCK_DGRAM)
        config = self.net.lab.path / f"nm{i}.toml"
        config.write_text(f"""controller_addr = "ws://{self.net.endpoint.ip}:{self.control.port}"
node_id = {i}
private_network_name = "testbed"
private_network_port = "{port}"
public_network_port = "{port}"
enable_local_interface = true
tun_interface_name = "nm0"
{settings}""")
        node = self.nodes[i] = machine.start(f"nm{i}", "nextmini", "--config-path", config)
        node.wait_for(lambda: "Local topology ready" in node.logs(), "local topology")

    def restart_node(self, i):
        self.nodes[i].stop(kill=True)
        self.start_node(i)

    def restart_controller(self, during=lambda: None):
        self.control.stop()
        during()
        self.control.start(self.net.relay)

    def client(self, number, nat=None, **options):
        machine = host(self.net, number, nat)
        self.block(machine, RELAY, FAR)
        client = self.net.client(machine, f"node{number}", locked=False, **options)
        client.wait_ready()
        return client


@pytest.fixture(scope="module", params=LINKS)
def network(request):
    with Lab() as lab:
        yield Network(lab, request.param)


@pytest.fixture(scope="module")
def client(network):
    client = network.client(1)
    until(lambda: client.host.ping(node_ip(FAR)), "first ping")
    return client


def transfer(source, target, address):
    """Sends data both ways, and returns the address that the target sees."""
    with target.bind() as server, source.bind() as sender:
        server.settimeout(10)
        sender.settimeout(10)
        server.listen()
        sender.connect((address, server.getsockname()[1]))
        accepted, (seen, _) = server.accept()
        with accepted:
            accepted.settimeout(10)
            for a, b in ((sender, accepted), (accepted, sender)):
                data = bytes(range(256)) * 64
                a.sendall(data)
                with b.makefile("rb") as stream:
                    assert stream.read(len(data)) == data
        return seen


@contextmanager
def silence(source, address, limit):
    """Pings during the block and after it, and bounds the longest time without an answer."""
    ping = source.start(f"ping-{time.monotonic_ns()}", "ping", "-n", "-D", "-i0.1", address)

    def replies():
        return [float(t) for t in re.findall(r"^\[([\d.]+)\] .* bytes from", ping.log.read_text(), re.M)]

    ping.wait_for(lambda: len(replies()) > 5, "first replies")
    yield
    changed = time.time()
    ping.wait_for(lambda: len([t for t in replies() if t > changed]) > 20, "replies afterwards", timeout=40)
    ping.stop()
    times = replies()
    longest = max(b - a for a, b in zip(times, times[1:]))
    print(f"longest silence {longest:.2f} s")
    assert longest < limit


def test_ping_tcp_and_names_work_in_both_directions(network, client):
    own = client_ip(client)
    for i in (ENTRY, FAR):
        machine = network.hosts[i]
        assert client.host.ping(node_ip(i)) and machine.ping(own)
        assert transfer(client.host, machine, node_ip(i)) == own
        assert transfer(machine, client.host, own) == node_ip(i)
    if network.links == "tcp":
        for i, listens in ((ENTRY, True), (RELAY, False), (FAR, False)):
            assert bool(network.hosts[i].run("ss", "-Hlnu")) == listens
    (peer,) = client.status()["Peer"].values()
    assert peer["DNSName"] == "nextmini-1.tailnet.internal."
    assert peer["TailscaleIPs"] == [node_ip(ENTRY)] and peer["Online"]
    start_resolver(client.host)
    client.cli("set", "--accept-dns=true")
    until(lambda: "100.100.100.100" in client.host.run("cat", "/etc/resolv.conf"), "Tailscale DNS")
    for i in (ENTRY, FAR):
        for name in (f"nextmini-{i}", f"nextmini-{i}.tailnet.internal"):
            assert client.host.run("getent", "ahostsv4", name).split()[0] == node_ip(i)
    client.cli("set", "--accept-dns=false")
    for kind in ((), ("--icmp",)):
        assert "pong" in client.cli("ping", *kind, "-c", "1", node_ip(ENTRY))


def test_other_users_and_other_machines_stay_apart(network, client):
    second = network.client(2)
    until(lambda: second.host.ping(node_ip(FAR)), "second client")
    second.wait_direct(client, "192.0.2.1")
    assert not second.host.ping(client_ip(client))
    stranger = network.client(3, key=network.control.join_key("stranger"))
    assert not stranger.status().get("Peer")
    # Even a route into the tunnel leads nowhere.
    stranger.host.run("ip", "route", "add", "100.96.0.0/16", "dev", "tailscale0")
    for i in (ENTRY, FAR):
        assert not stranger.host.ping(node_ip(i))
        assert not network.hosts[i].ping(client_ip(stranger))
    assert client.host.ping(node_ip(FAR))


def test_a_restarted_node_answers_and_reaches_the_client_again(network, client):
    for i in (ENTRY, FAR):
        with silence(client.host, node_ip(i), limit=3):
            network.restart_node(i)
        with silence(network.hosts[i], client_ip(client), limit=3):
            pass


def test_a_restarted_or_moved_client_is_reached_without_sending_first(network, client):
    machine, far = client.host, network.hosts[FAR]
    with silence(machine, node_ip(FAR), limit=3):
        client.restart()
    # The entry learns of the restart from the new disco key. Otherwise this takes 15 s. Its
    # first handshake can arrive before the client knows the entry. The next one follows after 5 s.
    with silence(far, client_ip(client), limit=8):
        client.restart()

    def move(old, new):
        machine.run("sysctl", "-w", "net.ipv4.conf.eth0.promote_secondaries=1")
        machine.run("ip", "addr", "add", f"192.0.2.{new}/24", "dev", "eth0")
        machine.run("ip", "addr", "del", f"192.0.2.{old}/24", "dev", "eth0")

    with silence(machine, node_ip(FAR), limit=3):
        move(1, 51)
    with silence(far, client_ip(client), limit=3):
        move(51, 1)


def test_connections_survive_a_controller_restart(network, client):
    with silence(client.host, node_ip(FAR), limit=8):
        network.restart_controller()


@pytest.mark.parametrize("away", [None, "entry", "controller"])
def test_a_removed_or_expired_client_loses_access(network, client, away):
    number = {None: 4, "entry": 6, "controller": 8}[away]
    removed, expired = clients = [network.client(n) for n in (number, number + 1)]
    entry = network.hosts[ENTRY]
    until(lambda: all(c.host.ping(node_ip(FAR)) for c in clients), "both clients")

    def end():
        network.control.nodes("--remove", removed.name)
        move_key_deadline(expired, 0)

    if away == "entry":
        network.nodes[ENTRY].stop(kill=True)
        end()
        network.start_node(ENTRY)
    elif away == "controller":
        network.restart_controller(during=end)
        registered = network.nodes[ENTRY]
        registered.wait_for(lambda: "Reconnected to the controller" in registered.logs(), "entry")
    else:
        end()

    def reaches():
        return any(c.host.ping(node_ip(FAR)) or entry.ping(client_ip(c)) for c in clients)

    ended = time.monotonic()
    until(lambda: not reaches(), "end of the access", timeout=5)
    print(f"access ended after at most {time.monotonic() - ended:.1f} s")
    assert client.host.ping(node_ip(FAR)) and entry.ping(client_ip(client))
    assert not reaches()
    for ended_client in clients:
        ended_client.stop()


def test_the_split_tcp_proxy_reaches_nodes_beside_the_clients(network, client):
    if network.links in ("tcp", "max"):
        pytest.skip("split TCP needs QUIC or WireGuard links")
    entry, far = network.hosts[ENTRY], network.hosts[FAR]
    with entry.bind(node_ip(ENTRY)) as server, far.bind("127.0.0.1") as sender:
        server.listen()
        assert connect(network, sender, server.getsockname()) == 0
        with server.accept()[0] as accepted:
            exchange(sender, accepted)
    # SOCKS5 answers 2 for a destination that is not allowed.
    with far.bind("127.0.0.1") as sender:
        assert connect(network, sender, (client_ip(client), 9)) == 2
    assert client.host.ping(node_ip(FAR))


def test_a_node_that_splits_every_connection_reaches_a_client_through_the_tunnel_at_once(network, client):
    if network.links in ("tcp", "max"):
        pytest.skip("split TCP needs QUIC or WireGuard links")
    relay = network.hosts[RELAY]
    for target, address, split in (
        (client.host, client_ip(client), False),
        (network.hosts[ENTRY], node_ip(ENTRY), True),
    ):
        with target.bind() as server, relay.bind() as sender:
            server.listen()
            sender.settimeout(0.5)
            sender.connect((address, server.getsockname()[1]))
            with server.accept()[0] as accepted:
                exchange(sender, accepted)
                assert is_split(relay, sender) == split


@contextmanager
def connection(source, target, address, port):
    with target.bind(port=port) as server, source.bind() as sender:
        server.listen()
        for sock in (server, sender):
            sock.settimeout(2)
        sender.connect((address, port))
        with server.accept()[0] as accepted:
            accepted.settimeout(2)
            # Closing resets the connection, so the port is free for the next call at once.
            accepted.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            yield sender, accepted


def opens(source, target, address, port):
    try:
        with connection(source, target, address, port):
            return True
    except OSError:
        # A timeout, or no route while the client waits for the entry after a restart.
        return False


def answers(source, target, address, port):
    """Whether a UDP question to this port arrives, and its answer comes back."""
    kind = socket.SOCK_DGRAM
    with target.bind(kind=kind, port=port) as server, source.bind(kind=kind) as sender:
        for sock in (server, sender):
            sock.settimeout(2)
        sender.sendto(b"question", (address, port))
        try:
            server.sendto(b"answer", server.recvfrom(16)[1])
        except TimeoutError:
            return False
        return sender.recv(16) == b"answer"


@pytest.mark.parametrize("links", ["wireguard", "tcp"])
def test_rules_decide_who_opens_what_on_which_node(links):
    with Lab() as lab:
        write_rules(
            lab,
            ("alice", node_ip(ENTRY), "tcp:443"),
            ("alice", node_ip(FAR), "tcp:443"),
            ("alice", node_ip(FAR), "udp:80-81"),
            (node_ip(RELAY), "alice", "tcp:22"),
            (node_ip(RELAY), "alice", "udp:53"),
        )
        network = Network(lab, links, WithRules)
        alice, bob = (
            network.client(i, key=network.control.join_key(user))
            for i, user in enumerate(("alice", "bob"), 1)
        )
        entry, relay, far = network.hosts.values()
        own = client_ip(alice)
        until(lambda: opens(alice.host, far, node_ip(FAR), 443), "first connection")
        assert not opens(alice.host, far, node_ip(FAR), 80)
        for port in (22, 443):
            assert not opens(alice.host, relay, node_ip(RELAY), port)
        assert alice.host.ping(node_ip(FAR)) and not alice.host.ping(node_ip(RELAY))

        assert opens(relay, alice.host, own, 22) and relay.ping(own)
        assert not opens(relay, alice.host, own, 80)
        assert not opens(far, alice.host, own, 22)

        assert answers(alice.host, far, node_ip(FAR), 80)
        assert answers(alice.host, far, node_ip(FAR), 81)
        assert not answers(alice.host, far, node_ip(FAR), 82)
        assert answers(relay, alice.host, own, 53)
        assert not answers(alice.host, relay, node_ip(RELAY), 53)

        assert not bob.status().get("Peer")
        bob.host.run("ip", "route", "add", "100.96.0.0/16", "dev", "tailscale0")
        assert not bob.host.ping(node_ip(FAR)) and not far.ping(client_ip(bob))
        log = network.nodes[ENTRY].log.read_text()
        refused = r"Dropped packet.*not allowed by the access rules.*100\.96\.128\.1.*100\.96\.0\.\d"
        assert re.search(refused, re.sub(r"\x1b\[[\d;]*m", "", log))

        with (
            connection(alice.host, entry, node_ip(ENTRY), 443) as to_entry,
            connection(alice.host, far, node_ip(FAR), 443) as to_far,
        ):
            network.restart_controller(
                during=lambda: write_rules(
                    lab, ("alice", node_ip(FAR), "tcp:80"), ("bob", node_ip(FAR), "tcp:443")
                )
            )
            until(lambda: opens(alice.host, far, node_ip(FAR), 80), "new rules", timeout=30)
            exchange(*to_far)
            to_entry[0].sendall(b"x")
            with pytest.raises(TimeoutError):
                to_entry[1].recv(1)
        assert not opens(alice.host, far, node_ip(FAR), 443)
        assert not opens(relay, alice.host, own, 22)
        until(lambda: opens(bob.host, far, node_ip(FAR), 443), "the second user")
        assert not opens(bob.host, far, node_ip(FAR), 80)


@pytest.mark.parametrize("links", LINKS)
def test_a_client_on_the_same_machine_reaches_namespaces(links):
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=partial(WithEntry, links=links))
        machine = net.control.host
        config = lab.path / "nodes.toml"
        config.write_text(f"""n_nodes = 3
controller_addr = "127.0.0.1:{net.control.port}"
private_network_name = "ns"
tun_interface_name = "nm0"
auto_enable_ip_forward = true
auto_add_nat = true
""")
        machine.run("ip", "route", "add", "default", "dev", "eth0")
        machine.start("launcher", "nextmini", "--config-path", config)
        log = net.control.server.log
        until(lambda: "Broadcasting topology-ready" in log.read_text(), "nodes", timeout=30)
        client = net.client(machine, "node1", locked=False)
        client.wait_ready()
        for i in (ENTRY, FAR):
            until(lambda: machine.ping(node_ip(i)), f"node {i}")
        # Other machines have no route to the entry. They meet it at the relay.
        other = net.client(host(net, 2), "node2", locked=False)
        other.wait_ready()
        until(lambda: other.host.ping(node_ip(FAR)), "a client on another machine")
