"""A stock Tailscale app and a small Internet reachable only through the exit."""

import http.client
import re
import shutil
import socket
from functools import partial

import pytest

from testbed import tailscale
from testbed.e2e.test_namespace_mode import children
from testbed.e2e.test_tailnet import host, start_resolver
from testbed.e2e.test_tailnet_nodes import (
    ENTRY, FAR, LINKS, RELAY, Network, WithEntry, client_ip, connection, node_ip, opens, transfer, write_rules,
)
from testbed.e2e.test_tailnet_relay import route
from testbed.lab import Lab, run, until

OUTSIDE, SITE, DNS = "203.0.113.1", "203.0.113.2", "203.0.113.53"
ALLOW = "allow_exit = true\n"
EXIT_TABLES = ("filter", "nat", "mangle")


class WithExit(WithEntry):
    def __init__(self, endpoint, links, *, exit_node=FAR, rules=False):
        super().__init__(endpoint, links)
        if exit_node == ENTRY:
            self.network_settings = 'protocol = "wireguard"\n[topology]\nn_nodes = 1\n'
        if rules:
            self.tailnet_settings = 'entry = 1\npolicy = "policy.json"'
        self.tailnet_settings += f"""
resolver = "{DNS}"
[[tailnet.exits]]
node = {exit_node}
to = ["internet"]
"""


def internet(lab, exit_host, *, site=None, dns=False):
    wan = lab.segment("wan")
    exit_host.connect(wan, f"{OUTSIDE}/24")
    site = site or lab.host("site")
    site.connect(wan, f"{SITE}/24")
    if dns:
        site.run("ip", "addr", "add", f"{DNS}/32", "dev", "eth0")
        start_resolver(site, address=DNS, answer=SITE)
    return site


def select(client):
    def offered():
        return any(peer.get("ExitNodeOption") for peer in (client.status().get("Peer") or {}).values())

    until(offered, "exit offer")
    assert "nextmini-1" in client.cli("exit-node", "list")
    client.cli("set", "--exit-node=nextmini-1")
    until(lambda: "default dev tailscale0" in client.host.run("ip", "route", "show", "table", "52"), "exit route")


def rules(host):
    return [
        line
        for table in EXIT_TABLES
        for line in host.run("iptables", "-t", table, "-S").splitlines()
        if "--comment nextmini:exit:nm0:" in line.replace('"', "")
    ]


@pytest.mark.parametrize("old", ["0", "1"])
def test_only_the_exit_rules_are_removed_after_a_crash_restart_and_stop(old):
    with Lab() as lab:
        network = Network(lab, "wireguard", WithExit)
        machine = network.hosts[FAR]
        assert "Set allow_exit = true on node 3" in network.control.server.log.read_text()
        network.nodes[FAR].stop()
        machine.run("sysctl", "-w", f"net.ipv4.ip_forward={old}")
        machine.run("iptables", "-I", "INPUT", "-m", "comment", "--comment", "nextmini:exit:nm01:0", "-j", "RETURN")

        def state():
            return [machine.run("iptables", "-t", table, "-S") for table in EXIT_TABLES]

        before = state()
        network.start_node(FAR, ALLOW)
        first = rules(machine)
        assert len(first) == 6
        assert machine.run("sysctl", "-n", "net.ipv4.ip_forward") == "1"
        assert not rules(network.hosts[ENTRY])
        network.nodes[FAR].stop(kill=True)
        assert rules(machine) == first
        network.start_node(FAR, ALLOW)
        assert rules(machine) == first
        network.nodes[FAR].stop()
        assert state() == before
        assert machine.run("sysctl", "-n", "net.ipv4.ip_forward") == old


class Internet(Network):
    def start_node(self, i):
        super().start_node(i, ALLOW if i == self.node_numbers[-1] else "")


def test_failed_exit_start_leaves_no_forwarding_or_rules():
    with Lab() as lab:
        network = Network(lab, "tcp", WithExit)
        machine = network.hosts[FAR]
        network.nodes[FAR].stop()
        machine.run("sysctl", "-w", "net.ipv4.ip_forward=0")
        config = lab.path / f"nm{FAR}.toml"
        with machine.bind() as listener:
            listener.listen()
            port = listener.getsockname()[1]
            config.write_text(f"""controller_addr = "{network.net.endpoint.ip}:{network.control.port}"
node_id = {FAR}
private_network_port = "{port}"
public_network_port = "{port}"
tun_interface_name = "nm0"
allow_exit = true
""")
            for prefix, reason in [
                (["env", "PATH=/missing"], "Install iptables"),
                ([], "Failed to start TCP listener"),
            ]:
                node = machine.start("bad-exit", *prefix, shutil.which("nextmini"), "--config-path", config)
                assert node.process.wait(timeout=10) != 0
                assert reason in node.logs(), node.logs()
                assert not rules(machine)
                assert machine.run("sysctl", "-n", "net.ipv4.ip_forward") == "0"


def http_echo(client, site, address=SITE, visitor=OUTSIDE):
    # An actual HTTP request, with a body big enough to cross many TUN batches.
    server = site.start("web", "python3", "-u", "-c", """
from http.server import BaseHTTPRequestHandler, HTTPServer

class Echo(BaseHTTPRequestHandler):
    def do_POST(self):
        print(self.client_address[0])
        data = self.rfile.read(int(self.headers['Content-Length']))
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

web = HTTPServer(('', 0), Echo)
print(web.server_port)
web.handle_request()
""")
    port = int(server.wait_for(lambda: server.logs().strip(), "web port"))
    data = bytes(range(256)) * (3 * 4096)
    with client.host.bind() as sender:
        sender.settimeout(20)
        sender.connect((address, port))
        sender.sendall(f"POST / HTTP/1.0\r\nContent-Length: {len(data)}\r\n\r\n".encode())
        sender.sendall(data)
        response = http.client.HTTPResponse(sender)
        response.begin()
        assert response.status == 200
        assert response.read() == data
    assert server.logs().splitlines()[1] == visitor


def udp_echo(client, site, before_reply=lambda port, sender: None):
    with site.bind(kind=socket.SOCK_DGRAM) as server, client.host.bind(kind=socket.SOCK_DGRAM) as sock:
        server.settimeout(3)
        sock.settimeout(3)
        port = server.getsockname()[1]
        sock.sendto(b"echo", (SITE, port))
        data, visitor = server.recvfrom(100)
        assert visitor[0] == OUTSIDE
        before_reply(port, sock.getsockname()[1])
        server.sendto(data, visitor)
        assert sock.recvfrom(100) == (b"echo", (SITE, port))


def enable_dns(client):
    start_resolver(client.host)
    client.cli("set", "--accept-dns=true")
    until(lambda: "100.100.100.100" in client.host.run("cat", "/etc/resolv.conf"), "Tailscale DNS")


def lookup(client):
    return client.host.run("getent", "ahostsv4", "www.example.org.").split()[0]


def through_tunnel(host):
    lines = host.run("iptables", "-nvxL", "OUTPUT").splitlines()
    return int(next(line.split()[0] for line in lines if "count-site" in line))


@pytest.mark.parametrize("links", ["wireguard", "wireguard-clear", "quic", "tcp"])
def test_only_the_exit_can_reach_the_internet(links):
    with Lab() as lab:
        network = Internet(lab, links, WithExit)
        site = internet(lab, network.hosts[FAR], dns=True)
        client = network.client(1)
        source = client.host
        enable_dns(client)
        until(lambda: source.ping(node_ip(FAR)), "node before selection")
        source.run("iptables", "-I", "OUTPUT", "-o", "tailscale0", "-d", SITE, "-m", "comment", "--comment", "count-site")
        assert not source.ping(SITE) and through_tunnel(source) == 0
        assert lookup(client) == "192.0.2.42"

        select(client)
        until(lambda: source.ping(SITE), "Internet through exit")
        assert lookup(client) == SITE
        assert source.ping(node_ip(ENTRY)) and source.ping(node_ip(FAR))
        assert transfer(source, network.hosts[FAR], node_ip(FAR)) == client_ip(client)
        udp_echo(client, site)
        http_echo(client, site)
        client.cli("set", "--exit-node=")
        until(lambda: "default dev tailscale0" not in source.run("ip", "route", "show", "table", "52"), "exit off")
        before = through_tunnel(source)
        assert before > 0 and not source.ping(SITE) and through_tunnel(source) == before
        assert source.ping(node_ip(FAR))
        assert lookup(client) == "192.0.2.42"
        if links == "wireguard":
            # The first eight bytes of a flow ID contain the server and the client addresses.
            addresses = (socket.inet_aton(SITE) + socket.inet_aton(client_ip(client))).hex()

            def reported(table, extra=""):
                return network.control.query(
                    f"SELECT 1 FROM {table} WHERE encode(flow_id, 'hex') LIKE '{addresses}%' {extra} LIMIT 1"
                ) == "1"

            until(lambda: reported("app_flows", "AND src_node_id=3 AND dst_node_id=1"), "flow report")
            until(lambda: reported("metrics"), "traffic metrics")
            assert "skipping flow with unknown IP" not in network.nodes[FAR].log.read_text()


def test_traceroute_shows_the_router_beyond_the_exit():
    with Lab() as lab:
        network = Internet(lab, "wireguard", WithExit)
        router = internet(lab, network.hosts[FAR], site=lab.host("router", router=True))
        remote = lab.segment("remote")
        router.connect(remote, "198.51.100.1/24")
        site = lab.host("site")
        address = "198.51.100.7"
        site.connect(remote, f"{address}/24")
        site.run("ip", "route", "add", "default", "via", "198.51.100.1")
        network.hosts[FAR].run("ip", "route", "add", address, "via", SITE)
        client = network.client(1)
        select(client)
        until(lambda: client.host.ping(address), "site beyond the router")

        # The router reports TTL expiry. The site reports an unreachable UDP port.
        with site.bind(address, socket.SOCK_DGRAM) as target:
            port = target.getsockname()[1]
        trace = client.host.run("traceroute", "-m", "3", "-q", "1", "-w", "2", "-p", str(port), address)
        assert re.search(rf"^\s*2\s+{re.escape(SITE)}\s", trace, re.MULTILINE), trace
        assert re.search(rf"^\s*3\s+{re.escape(address)}\s", trace, re.MULTILINE), trace


def test_a_relay_only_client_gets_an_immediate_ipv6_reset_and_can_use_ipv4():
    with Lab() as lab:
        network = Internet(lab, "wireguard", WithExit)
        site = internet(lab, network.hosts[FAR])
        client = network.client(1, nat="udp-blocked")
        until(lambda: client.host.ping(node_ip(ENTRY)), "entry over relay")
        assert "via DERP(lab)" in route(client)
        select(client)
        assert transfer(client.host, site, SITE) == OUTSIDE
        for empty in (False, True):
            if empty:
                network.control.query("TRUNCATE exits")
                entry = network.nodes[ENTRY]
                entry.wait_for(lambda: "Removed exit destination internet" in entry.logs(), "empty table")
                refused_at_once(client, site, SITE)
            client.host.run("python3", "-c", """
import errno, socket, time
with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as s:
    s.settimeout(1)
    s.bind(("::", 0))
    start = time.monotonic()
    rc = s.connect_ex(("2001:db8::12", s.getsockname()[1]))
    assert rc == errno.ECONNREFUSED, rc
    assert time.monotonic() - start < 0.5
""")
        assert "via DERP(lab)" in route(client)


def test_the_entry_can_be_the_only_node_and_its_own_exit():
    class Single(Internet):
        node_numbers = (ENTRY,)

    with Lab() as lab:
        network = Single(lab, "wireguard", partial(WithExit, exit_node=ENTRY))
        site = internet(lab, network.hosts[ENTRY], dns=True)
        client = network.client(1)
        enable_dns(client)
        select(client)
        until(lambda: client.host.ping("10.0.0.1"), "entry with its default address")
        assert client.host.run("getent", "ahostsv4", "nextmini-1.tailnet.internal.").split()[0] == "10.0.0.1"
        assert lookup(client) == SITE
        udp_echo(client, site)
        assert transfer(client.host, site, SITE) == OUTSIDE


def test_an_internet_grant_opens_one_port_and_a_stale_client_cannot_keep_it():
    with Lab() as lab:
        site = lab.host("site")
        with site.bind() as one:
            port = one.getsockname()[1]
        write_rules(lab, ("alice", "autogroup:internet", f"tcp:{port}"))
        network = Internet(lab, "wireguard", partial(WithExit, rules=True))
        internet(lab, network.hosts[FAR], site=site)
        client = network.client(1, key=network.control.join_key("alice"))
        select(client)
        until(lambda: opens(client.host, site, SITE, port), "permitted service")
        with site.bind(port=port), site.bind() as other:
            blocked = other.getsockname()[1]
        assert blocked != port and not opens(client.host, site, SITE, blocked)
        assert not client.host.ping(node_ip(ENTRY))

        # Hold just the client's control stream back. Its old default route and
        # session stay live while the entry installs the new node-only grant.
        endpoint = network.net.endpoint
        stream = ["OUTPUT", "-p", "tcp", "-d", endpoint.ip, "--dport", str(endpoint.port), "-j", "DROP"]
        client.host.run("iptables", "-I", *stream)
        try:
            network.restart_controller(lambda: write_rules(lab, ("alice", "*", "*")))
            until(lambda: client.host.ping(node_ip(ENTRY)), "new node grant", timeout=30)
            assert "tailscale0" in client.host.run("ip", "route", "get", SITE)
            entry = network.nodes[ENTRY].log
            before = entry.stat().st_size
            assert not opens(client.host, site, SITE, port)
            log = re.sub(r"\x1b\[[\d;]*m", "", entry.read_bytes()[before:].decode())
            assert any(
                "not allowed by the access rules" in line and client_ip(client) in line
                and SITE in line and str(port) in line
                for line in log.splitlines()
            ), log
        finally:
            client.host.run("iptables", "-D", *stream)

        def withdrawn():
            peers = client.status().get("Peer") or {}
            return peers and not any(peer.get("ExitNodeOption") for peer in peers.values())

        until(withdrawn, "withdrawn exit", timeout=30)
        with pytest.raises(RuntimeError, match="no exit nodes found"):
            client.cli("exit-node", "list")
        client.cli("set", "--exit-node=")
        assert client.host.ping(node_ip(FAR))


def test_private_addresses_metadata_and_the_exits_own_services_stay_private():
    with Lab() as lab:
        network = Internet(lab, "wireguard", WithExit)
        exit_host = network.hosts[FAR]
        site = internet(lab, exit_host)
        client = network.client(1)
        select(client)
        until(lambda: client.host.ping(SITE), "public server")
        for ip in ("192.168.40.8", "169.254.169.254"):
            site.run("ip", "addr", "add", f"{ip}/32", "dev", "eth0")
            exit_host.run("ip", "route", "add", ip, "via", SITE)
            assert exit_host.ping(ip)
            assert "tailscale0" in client.host.run("ip", "route", "get", ip)
            assert not client.host.ping(ip)
        with exit_host.bind() as service:
            port = service.getsockname()[1]
        assert opens(site, exit_host, OUTSIDE, port)
        assert not opens(client.host, exit_host, OUTSIDE, port)
        log = exit_host.run("iptables", "-nvxL", "INPUT")
        assert any("nextmini:exit:nm0:" in line and int(line.split()[0]) for line in log.splitlines())


def test_clients_cannot_reach_a_port_published_by_the_exit_with_dnat():
    with Lab() as lab:
        network = Internet(lab, "wireguard", WithExit)
        exit_host = network.hosts[FAR]
        site = internet(lab, exit_host)
        network.nodes[FAR].stop()

        # Publish a service as Docker does, then restrict it before the exit starts.
        inside = lab.host("inside")
        bridge = lab.segment("bridge")
        exit_host.connect(bridge, "172.30.0.1/24")
        inside.connect(bridge, "172.30.0.2/24")
        inside.run("ip", "route", "add", "default", "via", "172.30.0.1")
        with inside.bind() as service:
            port = service.getsockname()[1]
        exit_host.run("sysctl", "-w", "net.ipv4.ip_forward=1")
        exit_host.run(
            "iptables", "-t", "nat", "-A", "PREROUTING", "-d", OUTSIDE, "-p", "tcp",
            "--dport", str(port), "-j", "DNAT", "--to-destination", "172.30.0.2",
        )
        assert opens(site, inside, OUTSIDE, port)
        exit_host.run("iptables", "-A", "FORWARD", "-d", "172.30.0.2", "-j", "DROP")
        network.start_node(FAR)
        client = network.client(1)
        select(client)
        until(lambda: client.host.ping(SITE), "public server")
        assert not opens(site, inside, OUTSIDE, port)
        assert not opens(client.host, inside, OUTSIDE, port)

        # Docker can insert a rule ahead of the exit's filter rules on restart.
        exit_host.run("iptables", "-t", "filter", "-I", "FORWARD", "-d", "172.30.0.2", "-j", "ACCEPT")
        assert opens(site, inside, OUTSIDE, port)
        assert not opens(client.host, inside, OUTSIDE, port)
        assert opens(client.host, site, SITE, port)


@pytest.mark.parametrize("links", ["wireguard", "wireguard-clear", "quic", "tcp"])
def test_only_the_chosen_exit_can_answer_for_an_internet_address(links):
    class TwoWillingNodes(Network):
        def start_node(self, i):
            super().start_node(i, ALLOW if i in (RELAY, FAR) else "")

    with Lab() as lab:
        network = TwoWillingNodes(lab, links, WithExit)
        site = internet(lab, network.hosts[FAR])
        other = network.hosts[RELAY]
        other.run("ip", "addr", "add", f"{SITE}/32", "dev", "lo")
        client = network.client(1)
        select(client)
        until(lambda: client.host.ping(SITE), "Internet through node 3")

        def wrong_node(source, target):
            log = network.nodes[ENTRY].log
            before = log.stat().st_size
            # Node 2 now takes new connections to this site. It cannot answer for this one.
            network.control.query("UPDATE exits SET node_id = 2 WHERE destination = 'internet'")
            until(lambda: "Selected exit 2 for internet" in log.read_bytes()[before:].decode(), "substitute")
            reason = "no matching connection for exit reply"
            with other.bind(SITE, socket.SOCK_DGRAM, port=source) as sock:
                def refused():
                    # The entry rate-limits warnings, including handshake drops during startup.
                    sock.sendto(b"wrong node", (client_ip(client), target))
                    return reason in log.read_bytes()[before:].decode()

                until(refused, "wrong node refused", timeout=5)

        udp_echo(client, site, wrong_node)


@pytest.mark.parametrize("via_exit", [False, True], ids=["node", "internet"])
def test_an_open_download_continues_across_a_controller_restart(via_exit):
    with Lab() as lab:
        if via_exit:
            network = Internet(lab, "wireguard", WithExit)
            target, address = internet(lab, network.hosts[FAR]), SITE
        else:
            network = Network(lab, "wireguard")
            target, address = network.hosts[FAR], node_ip(FAR)
        client = network.client(1)
        if via_exit:
            select(client)
        until(lambda: client.host.ping(address), "download server")
        with target.bind() as sock:
            port = sock.getsockname()[1]
        with connection(client.host, target, address, port) as (reader, writer), reader.makefile("rb") as stream:
            reader.settimeout(15)

            def download(part):
                chunk = bytes([part]) * 65536
                writer.sendall(chunk)
                assert stream.read(len(chunk)) == chunk

            download(1)
            network.restart_controller(lambda: download(2))
            until(lambda: "Broadcasting topology-ready" in network.control.server.log.read_text(),
                  "nodes after restart", timeout=30)
            download(3)


SECOND, PRIVATE, UNLISTED = "203.0.113.130", "10.20.0.6", "198.51.100.7"
WIDE, NARROW = "203.0.113.0/24", "203.0.113.128/25"


def exit_ip(node):
    return f"203.0.113.{node}"


class WithExits(WithEntry):
    def __init__(self, endpoint, links, *, rules=False):
        super().__init__(endpoint, links)
        self.network_settings = f"""base_addr = "100.96.0.0"
{LINKS[links]}
[topology]
edges = [[1, 2], [2, 4], [2, 5], [2, 6]]
[routing]
protocol = "shortest_path"
"""
        if rules:
            self.tailnet_settings = self.tailnet_settings.replace(
                'entry_user = "testbed"', 'policy = "policy.json"'
            )
        self.tailnet_settings += f"""
resolver = "{DNS}"
[[tailnet.exits]]
node = 4
to = ["{WIDE}"]
[[tailnet.exits]]
node = 5
to = ["{NARROW}", "10.20.0.0/29"]
[[tailnet.exits]]
node = 6
to = ["{WIDE}"]
"""


class SeveralExits(Network):
    """Only 4, 5 and 6 share the websites' network. Each can reach every address under test."""

    node_numbers = (ENTRY, RELAY, 4, 5, 6)

    def __init__(self, lab, links="wireguard", *, rules=False, second=None):
        super().__init__(lab, links, partial(WithExits, rules=rules))
        wan = lab.segment("wan")
        self.site = lab.host("site")
        self.second = second or lab.host("second")
        self.site.connect(wan, f"{SITE}/24")
        self.second.connect(wan, f"{SECOND}/24")
        for i in (4, 5, 6):
            self.hosts[i].connect(wan, f"{exit_ip(i)}/24")
        for alias in (UNLISTED, PRIVATE, "10.20.0.3", "10.20.0.8"):
            site, via = (self.site, SITE) if alias == UNLISTED else (self.second, SECOND)
            site.run("ip", "addr", "add", f"{alias}/32", "dev", "eth0")
            for i in (4, 5, 6):
                self.hosts[i].run("ip", "route", "add", alias, "via", via)

    def start_node(self, i):
        super().start_node(i, ALLOW if i in (4, 5, 6) else "")

    def laptop(self):
        client = self.client(1)
        select(client)
        until(lambda: client.host.ping(SITE), "first website")
        return client

    def wait_for_choice(self, message, change):
        entry = self.nodes[ENTRY]
        offset = entry.log.stat().st_size
        change()
        entry.wait_for(lambda: message in entry.log.read_bytes()[offset:].decode(), message)


def website_connection(client, site, address):
    with site.bind() as service:
        port = service.getsockname()[1]
    return connection(client.host, site, address, port)


def refused_at_once(client, site, address):
    # A real listener rules out a refusal from the website itself.
    with site.bind() as server, client.host.bind() as sender:
        server.listen()
        sender.settimeout(0.5)
        with pytest.raises(ConnectionRefusedError):
            sender.connect((address, server.getsockname()[1]))


@pytest.mark.parametrize("links", ["wireguard", "quic", "tcp"])
def test_each_website_sees_the_exit_for_its_smallest_range(links):
    with Lab() as lab:
        network = SeveralExits(lab, links)
        client = network.laptop()
        http_echo(client, network.site, SITE, exit_ip(4))
        http_echo(client, network.second, SECOND, exit_ip(5))
        assert transfer(client.host, network.second, PRIVATE) == exit_ip(5)
        assert network.hosts[4].ping(UNLISTED) and network.hosts[5].ping("10.20.0.8")
        refused_at_once(client, network.site, UNLISTED)
        refused_at_once(client, network.second, "10.20.0.8")


def test_changing_the_table_moves_only_new_tcp_and_udp_connections():
    with Lab() as lab:
        network = SeveralExits(lab)
        site, client = network.site, network.laptop()
        with (
            website_connection(client, site, SITE) as (reader, writer),
            reader.makefile("rb") as stream,
            site.bind(SITE, socket.SOCK_DGRAM) as server,
            client.host.bind(kind=socket.SOCK_DGRAM) as old,
            client.host.bind(kind=socket.SOCK_DGRAM) as new,
        ):
            assert writer.getpeername()[0] == exit_ip(4)
            server.settimeout(3)

            def download(part):
                body = bytes([part]) * 65536
                writer.sendall(body)
                assert stream.read(len(body)) == body
                reader.sendall(b"k")
                assert writer.recv(1) == b"k"

            def datagram(sock, node):
                sock.settimeout(3)
                sock.sendto(b"hello", server.getsockname())
                data, visitor = server.recvfrom(32)
                assert (data, visitor[0]) == (b"hello", exit_ip(node))
                server.sendto(b"ok", visitor)
                assert sock.recvfrom(32) == (b"ok", server.getsockname())
                return visitor

            download(1)
            first = datagram(old, 4)
            change = f"UPDATE exits SET node_id = 5 WHERE destination = '{WIDE}' AND node_id = 4"
            network.wait_for_choice(f"Selected exit 5 for {WIDE}", lambda: network.control.query(change))
            assert transfer(client.host, site, SITE) == exit_ip(5)
            datagram(new, 5)
            assert datagram(old, 4) == first
            download(2)


def test_a_lost_exit_gets_only_its_named_substitute_and_resets_open_connections():
    with Lab() as lab:
        network = SeveralExits(lab)
        client = network.laptop()
        with website_connection(client, network.site, SITE) as (reader, writer):
            assert writer.getpeername()[0] == exit_ip(4)
            network.wait_for_choice(f"Selected exit 6 for {WIDE}", lambda: network.nodes[4].stop(kill=True))
            assert transfer(client.host, network.site, SITE) == exit_ip(6)
            reader.settimeout(0.5)
            reader.sendall(b"next")
            with pytest.raises(ConnectionResetError):
                reader.recv(1)

        # The broader range has a working exit, but the smaller one has no substitute.
        with website_connection(client, network.second, SECOND) as (reader, writer):
            assert writer.getpeername()[0] == exit_ip(5)
            missing = f"No connected exit for {NARROW}"
            entry = network.nodes[ENTRY].log
            offset = entry.stat().st_size
            network.wait_for_choice(missing, lambda: network.nodes[5].stop(kill=True))
            for _ in range(3):
                refused_at_once(client, network.second, SECOND)
            warnings = entry.read_bytes()[offset:].decode().count(missing)
            assert warnings == 1
            network.wait_for_choice(f"Selected exit 5 for {NARROW}", lambda: network.start_node(5))
            until(lambda: client.host.ping(SECOND), "restarted exit")
            assert transfer(client.host, network.second, SECOND) == exit_ip(5)
            # This connection stayed silent until its own exit was back.
            reader.sendall(b"x")
            assert writer.recv(1) == b"x"

        network.wait_for_choice(f"No connected exit for {WIDE}", network.nodes[6].stop)
        refused_at_once(client, network.site, SITE)


def test_an_exit_that_rejoins_the_controller_late_still_carries_old_and_new_connections():
    with Lab() as lab:
        network = SeveralExits(lab)
        client = network.laptop()
        with website_connection(client, network.second, SECOND) as (reader, writer):
            assert writer.getpeername()[0] == exit_ip(5)
            reader.settimeout(15)

            def traffic():
                writer.sendall(b"x")
                assert reader.recv(1) == b"x"
                assert transfer(client.host, network.second, SECOND) == exit_ip(5)

            # Keep the links up while only node 5 cannot reconnect to the controller.
            block = (
                "OUTPUT", "-p", "tcp", "-d", network.net.endpoint.ip,
                "--dport", str(network.control.port), "-j", "REJECT",
            )
            network.control.stop()
            network.hosts[5].run("iptables", "-I", *block)
            try:
                traffic()
                network.control.start(network.net.relay)
                server = network.control.server
                server.wait_for(
                    lambda: "Dataplane node 1 reports its local topology is ready" in server.log.read_text(),
                    "entry reconnected",
                )
                traffic()
            finally:
                network.hosts[5].run("iptables", "-D", *block)
            server.wait_for(
                lambda: "Broadcasting topology-ready" in server.log.read_text(), "late exit", timeout=30
            )
            traffic()


def test_a_private_grant_is_separate_from_internet_and_wildcard_grants():
    with Lab() as lab:
        second = lab.host("second")
        with second.bind() as service, second.bind() as other:
            port, closed = service.getsockname()[1], other.getsockname()[1]
        write_rules(
            lab,
            ("alice", "10.20.0.4/30", f"tcp:{port}"),
            ("bob", "autogroup:internet", "*"),
            ("carol", "*", "*"),
        )
        network = SeveralExits(lab, rules=True, second=second)
        alice, bob, carol = (
            network.client(i, key=network.control.join_key(name))
            for i, name in enumerate(("alice", "bob", "carol"), 1)
        )
        select(alice)
        select(bob)
        until(lambda: opens(alice.host, second, PRIVATE, port), "permitted private service")
        assert transfer(bob.host, network.site, SITE) == exit_ip(4)
        assert not opens(bob.host, second, PRIVATE, port)
        assert not opens(alice.host, second, PRIVATE, closed)
        # In the exit list, but one address below Alice's grant.
        assert network.hosts[5].ping("10.20.0.3")
        assert not opens(alice.host, second, "10.20.0.3", port)
        until(lambda: carol.host.ping(node_ip(ENTRY)), "wildcard grant for nodes")
        assert not any(p.get("ExitNodeOption") for p in carol.status()["Peer"].values())


def test_the_kept_table_wins_and_an_invalid_row_does_not_hide_valid_exits():
    with Lab() as lab:
        network = SeveralExits(lab)
        client = network.laptop()
        control = network.control
        assert transfer(client.host, network.site, SITE) == exit_ip(4)
        invalid = "203.0.113.5/24"
        log = control.server.log
        offset = log.stat().st_size
        change = f"""
            BEGIN;
            UPDATE exits SET priority = 11 WHERE node_id = 4;
            INSERT INTO exits (node_id, destination, priority) VALUES (5, '{invalid}', 1);
            COMMIT;
        """
        network.wait_for_choice(f"Selected exit 6 for {WIDE}", lambda: control.query(change))
        changed = log.read_bytes()[offset:].decode()
        assert changed.count("auto_sync_exits") == 1
        assert invalid in changed
        assert transfer(client.host, network.site, SITE) == exit_ip(6)
        network.restart_controller()
        until(lambda: "Broadcasting topology-ready" in log.read_text(), "controller restart", timeout=30)
        warnings = [line for line in log.read_text().splitlines() if "Configured exits were not applied" in line]
        assert len(warnings) == 1
        warning = warnings[0]
        assert "exits table" in warning and "INSERT INTO exits" in warning
        assert "--reset-db" not in warning
        assert invalid in log.read_text()
        assert transfer(client.host, network.site, SITE) == exit_ip(6)
        assert transfer(client.host, network.second, SECOND) == exit_ip(5)

        # Keep both sites, but no range covering the resolver.
        offset = log.stat().st_size
        control.query(f"UPDATE exits SET destination = '{SITE}' WHERE destination = '{WIDE}'")
        until(lambda: "resolver" in log.read_bytes()[offset:].decode().lower(), "uncovered resolver warning")
        assert transfer(client.host, network.site, SITE) == exit_ip(6)


@pytest.mark.parametrize("links", ["wireguard", "quic", "tcp"])
def test_an_exit_drops_a_pinned_packet_when_the_range_belongs_to_another_exit(links):
    with Lab() as lab:
        network = SeveralExits(lab, links)
        client = network.laptop()
        with (
            network.second.bind(kind=socket.SOCK_DGRAM) as server,
            client.host.bind(kind=socket.SOCK_DGRAM) as old,
            client.host.bind(kind=socket.SOCK_DGRAM) as new,
        ):
            server.settimeout(3)
            port = server.getsockname()[1]

            def expect(body, node):
                data, visitor = server.recvfrom(32)
                assert (data, visitor[0]) == (body, exit_ip(node))

            old.sendto(b"original", (PRIVATE, port))
            expect(b"original", 5)
            previous = network.nodes[5]
            offset = previous.log.stat().st_size
            network.wait_for_choice("Selected exit 4 for 10.20.0.0/29", lambda: network.control.query(
                "UPDATE exits SET node_id = 4 WHERE destination = '10.20.0.0/29'"))
            previous.wait_for(lambda: "SetExits" in previous.log.read_bytes()[offset:].decode(), "revoked range")
            new.sendto(b"moved", (PRIVATE, port))
            expect(b"moved", 4)

            # The old tuple still takes the path to 5. The same server listens at both addresses.
            old.sendto(b"forbidden", (PRIVATE, port))
            old.sendto(b"public", (SECOND, port))
            expect(b"public", 5)

            # Authorize 5 again as a substitute. The old flow can continue, while 4 stays first.
            offset = previous.log.stat().st_size
            network.control.query("INSERT INTO exits VALUES (5, '10.20.0.0/29', 10)")
            previous.wait_for(lambda: "SetExits" in previous.log.read_bytes()[offset:].decode(), "restored range")
            old.sendto(b"restored", (PRIVATE, port))
            expect(b"restored", 5)


def test_one_launcher_keeps_each_exit_rule_in_its_own_namespace():
    class TwoExits(WithExit):
        def __init__(self, endpoint):
            super().__init__(endpoint, "wireguard")
            self.tailnet_settings += f"""
[[tailnet.exits]]
node = {RELAY}
to = ["{SECOND}"]
"""

    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=TwoExits)
        machine = net.control.host
        wan = lab.segment("wan")
        machine.connect(wan, f"{OUTSIDE}/24")
        site, second = lab.host("site"), lab.host("second")
        site.connect(wan, f"{SITE}/24")
        second.connect(wan, f"{SECOND}/24")
        machine.run("ip", "route", "add", "default", "dev", "eth1")
        # Only the Internet link has launcher NAT. DERP has a return route on the LAN.
        net.relay.host.run("ip", "route", "add", "172.16.8.0/22", "via", net.endpoint.ip)
        with machine.bind(kind=socket.SOCK_DGRAM) as sock:
            port = sock.getsockname()[1]
        config = lab.path / "nodes.toml"
        config.write_text(f"""n_nodes = 3
controller_addr = "127.0.0.1:{net.control.port}"
private_network_name = "ns"
private_network_port = "{port}"
public_network_port = "{port}"
tun_interface_name = "nm0"
num_packet_processors = 1
auto_enable_ip_forward = true
auto_add_nat = true
allow_exit = true
""")
        before = machine.run("sysctl", "-n", "net.ipv4.ip_forward")
        launcher = machine.start("launcher", "nextmini", "--config-path", config)
        launcher.wait_for(lambda: "Broadcasting topology-ready" in net.control.server.log.read_text(),
                          "namespace nodes", timeout=30)
        client = net.client(host(net, 1, "udp-blocked"), "node1", locked=False)
        client.wait_ready()
        until(lambda: client.host.ping(node_ip(FAR)), "namespace entry")
        select(client)
        supervisor, = children(launcher.process.pid)
        namespaces = {}
        for pid in children(supervisor):
            ns = ("nsenter", "-t", pid, "-n")
            ip = run(*ns, "ip", "-o", "-4", "addr", "show", "dev", "nm0").split()[3].split("/")[0]
            namespaces[ip] = ns

        def translations():
            counts = {}
            for ip, ns in namespaces.items():
                chain = run(*ns, "iptables", "-t", "nat", "-nvxL", "POSTROUTING")
                rule, = [line for line in chain.splitlines() if "nextmini:exit:nm0:" in line]
                counts[ip] = int(rule.split()[0])
            return counts

        # Both websites see the launcher. Only the chosen namespace translates each new connection.
        expected = {node_ip(i): 0 for i in (ENTRY, RELAY, FAR)}
        for website, address, via in ((site, SITE, FAR), (second, SECOND, RELAY)):
            assert transfer(client.host, website, address) == OUTSIDE
            expected[node_ip(via)] += 1
            assert translations() == expected
        assert not rules(machine)
        client.stop()
        launcher.stop()
        assert launcher.process.returncode == 0
        assert machine.run("sysctl", "-n", "net.ipv4.ip_forward") == before
        assert not rules(machine)
