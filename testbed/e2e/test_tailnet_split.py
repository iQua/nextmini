"""A stock Tailscale client, a split entry and a website on the far side of an exit."""

import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from functools import partial

import pytest

from testbed import tailscale
from testbed.e2e.test_namespace_mode import children
from testbed.e2e.test_split_tcp import (
    RESET,
    accept_from,
    dropping,
    exchange,
    read_exact,
)
from testbed.e2e.test_tailnet import host
from testbed.e2e.test_tailnet_exit import (
    ALLOW,
    DNS,
    EXIT_TABLES,
    OUTSIDE,
    SITE,
    WithExit,
    dns_visitors,
    enable_dns,
    internet,
    lookup,
    select,
    start_exit_resolver,
    udp_echo,
)
from testbed.e2e.test_tailnet_nodes import (
    ENTRY,
    FAR,
    LINKS,
    RELAY,
    Network,
    client_ip,
    node_ip,
    opens,
    transfer,
    write_rules,
)
from testbed.lab import Lab, run, until


def split_entry(endpoint, links, *, last=FAR, mode="all", rules=False):
    control = WithExit(endpoint, links, exit_node=last, rules=rules)
    with control.host.bind(kind=socket.SOCK_DGRAM) as udp:
        control.split_port = udp.getsockname()[1]
    control.network_settings = f"""base_addr = "100.96.0.0"
{LINKS[links]}
max_server_port = {control.split_port}
[topology]
n_nodes = {last}
edges = {[[i, i + 1] for i in range(1, last)]}
[routing]
protocol = "shortest_path"
[[nodes]]
node_id = {ENTRY}
split_tcp = "{mode}"
"""
    if last == FAR:
        # A program on the relay can occupy the second hop independently.
        control.network_settings += f'[[nodes]]\nnode_id = {RELAY}\nsplit_tcp = "all"\n'
    return control


class Web(Network):
    def __init__(self, lab, links="wireguard", *, last=FAR, mode="all", rules=False, site=None, other_exit=None):
        self.node_numbers = range(1, last + 1)
        self.exits = (last, other_exit)
        super().__init__(lab, links, partial(split_entry, last=last, mode=mode, rules=rules))
        self.max_port = self.control.split_port
        self.entry, self.exit = self.hosts[ENTRY], self.hosts[last]
        self.wan = lab.segment("wan")
        self.exit.connect(self.wan, f"{OUTSIDE}/24")
        self.site = site or lab.host("site")
        self.site.connect(self.wan, f"{SITE}/24")
        self.laptop = self.client(1)
        select(self.laptop)
        if not rules:
            until(lambda: self.laptop.host.ping(SITE), "website through the exit")

    def start_node(self, i):
        super().start_node(i, ALLOW if i in self.exits else "")


def website(site, port=0):
    sock = site.bind(SITE, port=port)
    sock.settimeout(5)
    sock.listen()
    return sock


def connections(machine, target):
    return machine.run("ss", "-Htn", "state", "established", "dst", target).splitlines()


@contextmanager
def visit(net, listener, *, via=None, laptop=None, source=0, split=True, within=0.9, after=0):
    """Forwarded packets have no socket on the exit, even though the website sees the same IP."""
    laptop = laptop or net.laptop
    with laptop.host.bind(port=source) as client:
        client.settimeout(8)
        start = time.monotonic()
        client.connect(listener.getsockname())
        elapsed = time.monotonic() - start
        assert after <= elapsed < within, f"connected after {elapsed:.3f} s"
        server, (ip, port) = accept_from(listener, client)
        with server:
            machine, visitor = via or (net.exit, OUTSIDE)
            assert ip == visitor and client.getpeername() == server.getsockname()
            rows = connections(machine, f"{server.getsockname()[0]}:{server.getsockname()[1]}")
            assert any(f"{ip}:{port}" in row.split() for row in rows) == split, rows
            if split:
                assert connections(net.entry, client_ip(laptop))
            yield client, server


def upload_and_download(ends):
    with ThreadPoolExecutor(2) as pool:
        data = [os.urandom(3 * 1024 * 1024 + i) for i in range(2)]
        sending = [pool.submit(sock.sendall, block) for sock, block in zip(ends, data, strict=True)]
        for sock, block in zip(reversed(ends), data, strict=True):
            assert read_exact(sock, len(block)) == block
        for sent in sending:
            sent.result()


@pytest.mark.parametrize("links", ["quic", "wireguard"])
@pytest.mark.parametrize("last", [RELAY, FAR], ids=["direct", "via-relay"])
def test_the_entry_and_exit_end_the_tcp_connections_and_preserve_both_streams(links, last):
    with Lab() as lab:
        net = Web(lab, links, last=last)
        with website(net.site) as listener, visit(net, listener) as ends:
            upload_and_download(ends)
        if links == "wireguard" and last == FAR:

            def reported(src, dst, begin, end):
                pair = (socket.inet_aton(src) + socket.inet_aton(dst)).hex()
                return (
                    net.control.query(
                        f"SELECT 1 FROM app_flows WHERE encode(flow_id, 'hex') LIKE '{pair}%' "
                        f"AND src_node_id={begin} AND dst_node_id={end} LIMIT 1"
                    )
                    == "1"
                )

            client = client_ip(net.laptop)
            until(lambda: reported(client, SITE, ENTRY, FAR), "entry's upload report")
            until(lambda: reported(SITE, client, FAR, ENTRY), "exit's download report")
            assert not reported(node_ip(ENTRY), client, ENTRY, ENTRY)
            assert all("skipping flow with unknown IP" not in n.logs() for n in net.nodes.values())
        udp_echo(net.laptop, net.site)
        assert transfer(net.laptop.host, net.exit, node_ip(last)) == client_ip(net.laptop)


@pytest.mark.parametrize("links", ["quic", "wireguard"])
def test_either_end_can_half_close_or_reset_and_the_website_can_refuse(links):
    with Lab() as lab:
        net = Web(lab, links)
        with net.site.bind(SITE) as closed, net.laptop.host.bind() as client:
            port = closed.getsockname()[1]
            client.settimeout(0.9)
            # A refusal cannot get through the ordinary tunnel during this check.
            with (
                dropping(net.exit, "FORWARD", "-i", "nm0", "-p", "tcp", "--dport", str(port)),
                pytest.raises(ConnectionRefusedError),
            ):
                client.connect(closed.getsockname())

        with website(net.site, port) as listener:
            for first in (0, 1):
                with visit(net, listener) as ends:
                    a, b = ends[first], ends[1 - first]
                    for sender, receiver in ((a, b), (b, a)):
                        body = os.urandom(131073)
                        sender.sendall(body)
                        sender.shutdown(socket.SHUT_WR)
                        assert read_exact(receiver, len(body)) == body and receiver.recv(1) == b""
                with visit(net, listener) as ends:
                    exchange(*ends)
                    ends[first].setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, RESET)
                    ends[first].close()
                    with pytest.raises(ConnectionResetError):
                        ends[1 - first].recv(1)


def test_two_laptops_can_use_the_same_port_at_one_website():
    with Lab() as lab:
        net = Web(lab)
        other = net.client(2)
        select(other)
        until(lambda: other.host.ping(SITE), "second laptop")
        with (
            website(net.site) as listener,
            visit(net, listener) as (a, first),
            visit(net, listener, laptop=other, source=a.getsockname()[1]) as (
                b,
                second,
            ),
        ):
            assert a.getsockname()[1] == b.getsockname()[1]
            a.sendall(b"a")
            b.sendall(b"b")
            assert second.recv(1) == b"b" and first.recv(1) == b"a"
            second.sendall(b"2")
            first.sendall(b"1")
            assert a.recv(1) == b"1" and b.recv(1) == b"2"


@contextmanager
def obstruction(net, problem):
    if problem == "late":
        net.site.run("tc", "qdisc", "add", "dev", "eth0", "root", "netem", "delay", "1100ms")
        try:
            yield
        finally:
            net.site.run("tc", "qdisc", "del", "dev", "eth0", "root")
    elif problem == "path":
        with dropping(net.exit, "INPUT", "-p", "udp", "--dport", str(net.max_port)):
            yield
    else:
        answer = ("DROP",) if problem == "drop" else ("REJECT", "--reject-with", "tcp-reset")
        with dropping(net.entry, "INPUT", "-i", "nm0", "-p", "tcp", "--syn", answer=answer):
            yield


@pytest.mark.parametrize("links", ["quic", "wireguard"])
@pytest.mark.parametrize("problem", ["path", "late", "drop", "reset"])
def test_failed_split_uses_the_tunnel_and_only_skips_this_website_port(links, problem):
    with Lab() as lab:
        net = Web(lab, links)
        with website(net.site) as listener, website(net.site) as other:
            with visit(net, other) as ends:
                exchange(*ends)
            with obstruction(net, problem):
                after = 0 if problem == "reset" else 0.9
                with visit(net, listener, split=False, after=after, within=4) as ends:
                    exchange(*ends)
            # The obstruction is gone. A remembered failure still takes the tunnel.
            with visit(net, listener, split=False, within=0.5) as ends:
                exchange(*ends)
            with visit(net, other) as ends:
                exchange(*ends)


@pytest.mark.parametrize("links", ["quic", "wireguard"])
@pytest.mark.parametrize("last", [RELAY, FAR], ids=["full-first-hop", "full-second-hop"])
def test_the_129th_connection_takes_the_tunnel_at_once_without_recording_a_failure(links, last):
    with Lab() as lab:
        net = Web(lab, links, last=last)
        with website(net.site) as listener:
            with ExitStack() as held:
                if last == RELAY:
                    source, target = net.laptop.host, listener
                else:
                    source = net.hosts[RELAY]
                    target = held.enter_context(net.exit.bind(node_ip(FAR)))
                    target.settimeout(3)
                    target.listen()
                for _ in range(128):
                    sender = held.enter_context(source.bind())
                    sender.settimeout(2)
                    sender.connect(target.getsockname())
                    server = held.enter_context(target.accept()[0])
                    server.settimeout(2)
                    exchange(sender, server)
                ip, port = target.getsockname()
                assert len(connections(net.exit, f"{ip}:{port}")) == 128
                with visit(net, listener, split=False, within=0.5) as ends:
                    exchange(*ends)
                exchange(sender, server)
                # Finish a full round trip of FINs before asking for another place.
                sender.shutdown(socket.SHUT_WR)
                assert server.recv(1) == b""
                server.shutdown(socket.SHUT_WR)
                assert sender.recv(1) == b""
            with visit(net, listener) as ends:
                exchange(*ends)


def test_a_listener_on_the_entry_accepts_no_stranger_and_leaves_no_rule_after_stop_or_crash():
    with Lab() as lab:
        net = Web(lab)
        entry = net.entry

        def rules():
            return [entry.run("iptables", "-t", table, "-S") for table in EXIT_TABLES]

        before = rules()
        assert not any("REDIRECT" in table for table in before)
        for kill in (False, True):
            (line,) = entry.run("ss", "-Hlnt", "src", node_ip(ENTRY)).splitlines()
            port = int(line.split()[3].rsplit(":", 1)[1])
            with net.laptop.host.bind() as stranger:
                stranger.settimeout(2)
                with pytest.raises((ConnectionRefusedError, ConnectionResetError)):
                    stranger.connect((node_ip(ENTRY), port))
                    stranger.recv(1)
            with website(net.site) as listener, visit(net, listener) as ends:
                exchange(*ends)
            net.nodes[ENTRY].stop(kill=kill)
            assert not entry.run("ss", "-Hlnt", "src", node_ip(ENTRY))
            assert rules() == before
            net.start_node(ENTRY)
            until(lambda: net.laptop.host.ping(SITE), "restarted entry")
        with website(net.site) as listener, visit(net, listener) as ends:
            exchange(*ends)
        assert rules() == before


@pytest.mark.parametrize("last,mode", [(ENTRY, "all"), (RELAY, "proxy"), (RELAY, "off")])
def test_the_entry_as_exit_and_entries_without_all_use_the_tunnel(last, mode):
    with Lab() as lab:
        net = Web(lab, last=last, mode=mode)
        with website(net.site) as listener, visit(net, listener, split=False) as ends:
            exchange(*ends)


def test_an_internet_grant_allows_one_split_service_without_access_to_the_entry():
    with Lab() as lab:
        site = lab.host("site")
        with site.bind() as listener:
            port = listener.getsockname()[1]
            write_rules(lab, ("testbed", "autogroup:internet", f"tcp:{port}"))
            net = Web(lab, rules=True, site=site)
        with website(net.site, port) as allowed, visit(net, allowed) as ends:
            exchange(*ends)
            with net.site.bind() as forbidden:
                other = forbidden.getsockname()[1]
            assert not opens(net.laptop.host, net.site, SITE, other)


def test_a_lookup_over_tcp_to_the_entry_stays_in_the_tunnel():
    with Lab() as lab:
        net = Web(lab)
        dns = start_exit_resolver(net.site)
        net.site.run("iptables", "-I", "INPUT", "-p", "udp", "-d", DNS, "-j", "DROP")
        net.exit.run(
            "iptables",
            "-I",
            "FORWARD",
            "-i",
            "nm0",
            "-d",
            DNS,
            "-p",
            "tcp",
            "--dport",
            "53",
            "--syn",
            "-m",
            "comment",
            "--comment",
            "from-tunnel",
        )
        enable_dns(net.laptop)
        answer = net.laptop.host.run(
            "env",
            "RES_OPTIONS=use-vc attempts:1 timeout:2",
            "getent",
            "ahostsv4",
            "edge.example.net.",
        )
        assert answer.split()[0] == SITE and dns_visitors(dns, "edge.example.net", "tcp") == [OUTSIDE]
        lines = net.exit.run("iptables", "-nvxL", "FORWARD").splitlines()
        assert any("from-tunnel" in line and int(line.split()[0]) for line in lines)


def test_a_local_exit_can_forward_to_the_same_website_while_a_remote_split_is_open():
    own = "203.0.113.4"
    with Lab() as lab:
        net = Web(lab, other_exit=ENTRY)
        net.entry.connect(net.wan, f"{own}/24")
        with website(net.site) as listener, visit(net, listener) as remote:
            exchange(*remote)
            net.control.query(f"INSERT INTO exits VALUES (1, '{SITE}', 1)")
            entry = net.nodes[ENTRY]
            entry.wait_for(lambda: f"Selected exit 1 for {SITE}" in entry.logs(), "local exit")
            with visit(net, listener, via=(net.entry, own), split=False) as local:
                exchange(*local)
                exchange(*remote)


def test_the_name_moves_only_new_downloads_and_losing_the_exit_resets_the_affected_one():
    backup = "203.0.113.4"
    with Lab() as lab:
        net = Web(lab, other_exit=RELAY)
        net.hosts[RELAY].connect(net.wan, f"{backup}/24")
        dns = start_exit_resolver(net.site)
        enable_dns(net.laptop)
        entry = net.nodes[ENTRY]

        def change(message, action):
            offset = entry.log.stat().st_size
            action()
            entry.wait_for(lambda: message in entry.log.read_bytes()[offset:].decode(), message)

        change(
            "Selected exit 2 for example.org",
            lambda: net.control.query("INSERT INTO exits VALUES (2, 'example.org', 1), (3, 'example.org', 2)"),
        )
        assert lookup(net.laptop) == SITE
        before = dns_visitors(dns, "www.example.org")
        assert set(before) == {backup}

        def part(a, b):
            data = os.urandom(65536)
            b.sendall(data)
            assert read_exact(a, len(data)) == data

        via = (net.hosts[RELAY], backup)
        with website(net.site) as listener, visit(net, listener, via=via) as old:
            part(*old)
            change(
                "Selected exit 3 for example.org",
                lambda: net.control.query(
                    "UPDATE exits SET priority = 3 WHERE destination = 'example.org' AND node_id = 2"
                ),
            )
            with visit(net, listener) as (fresh, new):
                part(fresh, new)
                part(*old)
                change(
                    "Selected exit 2 for example.org",
                    lambda: net.nodes[FAR].stop(kill=True),
                )
                fresh.settimeout(2)
                with pytest.raises(ConnectionResetError):
                    fresh.recv(1)
                part(*old)
                with visit(net, listener, via=via) as replacement:
                    exchange(*replacement)
                assert dns_visitors(dns, "www.example.org") == before


def test_a_single_launcher_splits_inside_the_entry_and_exit_namespaces():
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=partial(split_entry, links="wireguard"))
        machine = net.control.host
        site = internet(lab, machine)
        machine.run("ip", "route", "add", "default", "dev", "eth1")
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
        launcher = machine.start("launcher", "nextmini", "--config-path", config)
        launcher.wait_for(
            lambda: "Broadcasting topology-ready" in net.control.server.log.read_text(),
            "namespace nodes",
            timeout=30,
        )
        client = net.client(host(net, 1, "udp-blocked"), "node1", locked=False)
        client.wait_ready()
        select(client)
        until(lambda: client.host.ping(SITE), "website through namespace exit")
        (supervisor,) = children(launcher.process.pid)
        with website(site) as listener, client.host.bind() as sender:
            sender.settimeout(20)
            sender.connect(listener.getsockname())
            server, (ip, _) = accept_from(listener, sender)
            with server:
                assert ip == OUTSIDE
                destinations = {}
                for pid in children(supervisor):
                    ns = ("nsenter", "-t", pid, "-n")
                    own = run(*ns, "ip", "-o", "-4", "addr", "show", "dev", "nm0").split()[3].split("/")[0]
                    destinations[own] = run(*ns, "ss", "-Htn", "state", "established")
                assert client_ip(client) in destinations[node_ip(ENTRY)]
                assert f"{server.getsockname()[0]}:{server.getsockname()[1]}" in destinations[node_ip(FAR)]
                upload_and_download((sender, server))


@pytest.mark.parametrize("mode", ["all", "off"])
@pytest.mark.parametrize("ip", [OUTSIDE, "203.0.113.6"], ids=["primary", "secondary"])
def test_the_exit_never_connects_to_a_local_service_or_a_published_port(mode, ip):
    with Lab() as lab:
        net = Web(lab, mode=mode)
        if ip != OUTSIDE:
            net.exit.run("ip", "addr", "add", ip + "/24", "dev", "eth1")
        net.exit.run(
            "iptables",
            "-t",
            "mangle",
            "-I",
            "PREROUTING",
            "-i",
            "nm0",
            "-p",
            "tcp",
            "--syn",
            "-d",
            ip,
            "-m",
            "comment",
            "--comment",
            "tunnel-syn",
        )
        # This rule sees a connection opened by the node. A connection forwarded
        # from the tunnel would go through PREROUTING instead.
        with (
            net.exit.bind(ip) as local,
            net.site.bind(SITE, port=local.getsockname()[1]),  # Keep the published port distinct.
            website(net.site) as published,
        ):
            local.listen()
            published_port = str(published.getsockname()[1])
            net.exit.run(
                "iptables",
                "-t",
                "nat",
                "-I",
                "OUTPUT",
                "-d",
                ip,
                "-p",
                "tcp",
                "--dport",
                published_port,
                "-j",
                "DNAT",
                "--to-destination",
                SITE,
            )
            # Show that a program on the exit itself would have reached both.
            for service in (local, published):
                address = ip, service.getsockname()[1]
                service.settimeout(3)
                with net.exit.bind() as proof:
                    proof.settimeout(3)
                    proof.connect(address)
                    with service.accept()[0] as accepted:
                        exchange(proof, accepted)
                with net.laptop.host.bind() as client:
                    client.settimeout(0.9)
                    with pytest.raises(ConnectionRefusedError if mode == "all" else TimeoutError):
                        client.connect(address)
                service.setblocking(False)
                with pytest.raises(BlockingIOError):
                    service.accept()
            lines = net.exit.run("iptables", "-t", "mangle", "-nvxL", "PREROUTING").splitlines()
            (count,) = [int(line.split()[0]) for line in lines if "tunnel-syn" in line]
            if mode == "all":
                assert count == 0
            else:
                assert count >= 2
            with (
                website(net.site) as listener,
                visit(net, listener, split=mode == "all") as ends,
            ):
                exchange(*ends)


def test_an_exit_that_can_bind_nonlocal_ips_fails_closed():
    with Lab() as lab:
        net = Web(lab)
        net.exit.run("sysctl", "-w", "net.ipv4.ip_nonlocal_bind=1")
        with website(net.site) as listener, net.laptop.host.bind() as client:
            client.settimeout(0.9)
            with pytest.raises(ConnectionRefusedError):
                client.connect(listener.getsockname())


def test_only_an_assigned_private_address_can_be_split():
    with Lab() as lab:
        net = Web(lab)
        private = "10.20.0.7"
        net.site.run("ip", "addr", "add", private + "/32", "dev", "eth0")
        net.exit.run("ip", "route", "add", private, "via", SITE)
        with net.site.bind(private) as listener:
            listener.listen()
            listener.settimeout(3)
            with net.laptop.host.bind() as client:
                client.settimeout(2)
                with pytest.raises(ConnectionRefusedError):
                    client.connect(listener.getsockname())
            net.control.query(f"INSERT INTO exits VALUES ({FAR}, '{private}', 1)")
            until(lambda: net.laptop.host.ping(private), "assigned private address")
            with visit(net, listener) as ends:
                exchange(*ends)
