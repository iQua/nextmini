"""Exercise the control service through unmodified Tailscale clients."""

import errno
import http.client
import json
import os
import re
import signal
import socket
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

from testbed import tailscale
from testbed.control import Endpoint, Headscale, Nextmini
from testbed.lab import Lab, until
from testbed.postgres import Postgres

EPHEMERAL_LIMIT = 120


@pytest.fixture(scope="module", params=[Headscale, Nextmini])
def server(request):
    return request.param


@pytest.fixture(scope="module")
def net(server):
    with Lab() as lab:
        yield tailscale.Tailnet(lab, lab.segment("lan"), server=server)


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


def start_resolver(host, *, address="127.0.0.1", answer="192.0.2.42"):
    # Answer one ordinary name and return NXDOMAIN for everything else, including
    # the short name that falls back to this resolver after a rename.
    dns = host.start(f"resolver-{host.ns}", "python3", "-u", "-c", r"""
import socket
import struct
import sys

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("0.0.0.0", 0))
print(sock.getsockname()[1])
answer = struct.pack("!HHHIH", 0xC00C, 1, 1, 0, 4) + socket.inet_aton(sys.argv[1])
while True:
    query, src = sock.recvfrom(4096)
    end = query.find(b"\0", 12)
    if end < 0 or end + 5 > len(query):
        continue
    question = query[12:end + 5]
    found = question == b"\x03www\x07example\x03org\0\0\x01\0\x01"
    header = query[:2] + struct.pack("!5H", 0x8180 if found else 0x8183, 1, found, 0, 0)
    sock.sendto(header + question + (answer if found else b""), src)
""", answer)
    port = dns.wait_for(lambda: dns.logs().strip(), "resolver")
    chain = "OUTPUT" if address == "127.0.0.1" else "PREROUTING"
    host.run(
        "iptables", "-t", "nat", "-I", chain, "-p", "udp", "-d", address,
        "--dport", "53", "-j", "REDIRECT", "--to-ports", port,
    )


def test_magic_dns_tracks_renames_and_preserves_the_local_resolver(net):
    a, b = [net.client(host(net, i), f"node{i}", locked=False) for i in (13, 14)]
    a.wait_ready()
    b.wait_ready()
    wait_for_join([a], b)
    a.wait_direct(b, "192.0.2.14")

    def resolvers():
        return a.host.run("cat", "/etc/resolv.conf")

    def lookup(name):
        return a.host.run("getent", "ahostsv4", name).split()[0]

    start_resolver(a.host)
    original = resolvers()
    assert original == "nameserver 127.0.0.1"
    a.cli("set", "--accept-dns=true")
    until(lambda: "100.100.100.100" in resolvers(), "Tailscale DNS", timeout=5)
    assert lookup(b.name) == lookup("node14.tailnet.internal") == b.ip
    assert a.host.ping(b.name) and a.host.ping("node14.tailnet.internal")
    assert lookup("www.example.org.") == "192.0.2.42"
    b.cli("set", "--hostname=renamed")
    name = "renamed.tailnet.internal."
    until(lambda: a.peer(b)["DNSName"] == b.status()["Self"]["DNSName"] == name, "rename")
    assert lookup("renamed") == lookup(name) == b.ip
    for old in (b.name, "node14.tailnet.internal."):
        with pytest.raises(RuntimeError, match="exited 2"):
            lookup(old)
    a.cli("set", "--accept-dns=false")
    until(lambda: resolvers() == original, "original resolver")
    assert lookup("www.example.org.") == "192.0.2.42"
    with pytest.raises(RuntimeError, match="exited 2"):
        lookup(name)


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
    assert all(c.peer(peer) for c, peer in [(a, b), (b, a)])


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
            if status.get("TailscaleIPs"):
                pytest.fail("a used key admitted a new node")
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


def test_control_restart_preserves_ping_and_announces_new_peer(server):
    # Restarting the shared server would reset its ephemeral node timer.
    with tailscale.Tailscale(server=server) as network:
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
    assert all(c.peer(peer) for c, peer in [(a, b), (b, a)])


@pytest.fixture(params=[False, True], ids=["direct", "relay"])
def user_clients(request):
    relay = request.param
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=Nextmini)
        clients = {}
        users = {1: "alice", 2: "alice", 3: "bob", 4: "bob"}
        for i, user in users.items():
            node = host(net, i)
            if relay:
                # Block all client pairs, leaving the shared relay and STUN reachable.
                tailscale.block_udp(node, "192.0.2.0/29")
            start_resolver(node)
            key = net.control.join_key(user)
            clients[i] = net.client(node, f"node{i}", key=key, locked=False)

        for client in clients.values():
            client.wait_ready()
        for client in clients.values():
            client.cli("set", "--accept-dns=true")
            client.daemon.wait_for(
                lambda: "100.100.100.100" in client.host.run("cat", "/etc/resolv.conf"), "Tailscale DNS"
            )

        rows = [line.split() for line in net.control.nodes().splitlines()[2:]]
        assert {row[0]: row[3] for row in rows} == {f"node{i}": user for i, user in users.items()}
        yield users, clients, relay


def test_nextmini_only_connects_machines_of_the_same_user(user_clients):
    users, clients, relay = user_clients
    for i, j in [(1, 2), (2, 1), (3, 4), (4, 3)]:
        a, b = clients[i], clients[j]
        if relay:
            a.wait_relay(b)
        else:
            a.wait_direct(b, f"192.0.2.{j}")
        assert a.host.ping(b.name)
        names = [peer["DNSName"] for peer in a.status()["Peer"].values()]
        assert names == [f"{b.name}.tailnet.internal."]
        for k, other in clients.items():
            if users[k] != users[i]:
                for name in (other.name, f"{other.name}.tailnet.internal."):
                    with pytest.raises(RuntimeError, match="exited 2"):
                        a.host.run("getent", "ahostsv4", name)
                assert not a.host.ping(other.ip)


@pytest.mark.parametrize("by_name", [False, True], ids=["address", "magicdns"])
def test_nextmini_keeps_tcp_connected_across_restarts(user_clients, by_name):
    users, clients, relay = user_clients
    caller, server, stranger = clients[1], clients[2], clients[3]
    net = caller.net
    if relay:
        caller.wait_relay(server)
    else:
        caller.wait_direct(server, "192.0.2.2")

    with server.host.bind(server.ip) as listener:
        listener.settimeout(10)
        listener.listen()
        address = listener.getsockname()
        # Resolve the name inside the caller's namespace, using its own resolv.conf.
        echo = caller.host.start(
            "echo", "python3", "-c", """
import socket, sys
with socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=10) as s:
    s.settimeout(None)
    while data := s.recv(4096):
        s.sendall(data)
""", server.name if by_name else server.ip, str(address[1]),
        )
        conn, peer = listener.accept()
        with conn, conn.makefile("rb") as replies, ThreadPoolExecutor(max_workers=1) as worker:
            conn.settimeout(10)
            assert peer[0] == caller.ip
            who = json.loads(server.cli("whois", "--json", f"{peer[0]}:{peer[1]}"))
            assert who["UserProfile"]["LoginName"] == users[1]
            assert who["Node"]["Name"] == f"{caller.name}.tailnet.internal."

            def exchange():
                payload = os.urandom(1024)
                conn.sendall(payload)
                reply = replies.read(len(payload))
                if len(reply) < len(payload):
                    echo.process.wait(timeout=10)  # EOF can precede the traceback.
                assert reply == payload, echo.logs()

            def during(operation, *args):
                # Keep sending during each transition and require progress in each new state.
                task = worker.submit(operation, *args)
                while not task.done():
                    exchange()
                    time.sleep(0.05)
                task.result()
                exchange()

            def new_connection():
                with caller.host.bind(caller.ip) as fresh:
                    fresh.settimeout(10)
                    fresh.connect(address)
                    fresh.sendall(b"x")
                    with listener.accept()[0] as accepted:
                        accepted.settimeout(10)
                        assert accepted.recv(1) == b"x"

            def refused():
                stranger.daemon.wait_for(
                    lambda: stranger.host.ping(clients[4].ip), "other user's own peer reachable"
                )
                with stranger.host.bind(stranger.ip) as other:
                    other.settimeout(3)
                    assert other.connect_ex(address) in (errno.ENETUNREACH, errno.EAGAIN)

            def rename(name):
                # A new name reaching the caller proves that both map streams recovered.
                server.cli("set", f"--hostname={name}")
                until(lambda: caller.peer(server)["DNSName"] == f"{name}.tailnet.internal.", "rename")

            exchange()
            during(refused)
            during(net.control.stop)
            during(new_connection)
            during(net.control.start, net.relay)
            during(rename, "renamed")
            during(net.control.db.stop)
            during(net.control.db.start)
            # Close the controller's connections before the restarted database shuts down.
            net.lab.callback(net.control.stop)
            during(rename, server.name)
        assert echo.process.wait(timeout=10) == 0, echo.logs()


class WithPolicy(Nextmini):
    tailnet_settings = 'policy = "policy.json"'


def policy_clients(lab, users, grant):
    if grant:
        (lab.path / "policy.json").write_text(json.dumps({"grants": [grant]}))
    net = tailscale.Tailnet(lab, lab.segment("lan"), server=WithPolicy if grant else Nextmini)
    clients = []
    for i, user in enumerate(users, 1):
        client = net.client(host(net, i), f"node{i}", key=net.control.join_key(user))
        client.wait_ready()
        clients.append(client)
    return clients


@contextmanager
def service(client, proto="tcp", ports=("80", "443")):
    # The client filters the real destination port before Linux redirects it to our socket.
    kind = socket.SOCK_STREAM if proto == "tcp" else socket.SOCK_DGRAM
    with client.host.bind(client.ip, kind) as sock:
        for port in ports:
            client.host.run(
                "iptables", "-t", "nat", "-A", "PREROUTING", "-i", "tailscale0",
                "-p", proto, "--dport", port, "-j", "REDIRECT", "--to-ports", str(sock.getsockname()[1]),
            )
        sock.settimeout(5)
        if proto == "tcp":
            sock.listen()
        yield sock


def blocked(src, dst, port):
    with src.host.bind(src.ip) as sock:
        sock.settimeout(2)
        assert sock.connect_ex((dst.ip, port)) == errno.EAGAIN


def test_nextmini_policy_allows_only_the_granted_tcp_direction_and_port():
    with Lab() as lab:
        grant = {"src": ["alice"], "dst": ["bob"], "ip": ["tcp:443"]}
        b, a, c, d = policy_clients(lab, ["bob", "alice", "carol", "carol"], grant)
        a.wait_direct(b, "192.0.2.1")
        assert not b.host.ping(a.ip)
        for src, dst, user in [(a, b, "bob"), (b, a, "alice")]:
            assert len(src.status()["Peer"]) == 1
            who = json.loads(src.cli("whois", "--json", dst.ip))
            assert who["UserProfile"]["LoginName"] == user
            assert who["Node"]["Name"] == f"{dst.name}.tailnet.internal."
        assert not c.status().get("Peer") and not d.status().get("Peer")
        with service(a), service(b) as listener, a.host.bind(a.ip) as sock:
            sock.settimeout(5)
            sock.connect((b.ip, 443))
            with listener.accept()[0] as conn:
                conn.sendall(b"x")
                assert sock.recv(1) == b"x"
            blocked(a, b, 80)
            blocked(b, a, 443)


def test_nextmini_policy_allows_udp_range_but_not_tcp():
    with Lab() as lab:
        grant = {"src": ["alice"], "dst": ["bob"], "ip": ["udp:80-81"]}
        a, b = policy_clients(lab, ["alice", "bob"], grant)
        a.wait_direct(b, "192.0.2.2")
        # Distinct listeners keep the two UDP flows distinct after redirection.
        with (
            service(b, "udp") as low,
            service(b, "udp", ("81",)) as high,
            a.host.bind(a.ip, socket.SOCK_DGRAM) as src,
        ):
            src.settimeout(5)
            for port, dst in [(80, low), (81, high)]:
                src.sendto(b"ok", (b.ip, port))
                assert dst.recvfrom(8) == (b"ok", src.getsockname())
                dst.sendto(b"reply", src.getsockname())
                assert src.recvfrom(8) == (b"reply", (b.ip, port))
            src.sendto(b"no", (b.ip, 443))
            low.settimeout(1)
            with pytest.raises(TimeoutError):
                low.recv(8)
        with service(b):
            blocked(a, b, 80)


@pytest.mark.parametrize("policy", [False, True], ids=["no-file", "self"])
def test_nextmini_policy_same_user_access(policy):
    with Lab() as lab:
        grant = {"src": ["autogroup:member"], "dst": ["autogroup:self"], "ip": ["*"]}
        a, b, c = policy_clients(lab, ["alice", "alice", "bob"], grant if policy else None)
        a.wait_direct(b, "192.0.2.2")
        b.wait_direct(a, "192.0.2.1")
        assert not c.status().get("Peer")
        with service(b) as listener, a.host.bind(a.ip) as sock:
            sock.settimeout(5)
            sock.connect((b.ip, 80))
            listener.accept()[0].close()


def test_nextmini_policy_restart_replaces_the_filter_for_new_connections():
    with Lab() as lab:
        grant = {"src": ["alice"], "dst": ["bob"], "ip": ["tcp:443"]}
        a, b = policy_clients(lab, ["alice", "bob"], grant)
        a.wait_direct(b, "192.0.2.2")
        with service(b) as listener, a.host.bind(a.ip) as old:
            old.settimeout(5)
            old.connect((b.ip, 443))
            with listener.accept()[0] as conn:
                a.net.control.stop()
                grant["ip"] = ["tcp:80"]
                (lab.path / "policy.json").write_text(json.dumps({"grants": [grant]}))
                a.net.control.start(a.net.relay)
                # A successful connection to the new port proves the new map arrived.
                with a.host.bind(a.ip) as fresh:
                    fresh.settimeout(15)
                    fresh.connect((b.ip, 80))
                    listener.accept()[0].close()
                blocked(a, b, 443)
                old.sendall(b"x")
                conn.settimeout(5)
                assert conn.recv(1) == b"x"


class Operator(Nextmini):
    tailnet_settings = 'login = "operator"'


def login_id(net, up, previous=None):
    pattern = re.escape(net.endpoint.url) + r"/login/([0-9a-f]{32,})\s"
    return up.wait_for(
        lambda: next((i for i in re.findall(pattern, up.log.read_text()) if i != previous), None),
        "login link from tailscale up",
    )


def login_page(net, login):
    endpoint = net.endpoint
    context = ssl.create_default_context(cafile=endpoint.cert)
    with context.wrap_socket(endpoint.host.bind(), server_hostname=endpoint.ip) as sock:
        sock.settimeout(5)
        sock.connect((endpoint.ip, endpoint.port))
        sock.sendall(f"GET /login/{login} HTTP/1.1\r\nHost: {endpoint.ip}\r\n\r\n".encode())
        with http.client.HTTPResponse(sock) as response:
            response.begin()
            return response.status, response.read().decode().replace(login, "[redacted]")


@pytest.mark.parametrize(
    "event", ["approve", "expired", "restart", "postgres", "other-machine", "lost-reply", "removed"]
)
def test_nextmini_login_link_joins_only_after_approval(event):
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=Operator)
        peer = net.client(host(net, 1), "node1")
        peer.wait_ready()
        client = tailscale.Client(net, host(net, 2), "node2", key=None, locked=False)
        up = client.up()
        login = login_id(net, up)
        status, page = login_page(net, login)
        assert status == 200 and "node2" in page
        assert "controller tailnet-approve [redacted] --user NAME" in page
        if event == "expired":
            net.control.query("UPDATE tailnet_logins SET expires_at = now()")
            assert login_page(net, login) == login_page(net, "0" * 64) == (404, "")
            with pytest.raises(RuntimeError, match="unknown or expired"):
                net.control.approve(login, net.user)
            login = login_id(net, up, login)
        elif event == "restart":
            net.control.stop()
            net.control.start(net.relay)
        elif event == "postgres":
            net.control.db.stop()
            net.control.db.start()
            lab.callback(net.control.stop)
        elif event == "other-machine":
            other = tailscale.Client(net, host(net, 3), "node3", key=None, locked=False)
            other_up = other.up()
            login_id(net, other_up)
        elif event == "lost-reply":
            block = ["INPUT", "-p", "tcp", "--sport", str(net.endpoint.port), "-j", "DROP"]
            client.host.run("iptables", "-I", *block)
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "1"
        assert "node2" in net.control.approve(login, net.user)
        if event == "lost-reply":
            until(lambda: net.control.query("SELECT count(*) FROM tailnet_nodes") == "2", "commit")
            assert not client.status().get("TailscaleIPs")
            client.host.run("ss", "-K", "dst", net.endpoint.ip, "dport", "=", f":{net.endpoint.port}")
            client.host.run("iptables", "-D", *block)
        assert up.process.wait(timeout=15) == 0, up.logs()
        client.wait_ready()
        peer.wait_direct(client, "192.0.2.2")
        if event == "removed":
            net.control.nodes("--remove", client.name)
            until(lambda: not peer.peer(client), "online removal", timeout=5)
            up = client.up("--force-reauth")
            login = login_id(net, up, login)
            assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "1"
            assert "node2" in net.control.approve(login, net.user)
            assert up.process.wait(timeout=15) == 0, up.logs()
            client.wait_ready()
            peer.wait_direct(client, "192.0.2.2")
        if event == "other-machine":
            assert other_up.running() and not other.status().get("TailscaleIPs")
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "2"
        assert login_page(net, login) == (404, "")
        with pytest.raises(RuntimeError, match="unknown or expired"):
            net.control.approve(login, net.user)
        if login in net.control.server.log.read_text():
            pytest.fail("controller logged a login ID")


def test_nextmini_login_link_is_off_by_default():
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=Nextmini)
        client = tailscale.Client(net, host(net, 1), "node1", key=None, locked=False)
        up = client.up()
        assert up.process.wait(timeout=10) != 0
        assert "This server needs an auth key" in up.logs() and "/login/" not in up.logs()
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "0"


class Expiring(Operator):
    tailnet_settings = Operator.tailnet_settings + "\nnode_key_days = 90"


def expiring_pair(lab, link=False):
    net = tailscale.Tailnet(lab, lab.segment("lan"), server=Expiring)
    peer = net.client(host(net, 1), "node1")
    key = None if link else net.control.join_key(net.user)
    client = tailscale.Client(net, host(net, 2), "node2", key=key, locked=False)
    if link:
        net.control.approve(login_id(net, client.up()), net.user)
    peer.wait_ready()
    client.wait_ready()
    peer.wait_direct(client, "192.0.2.2")
    return net, peer, client


def move_key_deadline(client, seconds):
    # Days are too long for a test. Move the stored deadline and let the controller reload it.
    client.net.control.query(
        f"UPDATE tailnet_nodes SET key_expires_at = now() + interval '{seconds} seconds' "
        f"WHERE name = '{client.name}'; SELECT pg_notify('tailnet_removed', '')"
    )


def key_expiry(client):
    return client.status()["Self"].get("KeyExpiry")


def test_nextmini_expired_key_needs_a_fresh_join_key_of_the_same_user():
    with Lab() as lab:
        net, peer, client = expiring_pair(lab)
        fresh = "SELECT bool_and(key_expires_at BETWEEN now() + '89 days' AND now() + '90 days') FROM tailnet_nodes"
        assert net.control.query(fresh) == "t"
        limit = peer.peer(client)["KeyExpiry"]
        move_key_deadline(client, 5)
        until(lambda: key_expiry(client) == peer.peer(client)["KeyExpiry"] < limit, "new deadline", timeout=4)
        until(lambda: not peer.peer(client), "expired peer removal", timeout=5)
        assert not peer.host.ping(client.ip)
        client.daemon.wait_for(lambda: client.status()["BackendState"] == "NeedsLogin", "login request")
        assert not client.host.ping(peer.ip)

        up = client.up(f"--auth-key=file:{net.control.join_key('bob')}")
        assert up.process.wait(timeout=10) != 0
        assert net.control.used_key_error in up.logs()
        assert net.control.query("SELECT count(*) FROM tailnet_auth_keys WHERE used_at IS NULL") == "1"
        assert not peer.peer(client)

        address = client.ip
        up = client.up(f"--auth-key=file:{net.control.join_key(net.user)}")
        assert up.process.wait(timeout=15) == 0, up.logs()
        client.wait_ready()
        assert client.ip == address
        assert net.control.query(fresh) == "t"
        peer.wait_direct(client, "192.0.2.2")


def test_nextmini_key_that_expired_during_an_outage_needs_approval_for_the_same_user():
    with Lab() as lab:
        net, peer, client = expiring_pair(lab, link=True)
        address = client.ip
        # A restarted client reads its own last deadline from disk, so let it hear of the new one.
        limit = key_expiry(client)
        move_key_deadline(client, 5)
        until(lambda: key_expiry(client) < limit, "new deadline", timeout=4)
        net.control.stop()
        client.stop()
        passed = "SELECT bool_or(key_expires_at < now()) FROM tailnet_nodes"
        until(lambda: net.control.query(passed) == "t", "deadline")
        net.control.start(net.relay)
        until(lambda: not peer.peer(client), "expired peer removal")

        client.start()
        up = client.up()
        login = login_id(net, up)
        net.control.approve(login, "bob")
        login = login_id(net, up, login)
        assert not peer.peer(client)
        net.control.approve(login, net.user)
        assert up.process.wait(timeout=15) == 0, up.logs()
        client.wait_ready()
        assert client.ip == address
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "2"
        peer.wait_direct(client, "192.0.2.2")


def test_nextmini_no_expiry_keeps_or_restores_a_machine():
    with Lab() as lab:
        net, peer, client = expiring_pair(lab)

        def unlimited():
            node = peer.peer(client)
            return node and "KeyExpiry" not in node and not key_expiry(client)

        net.control.nodes("--no-expiry", client.name)
        until(unlimited, "no deadline", timeout=5)
        assert key_expiry(peer)
        # The command also gives an expired machine its access back.
        move_key_deadline(client, 1)
        until(lambda: not peer.peer(client), "expired peer removal", timeout=5)
        address = client.ip
        net.control.nodes("--no-expiry", client.name)
        client.wait_ready()
        assert client.ip == address
        until(unlimited, "no deadline")
        peer.wait_direct(client, "192.0.2.2")


def test_nextmini_keeps_the_same_row_until_logout():
    with Lab() as lab:
        net = tailscale.Tailnet(lab, lab.segment("lan"), server=Nextmini)
        identity = "SELECT id, name, user_name FROM tailnet_nodes"
        client = net.client(host(net, 1), "node1", locked=False)
        client.wait_ready()
        assert net.control.query(identity) == "1|node1|testbed"
        assert net.control.query("SELECT used_at IS NOT NULL FROM tailnet_auth_keys") == "t"
        # Without node_key_days a key has no limit.
        assert net.control.query("SELECT key_expires_at IS NULL FROM tailnet_nodes") == "t"
        assert not key_expiry(client)

        client.restart()
        assert net.control.query(identity) == "1|node1|testbed"
        second = net.client(host(net, 2), "node2", key=client.key)
        wait_for_refusal(second)
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "1"
        client.cli("logout")
        assert net.control.query("SELECT count(*) FROM tailnet_nodes") == "0"


def test_nextmini_lists_and_removes_machines_by_name():
    with tailscale.Tailscale(server=Nextmini) as network:
        a, b = network.clients
        control = network.net.control
        listing = control.nodes()
        assert "online" in listing.lower()
        for c in a, b:
            row = next(line.split() for line in listing.splitlines() if line.startswith(c.name))
            assert set(row[1:3]) == set(c.status()["TailscaleIPs"])
            assert row[3:5] == ["testbed", "false"]
            assert row[5].endswith("Z") and row[6] == "999"
        with pytest.raises(RuntimeError, match="No tailnet node"):
            control.nodes("--remove", "unknown")
        old_ip = b.ip
        b.stop()
        until(lambda: not a.peer(b)["Online"], "peer offline")
        control.nodes("--remove", b.name)
        until(lambda: not a.peer(b), "offline removal", timeout=5)
        control.join_key(network.net.user).replace(b.key)
        b.start()
        # For a moment, the client says "Running" with its old address.
        until(lambda: b.sock.is_socket() and old_ip not in (b.status()["TailscaleIPs"] or [old_ip]), "new address")
        b.wait_ready()
        assert b.ip != old_ip
        wait_for_join([a], b)
        assert control.nodes("--remove", b.name) == ""
        until(lambda: not a.peer(b), "online removal", timeout=5)
        assert b.name not in control.nodes()
        a.stop()
        control.stop()
        assert a.name in control.nodes()
        note = control.nodes("--remove", a.name)
        assert note == ("No controller is connected to this database, "
                        "so the machine keeps its access until one is.")
        assert control.query("SELECT count(*) FROM tailnet_nodes") == "0"


def test_nextmini_restarts_a_known_client_without_postgres():
    with tailscale.Tailscale(server=Nextmini) as network:
        a, b = network.clients
        network.net.control.db.stop()
        a.restart()
        a.wait_direct(b, "192.0.2.2")


def test_nextmini_lists_before_first_start_but_requires_tailnet_for_keys():
    with Lab() as lab:
        control = Nextmini(Endpoint(lab, lab.segment("lan")))
        db = Postgres(control.host)
        (lab.path / "config.toml").write_text(db.config)
        assert control.nodes().endswith("HOME RELAY")
        with pytest.raises(RuntimeError, match=r"\[tailnet\]"):
            control.join_key("testbed")
        assert db.query("SELECT count(*) FROM tailnet_auth_keys") == "0"
