import json
import os
import socket
from contextlib import closing

import pytest

from testbed.lab import Lab, run


@pytest.mark.parametrize("mode", ["easy", "hard", "udp-blocked"])
def test_two_outside_servers_observe_mapping(mode):
    with Lab() as lab:
        inside, outside = lab.segment("inside"), lab.segment("outside")
        client = lab.host("client")
        client.connect(inside, "192.168.1.2/24")
        router = lab.host("gateway", router=True)
        router.connect(inside, "192.168.1.1/24")
        uplink = router.connect(outside, "192.0.2.1/24")
        router.nat(uplink, mode)
        client.run("ip", "route", "add", "default", "via", "192.168.1.1")

        servers = []
        for i in (2, 3):
            server = lab.host(f"observer{i}")
            addr = f"192.0.2.{i}"
            server.connect(outside, f"{addr}/24")
            # A broken route must not look like UDP blocking.
            client.run("ping", "-n", "-c1", "-W1", addr)
            servers.append(lab.enter_context(closing(server.bind(addr, socket.SOCK_DGRAM))))

        with client.bind("192.168.1.2", socket.SOCK_DGRAM) as src:
            src.settimeout(1)
            for server in servers:
                src.sendto(b"probe", server.getsockname())

            mappings = []
            for server in servers:
                server.settimeout(0.5)
                if mode == "udp-blocked":
                    with pytest.raises(TimeoutError):
                        server.recvfrom(256)
                    continue

                data, peer = server.recvfrom(256)
                assert data == b"probe" and peer[0] == "192.0.2.1"
                server.sendto(b"ok", peer)
                assert src.recvfrom(256) == (b"ok", server.getsockname())
                src.sendto(b"again", server.getsockname())
                assert server.recvfrom(256) == (b"again", peer)
                mappings.append(peer)

            if mode == "easy":
                assert mappings[0] == mappings[1]
            if mode == "hard":
                assert mappings[0] != mappings[1]


def test_segment_applies_mtu_rate_delay_and_loss():
    with Lab() as lab:
        net = lab.segment("lan")
        host = lab.host("shaped")
        dev = host.connect(net, "192.0.2.1/24", mtu=1350, rate_mbit=10, delay_ms=20, loss_pct=100)
        peer = lab.host("peer")
        other = peer.connect(net, "192.0.2.2/24")
        # Drop ICMP itself. Losing ARP would leave an outstanding retry after qdisc removal.
        mac = json.loads(peer.run("ip", "-j", "link", "show", other))[0]["address"]
        host.run("ip", "neigh", "add", "192.0.2.2", "lladdr", mac, "nud", "permanent", "dev", dev)
        assert json.loads(host.run("ip", "-j", "link", "show", dev))[0]["mtu"] == 1350
        qdiscs = json.loads(host.run("tc", "-j", "qdisc", "show", "dev", dev))
        opts = {q["kind"]: q["options"] for q in qdiscs}
        assert opts["tbf"]["rate"] == 1_250_000
        assert opts["netem"]["delay"]["delay"] == pytest.approx(0.020)
        assert opts["netem"]["loss-random"]["loss"] == 1
        assert not host.ping("192.0.2.2")
        stats = json.loads(host.run("tc", "-j", "-s", "qdisc", "show", "dev", dev))
        assert any(q["kind"] == "netem" and q["drops"] > 0 for q in stats)
        host.run("tc", "qdisc", "del", "dev", dev, "root")
        assert host.ping("192.0.2.2")


def test_failure_reaps_children_and_removes_networks():
    before = run("ip", "netns", "list")
    with pytest.raises(RuntimeError, match="intentional"), Lab() as lab:
        lan = lab.segment("lan")
        host = lab.host("sender")
        host.connect(lan, "192.0.2.1/24")
        port = str(host.port())
        child = host.start("server", "iperf3", "-s", "-p", port)
        child.wait_for(
            lambda: host.run("ss", "-Hlnt", "sport", "=", f":{port}"), "server listening"
        )
        raise RuntimeError("intentional")
    assert child.process.poll() is not None
    assert not os.path.exists(f"/proc/{child.process.pid}")
    assert not lab.path.exists()
    assert run("ip", "netns", "list") == before
