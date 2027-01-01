"""Stock Tailscale clients reach the entry node over the relay when UDP can't."""

import time

import pytest

from testbed.lab import Lab, until
from testbed.tailscale import block_udp

from testbed.e2e.test_split_tcp import exchange
from testbed.e2e.test_tailnet_nodes import (
    ENTRY, FAR, RELAY, Network, WithEntry, WithRules, client_ip, connection, node_ip, opens,
    silence, transfer, write_rules,
)


def route(client):
    """How the entry answers `tailscale ping`, which also looks for a direct way."""
    return client.cli("ping", "--until-direct=false", "-c", "1", "--timeout=5s", node_ip(ENTRY))


def check_both_ways(network, client):
    own = client_ip(client)
    for i in (ENTRY, FAR):
        machine = network.hosts[i]
        assert client.host.ping(node_ip(i)) and machine.ping(own)
        assert transfer(client.host, machine, node_ip(i)) == own
        assert transfer(machine, client.host, own) == node_ip(i)


class HiddenEntry(Network):
    """The entry is behind a NAT, so its address is of no use to the clients."""

    def connect(self, i):
        if i != ENTRY:
            return super().connect(i)
        lab, machine = self.net.lab, self.hosts[i]
        inside = lab.segment("entry-lan")
        gateway = lab.host("entry-gateway", router=True)
        gateway.connect(inside, "192.168.77.1/24")
        gateway.nat(gateway.connect(self.lan, "192.0.2.77/24"), "easy")
        machine.connect(inside, "192.168.77.2/24")
        machine.run("ip", "route", "add", "default", "via", "192.168.77.1")


def test_a_client_changes_to_the_relay_and_back_when_udp_closes_and_opens():
    with Lab() as lab:
        network = Network(lab, "wireguard")
        client = network.client(1)
        sides = [(client.host, "192.0.2.101"), (network.hosts[ENTRY], "192.0.2.1")]
        derper = network.net.relay.daemon
        until(lambda: client.host.ping(node_ip(FAR)), "first ping")
        until(lambda: "via 192.0.2.101:" in route(client), "the direct way")

        with connection(client.host, network.hosts[FAR], node_ip(FAR), 443) as open_before:
            with silence(client.host, node_ip(FAR), limit=3):
                for machine, peer in sides:
                    block_udp(machine, peer)
            until(lambda: "via DERP(lab)" in route(client), "the relay")
            exchange(*open_before)
        check_both_ways(network, client)

        with silence(client.host, node_ip(FAR), limit=5):
            derper.stop()
            network.net.relay.start()
        # The entry has a new key, which the relay lets in only if the controller knows it.
        with silence(client.host, node_ip(FAR), limit=5):
            network.restart_node(ENTRY)
        check_both_ways(network, client)

        with silence(client.host, node_ip(FAR), limit=3):
            for machine, peer in sides:
                machine.run("iptables", "-D", "OUTPUT", "-p", "udp", "-d", peer, "-j", "DROP")
        until(lambda: "via 192.0.2.101:" in route(client), "the direct way again", timeout=30)
        # Now nobody needs the relay.
        with silence(client.host, node_ip(FAR), limit=3):
            network.net.relay.daemon.stop()


def test_clients_and_an_entry_behind_nat_meet_at_the_relay():
    with Lab() as lab:
        network = HiddenEntry(lab, "wireguard")
        outside = network.client(1)
        until(lambda: outside.host.ping(node_ip(FAR)), "first ping")
        check_both_ways(network, outside)
        # This one has sent nothing to the entry when the node speaks first.
        silent = network.client(2, nat="easy")
        until(lambda: network.hosts[FAR].ping(client_ip(silent)), "a silent client")
        check_both_ways(network, silent)


def test_a_client_that_lost_its_direct_way_in_silence_is_reached_over_the_relay():
    with Lab() as lab:
        network = Network(lab, "wireguard")
        client = network.client(1, nat="easy")
        until(lambda: client.host.ping(node_ip(FAR)), "first ping")
        until(lambda: "via 192.0.2.101:" in route(client), "the direct way")
        # As if the NAT had forgotten the client. Its own packets still get out.
        block_udp(network.hosts[ENTRY], "192.0.2.1")
        # The entry takes the relay after 15 s without a packet from the client.
        time.sleep(16)
        assert network.hosts[FAR].ping(client_ip(client))


@pytest.mark.parametrize("lost", ["192.0.2.1", "0.0.0.0/0"], ids=["one client", "everybody"])
def test_a_silent_client_is_still_reached_directly_when_the_relay_loses_its_network(lost):
    with Lab() as lab:
        network = Network(lab, "wireguard")
        client = network.client(1)
        until(lambda: client.host.ping(node_ip(FAR)), "first ping")
        until(lambda: "via 192.0.2.101:" in route(client), "the direct way")
        # Nobody hears that a connection ended.
        relay = network.net.relay.host
        for chain, side in (("INPUT", "-s"), ("OUTPUT", "-d")):
            relay.run("iptables", "-I", chain, side, lost, "-j", "DROP")
        # The client sends a last keepalive after 10 s. The entry trusts the direct way no longer
        # 15 s after that.
        time.sleep(30)
        answers = [network.hosts[FAR].ping(client_ip(client)) for _ in range(20)]
        assert all(answers), answers


def test_rules_count_over_the_relay():
    with Lab() as lab:
        write_rules(
            lab, ("alice", node_ip(FAR), "tcp:443"), (node_ip(RELAY), "alice", "tcp:22")
        )
        network = Network(lab, "wireguard", WithRules)
        alice, bob = (
            network.client(i, nat="udp-blocked", key=network.control.join_key(user))
            for i, user in enumerate(("alice", "bob"), 1)
        )
        relay, far = network.hosts[RELAY], network.hosts[FAR]
        until(lambda: opens(alice.host, far, node_ip(FAR), 443), "first connection")
        assert "via DERP(lab)" in route(alice)
        assert not opens(alice.host, far, node_ip(FAR), 80)
        assert opens(relay, alice.host, client_ip(alice), 22)
        assert not opens(far, alice.host, client_ip(alice), 22)
        bob.host.run("ip", "route", "add", "100.96.0.0/16", "dev", "tailscale0")
        assert not bob.host.ping(node_ip(FAR)) and not far.ping(client_ip(bob))


class WithoutRelay(WithEntry):
    uses_relay = False


def test_without_a_relay_clients_still_reach_an_entry_with_an_open_port():
    with Lab() as lab:
        network = Network(lab, "wireguard", WithoutRelay)
        client = network.client(1)
        until(lambda: client.host.ping(node_ip(FAR)), "first ping")
        check_both_ways(network, client)
