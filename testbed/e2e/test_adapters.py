import pytest

from testbed.adapters import WireGuardUnavailable, adapter


def test_adapter_has_an_explicit_lifecycle():
    pair = adapter("direct")
    try:
        pair.start()
        pair.wait_ready()
        assert pair.hosts[0].ping(pair.address(1)), pair.logs()
    finally:
        pair.stop()
    assert not pair.lab.path.exists()


@pytest.mark.parametrize("name", ["direct", "wireguard", "tailscale"])
def test_pair_routes_between_isolated_endpoints(name):
    try:
        with adapter(name) as net:
            assert net.address(0) != net.address(1)
            for i in range(2):
                host = net.hosts[i]
                assert not host.run("ip", "route", "show", "default")
                assert host.ping(net.address(1 - i)), net.logs()
            if name == "tailscale":
                for node in net.nodes:
                    if "trying bootstrapDNS" in node.log.read_text():
                        pytest.fail("tailscaled attempted public bootstrap DNS")
                net.check_derp()
    except WireGuardUnavailable as error:
        pytest.skip(str(error))
