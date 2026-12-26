import pytest

from testbed.adapters import WireGuardUnavailable, adapter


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
                net.check_derp()
    except WireGuardUnavailable as error:
        pytest.skip(str(error))
