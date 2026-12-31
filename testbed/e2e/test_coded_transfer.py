"""Two disjoint relays, two leaves and a single packet processor per node."""

import re

import pytest

from testbed.adapters import Nextmini
from testbed.e2e.test_namespace_mode import Namespaces
from testbed.lab import Lab, until


def setup_transfer(path, *, cloudcast=False, missing=False, paced=False, trees=(3, 7)):
    data = bytes(range(251)) * (49001 if paced else 16001)
    payload = path / "input.bin"
    payload.write_bytes(data)
    settings = 'session_mode = "cloudcast"\ncloudcast_stripes = 3\nfec_default_tree_weights = [2.0, 1.0]' if cloudcast else (
        'session_mode = "fec"\nfec_default_symbols_per_block = 2'
    )
    if paced:
        settings += '\ndata_bucket = { rate = 2097152, bucket_size = 262144 }'
    config = f"""num_packet_processors = 1
metrics_collection_interval = 1
[lossless_runtime_config]
queue_records = 1
ready_grace_ms = {500 if missing else 3000}
fec_default_tree_ids = {list(trees)}
{settings}
[integration_test]
enabled = true
case_name = "coded"
group_label = "leaves"
source_node_id = 1
receiver_ids = [4, 5]
artifact_dir = "{path}"
payload_path = "{payload}"
block_size = {131072 if cloudcast else 131070}
receive_timeout_ms = 20000
"""
    for relay, tree in enumerate(trees, 2):
        edges = [[1, relay], [relay, 4]]
        if not missing:
            edges.append([relay, 5])
        config += f"[[integration_test.trees]]\ntree_id = {tree}\nedges = {edges}\n"
    return config, data


def verify(path, data, *, missing=False):
    def status(name):
        out = path / f"{name}.status"
        until(lambda: out.exists() and out.read_text().strip(), name, timeout=25)
        return out.read_text().strip()

    source = status("source-1")
    if missing:
        assert "incomplete, delivered to [4]" in source, source
    else:
        assert source == "ok", source
    for n in ([4] if missing else [4, 5]):
        assert status(f"receiver-{n}") == "ok"
        assert (path / f"receiver-{n}.bin").read_bytes() == data


@pytest.mark.parametrize("mode", ["tcp", "quic", "max", "wireguard"])
def test_cloudcast_keeps_weighted_stripes_on_sparse_tree_ids(mode, tmp_path, monkeypatch):
    monkeypatch.setenv("RUST_LOG", "info")
    monkeypatch.setenv("NO_COLOR", "1")
    config, data = setup_transfer(tmp_path, cloudcast=True)
    with Nextmini(mode, 5, mesh=True, extra_node_config=config) as net:
        verify(tmp_path, data)
        stats = re.findall(r"Lossless transfer tree .*?tree=(\d+) records=(\d+) extra_symbols=(\d+)",
                           net.nodes[0].log.read_text())
        assert sorted(stats) == [("3", "21", "0"), ("7", "10", "0")]


@pytest.mark.parametrize("mode", ["tcp", "quic", "wireguard"])
def test_coded_group_reports_the_only_reachable_receiver(mode, tmp_path):
    config, data = setup_transfer(tmp_path, missing=True, trees=(3,))
    with Nextmini(mode, 5, mesh=True, extra_node_config=config):
        verify(tmp_path, data, missing=True)


@pytest.mark.parametrize("mode", ["tcp", "quic", "wireguard"])
def test_coded_transfer_survives_the_death_of_an_active_relay(mode, tmp_path):
    config, data = setup_transfer(tmp_path, paced=True)
    with Nextmini(mode, 5, mesh=True, extra_node_config=config) as net:
        query = ("SELECT count(DISTINCT remote_node_id) FROM metrics "
                 "WHERE local_node_id=1 AND remote_node_id IN (2,3) AND bytes >= 131070")
        until(lambda: net.query(query) == "2" or (tmp_path / "source-1.status").exists(),
              "both trees carrying payload", timeout=12)
        assert net.query(query) == "2" and not (tmp_path / "source-1.status").exists()
        net.nodes[1].stop(kill=True)
        verify(tmp_path, data)


@pytest.mark.parametrize("mode", ["tcp", "quic", "wireguard"])
def test_namespace_coded_transfer_uses_the_faster_tree(mode, tmp_path):
    config, data = setup_transfer(tmp_path, paced=True)
    with Lab() as lab:
        net = Namespaces(lab)
        net.start(f"""protocol = "{mode}"
[topology]
n_nodes = 5
edges = [[1,2],[1,3],[2,4],[2,5],[3,4],[3,5]]
[routing]
protocol = "shortest_path"
""", f"""n_nodes = 5
controller_addr = "127.0.0.1:{net.port}"
private_network_name = "ns"
num_tun_queues = 1
enable_local_interface = false
interval_between_spawn = 1
child_start_delay_ms = 0
{config}""")
        port = f"nm{net.launcher.process.pid:x}-1a"
        net.host.run("tc", "qdisc", "replace", "dev", port, "root", "netem", "rate", "4mbit")
        verify(tmp_path, data)
        stats = re.findall(r"Lossless transfer tree .*?tree=(\d+) records=(\d+)", net.launcher.log.read_text())
        counts = {int(k): int(n) for k, n in stats}
        assert 0 < counts[3] < counts[7], counts
