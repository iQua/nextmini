"""Plain transfers use one stream through a relay that is also a receiver."""

import pytest

from testbed.adapters import Nextmini
from testbed.lab import until


@pytest.mark.parametrize("mode", ["tcp", "quic", "max", "wireguard"])
def test_relay_and_two_leaves_receive_a_plain_file(mode, tmp_path):
    payload = tmp_path / "payload.bin"
    data = bytes(range(251)) * 18_001
    payload.write_bytes(data)
    config = f"""num_packet_processors = 1
[lossless_runtime_config]
queue_records = 1
[integration_test]
enabled = true
case_name = "plain"
group_label = "relay"
source_node_id = 1
receiver_ids = [2, 3, 4]
artifact_dir = "{tmp_path}"
payload_path = "{payload}"
block_size = 131072
[[integration_test.trees]]
tree_id = 0
edges = [[1, 2], [2, 3], [2, 4]]
"""
    with Nextmini(mode, 4, mesh=True, extra_node_config=config) as net:
        for name in ("source-1", "receiver-2", "receiver-3", "receiver-4"):
            status = tmp_path / f"{name}.status"
            until(lambda: status.exists() and status.read_text().strip(), name, timeout=30)
            assert status.read_text().strip() == "ok", net.logs()
            if name.startswith("receiver"):
                assert (tmp_path / f"{name}.bin").read_bytes() == data
