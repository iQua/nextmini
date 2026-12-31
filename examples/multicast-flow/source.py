"""Creates a group on node 1, installs its tree and sends one message to nodes 3 and 6."""

import nextmini_py as nm

dp = nm.Dataplane("node1.toml")
dp.wait_for_topology_ready(timeout_ms=300_000)
dp.create_group("job-42")
group = dp.group_is_ready(timeout_ms=5_000)
assert group, "The controller did not create the group. Is the label in use?"
group_id, group_ip, src_node_id = group
dp.set_group_routes(group_id, [(src_node_id, 3), (src_node_id, 6)])
assert dp.wait_for_group_routes(group_id, src_node_id, timeout_ms=5_000)

input(f"Group {group_id}, {group_ip}. Press Enter when nodes 3 and 6 are ready. ")
session = dp.send_data(group_id, group_ip, [3, 6], nm.PacketView(b"hello"))
print("Delivered:", dp.lossless_wait(session, timeout_ms=30_000), dp.lossless_receivers(session))
input("Press Enter when nodes 3 and 6 have left. ")
