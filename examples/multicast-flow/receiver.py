"""Joins a group, receives one message and leaves. Usage: python receiver.py NODE"""

import sys

import nextmini_py as nm

dp = nm.Dataplane(f"node{sys.argv[1]}.toml")
dp.wait_for_topology_ready(timeout_ms=300_000)
group_id = int(input("Group number from node 1? "))
dp.join_group(group_id)
assert dp.wait_for_local_membership(group_id, timeout_ms=5_000)

session = dp.receive_data(group_id, source_node_id=1)
print("Ready:", dp.node_id, flush=True)
assert dp.lossless_wait(session, timeout_ms=120_000)
print("Received:", bytes(dp.get_data_buffer(session).read()))
dp.leave_group(group_id)
# Nothing confirms the leave, and a node that stops discards unsent messages.
input("Press Enter to stop the node. ")
