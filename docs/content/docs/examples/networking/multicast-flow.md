---
title: "Multicast flow lifecycle"
description: "Walks through multicast flow setup, routing, and data delivery with one source and member nodes."
---


This walkthrough shows the controller/dataplane interactions for a simple multicast group where node `1` acts as the source and nodes `3` and `6` subscribe as members.

---

## 1. Source creates a group

Source node (dataplane) sends:

```
CreateGroup { label: "job-42" }
```

Controller responds to the source with:

```
GroupCreated { group_id: 7, group_ip: 239.255.0.6, src_node_id: 1 }
```

The controller takes the address from the [multicast pool](/docs/config/controller#multicast-configuration). With the default pool, group `1` gets `239.255.0.0` and group `7` gets `239.255.0.6`.

It also broadcasts the allocation to every node:

```
InstallGroupDirectory {
    groups: [{ group_id: 7, group_ip: 239.255.0.6 }]
}
```

Dataplane updates its `group_ip → group_id` directory upon receiving the directory install.

---

## 2. Source installs a multicast DAG

The source (or an external solver) supplies explicit DAG edges for the group:

```
SetGroupRoutes { group_id: 7, edges: [(1, 3), (1, 6)] }
```

The controller stores the edges in `group_routes` and pushes `InstallGroupRoutes` to
nodes referenced by the DAG.

`SetGroupRoutes` installs tree `0`. The controller computes each route ID as `8388608 + group_id * 256 + tree_id`, so group `7` on tree `0` uses route `8390400`. The source, node `1`, receives the following entry.

```
InstallGroupRoutes {
    group_id: 7,
    src_node_id: 1,
    routes: [{
        route_id: 8390400,
        tree_id: 0,
        next_hops: [3, 6],
        src_node_id: 1,
        group_id: 7
    }]
}
```

---

## 3. Members join

Nodes `3` and `6` issue join requests:

```
JoinGroup { group_id: 7 }
```

Each membership change triggers a Postgres notification. The controller:

1. Fetches all members for group `7`.
2. Reuses the stored DAG edges from `group_routes`.
3. Rebuilds per-node routes (including local delivery for members).
4. Sends `InstallGroupRoutes` to every node affected by the DAG (including source and members).

Node `3` receives a payload that includes local delivery:

```
InstallGroupRoutes {
    group_id: 7,
    src_node_id: 1,
    routes: [{
        route_id: 8390400,
        tree_id: 0,
        next_hops: [3],
        src_node_id: 1,
        group_id: 7
    }]
}
```

---

## 4. Traffic delivery

The source application sends packets to `239.255.0.6`.

- The dataplane recognizes the destination IP as a multicast group.
- Node 1 chooses tree 0 and writes path number `8390400`, source `1` and group `7` in the header.
- Each relay looks up `8390400`, checks the endpoints and sends one copy to each downstream hop while at least two hops remain.
- An IPv4 receiver checks both inner addresses before local delivery, even if the packet has no hops left.
- For a lossless transfer, the relay follows the same path on a dedicated stream. The flow ID combines the source user-space address, `239.255.0.6` and the transfer number.

---

## 5. Member leaves

When node `6` leaves:

```
LeaveGroup { group_id: 7 }
```

The controller rebuilds the per-node routes from the stored edges. Node `6` receives an empty route list if still connected, ending local delivery. The source continues to forward to `6` until it changes the DAG.

---

## The same steps in Python

These two programs follow the steps above with the [`nextmini_py` bindings](/docs/python-api) and one [lossless transfer](/docs/python-api#lossless-sessions). They need a controller and six nodes with a link from node `1` to `3` and from `1` to `6`, for example a full mesh. Start the first program on node `1`.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/node1.toml")
dp.wait_for_topology_ready(timeout_ms=60_000)
dp.create_group("job-42")
group = dp.group_is_ready(timeout_ms=5_000)
assert group, "The controller did not create the group. Is the label in use?"
group_id, group_ip, src_node_id = group
dp.set_group_routes(group_id, [(src_node_id, 3), (src_node_id, 6)])
assert dp.wait_for_group_routes(group_id, src_node_id, timeout_ms=5_000)

input(f"Group {group_id}, {group_ip}. Press Enter when nodes 3 and 6 are ready. ")
session = dp.send_data(group_id, group_ip, [3, 6], nm.PacketView(b"hello"))
print(dp.lossless_wait(session, timeout_ms=30_000), dp.lossless_receivers(session))
input("Press Enter when nodes 3 and 6 have left. ")
```

Start the second one on nodes `3` and `6`, each with its own node file, and enter the group ID that node `1` printed.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/receiver.toml")
dp.wait_for_topology_ready(timeout_ms=60_000)
group_id = int(input("Group ID from node 1? "))
dp.join_group(group_id)
assert dp.wait_for_local_membership(group_id, timeout_ms=5_000)

session = dp.receive_data(group_id, source_node_id=1)
print("Ready", dp.node_id)
assert dp.lossless_wait(session, timeout_ms=60_000)
print(bytes(dp.get_data_buffer(session).read()))
dp.leave_group(group_id)
# Nothing confirms the leave, and a node that stops discards unsent messages.
input("Press Enter to stop the node. ")
```

---

## Verification checklist

- `cargo check --locked --workspace`
- `cargo test --locked -p controller build_group_routes_for_node_includes_local_delivery`
- `cargo test --locked -p controller build_routes_for_node_multicast_entries`
- `cargo test --locked -p nextmini returns_multicast_next_hops_from_group_routes`

- Follow the integration recipe in [`multicast`](/docs/devel/multicast) to run two receivers with the docker-compose harness. See [multicast groups](/docs/design/multicast-groups#operational-notes) for the operating notes.
