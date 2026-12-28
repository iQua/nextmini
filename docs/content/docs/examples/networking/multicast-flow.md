---
title: "Example: Multicast Flow Lifecycle"
description: "Walks through multicast flow setup, routing, and data delivery with one source and member nodes."
---


This walkthrough shows the controller/dataplane interactions for a simple multicast group where node `1` acts as the source and nodes `3` and `6` subscribe as members.

---

## 1. Source Creates a Group

Source node (dataplane) sends:

```
CreateGroup { label: "job-42" }
```

Controller responds to the source with:

```
GroupCreated { group_id: 7, group_ip: 239.255.0.10, src_node_id: 1 }
```

It also broadcasts the allocation to every node:

```
InstallGroupDirectory {
    groups: [{ group_id: 7, group_ip: 239.255.0.10 }]
}
```

Dataplane updates its `group_ip → group_id` directory upon receiving the directory install.

---

## 2. Source Installs a Multicast DAG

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

## 3. Members Join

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

## 4. Traffic Delivery

The source application sends packets to `239.255.0.10`.

- The dataplane recognizes the destination IP as a multicast group.
- Node 1 chooses tree 0 and writes path number `8390400`, source `1` and group `7` in the header.
- Each relay looks up `8390400`, checks the endpoints and sends one copy to each downstream hop while at least two hops remain.
- An IPv4 receiver checks both inner addresses before local delivery, even if the packet has no hops left.
- For a lossless transfer, the same path carries `0x88B5` frames. The processor delivers them directly to the session runtime using the 64-bit label. The flow ID combines the source user-space address, `239.255.0.10` and the session ID.

---

## 5. Member Leaves

When node `6` leaves:

```
LeaveGroup { group_id: 7 }
```

The controller rebuilds the per-node routes from the stored edges. Node `6` receives an empty route list if still connected, ending local delivery. The source continues to forward to `6` until it changes the DAG.

---

## Python helper snippet

The `nextmini_py` bindings expose helpers for create/join/leave and receiver registration, so applications do not need a
separate CLI:

The packet receiver below registers by `(src_node_id, group_ip)` and optional ports. Run the source and receiver on separate nodes, sharing the group details between them.

```python
import nextmini_py as nm

# Source node
dp = nm.Dataplane("/abs/path/source-config.toml")
dp.create_group("job-42")
group = dp.group_is_ready(timeout_ms=5_000)
assert group, "controller did not acknowledge the group"
group_id, group_ip, src_node_id = group
edges = [(src_node_id, 3), (src_node_id, 6)]
dp.set_group_routes(group_id, edges)
dp.wait_for_group_routes(group_id, src_node_id, timeout_ms=5_000)

# Receiver node
rx_dp = nm.Dataplane("/abs/path/receiver-config.toml")
rx_dp.join_group(group_id)
rx = rx_dp.register_receiver_for_group(
    src_node_id=src_node_id,
    group_ip=group_ip,
)
payload = rx.recv(timeout_ms=2_000)
rx_dp.leave_group(group_id)
```


---

## Verification Checklist

- `cargo check --workspace`
- `cargo test -p controller build_group_routes_for_node_includes_local_delivery`
- `cargo test -p controller build_routes_for_node_multicast_entries`
- `cargo test --locked -p nextmini returns_multicast_next_hops_from_group_routes`

- Follow the integration recipe in [`multicast`](/docs/devel/multicast) to exercise membership churn with the docker-compose harness.

---

## Next Steps

- Automate the Postgres-backed integration test so group membership churn runs in CI.
- Add operational guidance (failover procedures, idle group garbage collection/ACLs) once exercised in dev clusters—track progress in [`multicast-groups`](/docs/design/multicast-groups#operational-notes).
