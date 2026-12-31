---
title: "Example configurations"
description: "Collects practical TOML snippets for common Nextmini controller and dataplane setups."
---

## Minimal controller configuration

You can override individual `[db]` fields. If only the hostname differs from the [defaults](/docs/reference/controller#database-configuration), set just `host`. Use a new database for each example to load its configured routes and flows.

```toml
[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }

[db]
host = "postgres"
```

## Minimal dataplane configuration

Give every node its own number.

```toml
node_id = 1
controller_addr = "ws://192.168.1.1:3000"
private_network_interface = "eth0"
```

## Several routes for a pair of nodes

Four nodes with three routes from node 1 to node 4, three back, and one in each direction between nodes 1 and 2. [Routes and several paths](/docs/network/routes) explains how a node chooses between them.

```toml
protocol = "quic"

[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }

# Custom routes
[[routes]]
route = [1, 2, 3, 4]

[[routes]]
route = [1, 3, 2, 4]

[[routes]]
route = [1, 3, 4]

[[routes]]
route = [4, 3, 2, 1]

[[routes]]
route = [4, 2, 3, 1]

[[routes]]
route = [4, 3, 1]

[[routes]]
route = [1, 2]

[[routes]]
route = [2, 1]
```

The configuration omits `[routing]`, so the controller installs only the eight explicit routes. Each pair of adjacent nodes in a path becomes a directed edge. PostgreSQL stores the edge pairs in the `edges` JSONB column.

```sql
SELECT route_id, src_node_id, dst_node_id, edges
FROM routes
ORDER BY route_id;
```

On a fresh database the sequence starts at 1. Use the IDs from the query when working with an existing database.

| route_id | src_node_id | dst_node_id | edges |
|----------|-------------|-------------|-------|
| 1 | 1 | 4 | `[[1, 2], [2, 3], [3, 4]]` |
| 2 | 1 | 4 | `[[1, 3], [3, 2], [2, 4]]` |
| 3 | 1 | 4 | `[[1, 3], [3, 4]]` |
| 4 | 4 | 1 | `[[4, 3], [3, 2], [2, 1]]` |
| 5 | 4 | 1 | `[[4, 2], [2, 3], [3, 1]]` |
| 6 | 4 | 1 | `[[4, 3], [3, 1]]` |
| 7 | 1 | 2 | `[[1, 2]]` |
| 8 | 2 | 1 | `[[2, 1]]` |

The controller sends each node an `InstallRoutes` message with a `next_hops` vector for each route that includes the node. For route 1, node 1 receives `[2]`, node 2 receives `[3]` and node 3 receives `[4]`. Node 4 receives its own ID, `[4]`, for local delivery.

Route 3 skips node 2, so node 2 receives no entry for that route. Node 1 receives `[3]` as its next hop for routes 2 and 3, even though the two paths differ after node 3.

## Full controller configuration

```toml
port = 3000
protocol = "tcp"
scheduler_type = "fifo"
flow_transport = "tcp"

[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }

[routing]
protocol = "shortest_path"

[[link_rates]]
src_node_id = 1
dst_node_id = 2
rate = 100_000_000
bucket_size = 312_000_000

[[flows]]
src_node_id = 1
dst_node_id = 2
flow_spec = { flow_len = { Bytes = 10_000_000 }, flow_rate = 10_000_000 }

[[nodes]]
node_id = 1
operating_mode = "max"

[db]
user = "pgusr"
password = "pgpwrd"
host = "postgres"
database = "nextmini"
port = "5432"
```

## Full dataplane configuration

```toml
controller_addr = "ws://192.168.1.1:3000"
private_network_interface = "eth0"
private_network_name = "cluster-net"

node_id = 1
mtu = 1400

scheduler_drop_strategy = "TailDrop"
feature = "sequential"

num_tun_queues = 1
num_packet_processors = 0
channel_capacity = 1000
queue_capacity = 1000

enforce_tcp_order = true
delay_tolerance = 500
backlog_tolerance = 0

[lossless_runtime_config]
default_block_size = 8500
ready_grace_ms = 15000
session_mode = "plain"
fec_default_symbols_per_block = 32
fec_default_tree_ids = [0]
```
