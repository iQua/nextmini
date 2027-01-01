---
title: "Example configurations"
description: "Files to copy: the smallest ones, one with several routes, and two with many settings."
---

Copy a file and change what differs. Each setting is explained under [Settings of the controller](/docs/reference/controller) and [Settings of a node](/docs/reference/node). The controller reads routes and flows only into an [empty database](/docs/reference/controller#restarts-and-new-experiments), so use a new one for each example.

## The smallest file for the controller [#minimal-controller-configuration]

Four nodes, all linked. Only the machine of the database differs from the [defaults](/docs/reference/controller#database-configuration).

```toml
[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }

[db]
host = "postgres"
```

## The smallest file for a node [#minimal-dataplane-configuration]

Give every node a number of its own.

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

There is no `[routing]`, so these eight are all routes. In the table [`routes`](/docs/reference/database#routes), each path is a list of its links:

```sql
SELECT route_id, src_node_id, dst_node_id, edges
FROM routes
ORDER BY route_id;
```

In a new database, the numbers begin at 1:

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

Each node learns only its next step. For route 1, node 1 gets `[2]`, node 2 gets `[3]` and node 3 gets `[4]`. Node 4 gets its own number, `[4]`, so it delivers the packet. Node 2 isn't on route 3 and gets nothing for it. For routes 2 and 3, node 1 gets the same step, `[3]`, although the two paths part behind node 3.

## A file for the controller with many settings [#full-controller-configuration]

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

## A file for a node with many settings [#full-dataplane-configuration]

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
