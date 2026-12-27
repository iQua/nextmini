---
title: "Custom Routes Configuration Example"
description: "How Nextmini persists and distributes explicitly defined routes."
---

This example uses a `full_mesh` topology with four nodes and explicit route definitions in the controller configuration. The controller resolves these definitions into its route table, assigns route IDs, and distributes only the entries relevant to each dataplane node.

## Configuration file example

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

## Routes table in the database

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

## Route entries sent to dataplane nodes

The controller sends each node an `InstallRoutes` message with a `next_hops` vector for each route that includes the node. For route 1, node 1 receives `[2]`, node 2 receives `[3]` and node 3 receives `[4]`. Node 4 receives its own ID, `[4]`, for local delivery.

Route 3 skips node 2, so node 2 receives no entry for that route. Node 1 receives `[3]` as its next hop for routes 2 and 3, even though the two paths differ after node 3.
