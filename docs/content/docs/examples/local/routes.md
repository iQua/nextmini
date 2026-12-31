---
title: "Network topology and routes"
description: "Shows how to encode topology and route definitions in controller configuration."
---


The example in `examples/routes` shows how the network topology and routes can be defined in the controller's configuration file.

To build and run this example, from the repository root:

```bash
cd examples/routes
docker compose build; docker compose up
```

Leave it running. In a second terminal in the same directory, run an `iperf3` server in `node4`:

```bash
docker compose exec node4 /bin/bash
```

```bash
node4:/var/nextmini# iperf3 -s
```

In a third terminal, run the `iperf3` client in `node1` to connect to `node4`, with its Nextmini IP address `10.0.0.4`:

```bash
docker compose exec node1 /bin/bash
```

```bash
node1:/var/nextmini# iperf3 -c 10.0.0.4
```

Before changing the topology or routes, save any results you need. Remove the project and its disposable database so the next launch uses the new routes. Restarting just the controller keeps the old routes.

```bash
docker compose down --volumes
```

### Defining the network topology

The network topology is defined in the `[topology]` section of the configuration file. Four preset topologies are supported: `full_mesh`, `ring`, `fat_tree`, and `torus`, each with its own configuration parameters:

```toml
[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }
```

```toml
[topology]
type = "ring"
ring_config = { n_nodes = 4 }
```

```toml
[topology]
type = "fat_tree"
fat_tree_config = { k = 4 }
```

```toml
[topology]
type = "torus"
torus_config = { dim = 3, n = 4 }
```

You can also list the edges yourself. The controller then counts distinct node IDs. The following topology waits for four nodes. Set `n_nodes` to a larger value if additional nodes have no links.

```toml
[topology]
edges = [[1, 2], [2, 4], [1, 3], [3, 4]]
```

Nextmini's controller uses the network topology to determine which neighboring nodes a new node should connect with when it joins. The dataplane only sets up links (TCP, UDP, WireGuard or QUIC) between neighboring nodes in the network topology.

### Defining the routing protocol or custom routes

So far, the shortest path routing protocol is supported by Nextmini's controller to compute the routes between any source-destination pair:

```toml
[routing]
protocol = "shortest_path"
```

If the routing protocol is not defined, one can choose to define all the routes using the configuration file instead. There are two different alternatives to define custom routes between a source node and a destination node using the controller's configuration file (typically named `controller-config.toml`). If the route is a simple path with a sequence of nodes, it can be defined as follows:

```toml
[[routes]]
route = [1, 2, 3, 4]
```

Alternatively, if the route is a Directed Acyclic Graph (that may involve multiple paths), it can be defined as:

```toml
[[routes]]
route = [[1, 2], [2, 4], [1, 3], [3, 4]]
```

Nextmini's controller will read these routes, and automatically compute the node IDs for the source and destination.

### Defining a ring with the shortest path protocol

After taking down the previous run, replace the contents of `examples/routes/controller-config.toml` with the following configuration. The same settings are in `examples/routes/ring-controller-config.toml`.

```toml
protocol = "tcp"

[topology]
type = "ring"
ring_config = { n_nodes = 4 }

[routing]
protocol = "shortest_path"
```

From `examples/routes`, start the four nodes with a fresh database and wait for the controller to finish loading routes.

```bash
docker compose up -d
docker compose logs -f controller
```

When the controller reports that it is listening, press `Ctrl+C` to leave the log viewer. The ring has 12 routes between distinct nodes. Opposite nodes have two paths of equal length, and the controller can choose either one each time it fills an empty database. Your two-hop routes can therefore differ from the ones below.

Query the routes from the same directory.

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT * FROM routes ORDER BY src_node_id, dst_node_id;"
```

Example output you can see in the terminal:

```shell
 route_id | src_node_id | dst_node_id |      edges
----------+-------------+-------------+------------------
        1 |           1 |           2 | [[1, 2]]
        2 |           1 |           3 | [[1, 2], [2, 3]]
        3 |           1 |           4 | [[1, 4]]
        4 |           2 |           1 | [[2, 1]]
        5 |           2 |           3 | [[2, 3]]
        6 |           2 |           4 | [[2, 3], [3, 4]]
        7 |           3 |           1 | [[3, 2], [2, 1]]
        8 |           3 |           2 | [[3, 2]]
        9 |           3 |           4 | [[3, 4]]
       10 |           4 |           1 | [[4, 1]]
       11 |           4 |           2 | [[4, 1], [1, 2]]
       12 |           4 |           3 | [[4, 3]]
(12 rows)
```

When finished, remove the project and restore the configuration.

```bash
docker compose down --volumes
git checkout controller-config.toml
```
