---
title: "Network topology and routes"
description: "Shows how to encode topology and route definitions in controller configuration."
---

Four nodes run first as a full mesh, where you measure a transfer, and then as a ring, where you read the routes that the controller computed.

## What you need

The [steps before you start](/docs/examples#before-you-start) and nothing else. The images are the same as in the [first example](/docs/examples/local/simple). When they are built, the example takes 3 minutes.

## Run the full mesh

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/routes
   docker compose build
   ```

2. Start the network and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `Broadcasting topology-ready signal`.

3. In terminal 2, start an `iperf3` server on node 4.

   ```bash
   cd ~/nextmini/examples/routes
   docker compose exec node4 iperf3 -s
   ```

   Wait until it prints `Server listening on 5201`.

4. In terminal 3, send data from node 1 to node 4 for ten seconds.

   ```bash
   cd ~/nextmini/examples/routes
   docker compose exec node1 iperf3 -c 10.0.0.4
   ```

   It prints one line per second and ends with `iperf Done.` The rate depends on your machine.

5. Press `Ctrl+C` in terminal 2 to stop the server.
6. Press `Ctrl+C` in terminal 1 to stop the network.

## Run the ring

1. In terminal 1, remove the first network and its database. A controller that finds old routes in its database keeps them.

   ```bash
   docker compose down --volumes
   ```

2. Replace the configuration with the one for a ring.

   ```bash
   cp ring-controller-config.toml controller-config.toml
   cat controller-config.toml
   ```

3. Start the network in the background.

   ```bash
   docker compose up -d
   ```

4. Follow the controller.

   ```bash
   docker compose logs -f controller
   ```

   Wait until the log shows `Broadcasting topology-ready signal`. Press `Ctrl+C` in terminal 1 to leave the log.

5. Read the routes.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT * FROM routes ORDER BY src_node_id, dst_node_id;"
   ```

## Check the result

The ring has 12 routes, one for each pair of nodes in each direction. Neighbours have one hop. Opposite nodes have two:

```text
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

Two paths between opposite nodes are equally short, and the controller picks one. Your two-hop routes can therefore go the other way round.

## Repeat it or change it

Before each change, clean up as below, so that the controller reads the new file. Then edit `controller-config.toml` with the settings in the next two sections, and start again with step 2 of the full mesh.

## Clean up

In terminal 1, remove the containers, the network and the database, and restore the configuration:

```bash
docker compose down --volumes
docker compose ps --all
git checkout -- controller-config.toml
git status --short .
```

`ps` prints only the header line, and `git status` prints nothing.

## Define the topology

The `[topology]` section of `controller-config.toml` says which nodes are linked. Use one of four presets, `full_mesh`, `ring`, `fat_tree` or `torus`, with its own parameters:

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

When a node joins, the controller tells it its neighbours. Nodes set up links (TCP, UDP, WireGuard or QUIC) only with these.

## Define the routes

The controller can compute the shortest path between every pair of nodes:

```toml
[routing]
protocol = "shortest_path"
```

Without a routing protocol, define the routes yourself. A path is a list of nodes:

```toml
[[routes]]
route = [1, 2, 3, 4]
```

A route over several paths is a list of edges without cycles (a directed acyclic graph):

```toml
[[routes]]
route = [[1, 2], [2, 4], [1, 3], [3, 4]]
```

The controller finds the source and the destination of each route by itself.
