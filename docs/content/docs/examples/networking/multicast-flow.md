---
title: "Multicast flow lifecycle"
description: "Walks through multicast flow setup, routing, and data delivery with one source and member nodes."
---

Six linked nodes run in Docker. Node 1 creates a multicast group and sends `hello` to nodes 3 and 6 with the [Python API](/docs/python-api). You start each program by hand and can look at the controller's tables between the steps.

## What you need

The [steps before you start](/docs/examples#before-you-start) and nothing else. Without images from another example, the first build takes about 6 minutes. The steps after it take 2 minutes, and the unit tests at the end of this page 3 minutes.

## Run it

1. In terminal 1, build the images and start the controller and the nodes in the background.

   ```bash
   cd ~/nextmini/examples/multicast-flow
   docker compose build
   docker compose up -d
   ```

   Nodes 2, 4 and 5 are ordinary nodes. The containers of nodes 1, 3 and 6 wait for your programs.

2. In terminal 1, start the source on node 1.

   ```bash
   docker compose exec node1 python source.py
   ```

   It prints nothing until all six nodes are linked. Go on at once.

3. In terminal 2, start the receiver on node 3.

   ```bash
   cd ~/nextmini/examples/multicast-flow
   docker compose exec node3 python receiver.py 3
   ```

   Go on at once.

4. In terminal 3, start the receiver on node 6.

   ```bash
   cd ~/nextmini/examples/multicast-flow
   docker compose exec node6 python receiver.py 6
   ```

   Wait until it asks `Group number from node 1?`. Node 1 now shows `Group 1, 239.255.0.0`. The number is 1 on a fresh database.

5. Type `1` and press `Enter` in terminal 2. Then type `1` and press `Enter` in terminal 3. Both print `Ready:` and their node number.

6. In terminal 4, look at the members and at the tree.

   ```bash
   cd ~/nextmini/examples/multicast-flow
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT group_id, node_id FROM group_members ORDER BY node_id;"
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT group_id, tree_id, src_node_id, edges FROM group_routes;"
   ```

7. Press `Enter` in terminal 1. The source sends the message.

## Check the result

The members are nodes 3 and 6, and the tree has the edges `[[1, 3], [1, 6]]`. After step 7, terminal 1 shows the nodes that confirmed the delivery, and terminals 2 and 3 show the message:

```text
Delivered: True [3, 6]
```

```text
Received: b'hello'
```

The receivers have left the group. In terminal 4, check that it has no members (`0 rows`):

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT group_id, node_id FROM group_members;"
```

Now end the three programs. Press `Enter` in terminal 2. Press `Enter` in terminal 3. Press `Enter` in terminal 1.

## Repeat it or change it

Clean up first. The source uses the label `job-42`, and a controller accepts each label once. The label, the edges and the message are in `source.py`. The containers read both programs from `examples/multicast-flow`, so a change needs no new build.

## Clean up

In terminal 4, remove the containers, the network and the database:

```bash
docker compose down --volumes
docker compose ps --all
```

The last command prints only the header line.

## What happens in between

The nodes and the controller exchange these messages. The numbers belong to a group `7`, the seventh group of a controller.

### 1. Source creates a group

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

### 2. Source installs a multicast DAG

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

### 3. Members join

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

### 4. Traffic delivery

The source application sends packets to `239.255.0.6`.

- The dataplane recognizes the destination IP as a multicast group.
- Node 1 chooses tree 0 and writes path number `8390400`, source `1` and group `7` in the header.
- Each relay looks up `8390400`, checks the endpoints and sends one copy to each downstream hop while at least two hops remain.
- An IPv4 receiver checks both inner addresses before local delivery, even if the packet has no hops left.
- For a lossless transfer, the relay follows the same path on a dedicated stream. The flow ID combines the source user-space address, `239.255.0.6` and the transfer number.

### 5. Member leaves

When node `6` leaves:

```
LeaveGroup { group_id: 7 }
```

The controller rebuilds the per-node routes from the stored edges. Node `6` receives an empty route list if still connected, ending local delivery. The source continues to forward to `6` until it changes the DAG.

## Check the code

The unit tests of these steps need [Rust](https://rustup.rs) and a C compiler on your machine. In terminal 1:

```bash
cd ~/nextmini
cargo check --locked --workspace
cargo test --locked -p controller build_group_routes_for_node_includes_local_delivery
cargo test --locked -p controller build_routes_for_node_multicast_entries
cargo test --locked -p nextmini returns_multicast_next_hops_from_group_routes
```

Each test command reports `1 passed`. See [multicast in Docker](/docs/examples/networking/multicast-docker) for a larger transfer and [multicast groups](/docs/design/multicast-groups#operational-notes) for operating notes.
