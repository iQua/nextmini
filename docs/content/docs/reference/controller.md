---
title: "Controller configuration"
description: "Reference for controller settings, topology, routing, flows, and database fields."
---

The controller requires a readable `./config.toml` in its working directory. Examples often mount or copy `controller-config.toml` to that path.

Invalid TOML, unknown keys, incorrect types and invalid presets stop startup before the controller connects to PostgreSQL. Check the file, line and field named in the diagnostic.

## Server settings

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `port` | `u16` | `3000` | Port for the controller WebSocket server. |
| `require_invite` | `bool` | `false` | Require TLS 1.3 and a valid invite on this port for every registration and reconnect. |
| `max_server_port` | `u16` | `8081` | Port for max mode or [split TCP](#node-specifications). SOCKS5 uses the same port number over TCP. Set it to `0` to disable these listeners. |
| `transfer_port` | `u16` | `0` | UDP port for [lossless transfers beside WireGuard links](/docs/reference/transport#transfers-and-split-tcp-beside-wireguard). `0` turns them off. Other links carry transfers on their own port and ignore this setting. |

With TCP links, every node opens this port to any client if a node uses max mode or a configured route reaches outside the topology. Routes stored only in the database do not count.

With QUIC or WireGuard links, the controller keeps `max_server_port` only if at least one node sets `split_tcp = "proxy"`. Every node then listens on UDP `0.0.0.0:<max_server_port>` for flow streams. Only nodes set to `proxy` also listen on TCP `127.0.0.1:<max_server_port>` for SOCKS5.

Choose a port distinct from the link ports of the nodes and from `transfer_port`. The flow listener accepts only clients with a node certificate from the same signer. Allow UDP in both directions only between trusted neighbors. A node cannot open flows toward a neighbor behind NAT that blocks this port.

The optional [tailnet listener](/docs/tailscale/setup) runs on a separate port.
It lets Tailscale clients join and reach one another directly or through
your own relay. Leave out `[tailnet]` to keep it off.

Set `entry` to the number of one node and `entry_user` to a user to let the
machines of this user [reach all nodes](/docs/tailscale/setup#reach-nextmini-nodes).
With `policy` in place of `entry_user`, [rules](/docs/tailscale/setup#write-rules-for-nodes)
decide who reaches which node and port. Without `entry`, clients reach only each other.
With QUIC links the entry also needs [`entry_port`](/docs/tailscale/setup#use-other-links). The tailnet page
explains the other settings in `[tailnet]`.

## Node invites

By default the controller uses plain WebSocket. Anyone who can reach the port can claim a free node number. Use this mode only on a trusted network.

1. Set `require_invite = true` at the top of the controller's `config.toml`, before any table.
2. Run `controller invite` in that directory. It checks the configuration and creates `signer.pem` if needed, even with TCP links. It prints the full file path to standard error and one secret line to standard output. It needs no running controller or database.
3. Give the same line to each node over a private channel. Put it in the node's [`invite` setting](/docs/reference/node#controller-connection). Start the controller and then the nodes. The port number stays the same.

The first part of the line identifies the controller certificate. The second proves membership. All invited nodes trust each other. The invite does not reserve a number. It protects the controller connection only. See [link protection](/docs/reference/transport#quic-certificates).

The controller derives the line from the signer. It never expires and survives restarts and `--reset-db`. There is no individual revocation. If the line leaks, stop the controller and nodes, replace `signer.pem` by running `controller invite` after removing the old file, distribute the new line to every node and restart everything. If you lose the signer, restore a private backup or follow the same steps. Restarting alone leaves nodes with the old line.

## Network address configuration

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `base_addr` | `Ipv4Addr` | `10.0.0.0` | Base IPv4 address for the TUN network. |
| `net_mask` | `Ipv4Addr` | `255.255.0.0` | Network mask. Node IDs must fit the subnet and cannot exceed 16,777,215. |
| `user_space_base_addr` | `Ipv4Addr` | `192.168.0.0` | Base IPv4 address for user-space TCP flows. |
| `external_base_addr` | `Ipv4Addr` | `172.16.8.3` | Base address for external network traffic. |

## Multicast configuration

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `multicast_pool_base` | `Ipv4Addr` | `239.255.0.0` | Base address for multicast group IP allocation. |
| `multicast_pool_mask` | `Ipv4Addr` | `255.255.0.0` | Netmask for the multicast pool. Path numbers allow at most 32,767 groups. |

## Protocol settings

Set these fields at the top of the controller file, before any TOML table. The controller sends `protocol`, `wireguard_encryption` and `scheduler_type` to each node in its `StartUp` message.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `protocol` | `Protocol` | `tcp` | Transport protocol: `tcp`, `wireguard`, or `quic`. |
| `wireguard_encryption` | `bool` | `true` | Only for `protocol = "wireguard"`, refused with other links. With `false`, [WireGuard links carry readable packets](/docs/reference/transport#wireguard-links-without-encryption) for experiments. **Anyone on the way can then read, change and forge them.** |
| `flow_transport` | `FlowTransport` | `tcp` | Transport for controller-managed flows: `tcp` or `lossless_unicast`. |
| `scheduler_type` | `SchedulingDiscipline` | `fifo` | Scheduler discipline: `fifo` or `wrr` (weighted round-robin). |

With `protocol = "quic"`, and with WireGuard links if `transfer_port` or split TCP is on, the controller uses `signer.pem` beside `config.toml` to sign one certificate per registered node. With [invites](#node-invites), the same file identifies the controller for any link protocol. Keep it private (mode `0600`) and keep it across restarts. The controller checks it before connecting to PostgreSQL, including with `--reset-db`. An empty or damaged file, a mismatched key or access by other users stops startup.

If the file is missing, the controller creates a new signer. Running nodes keep existing links and retry registration. Update any invites and restart every node.

With Compose, mount the controller's working directory and put the configuration inside it. This keeps the signer across container recreation. Removing the volume with `docker compose down -v` also deletes the signer.

```yaml
services:
  controller:
    build: { context: ., dockerfile: controller/Dockerfile }
    command: ["/var/nextmini/controller"]
    working_dir: /state
    volumes:
      - state:/state
      - ./config.toml:/state/config.toml:ro
volumes:
  state:
```

## Topology configuration

Choose a preset with `type` (legacy alias `topology`) and supply its matching configuration in the same `[topology]` table. A missing or mismatched preset block stops startup.

The controller starts an experiment when all nodes in the topology have reported ready. Without a topology the expected number is unknown, so the nodes never receive the ready signal and configured flows never start. The controller logs a warning when the first node reports ready. Set `type`, `edges` or `n_nodes` to fix it.

For a preset, the controller counts distinct nodes across generated and custom edges. A one-node full mesh counts as one node even though it has no links. If you also set `topology.n_nodes`, it must equal this count.

### Full mesh

```toml
[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }
```

### Ring

```toml
[topology]
type = "ring"
ring_config = { n_nodes = 4 }
```

### Fat tree

```toml
[topology]
type = "fat_tree"
fat_tree_config = { k = 4 }  # k must be even
```

Use a positive, even `k`. The preset creates links between `5k²/4` switches. For `k = 4`, the controller waits for 20 switches. It does not add servers.

### Torus

```toml
[topology]
type = "torus"
torus_config = { dim = 2, n = 4 }  # 2D torus with 4 nodes per dimension = 16 nodes
```

Supports 1D, 2D, and 3D torus topologies. Total nodes = `n^dim`.

### Custom edges

```toml
[topology]
edges = [[1, 2], [2, 3], [3, 4], [4, 1]]
n_nodes = 5  # Four linked nodes and one node without links
```

With custom edges alone, omit `n_nodes` to count distinct endpoints. Set a positive count to include unlinked nodes or to specify the size of a topology without edges. The count cannot be smaller than the number of distinct endpoints.

## Routing configuration

```toml
[routing]
protocol = "shortest_path"
```

The controller generates shortest paths between reachable pairs and skips disconnected pairs. If two paths have the same number of hops, the choice can differ each time the controller fills an empty database. Use explicit routes if an experiment depends on one of them. Omit `[routing]` to use only explicit `[[routes]]` entries.

## Custom routes

Routes can be defined as simple paths or DAGs:

```toml
# Simple path: 1 -> 2 -> 3 -> 4
[[routes]]
route = [1, 2, 3, 4]

# DAG with multiple paths
[[routes]]
route = [[1, 2], [2, 4], [1, 3], [3, 4]]
```

A route needs exactly one node where it starts and one where it ends. The controller refuses other routes at startup. Add one route for each pair, or use a [multicast group](/docs/extend/node#processor-route-resolution) to reach several receivers.

## Link rate configuration

```toml
[[link_rates]]
src_node_id = 1
dst_node_id = 2
rate = 100_000_000         # bytes per second
bucket_size = 312_000_000  # token bucket size in bytes
```

Each directed link has separate allowances for ordinary scheduled traffic and for [lossless transfer streams](/docs/extend/node#lossless-transfer-streams). Each can use the full configured rate, so together they can reach **twice the link rate**. In this example the two can carry 200,000,000 bytes per second in total if the network permits it. Each bucket can also allow a short burst of `bucket_size` bytes. A sender that finds too little in its bucket sleeps, often a few milliseconds longer than it needs to. The bucket therefore holds 5 milliseconds of the rate on top of `bucket_size`, for example 500,000 bytes at 100,000,000 bytes per second, so that a small `bucket_size` hardly lowers the rate.

## Flow configuration

Set `flow_transport` at the top of the controller file for all configured flows. The default `tcp` uses Netstack3. The separate `protocol` setting selects the link transport between nodes. The controller assigns IDs and routes. It rejects `controller_id`, `route_id` and `flow_spec.transport` in `[[flows]]`. Run separate experiments to compare `tcp` and `lossless_unicast`.

With `flow_transport = "tcp"`, each receiving node accepts up to 256 simultaneous user-space TCP flows. The node logs a warning when it reaches the limit and ignores new connection requests until a slot opens. A sender can connect on a retry if a slot opens before it times out.

With `flow_transport = "lossless_unicast"`, use TCP or QUIC links, or WireGuard links with `transfer_port`. Max mode requires TCP. With WireGuard links and no `transfer_port`, the controller refuses to start. The sender reports a finish only after receiver confirmation. A failed flow keeps `is_finished = false` and `finish_time` empty. The sequential flow test in `tools/insert-flow-test/sequential_flows.py` waits at most 60 seconds for each finish and stops before submitting the next flow if the first times out.

```toml
[[flows]]
src_node_id = 1
dst_node_id = 2
flow_spec = { flow_len = { Bytes = 10_000_000 }, flow_rate = 10_000_000, flow_weight = 1 }
```

### FlowSpec fields

| Field | Type | Description |
|-------|------|-------------|
| `flow_len` | `FlowLen` | `{ Bytes = n }` or `{ Duration = seconds }` |
| `flow_rate` | `Option<usize>` | Rate in bytes per second (required for Duration flows with lossless_unicast). A lossless flow may send up to 50 milliseconds of this rate at once, or one block where that is more. A block is at most 100 milliseconds of the rate. |
| `flow_weight` | `Option<usize>` | Weight for weighted round-robin scheduling. Lossless transfer streams ignore weights. The controller warns once when it sees different weights. |

## Node specifications

For [max mode](/docs/extend/node#max-mode), use `protocol = "tcp"` and select the source nodes that need a TCP connection per flow.

```toml
[[nodes]]
node_id = 1
operating_mode = "max"  # normal (default) | max
```

For [split TCP](/docs/extend/node#split-tcp), set `protocol` at the top of the file and enable the proxy on each node where an application will use it. Relays and destinations can keep the default.

```toml
protocol = "quic"  # or "wireguard"

[[nodes]]
node_id = 1
split_tcp = "proxy"  # off (default) | proxy
```

Set the application's SOCKS5 proxy to `127.0.0.1:8081` if you kept the default port. Use `CONNECT` with the destination node's virtual IPv4 address and the server's TCP port. The proxy rejects hostnames and IPv6 addresses. Any local process can use it without authentication.

The controller rejects max mode on non-TCP links and split TCP on TCP links. Upgrade the controller and all nodes together. The `StartUp` messages carry the node’s public keys, an optional invite proof and, for QUIC connections, certificates. Even a node without an invite sends the new message format.

## Database configuration

The controller logs flow reports at `INFO` and failures to store a report at `ERROR`. It doesn't log successful metrics inserts.

You can override individual `[db]` fields. Omitted fields use the defaults shown below. The port accepts an unsigned 16-bit integer or a quoted decimal string.

```toml
[db]
user = "pgusr"
password = "pgpwrd"
host = "172.16.8.2"
database = "nextmini"
port = "5432"
```

### Restarts and new experiments

Update the controller and all nodes together.

The controller keeps the experiment by default. It loads configured routes, generated routes and flows only when **both** `routes` and `flows` are empty.

If either table contains a row, the controller keeps the stored routes, flow IDs, completion state and metrics. It warns once if it skips configured routes or flows. The links and expected node count still come from the current configuration.

To resume the same experiment, restart the controller with the same settings and database. Nodes reconnect automatically. Each receives the connected peers it needs, link rates, routes, multicast state, unfinished flows involving it and the current readiness state. A running node skips flows it has already accepted. A restarted node starts its unfinished flows from the beginning.

Restart the nodes after changing the topology or other controller settings. Some changes, such as the edge list, are absent from the startup reply. A node that detects a different reply logs the difference and keeps retrying with its original settings.

Stop all nodes before using a new database or `--reset-db`, then start them again. Flow IDs can repeat across experiments. A running node could skip a new flow with an old ID or send queued metrics from the previous experiment. Even within one experiment, a network cut can lose about 30 seconds of metrics. A full node queue can drop additional messages.

To change the initial routes or replay flows, use a new database or run `controller --reset-db` once. This drops and recreates the controller tables and loads the new experiment. Use it only on a disposable database. Do not enable reset in an automatically restarting service. See [environment variables](/docs/reference/environment) for the equivalent startup setting.

A reset also deletes all tailnet registrations and join keys, even when the
tailnet listener is disabled. The server key file stays on disk.

On startup, the controller upgrades existing `INTEGER` columns for `metrics.bytes` and `flows.flow_rate` to `BIGINT`. Allow time and disk space for PostgreSQL to rewrite large tables.
