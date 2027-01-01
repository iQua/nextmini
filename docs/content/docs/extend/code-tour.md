---
title: "Source walkthrough"
description: "A guided reading order for the Nextmini source, from startup to packet forwarding."
---

This document is a linear walkthrough of the Nextmini codebase from process startup to steady-state packet forwarding and telemetry.

The order below mirrors runtime behavior rather than directory order, so you can trace how data and control move through the system.

Linear walkthrough plan:

1. Workspace composition and crate boundaries.
2. Shared wire protocol (`messages`) used by controller/dataplane.
3. Controller startup, DB wiring, and websocket accept loop.
4. Node onboarding and topology-wide readiness coordination.
5. DB-driven live sync for routes/flows/group trees.
6. Dataplane startup and conductor orchestration.
7. Dataplane control connection and state across reconnects.
8. Local TUN I/O, processor routing, scheduler forwarding.
9. Max-mode connector plus user-space/lossless flow paths.
10. Python embedding (`python-api`) and end-to-end lifecycle recap.

The commands below search by name and work from the repository root. The code excerpts are short. Run the command next to an excerpt to read the rest in your checkout.

```bash
sed -n '1,/^resolver/p' Cargo.toml
```

```toml
[workspace]
members = ["messages", "controller", "dataplane", "python-api", "tcp"]
resolver = "3"
```

### Step 1. Workspace crates

- `messages` defines the control and data messages.
- `controller` manages the database, topology, routes and groups.
- `dataplane` runs nodes, processes packets and schedules traffic.
- `python-api` embeds the dataplane in Python through PyO3.
- `tcp` adapts the Netstack3 state machine for user-space flows.

```bash
rg -n -A 60 'pub enum DataplaneToController' messages/src/lib.rs
```

The first message from a node is `StartUp`. It names the node, gives its addresses and carries its public TLS key, the proof made from its invite if the controller requires one, and its public `node_key`. The node makes the `node_key` pair in memory at every start and repeats the public key when it reconnects. No link protocol uses these keys yet, so the node discards the secret at once. `reads_refusals` tells the controller that the node knows `GroupRefused`. An older node would drop its connection at an unknown message.

```rust
StartUp {
    private_network_name: String,
    private_network_addr: String,
    public_network_addr: String,
    node_id: Option<usize>,
    tls_key: Vec<u8>,
    invite: Option<InviteProof>,
    node_key: Option<String>,
    reads_refusals: bool,
},
```

The other messages from a node fall into four groups.

| Messages | Purpose |
| --- | --- |
| `NodeTopologyReady` | The node has installed its routes and opened its links. |
| `Metrics`, `UserFlowStart`, `AppFlowStart`, `RouteAssigned`, `FlowFinished` | Reports about links and flows. |
| `CreateGroup`, `JoinGroup`, `LeaveGroup`, `SetGroupRoutes`, `SetGroupRoutesMulti` | Requests from Python programs about multicast groups. The controller checks that the sender of new routes is the source of the group. |
| `ProbeLinkResult` | The bandwidth measured by the receiver of a [probe](/docs/run/measure-a-link). |

A flow from the controller has a source, a destination, an optional route and a specification.

```rust
pub struct Flow {
    pub controller_id: Option<i32>,
    pub src_node_id: usize,
    pub dst_node_id: usize,
    #[serde(default)]
    pub route_id: Option<usize>,
    pub flow_spec: FlowSpec,
}

pub struct FlowSpec {
    pub flow_len: FlowLen,
    #[serde(default)]
    pub flow_rate: Option<usize>, // bytes per second
    #[serde(default)]
    pub flow_weight: Option<usize>,
    #[serde(default)]
    pub transport: FlowTransport,
}

pub enum FlowLen {
    Bytes(usize),
    Duration(f64),
}
```

`FlowTransport` selects user-space TCP (the default) or `LosslessUnicast`. Decoding a `FlowSpec` runs `FlowSpec::validate`, so an invalid one fails at the message boundary. `FlowLen::exceeded` compares the bytes sent or the elapsed time with the limit. `TokenBucketSpec` holds a link rate in bytes per second and a bucket size in bytes.

```bash
rg -n -A 65 'pub enum ControllerToDataplane' messages/src/lib.rs
```

| Messages | Purpose |
| --- | --- |
| `StartUp` | The reply to the node's `StartUp`, with its number, the address bases, the link protocol, the scheduler, the node's own settings, the max port and the QUIC certificates. |
| `AddNode`, `AddNodeAddress` | A neighbor to dial, or the address of a node that need not be dialed now. Both carry the other node's `node_key`, virtual address and user-space address if both nodes sent a key. |
| `InstallRoutes`, `SetLinkRate`, `AddFlows` | The routing table, link rates and flows for this node. |
| `TopologyReady` | Every expected node has reported ready. |
| `GroupCreated`, `InstallGroupDirectory`, `InstallGroupRoutes` | The reply to a new group, the addresses of all groups and the trees of one group. |
| `GroupRefused` | The refused group call and the reason. |
| `ProbeLink` | A request to send probe traffic to a neighbor. |

Each entry of a routing table has one or more next hops.

```rust
pub struct RoutingTableEntry {
    pub route_id: usize,
    pub next_hops: Vec<usize>,
    pub src_node_id: usize,
    pub dst_node_id: usize,
    #[serde(
        default = "default_route_forwarding_mode",
        deserialize_with = "deserialize_forward_mode"
    )]
    pub forward_mode: RouteForwardingMode,
}
```

### Step 2: `messages/src/lib.rs` is the on-wire contract.

`DataplaneToController` captures telemetry and runtime events (startup, metrics, flow lifecycle, multicast/group operations).
`ControllerToDataplane` is the controller's command stream (topology links, routes, flows, group directories/routes, readiness).

Two details that matter later in runtime flow:
- `FlowSpec::validate` enforces transport-specific invariants (for example, duration-based lossless flows must carry `flow_rate`).
- `RoutingTableEntry.forward_mode` allows the dataplane to treat unicast and multicast forwarding differently while using one route-install channel.

### Step 3. Accept a controller connection

In `controller/src/main.rs`, `main` loads the configuration, opens PostgreSQL,
starts the node registry and database listeners, and accepts TCP connections.
Each connection gets its own task. The task owns the WebSocket for its entire
lifetime. A slow handshake or write cannot block the accept loop.

The first binary frame must be a `StartUp` with a node ID and a P-256 public key. If
`require_invite` is set, the connection uses TLS and the frame must also carry a valid
invite proof. The controller checks the proof before the node ID or the database. In
`controller/src/nodes.rs`, the registry reserves that ID while PostgreSQL
saves the address. A second registration for the same ID receives a policy
close with the reason. So does a node whose `node_key` is malformed, of low order or
in use by another node, or whose addresses overlap those of another node.
Other nodes can still join, leave and receive updates.

The registry keeps a bounded queue per node. A failed `try_send` removes
that session so the node can reconnect and get fresh state. A late disconnect
can only remove the session that owns the same queue.

```rust
fn current(&mut self, key: &Key) -> Option<&mut Peer> {
    let queue = key.queue.upgrade()?;
    self.active
        .get_mut(&key.id)
        .filter(|peer| queue.same_channel(&peer.queue))
}

fn leave(&mut self, key: &Key) {
    if self.current(key).is_some() {
        self.active.remove(&key.id);
    }
}
```

### Step 4. Send the current state and declare readiness

The registry returns the peers already connected and queues the new address
for those peers in the same turn. For a pair of neighbors the later join
receives `AddNode` and dials. The earlier join receives `AddNodeAddress`.
A node that restarted is announced with a new `node_key`, which replaces the
old one even if the address stayed the same. After a mere reconnect the key is
the same.
When the max port is enabled, other peers also learn each other's addresses.

For QUIC, the controller signs the node certificate after registration. The connection task sends `StartUp` before any other message. It calls
`node_state` after registration so updates made while it reads PostgreSQL
are queued behind the snapshot. The same sequence runs on every join.

```rust
socket.send(encode(&response)?).await?;
let peers = std::mem::take(&mut session.peers);
for message in node_state(context, node_id, peers, session.topology_ready).await? {
    if session.queue.is_closed() {
        return Ok(());
    }
    socket.send(encode(&message)?).await?;
}
```

The snapshot includes peer addresses, outgoing link rates, routes in route ID
order, the group directory, per-group routes and unfinished flows involving
this node. Empty tables clear stale entries. A controller that already
declared `TopologyReady` sends it at the end.

Each node reports local readiness after installing its routes and directory.
When all expected nodes are ready, the controller sends rates again, then
`TopologyReady`. Rates apply only to existing links. When a later session
reports ready, the controller repeats its neighbors' rates toward that node.

### Step 5. Send live updates

PostgreSQL listeners feed `spawn_db_sync` in `controller/src/db_sync.rs`.
An insertion, update or deletion in `routes` triggers a full route refresh.
The last deletion sends an empty table.

```rust
async fn sync_routes(db_pool: &Pool<Postgres>, nodes: &Nodes) -> anyhow::Result<()> {
    let ids = nodes.ids().await?;
    let routes = load_routes(db_pool).await?;
    for id in ids {
        let msg = routes_for_node(routes.clone(), id);
        nodes.send(id, encode(&msg)?).await?;
    }
    Ok(())
}
```

Flow inserts go to both endpoints. A group membership change recomputes
routes and notifies affected nodes, including a member that just left.
A probe request for a disconnected node is logged and dropped.

The connection task finishes handling each incoming frame before reading the
next one. When the node receives a pong, the controller has already processed
the reports that preceded the corresponding ping.

Functions in `controller/src/utils.rs` turn the configuration and database rows into messages.

```bash
rg -n '^pub fn' controller/src/utils.rs
```

| Function | Result |
| --- | --- |
| `build_startup_response` | The `StartUp` reply. A node without an entry in `[[nodes]]` gets normal mode with split TCP off. |
| `build_flows_for_node` | One `AddFlows` message with the flows that involve this node. |
| `merge_all_routes` | The explicit routes followed by the routes computed from the topology. |
| `build_routes_from_topology` | Shortest paths in both directions between all pairs of nodes. Without `[routing]` it returns none. |
| `build_routes_for_node` | One `InstallRoutes` message. The next hops are the node's outgoing edges, or the node itself at the destination. |
| `allocate_multicast_ip` | The address of a group, counted from the start of the multicast pool. |
| `canonicalize_group_route_trees`, `build_group_routes_for_node_multitree` | The trees of a group, checked and sorted, and the entries for one node. Members get themselves as an extra next hop. |
| `tree_path_number` | The path number of a tree. |

```rust
/// Using the group and tree keeps a path stable when its edges change.
pub fn tree_path_number(group_id: GroupId, tree_id: usize) -> Result<usize, String> {
    if !(1..=32_767).contains(&group_id) {
        return Err(format!("group_id {group_id} must be in 1..=32767"));
    }
    if tree_id > 255 {
        return Err(format!("tree_id {tree_id} must be in 0..=255"));
    }
    Ok(FIRST_TREE_PATH + group_id * 256 + tree_id)
}
```

The tests at the end of the file show the expected messages for small topologies.

At this point the controller side is fully covered: startup, per-node onboarding, global readiness coordination, and continuous DB-driven reconciliation.

### Step 6 moves to dataplane startup.

`dataplane/src/main.rs` starts a standalone node or the Linux namespace manager. Each node calls `Conductor::deploy` on its own Tokio runtime. It stops on Ctrl+C and reports startup errors or a conductor panic to its caller.

```bash
rg -n -A 45 '^fn main' dataplane/src/main.rs
```

```rust
info!("Started deploying a single dataplane node.");
let rt = runtime::Runtime::new().expect("Failed to create the Tokio runtime.");

if let Err(e) = rt.block_on(Conductor::deploy(config, tokio::signal::ctrl_c())) {
    error!("{e}");
    std::process::exit(1);
}
```

If `n_nodes` is greater than 1, `main` calls `NamespaceManager::spawn_all_nodes` instead. On systems other than Linux it returns an error.

`Conductor::new` awaits the controller's startup reply. The controller
interface uses the resulting settings to create the processors and reporters.
The conductor connects the local interface to those processors. Replacing
the controller socket later leaves these actors in place.

Run path (`Conductor::start`):
- launch selected network servers (`tcp`/`quic`)
- with TCP links, launch the listener for Max mode and the SOCKS5 proxy if the experiment uses either
- keep actor handles alive while tasks run

```bash
rg -n 'pub (async )?fn' dataplane/src/node/conductor.rs
```

```rust
let config = controller_interface.config.clone();
let processors = controller_interface.processors.clone();

let local_interface: LocalInterfaceHandle = LocalInterfaceHandle::new(
    config.clone(),
    processors.clone(),
    flowstats_reporter.clone(),
);
processors.connect_local_interface(local_interface.clone());
```

All link and flow listeners bind to `0.0.0.0`. The SOCKS5 proxy for split TCP binds to `127.0.0.1`. With TCP links, the conductor starts one listener if the public and private ports are equal and two otherwise. QUIC links follow the same rule. With them, the conductor also listens for [split TCP](/docs/extend/node#split-tcp) flow streams when the controller sent a max port. Port 0 turns the max port off. WireGuard links have their sockets in the task that owns the sessions. Next to them, the conductor starts a QUIC listener for transfers on `transfer_port` and the one for split TCP, each only if its port is not 0. If a listener returns, the conductor shuts the local interface down.

Python programs use the same `Conductor`. They fetch handles to the processors and the controller interface from it.

### Step 7. Keep the dataplane running across disconnects

`ControllerInterfaceHandle::new` in `dataplane/src/node/controller/interface.rs`
gets the first startup reply before it creates packet processors. The
connection task owns the WebSocket. A separate task handles controller
messages, so waiting for a peer dial does not delay control pings.

```rust
let (config, events) = connection::start(config, northbridge_receiver).await?;
let processors = ProcessorHandle::new(config.clone());
```

In `dataplane/src/node/controller/connection.rs`, the node sends a ping
every 10 seconds or after 256 outgoing messages. At the message limit it
waits for a pong. Either side closes after 30 seconds without a frame.
The controller also limits writes to 30 seconds. After a loss the node waits
a random 0 to 500 ms, then reconnects. If an attempt fails it waits 2 to 2.5
seconds before trying again. A changed startup reply leaves the original
settings in use. Restart the nodes after changing controller settings or
the topology, even if the startup reply stays the same.

The connection task keeps up to 16,384 messages, dropping the oldest first.
It retains these reports until a pong confirms them.

```rust
let repeat = matches!(
    msg,
    DataplaneToController::UserFlowStart { .. }
        | DataplaneToController::AppFlowStart { .. }
        | DataplaneToController::RouteAssigned { .. }
        | DataplaneToController::FlowFinished { .. }
);
```

Each ping carries a counter. A pong confirms reports sent before that ping,
even if several pongs were combined. Unconfirmed reports are sent again in
order after reconnecting. Metrics, probe results and group calls are never
repeated after a write. A network cut can lose about 30 seconds of metrics
before detection. A longer outage can overflow the queue.

A new connection resets the local readiness checks. The node keeps its
existing links, flow IDs, routing tables and readiness for running transfers.

```rust
fn new_connection(&mut self) {
    self.routes_installed = false;
    self.group_directory_installed = false;
    self.local_topology_ready_sent = false;
    // Once ready, the peer may have dialed us. An address learned *during* this
    // registration does not prove a link exists, even if it precedes AddNode.
    if self.topology_ready {
        self.connected.extend(self.neighbor_addrs.keys());
    }
    self.replayed_groups = self.group_routes.keys().copied().collect();
}
```

A repeated `AddNode` for the same address can reuse a link the node dialed
or knew when its topology was ready. After an address change, the next
`AddNode` opens a new link and the node installs the next group routes even if
they are unchanged.

Identical routes leave running flows pinned to their paths. The node still
counts the routes as installed and checks whether it can report ready.

```rust
ControllerToDataplane::InstallRoutes { routes } => {
    // Reinstalling the same table would discard the route pins of running flows.
    if self.routes.as_ref() != Some(&routes) {
        self.processors.update_routing_table(routes.clone()).await;
        self.processors.sync_workers().await;
        self.routes = Some(routes);
    }
    self.routes_installed = true;
    self.maybe_send_local_topology_ready().await;
}
```

An unchanged group route snapshot on reconnect keeps lossless admission open.
Replayed state and readiness produce no extra Python events. Live group route
updates still notify Python, even when the routes match.

The node remembers every controller flow ID it accepts, including flows
waiting for readiness. Restart the nodes after `--reset-db` or a database
switch because IDs may repeat.

### Step 8. Follow a packet through the dataplane

Start in `dataplane/src/node/`. The files below trace a QUIC link in normal mode.

The dialer sends the [eight-byte hello](/docs/extend/node#link-hello) from `network/hello.rs`. The listener in `network/listener.rs` answers before checking the version. The dialer's reader in `network/interface.rs` checks the answer while the writer can already send records.

On Linux, `home.rs` starts one thread per QUIC socket for both standalone and namespace nodes. Dialing 64 neighbors adds 64 threads. Each listener adds one thread shared by all links it accepts. The socket, reader, writer and scheduler run together. The controller and sessions stay on the ordinary Tokio workers. macOS, TCP links and concurrent mode with `enforce_tcp_order` keep their existing workers. On Linux, all WireGuard links of a node share [one thread](/docs/extend/node#wireguard-thread-on-linux). QUIC sockets for transfers and split TCP beside them have their own.

In `processor.rs`, a watch channel belongs to one node. The newest established link picks the thread for all its lanes. Losing that link leaves the lanes running there until the next link opens. Each lane moves between messages. In `local/socket.rs`, readers and writers follow the lanes and move independently to the node's one TUN thread at 64 packets in 1 ms. An actor returns to the lanes when it handles fewer than 64 packets in 100 ms. See [QUIC threads on Linux](/docs/extend/node#quic-threads-on-linux).

1. **Read from the application.** In `local/interface.rs`, `LocalInterfaceHandle` starts a reader and a writer for each TUN queue. On Linux, `local/reader_tso.rs` can receive several packets in one read. Each reader [remembers recent TCP flow starts](/docs/extend/node#local-delivery-and-max-mode) across reads and reports every FIN or RST immediately.
2. **Select a processor.** In `processor.rs`, `ProcessorHandle` sends consecutive packets on the same path to the same sequential lane. With backpressure off, `run.rs` lets them travel together in a run that reserves one channel slot per eight packets, rounded up. In [max mode](/docs/extend/node#max-mode), the connector receives individual IPv4 packets that this node sends to other nodes. Relayed packets stay on the processor lanes. Lossless transfers bypass them.
3. **Forward to the next hop.** The source selects a path in `route.rs` and writes its endpoints, label and a hop limit of 255 into the header. A path can have at most 255 hops. A relay checks the endpoints against that path number and subtracts one hop before forwarding. A run with one remote next hop can travel intact to its scheduler. For multicast with several next hops, the processor handles each packet separately and sends one copy to each hop.
4. **Schedule the packets.** In `scheduler/link.rs`, one task for each TCP or QUIC link takes runs apart, applies the drop policy and puts the packets into its FIFO or weighted round-robin queue (`scheduler/queue.rs`). It sends at most 256 packets per turn, or 32 when a rate limit applies, and keeps filling its queue while a send waits.
5. **Cross the QUIC link.** In `network/quic.rs`, the writer starts each record with a four-byte length. It sends the [28-byte header](/docs/extend/node#link-records) before the first inner packet on the stream and again only when the header changes. Otherwise it sets the high bit of the length and omits the header. In `network/framing.rs`, `RunFinder` starts a run at each explicit header. Records without a header continue the run. A packet can span reads. A relay uses the path number from the header even if its own choice for that flow differs.
6. **Deliver to the application.** At the last node the processor checks both inner IPv4 addresses against the selected path. Packets for the local TUN address go to the writer chosen by the flow hash. On Linux, `local/writer_tso.rs` merges compatible consecutive packets. If the kernel rejects a merged write with `EINVAL`, the writer sends subsequent packets separately on that queue. It cannot tell which packets in the failed write reached the kernel, so it never retries that write.

To find the handoffs in the current checkout, run this from the repository root.

```bash
rg -n 'process_run|send_run|write_run|RunFinder|try_reserve_many' dataplane/src/node
```

### Step 9. Follow user-space TCP and lossless transfers

- The Max mode connector (`connector.rs`) assigns packets and incoming connections to flows. Each flow has a task that owns its connections, so the connector never waits for a node that is down. A relay's task joins two connections. The rules for closing them are under [Max mode](/docs/extend/node#max-mode).
- Each endpoint of a controller-installed TCP flow runs in its own Tokio task. One more task starts the receiving endpoints and owns their table (`Servers` in `flow/mod.rs`). A processor worker passes it the packets of a flow that it does not know yet.
- After topology readiness, the connector opens streams for controller-managed lossless flows and lossless transfers from Python or the integration harness.

#### User-space TCP

The controller's `tcp` flow transport uses Fuchsia's Netstack3 TCP state machine.
The controller sets `flow_transport` for the experiment and `protocol` for
the links between nodes. The links can carry the resulting IPv4 packets over
TCP, WireGuard or QUIC. Both keys belong in the controller configuration.

Each TCP link reader uses a 32 KiB buffer for the length prefixes and
packet bodies. It forwards each complete packet immediately, even if
only part of the next packet has arrived. The same reader handles TUN traffic.

Nextmini keeps the TCP core in `tcp/` so it can use Netstack3's loss recovery
without bringing Fuchsia's socket services into the dataplane. The wrapper
supplies a monotonic clock, packet parsing and buffers. The send and receive
buffers grow as needed up to 1 MiB and 2 MiB respectively.

The Linux TUN writer checks IPv4 and UDP headers with the packet reader in
`dataplane/src/node/packet.rs`. It groups only complete, nonempty UDP
datagrams with a 20-byte IPv4 header.

A node accepts up to 256 simultaneous server flows. It allocates a slot only
for a valid SYN. The tasks in `dataplane/src/node/flow/` wait for packets,
queue space or the next TCP or pacing deadline. A connection with no
handshake, data or acknowledgement progress expires after at most 100 seconds.
Active flows continue if the controller disconnects. The node reports
completions after it reconnects, with the original start and finish times.
An unfinished flow starts again from the beginning if its sending node restarts.

The sender closes its write side after queuing the requested bytes or
reaching the duration limit. TCP can still retransmit missing segments.
The client reports success only after the peer acknowledges the data and
completes the close handshake. The receiver logs the number of bytes it read.
A reset or timeout during transfer ends the flow with an error.

To update the core, review the upstream changes and the two line selections
in `tcp/update.py`. Pass the full Fuchsia commit hash to the script, inspect
the imported files and repeat with `--check`. Verify the supporting crates
and their lockfile checksums against the same revision. Record the new
revision in `tcp/README.md` and run the workspace tests, including the
virtual-time recovery tests in `tcp/tests/`.

#### Controller-managed lossless flows

1. In `controller/lossless_unicast.rs`, both endpoints receive the same `Flow`. They derive a lookup key from the controller ID, endpoints and length specification. For a duration they round the product of seconds and bytes per second.
2. The receiver registers the key and byte count with `transfer/actor.rs`. The source uses a fresh transfer number and the connector's existing route table to open a [form 4 stream](/docs/extend/node#lossless-transfer-streams). It sends the same buffer of `0xaa` bytes repeatedly and trims the final record.
3. In `transfer/tree.rs`, writers obtain byte grants from one task per rate-limited neighbor. The scheduler and flow weights have no effect. The sender reports a finish only after `Done`. A lost receiver leaves the database row unfinished.

#### Python and integration transfers

1. `python/transfer.rs` asks the connector for the selected paths. `transfer/striped.rs` schedules blocks or coded symbols on streams with room. A plain transfer uses one path.
2. `transfer/mod.rs` forwards each record to the admitted branches. A relay can also receive locally.
3. `transfer/actor.rs` matches an opening to a registration. For coded and multi-tree transfers, `transfer/actor/collect.rs` joins records from all paths and writes complete blocks in order.

### Step 10. Trace the Python bindings

`Dataplane::new` disables TUN, starts the conductor and keeps handles to the controller and processors. It registers a Python interface for ordinary packet delivery and controller events. Follow the [Python API](/docs/reference/python-api) from `python-api/src/lib.rs`.

```bash
rg -n 'struct (Dataplane|PyPayloadDelivery|PacketReceiver|SessionRegistry)' python-api/src/lib.rs
```

The main types are small.

- `Dataplane` holds the node configuration, handles to the processors and controller interface, and a channel to the registry of transfers and receive buffers. An event stash keeps controller events that arrived before anyone waited for them.
- `PacketReceiver` wraps the receiving end of a channel. `recv` releases the GIL while it waits and checks for Ctrl+C every 50 ms.
- `PyPayloadDelivery` appears in Python as `PayloadDelivery`. It has the payload, the flow ID and both addresses and ports. `message_id`, `total_len` and `fragment_count` are `None` for every packet today.

All calls share one Tokio runtime with threads named `nextmini-py`. Without `RUST_LOG` the module logs at `debug`.

`send_data` and `send_data_from_file` call `send_source`. The caller supplies the group ID, destination IP, receiver IDs and buffer or path. `receive_data`, `receive_data_async` and `receive_data_to_file` call `start_receiver`. Both ends use `multicast_session_id(group_id, source_node_id)` to match a transfer. Each call returns a new local ID and takes no ports. All three transfer modes use dedicated streams in normal and max mode.

```python
# On a receiver that has joined the group
rx_id = receiver.receive_data(group_id, source_node_id)

# On the source after installation of the group routes
tx_id = source.send_data(group_id, group_ip, receiver_ids, frozen, block_size=8500)
```

Use `lossless_wait` or `lossless_wait_async` with the returned ID to check completion. The sender can then call `lossless_receivers` for the confirmed node IDs. On an in-memory receiver, `get_data_buffer` returns the data received up to completion or failure.

The packet API still uses ports. `send_to_node` builds an IPv4 packet of kind `0x0800`. The two `register_receiver_*` methods build a flow ID from the source and destination addresses and ports. A `PayloadDelivery` returns the same ports.

```bash
rg -n 'fn (send_data|receive_data|register_receiver|send_to_node|lossless_wait|get_data_buffer)' python-api/src/lib.rs
```

Group operations go through the controller handle. The following excerpt shows the handoff.

```rust
#[pyo3(signature = (label))]
fn create_group(&self, py: Python<'_>, label: String) -> PyResult<()> {
    block_on(
        py,
        self.controller
            .send(DataplaneToController::CreateGroup { label }),
    )
}
```

```bash
rg -n -A 12 'fn (create_group|join_group|leave_group|set_group_routes|set_group_routes_multi|group_is_ready|wait_for_\w+)\b' python-api/src/lib.rs
```

`leave_group` also publishes a local `LocalMemberLeft` event so that the program need not wait for the controller. `group_is_ready`, `wait_for_local_membership`, `wait_for_group_routes` and `wait_for_topology_ready` all call `wait_for_event_matching`, which looks in the event stash before it waits and raises if the controller refused the call.

The buffer types are in `python-api/src/buffer.rs`.

```bash
rg -n 'pub struct|fn ' python-api/src/buffer.rs
```

```rust
/// Zero-copy conversion to immutable PacketView.
fn freeze(&mut self) -> PacketView {
    let bytes = std::mem::take(&mut self.inner).freeze();
    PacketView { inner: bytes }
}
```

`PacketBuilder` appends bytes to a buffer. `freeze` moves that buffer into a `PacketView` without copying and leaves the builder empty. A `PacketView` is read-only. `slice` shares the same memory. The Python buffer protocol exposes it without a copy and refuses writable access, while `read` returns a copy.

End-to-end runtime sequence recap:

1. Controller starts, loads config/DB, and waits for websocket nodes.
2. Dataplane starts, connects to controller, sends `StartUp`.
3. Controller responds with startup config and peer topology hints.
4. The controller sends rates, routes, groups and unfinished flows. Nodes start pending flows when ready.
5. Dataplane local readers + processors + schedulers forward packets, while reporters push metrics and flow events upstream.
6. Database notifications deliver live updates. After a disconnect, the node reconnects and receives its full state again.
7. Python API can embed the same dataplane behavior in-process for experiments and tooling.

Use this page as a code-first map when making changes: start from the step corresponding to your symptom and follow the adjacent modules in this exact order.
