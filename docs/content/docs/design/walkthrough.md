---
title: "Source Walkthrough"
description: "This document is a linear walkthrough of the Nextmini codebase."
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

```bash
sed -n '1,80p' Cargo.toml
```

```toml
[workspace]
members = ["messages", "controller", "dataplane", "cert-gen", "python-api", "tcp"]
resolver = "3"
```

### Step 1. Workspace crates

- `messages` defines the control and data messages.
- `controller` manages the database, topology, routes and groups.
- `dataplane` runs nodes, processes packets and schedules traffic.
- `python-api` embeds the dataplane in Python through PyO3.
- `cert-gen` generates TLS certificates.
- `tcp` adapts the Netstack3 state machine for user-space flows.

```bash
sed -n '64,170p' messages/src/lib.rs
```

```rust
pub enum DataplaneToController {
    StartUp {
        private_network_name: String,
        private_network_addr: String,
        public_network_addr: String,
        node_id: Option<usize>,
    },
    Metrics {
        metrics: Vec<Metric>,
    },
    FlowFinished {
        flows: Vec<FlowFinishedInfo>,
    },
    /// Indicates that a dataplane node has finished wiring its local topology.
    NodeTopologyReady {
        node_id: usize,
    },
    UserFlowStart {
        flows: Vec<UserFlowStart>,
    },
    AppFlowStart {
        appflows: Vec<AppFlow>,
    },
    RouteAssigned {
        assignments: Vec<RouteAssignment>,
    },
    CreateGroup {
        label: String,
    },
    JoinGroup {
        group_id: GroupId,
    },
    LeaveGroup {
        group_id: GroupId,
    },
    /// Sets multicast DAG edges for a group. Intended for external optimizers (e.g. LP) that want
    /// to directly control the multicast tree without rewriting unicast routes.
    ///
    /// The controller is expected to validate that the sender is the group's source node.
    SetGroupRoutes {
        group_id: GroupId,
        /// Directed edges (from_node_id, to_node_id) describing the multicast DAG.
        edges: Vec<(u32, u32)>,
    },
    /// Sets multiple multicast trees for a group.
    SetGroupRoutesMulti {
        group_id: GroupId,
        trees: Vec<GroupRouteTree>,
    },
}

/// The new app flow message reported to controller from a src node to dest node.
#[derive(Serialize, Deserialize, Debug)]
pub struct AppFlow {
    pub flow_id: [u8; 16],
    pub src_node_id: usize,
    pub dst_node_id: usize,
    pub start_time: i64,
}

/// The information about a finished flow.
#[derive(Serialize, Deserialize, Debug)]
pub struct FlowFinishedInfo {
    pub flow_id: [u8; 16],
    pub controller_id: Option<i32>,
    pub start_time: i64,
    pub finish_time: i64,
}

/// The information about the start of a user-space flow.
#[derive(Serialize, Deserialize, Debug)]
pub struct UserFlowStart {
    pub controller_id: i32,
    pub flow_id: [u8; 16],
    pub start_time: i64,
}

/// The information about a route assignment.
#[derive(Serialize, Deserialize, Debug)]
pub struct RouteAssignment {
    pub flow_id: [u8; 16],
    pub route_id: usize,
    pub time: i64,
}

/// Performance metrics for a particular flow on a link from a local node to remote node.
#[derive(Serialize, Deserialize, Debug)]
pub struct Metric {
```

```bash
sed -n '285,410p' messages/src/lib.rs
```

```rust
pub enum FlowTransport {
    #[default]
    Tcp,
    LosslessUnicast,
}

/// The traffic specification for a user-space TCP flow.
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
pub struct Flow {
    pub controller_id: Option<i32>,
    pub src_node_id: usize,
    pub dst_node_id: usize,
    #[serde(default)]
    pub route_id: Option<usize>,
    pub flow_spec: FlowSpec,
}

/// The specification of a user-space TCP flow.
#[derive(Serialize, PartialEq, Debug, Clone, Copy)]
pub struct FlowSpec {
    pub flow_len: FlowLen,
    #[serde(default)]
    pub flow_rate: Option<usize>, // bytes per second
    #[serde(default)]
    pub flow_weight: Option<usize>,
    #[serde(default)]
    pub transport: FlowTransport,
}

impl<'de> Deserialize<'de> for FlowSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct FlowSpecSerde {
            flow_len: FlowLen,
            #[serde(default)]
            flow_rate: Option<usize>,
            #[serde(default)]
            flow_weight: Option<usize>,
            #[serde(default)]
            transport: FlowTransport,
        }

        let helper = FlowSpecSerde::deserialize(deserializer)?;
        let spec = FlowSpec {
            flow_len: helper.flow_len,
            flow_rate: helper.flow_rate,
            flow_weight: helper.flow_weight,
            transport: helper.transport,
        };
        spec.validate().map_err(de::Error::custom)?;
        Ok(spec)
    }
}

#[derive(Debug)]
pub enum FlowSpecValidationError {
    DurationMissingRate,
}

impl fmt::Display for FlowSpecValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FlowSpecValidationError::DurationMissingRate => {
                write!(f, "duration-based flows require flow_rate (bytes/sec)")
            }
        }
    }
}

impl std::error::Error for FlowSpecValidationError {}

impl FlowSpec {
    pub fn validate(&self) -> Result<(), FlowSpecValidationError> {
        match self.flow_len {
            FlowLen::Duration(_)
                if self.flow_rate.is_none()
                    && matches!(self.transport, FlowTransport::LosslessUnicast) =>
            {
                Err(FlowSpecValidationError::DurationMissingRate)
            }
            _ => Ok(()),
        }
    }
}

/// The length of a user-space TCP flow, specified either by the number of bytes or by the duration of the flow.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum FlowLen {
    Bytes(usize),
    Duration(f64),
}

impl FlowLen {
    pub fn exceeded(&self, sent_size: u64, start_time: std::time::Instant) -> bool {
        match *self {
            FlowLen::Bytes(size) => sent_size >= size as u64,
            FlowLen::Duration(duration) => start_time.elapsed().as_secs_f64() >= duration,
        }
    }
}

impl Hash for FlowLen {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            FlowLen::Bytes(size) => {
                0u8.hash(state);
                size.hash(state);
            }
            FlowLen::Duration(duration) => {
                1u8.hash(state);
                duration.to_bits().hash(state);
            }
        }
    }
}

/// The specification of a token bucket traffic shaper.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TokenBucketSpec {
    pub rate: usize,
    pub bucket_size: usize,
}

```

```bash
sed -n '414,510p' messages/src/lib.rs
```

```rust
pub enum ControllerToDataplane {
    StartUp {
        node_id: usize,
        #[serde(with = "ip_ser")]
        net_mask: Ipv4Addr,
        #[serde(with = "ip_ser")]
        virtual_base_addr: Ipv4Addr,
        #[serde(with = "ip_ser")]
        user_space_base_addr: Ipv4Addr,
        #[serde(with = "ip_ser")]
        external_base_addr: Ipv4Addr,
        max_server_port: u16,
        protocol: Protocol,
        scheduler_type: SchedulingDiscipline,
        node_spec: NodeSpec,
    },
    AddNode {
        remote_node_id: usize,
        remote_addr: String,
    },
    AddNodeAddress {
        remote_node_id: usize,
        remote_addr: String,
    },
    InstallRoutes {
        routes: Vec<RoutingTableEntry>,
    },
    SetLinkRate {
        node_id: usize,
        spec: TokenBucketSpec,
    },
    AddFlows {
        flows: Vec<Flow>,
    },
    /// Signals that the controller has seen every expected dataplane node.
    TopologyReady,
    GroupCreated {
        group_id: GroupId,
        #[serde(with = "ip_ser")]
        group_ip: Ipv4Addr,
        src_node_id: usize,
    },
    InstallGroupDirectory {
        groups: Vec<GroupDirectoryEntry>,
    },
    InstallGroupRoutes {
        group_id: GroupId,
        src_node_id: usize,
        routes: Vec<GroupRoutingTableEntry>,
    },
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct GroupRoutingTableEntry {
    pub route_id: usize,
    pub tree_id: u16,
    pub next_hops: Vec<usize>,
    pub src_node_id: usize,
    pub group_id: GroupId,
}

/// Ordinary route IDs range from 1 to 8,388,607.
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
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

The first binary frame must be a `StartUp` with a node ID. In
`controller/src/nodes.rs`, the registry reserves that ID while PostgreSQL
saves the address. A second registration for the same ID receives a policy
close with the reason. Other nodes can still join, leave and receive updates.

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
When the max port is enabled, other peers also learn each other's addresses.

The connection task sends `StartUp` before any other message. It calls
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

Controller route/message construction lives in `controller/src/utils.rs`.

`build_flows_for_node`, `build_routes_for_node`, and multicast helpers convert DB/config shapes into transport-ready `ControllerToDataplane` messages.

```bash
LC_ALL=C LANG=C sed -n '1,180p' controller/src/utils.rs
```

```rust
/// Implements utility functions for the controller.
use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;

use petgraph::Direction;
use petgraph::graph::DiGraph;
use tracing::{debug, error, info, warn};

use nextmini_messages::{
    ControllerToDataplane, Flow, FlowLen, FlowSpec, FlowTransport, GroupId, GroupRouteTree,
    FIRST_TREE_PATH, GroupRoutingTableEntry, INVALID, NodeSpec,
    OperatingMode, Protocol, RouteForwardingMode, RoutingTableEntry, SchedulingDiscipline,
};

use crate::config;
use crate::models::{DbFlow, DbFlowRoute, Route};
use crate::routing;
use crate::routing::RoutingProtocol;
use crate::topology::topo;

/// Describes a directed path between two nodes as a list of edges.
pub type RoutePath = Vec<(u32, u32)>;
/// Aggregates route metadata: source node, destination node, and the path edges.
pub type RouteDescriptor = (u32, u32, RoutePath);
/// Collection of route descriptors.
pub type RouteCollection = Vec<RouteDescriptor>;

/// Bundles the parameters required to build a startup message for the dataplane.
#[derive(Clone, Debug)]
pub struct StartupResponseParams {
    pub node_id: usize,
    pub net_mask: Ipv4Addr,
    pub virtual_base_addr: Ipv4Addr,
    pub user_space_base_addr: Ipv4Addr,
    pub external_base_addr: Ipv4Addr,
    pub max_server_port: u16,
    pub protocol: Protocol,
    pub scheduler_type: SchedulingDiscipline,
    pub node_spec: Option<NodeSpec>,
}

/// Builds a startup message for the dataplane, which includes basic information about the node.
pub fn build_startup_response(params: StartupResponseParams) -> ControllerToDataplane {
    let StartupResponseParams {
        node_id,
        net_mask,
        virtual_base_addr,
        user_space_base_addr,
        external_base_addr,
        max_server_port,
        protocol,
        scheduler_type,
        node_spec,
    } = params;

    // Set default node specification if None
    let node_spec = node_spec.unwrap_or(NodeSpec {
        node_id,
        operating_mode: OperatingMode::Normal,
    });

    // Building the startup message.
    ControllerToDataplane::StartUp {
        node_id,
        net_mask,
        virtual_base_addr,
        user_space_base_addr,
        external_base_addr,
        max_server_port,
        protocol,
        scheduler_type,
        node_spec,
    }
}

/// Builds an AddFlow message for flows.
pub fn build_flows_for_node(
    flows: Vec<DbFlow>,
    flow_routes: &[DbFlowRoute],
    transport: FlowTransport,
) -> ControllerToDataplane {
    // Build a lookup map from flow_id to route_id
    let route_map: HashMap<i32, i32> = flow_routes
        .iter()
        .map(|fr| (fr.flow_id, fr.route_id))
        .collect();

    let mut built = Vec::new();

    for flow in flows {
        debug!("Building an AddFlow message for flow id {}", flow.id);

        let flow_len = match flow.flow_len_type.as_str() {
            "bytes" => FlowLen::Bytes(flow.flow_len_bytes.unwrap_or(0) as usize),
            "duration" => FlowLen::Duration(flow.flow_len_duration.unwrap_or(0.0)),
            other => {
                warn!(
                    "Flow {} has unsupported flow_len_type {}; skipping.",
                    flow.id, other
                );
                continue;
            }
        };

        let flow_spec = FlowSpec {
            flow_len,
            flow_rate: flow.flow_rate.map(|r| r as usize),
            flow_weight: flow.flow_weight.map(|w| w as usize),
            transport,
        };

        if let Err(err) = flow_spec.validate() {
            warn!(
                "Skipping flow {} ({} -> {}): {}.",
                flow.id, flow.src_node_id, flow.dst_node_id, err
            );
            continue;
        }

        // Look up route_id from flow_routes table
        let route_id = route_map.get(&flow.id).map(|&r| r as usize);

        built.push(Flow {
            controller_id: Some(flow.id),
            src_node_id: flow.src_node_id as usize,
            dst_node_id: flow.dst_node_id as usize,
            route_id,
            flow_spec,
        });
    }

    ControllerToDataplane::AddFlows { flows: built }
}

/// Creates a DiGraph with proper node mapping from edges, preserving the relationship
/// between original node IDs and internal graph indices.
/// Returns (node_ids_vec, node_map, graph) where node_ids_vec[idx.index()] gives the original node_id.
fn create_graph_with_mapping(
    edges: &[(u32, u32)],
) -> (
    Vec<u32>,
    HashMap<u32, petgraph::graph::NodeIndex>,
    DiGraph<u32, ()>,
) {
    // Collect all unique node IDs and sort them
    let mut all_nodes = HashSet::new();
    for &(a, b) in edges {
        all_nodes.insert(a);
        all_nodes.insert(b);
    }
    let mut node_ids: Vec<u32> = all_nodes.into_iter().collect();
    node_ids.sort();

    // Create graph manually to ensure NodeIndex order matches our sorted node_ids
    let mut graph = DiGraph::<u32, ()>::new();
    let mut node_map = HashMap::new();

    // Add nodes in sorted order
    for &node_id in &node_ids {
        let node_idx = graph.add_node(node_id);
        node_map.insert(node_id, node_idx);
    }

    // Add edges
    for &(a, b) in edges {
        let a_idx = node_map[&a];
        let b_idx = node_map[&b];
        graph.add_edge(a_idx, b_idx, ());
    }

    (node_ids, node_map, graph)
}

fn route_has_multiple_destinations(route: &Route) -> bool {
    if route.edges.is_empty() {
        return false;
    }

    let (_node_ids, node_map, graph) = create_graph_with_mapping(&route.edges);
    let Some(&src_idx) = node_map.get(&route.src_node_id) else {
```

```bash
LC_ALL=C LANG=C sed -n '377,620p' controller/src/utils.rs
```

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

pub fn build_group_routes_for_node_multitree(
    group_id: GroupId,
    src_node_id: u32,
    trees: &[GroupRouteTree],
    node_id: u32,
    member_node_ids: &HashSet<u32>,
) -> Result<Vec<GroupRoutingTableEntry>, String> {
    let trees = canonicalize_group_route_trees(group_id, trees)?;
    let mut routes = Vec::with_capacity(trees.len());

    for tree in &trees {
        let route_id = tree_path_number(group_id, tree.tree_id)?;
        if let Some(route) = group_route_for_node(
            group_id,
            route_id,
            src_node_id,
            tree,
            node_id,
            member_node_ids,
        ) {
            routes.push(route);
        }
    }

    Ok(routes)
}

/// Merge all routes from configuration (both custom and topology-generated).
pub fn merge_all_routes(config: &config::Config) -> RouteCollection {
    let mut routes: RouteCollection = Vec::new();

    // adds custom routes from config
    for route in &config.routes {
        if !route.route.is_empty() {
            let graph = DiGraph::<u32, ()>::from_edges(&route.route);

            // finds nodes with no outgoing edges but with incoming edges (destinations)
            let dst_nodes: Vec<usize> = graph
                .node_indices()
                .filter(|&node_idx| {
                    graph
                        .neighbors_directed(node_idx, petgraph::Outgoing)
                        .count()
                        == 0
                        && graph
                            .neighbors_directed(node_idx, petgraph::Incoming)
                            .count()
                            != 0
                })
                .map(|node_idx| node_idx.index())
                .collect();

            // finds nodes with no incoming edges but with outgoing edges (sources)
            let src_nodes: Vec<usize> = graph
                .node_indices()
                .filter(|&node_idx| {
                    graph
                        .neighbors_directed(node_idx, petgraph::Incoming)
                        .count()
                        == 0
                        && graph
                            .neighbors_directed(node_idx, petgraph::Outgoing)
                            .count()
                            != 0
                })
                .map(|node_idx| node_idx.index())
                .collect();

            if let (Some(&src_idx), Some(&dst_idx)) = (src_nodes.first(), dst_nodes.first()) {
                routes.push((src_idx as u32, dst_idx as u32, route.route.clone()));
            }
        }
    }

    // adds topology routes after implementing (shortest path) routing protocol
    // obtains all the edges from preset topology and custom edges
    if let Some(edges) = topo::build_topology(config) {
        // builds routes from all topology edges using the specified routing protocol
        let topology_routes = build_routes_from_topology(&edges, &config.routing.protocol);

        for (src_node_id, dst_node_id, route_edges) in topology_routes {
            if !route_edges.is_empty() {
                routes.push((src_node_id, dst_node_id, route_edges));
            }
        }
    }

    routes
}

/// Builds route-level next-hop information for a specific node.
pub fn build_routes_for_node(routes: Vec<Route>, node_id: u32) -> Option<ControllerToDataplane> {
    let mut route_entries: Vec<RoutingTableEntry> = Vec::new();

    info!(
        "Computing next hops for all routes going through node {}.",
        node_id
    );

    for route in &routes {
        if !(1..FIRST_TREE_PATH).contains(&route.route_id) {
            error!(
                node_id,
                route_id = route.route_id,
                "Skipping route outside 1..=8388607"
            );
            continue;
        }
        let forward_mode = if route_has_multiple_destinations(route) {
            RouteForwardingMode::Multicast
        } else {
            RouteForwardingMode::Unicast
        };
        // finds next hops for the current node using PetGraph
        let mut next_hops: Vec<usize> = Vec::new();

        // creates proper node mapping like in build_routes_from_topology
        let (_node_ids, node_map, graph) = create_graph_with_mapping(&route.edges);

        if let Some(&node_idx) = node_map.get(&node_id) {
            for neighbor_idx in graph.neighbors_directed(node_idx, Direction::Outgoing) {
                let neighbor_node_id = graph[neighbor_idx];
                let hop = neighbor_node_id as usize;

                if !next_hops.contains(&hop) {
                    next_hops.push(hop);
                }
            }
        }

        if next_hops.is_empty() {
            // determines whether this node should perform local delivery by checking
            // if it's a leaf node (sink) in the route's edge graph.
            let (_node_ids, node_map, graph) = create_graph_with_mapping(&route.edges);

            if let Some(&node_idx) = node_map.get(&node_id) {
                let outgoing_count = graph
                    .neighbors_directed(node_idx, Direction::Outgoing)
                    .count();
                let incoming_count = graph
                    .neighbors_directed(node_idx, Direction::Incoming)
                    .count();

                // sinks in the route graph should deliver packets locally
                if outgoing_count == 0 && incoming_count > 0 {
                    next_hops = vec![node_id as usize];
                } else {
                    next_hops = vec![INVALID];
                }
            } else {
                // this node does not belong to this route; mark INVALID so we can skip
                next_hops = vec![INVALID];
            }
        }

        if next_hops.len() == 1 && next_hops[0] == INVALID {
            debug!(
                "Skipping route {} for node {} because no valid next hops were found.",
                route.route_id, node_id
            );
            continue;
        }

        route_entries.push(RoutingTableEntry {
            route_id: route.route_id,
            next_hops,
            src_node_id: route.src_node_id as usize,
            dst_node_id: route.dst_node_id as usize,
            forward_mode,
        });
    }

    if route_entries.is_empty() {
        None
    } else {
        info!(
            "Finished building routes for node {}. Total routing table entries: {}.",
            node_id,
            route_entries.len()
        );

        // logs each routing table entry for debugging
        for e in &route_entries {
            debug!(
                "RoutingTableEntry node {}: route_id={} src={} dst={} next_hops={:?} mode={:?}",
                node_id, e.route_id, e.src_node_id, e.dst_node_id, e.next_hops, e.forward_mode
            );
        }

        Some(ControllerToDataplane::InstallRoutes {
            routes: route_entries,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config;
    use crate::models::{DbFlow, DbFlowRoute, Route};
    use nextmini_messages::{
        FlowLen, FlowTransport, GroupRouteTree, NodeSpec, OperatingMode,
        Protocol,
    };
    use std::collections::HashSet;
    use std::net::Ipv4Addr;

    fn expect_install_routes(result: Option<ControllerToDataplane>) -> Vec<RoutingTableEntry> {
        match result {
            Some(ControllerToDataplane::InstallRoutes { routes }) => routes,
            _ => panic!("Expected InstallRoutes message."),
        }
    }

    #[test]
    fn test_build_startup_response_defaults_node_spec() {
        let params = StartupResponseParams {
            node_id: 3,
            net_mask: Ipv4Addr::new(255, 255, 0, 0),
            virtual_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            user_space_base_addr: Ipv4Addr::new(192, 168, 0, 0),
            external_base_addr: Ipv4Addr::new(172, 16, 0, 0),
```

At this point the controller side is fully covered: startup, per-node onboarding, global readiness coordination, and continuous DB-driven reconciliation.

### Step 6 moves to dataplane startup.

`dataplane/src/main.rs` decides single-node vs multi-namespace deployment, creates Tokio runtime, starts `Conductor`, and coordinates graceful shutdown with `TaskTracker`.

```bash
sed -n '1,140p' dataplane/src/main.rs
```

```rust
/// The main entry point for the Nextmini dataplane node, with support for:
///
/// Single-node deployment: runs a single dataplane node, typically within a Docker container.
/// Multiple-node deployment: deploys multiple dataplane nodes in isolated network namespaces.
mod node;
mod tests;

use std::error::Error;

use tokio::runtime;
use tokio::signal;
use tokio_util::task::task_tracker::TaskTracker;
use tracing::info;

use node::conductor::Conductor;
use node::config::LocalConfig;
#[cfg(target_os = "linux")]
use node::namespace::manager::NamespaceManager;

fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init();

    let config = LocalConfig::new();

    // checks if we should run in virtual network namespaces on the same machine
    if config.n_nodes > 1 {
        #[cfg(target_os = "linux")]
        {
            info!(
                "Started deploying {} dataplane nodes in isolated network namespaces.",
                config.n_nodes
            );
            deploy_multiple(config);
            return Ok(());
        }

        #[cfg(not(target_os = "linux"))]
        {
            return Err(
                "Running multiple dataplane nodes with network namespaces requires Linux.".into(),
            );
        }
    }

    info!("Started deploying a single dataplane node.");
    let rt = runtime::Runtime::new().expect("Failed to create the Tokio runtime.");

    rt.block_on(deploy(config));

    Ok(())
}

// Deploys multiple dataplane nodes, each in its isolated network namespace.
#[cfg(target_os = "linux")]
fn deploy_multiple(config: LocalConfig) {
    let mut manager = NamespaceManager::new(config);

    manager.spawn_all_nodes();
}

// Deploys a single dataplane node.
//
// We use TaskTracker in Tokio (https://tokio.rs/tokio/topics/shutdown) to manage graceful
// shutdowns, similar to fork/join data parallelism or a structured concurrency model.
//
// Reference:
// https://vorpus.org/blog/notes-on-structured-concurrency-or-go-statement-considered-harmful/
async fn deploy(config: LocalConfig) {
    let tracker = TaskTracker::new();

    // spawns the Conductor task with the receiver
    tracker.spawn(async move {
        match Conductor::new(config).await {
            Ok(conductor) => conductor.run().await,
            Err(e) => {
                error!("Failed to start Nextmini: {e}");
                // The tracker treats a task that returns as a normal finish.
                std::process::exit(1);
            }
        }
    });

    tracker.close();

    tokio::select! {
        _ = tracker.wait() => {
            info!("Nextmini finished normally.");
        },
        _ = signal::ctrl_c() => {
            info!("Received Ctrl + C. Shutting down Nextmini gracefully...");
            tracker.wait().await;
        },
    }
}
```

`Conductor::new` awaits the controller's startup reply. The controller
interface uses the resulting settings to create the processors and reporters.
The conductor connects the local interface to those processors. Replacing
the controller socket later leaves these actors in place.

Run path (`Conductor::start`):
- launch selected network servers (`tcp`/`udp`/`quic`)
- with TCP links, launch the listener for Max mode and the SOCKS5 proxy if the experiment uses either
- keep actor handles alive while tasks run

```bash
sed -n '1,220p' dataplane/src/node/conductor.rs
```

```rust
/// The conductor actor is a 'mastermind' who is reponsible for overseeing the entire operation of
/// the dataplane node, including the controller interface actor, the processors actor, and the local
/// interface actor. Optionally, from the Python interface, it also manages the controller interface actor
/// and the lossless session manager actor.
use tracing::info;

use nextmini_messages::Protocol;

use crate::node::config::LocalConfig;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::local::interface::LocalInterfaceHandle;
use crate::node::network::quic::QuicServer;
use crate::node::network::tcp::TcpServer;
use crate::node::network::tcp_max::TcpMaxServer;
use crate::node::network::udp::UdpServer;
use crate::node::processor::ProcessorHandle;
#[cfg(feature = "python-extension")]
use crate::node::session::api::LosslessRuntimeHandle;

pub struct Conductor {
    config: LocalConfig,

    /// the local interface readers and writers
    local_interface: LocalInterfaceHandle,

    /// the processors
    processors: ProcessorHandle,

    /// the reporter that allows the dataplane node to communicate with the controller
    reporter: ControllerReporterHandle,

    /// the controller interface for sending messages upstream to the controller
    #[cfg(feature = "python-extension")]
    controller: ControllerInterfaceHandle,

    /// the lossless session runtime
    #[cfg(feature = "python-extension")]
    lossless_runtime: LosslessRuntimeHandle,
}

impl Conductor {
    pub async fn new(config: LocalConfig) -> Result<Self, String> {
        // connects the processors with its downstream local interface writers to send packets out
        let (controller_interface, lossless_runtime, reporter, flowstats_reporter) =
            ControllerInterfaceHandle::new(config.clone()).await?;

        #[cfg(not(feature = "python-extension"))]
        let _ = lossless_runtime;
        let config = controller_interface.config.clone();
        let processors = controller_interface.processors.clone();

        let local_interface: LocalInterfaceHandle =
            LocalInterfaceHandle::new(config.clone(), processors.clone(), flowstats_reporter);
        processors.connect_local_interface(local_interface.clone());

        #[cfg(feature = "python-extension")]
        if config.integration_test.enabled {
            let py_if =
                PythonInterfaceHandle::new(config.channel_capacity, config.channel_backpressure);
            processors.connect_python_interface(py_if.clone());
            controller_interface
                .attach_python_interface(py_if.clone())
                .await;
            integration_test::spawn(
                config.clone(),
                controller_interface.clone(),
                lossless_runtime.clone(),
                py_if,
            );
        }

        Ok(Conductor {
            config,
            local_interface,
            processors,
            reporter,
            #[cfg(feature = "python-extension")]
            controller: controller_interface,
            #[cfg(feature = "python-extension")]
            lossless_runtime,
        })
    }

    pub async fn run(&self) {
        self.start().await;

        // At this point, the conductor actor has finished normally
        info!("Nextmini is shutting down...");

        // handle the shutdown logic
        self.local_interface.shutdown().await;
    }

    /// Starts the server and, if needed, listens for incoming connections.
    pub async fn start(&self) {
        info!(
            "Starting Nextmini node {} on {}:{}...",
            self.config.node_id, self.config.private_network_addr, self.config.private_network_port
        );

        // starts listening with either TCP or QUIC on published ports (private and/or public)
        let public_port = self.config.public_network_port.clone();
        let private_port = self.config.private_network_port.clone();
        let max_server_port = self.config.max_server_port;

        match self.config.protocol {
            Protocol::Tcp => {
                // uses TcpMaxServer to handle the connections for max operating mode
                let mut tcp_max_server = TcpMaxServer::new(self.processors.clone());

                // uses TcpServer to handle the connections for normal operating mode
                if public_port == private_port {
                    let mut tcp_server = TcpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let tcp_max_server_addr = format!("{}:{}", "0.0.0.0", max_server_port);
                    let tcp_server_addr = format!("{}:{}", "0.0.0.0", public_port);

                    tokio::select! {
                        _ = tcp_max_server.start_listening(&tcp_max_server_addr), if max_server_port != 0 => {},
                        _ = tcp_server.start_listening(&tcp_server_addr) => {},
                    }
                } else {
                    let mut tcp_server_public = TcpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );
                    let mut tcp_server_private = TcpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let tcp_server_public_addr = format!("{}:{}", "0.0.0.0", public_port);
                    let tcp_server_private_addr = format!("{}:{}", "0.0.0.0", private_port);
                    let tcp_max_server_addr = format!("{}:{}", "0.0.0.0", max_server_port);

                    tokio::select! {
                                    _ = tcp_server_public.start_listening(&tcp_server_public_addr) => {},
                                    _ = tcp_server_private.start_listening(&tcp_server_private_addr) => {},
                                    _ = tcp_max_server.start_listening(&tcp_max_server_addr), if max_server_port != 0 => {},
                    }
                }
            }
            Protocol::Quic => {
                if public_port == private_port {
                    let mut quic_server = QuicServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );
                    quic_server
                        .start_listening(&format!("{}:{}", "0.0.0.0", public_port))
                        .await;
                } else {
                    let mut quic_server_public = QuicServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );
                    let mut quic_server_private = QuicServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let public_addr = format!("{}:{}", "0.0.0.0", public_port);
                    let private_addr = format!("{}:{}", "0.0.0.0", private_port);

                    tokio::select! {
                        _ = quic_server_public.start_listening(&public_addr) => {},
                        _ = quic_server_private.start_listening(&private_addr) => {},
                    }
                }
            }
            Protocol::Udp => {
                if public_port == private_port {
                    let mut udp_server = UdpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let udp_addr = format!("{}:{}", "0.0.0.0", public_port);
                    udp_server.start_listening(&udp_addr).await;
                } else {
                    let mut udp_server_public = UdpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );
                    let mut udp_server_private = UdpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let public_addr = format!("{}:{}", "0.0.0.0", public_port);
                    let private_addr = format!("{}:{}", "0.0.0.0", private_port);

                    tokio::select! {
                        _ = udp_server_public.start_listening(&public_addr) => {},
                        _ = udp_server_private.start_listening(&private_addr) => {},
                    }
                }
            }
        }
    }

    /// Returns a clone of the processor handle so external callers can attach additional interfaces.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn processor_handle(&self) -> ProcessorHandle {
        // used by the optional `nextmini_py` extension to wire the in-process interface
        self.processors.clone()
    }

    /// Exposes the loaded `LocalConfig`, useful when bridging with language bindings.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn local_config(&self) -> LocalConfig {
        // consumed by `nextmini_py` to mirror dataplane configuration inside Python
        self.config.clone()
    }

    /// Exposes a controller handle so bindings can emit DataplaneToController messages.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn controller_handle(&self) -> ControllerInterfaceHandle {
        // consumed by `nextmini_py` to attach the Python interface and send messages upstream to the controller
        self.controller.clone()
```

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
every 10 seconds. Either side closes after 30 seconds without a frame.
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
        let known = self.neighbor_addrs.keys();
        self.connected_scopes
            .extend(known.map(|&id| (id, TransportScope::Default)));
    }
    self.replayed_groups = self.group_routes.keys().copied().collect();
}
```

A repeated `AddNode` for the same address can reuse a link the node dialed
or knew when its topology was ready. A changed address clears the remembered
link scopes for that peer and invalidates the cached group routes.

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

An unchanged group route snapshot on reconnect keeps lossless admission
open and still establishes missing tree links. Replayed state and readiness
produce no extra Python events. Live group route updates still notify Python,
even when the routes match.

The node remembers every controller flow ID it accepts, including flows
waiting for readiness. Restart the nodes after `--reset-db` or a database
switch because IDs may repeat.

### Step 8. Follow a packet through the dataplane

Start in `dataplane/src/node/`. The files below trace a QUIC link in normal mode.

The dialer sends the [eight-byte hello](/docs/design/dataplane#link-hello) from `network/scope.rs`. The listener in `network/listener.rs` answers before checking the version. The dialer's reader in `network/interface.rs` checks the answer while the writer can already send records.

On standalone Linux nodes, `home.rs` starts one thread per QUIC socket. Dialing 64 neighbors adds 64 threads. Each listener adds one thread shared by all links it accepts. The socket, reader, writer and scheduler run together. The controller and sessions stay on the ordinary Tokio workers. Namespace mode, macOS, TCP, UDP and concurrent mode with `enforce_tcp_order` keep their existing workers.

In `processor.rs`, a watch channel belongs to one node. The newest established link picks the thread for all its lanes. Losing that link leaves the lanes running there until the next link opens. Each lane moves between messages. In `local/socket.rs`, readers and writers follow the lanes and move independently to the node's one TUN thread at 64 packets in 1 ms. An actor returns to the lanes when it handles fewer than 64 packets in 100 ms. See [QUIC threads on Linux](/docs/design/dataplane#quic-threads-on-linux).

1. **Read from the application.** In `local/interface.rs`, `LocalInterfaceHandle` starts a reader and a writer for each TUN queue. On Linux, `local/reader_tso.rs` can receive several packets in one read. Each reader [remembers recent TCP flow starts](/docs/design/dataplane#local-delivery-and-max-mode) across reads and reports every FIN or RST immediately.
2. **Select a processor.** In `processor.rs`, `ProcessorHandle` sends consecutive packets on the same path to the same sequential lane. With backpressure off, `run.rs` lets them travel together in a run that reserves one channel slot per eight packets, rounded up. In [max mode](/docs/design/dataplane#max-mode), the connector receives individual packets.
3. **Forward to the next hop.** The source selects a path in `route.rs` and writes its endpoints, label and 64 hops into the header. A relay checks the endpoints against that path number and subtracts one hop before forwarding. A run with one remote next hop can travel intact to its scheduler. For multicast with several next hops, the processor handles each packet separately and sends one copy to each hop.
4. **Schedule the packets.** In `scheduler/reader.rs`, the reader takes a run apart before applying the drop policy and inserting packets into the FIFO or weighted round-robin queue. In `scheduler/writer.rs`, the writer sends at most 256 packets per turn, or 32 when a rate limit applies.
5. **Cross the QUIC link.** In `network/quic.rs`, the writer sends a four-byte length, a [28-byte header](/docs/design/dataplane#link-records) and the inner packet. The receiving node uses `RunFinder` in `network/framing.rs` to find complete packets in the stream. A packet can span reads. Equal headers let the reader group packets into a run. A relay uses the path number from the header even if its own choice for that flow differs.
6. **Deliver to the application.** At the last node the processor checks both inner addresses against the selected path. Packets for the local TUN address go to the writer chosen by the flow hash. On Linux, `local/writer_tso.rs` merges compatible consecutive packets. If the kernel rejects a merged write with `EINVAL`, the writer sends subsequent packets separately on that queue. It cannot tell which packets in the failed write reached the kernel, so it never retries that write.

To find the handoffs in the current checkout, run this from the repository root.

```bash
rg -n 'process_run|send_run|write_run|RunFinder|try_reserve_many' dataplane/src/node
```

### Step 9: covers specialized paths.

- The Max mode connector (`connector.rs`) assigns packets and incoming connections to flows. Each flow has a task that owns its connections, so the connector never waits for a node that is down. A relay's task joins two connections. The rules for closing them are under [Max mode](/docs/design/dataplane#max-mode).
- Each endpoint of a controller-installed TCP flow runs in its own Tokio task.
- Lossless runtime tracks session actors and reacts to topology readiness.

#### User-space TCP

The controller's `tcp` flow transport uses Fuchsia's Netstack3 TCP state machine.
The controller sets `flow_transport` for the experiment and `protocol` for
the links between nodes. The links can carry the resulting IPv4 packets over
TCP, UDP or QUIC. Both keys belong in the controller configuration.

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

#### Lossless runtime

```bash
sed -n '1,280p' dataplane/src/node/session/runtime.rs
```

```rust
use std::net::Ipv4Addr;
use std::sync::Arc;

use ahash::AHashMap;
use bytes::Bytes;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use nextmini_messages::TokenBucketSpec;
use nextmini_messages::lossless_session::{FecCapabilities, FecManifest};

use crate::node::config::LosslessConfig;
use crate::node::processor::ProcessorHandle;
use crate::node::session::api::{Command, InboundFrame, SessionId};
use crate::node::session::{fec_policy, receiver, sender};

pub use crate::node::session::fec_policy::PreflightError;

/// Shared per-session settings.
#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub session_id: SessionId,
    pub block_size: usize,
}

/// Precomputed transport envelope used for data/control traffic.
#[derive(Clone, Debug)]
pub struct TransportRoute {
    pub src_ip: Ipv4Addr,
    pub dst_ip: Ipv4Addr,
    pub src_port: u16,
    pub dst_port: u16,
}

/// Sender-only configuration (fan-out, source path, pacing, ready grace, etc.).
#[derive(Clone, Debug)]
pub struct SenderRequest {
    pub session: SessionConfig,
    pub route: TransportRoute,
    pub pacing: Option<TokenBucketSpec>,
    pub receiver_ids: Vec<usize>,
    pub total_bytes: u64,
    pub source_buffer: Bytes,
    pub ready_grace_ms: u64,
}

/// Receiver-only request payload accepted at the runtime API boundary.
#[derive(Clone, Debug)]
pub struct ReceiverRequest {
    pub session_id: SessionId,
    pub route: TransportRoute,
    pub local_node_id: usize,
    pub sink_buffer: Option<Arc<Mutex<Vec<u8>>>>,
}

/// Sender task configuration after runtime derives internal FEC policy.
#[derive(Clone, Debug)]
pub struct SenderConfig {
    pub session: SessionConfig,
    pub route: TransportRoute,
    pub pacing: Option<TokenBucketSpec>,
    pub receiver_ids: Vec<usize>,
    pub source_buffer: Bytes,
    pub manifest: LosslessSessionManifest,
    pub ready_grace_ms: u64,
    pub topology_ready: Option<watch::Receiver<bool>>,
}

/// Receiver task configuration after runtime derives internal FEC policy.
#[derive(Clone, Debug)]
pub struct ReceiverConfig {
    pub session_id: SessionId,
    pub route: TransportRoute,
    pub local_node_id: usize,
    pub sink_buffer: Option<Arc<Mutex<Vec<u8>>>>,
    pub fec_enabled: bool,
}

/// Handle for communicating with the lossless runtime actor.
/// This handle can be cloned and used to manage lossless sessions.
#[derive(Clone, Debug)]
pub struct LosslessRuntimeHandle {
    command_tx: mpsc::UnboundedSender<Command>,
}

impl LosslessRuntimeHandle {
    pub fn new(processors: ProcessorHandle, config: LosslessConfig) -> Self {
        let (command_tx, command_rx) = mpsc::unbounded_channel();

        let runtime = LosslessRuntime::new(processors, config, command_rx);

        // spawns the lossless runtime actor task
        tokio::spawn(async move {
            let mut runtime = runtime;

            runtime.run().await;
        });

        Self { command_tx }
    }

    /// Requests that the runtime spin up a sender session with the supplied
    /// configuration and return its session ID.
    pub async fn start_sender(&self, cfg: SenderRequest) -> Result<SessionId, PreflightError> {
        let (reply_tx, reply_rx) = oneshot::channel();

        if self
            .command_tx
            .send(Command::StartSender {
                cfg,
                reply: reply_tx,
            })
            .is_err()
        {
            return Err(PreflightError::RuntimeChannelClosed);
        }

        reply_rx
            .await
            .unwrap_or(Err(PreflightError::RuntimeChannelClosed))
    }

    /// Request that the runtime spin up a receiver immediately.
    pub async fn start_receiver(&self, cfg: ReceiverRequest) -> SessionId {
        let (reply_tx, reply_rx) = oneshot::channel();

        let _ = self.command_tx.send(Command::StartReceiver {
            cfg,
            reply: reply_tx,
        });

        reply_rx.await.expect("The session ID.")
    }

    /// Cancels a session regardless of whether it is a sender or receiver.
    pub fn stop(&self, session: SessionId) {
        let _ = self.command_tx.send(Command::Stop { session });
    }

    /// Delivers an inbound frame to the owning session's queue.
    pub fn deliver(&self, session: SessionId, frame: InboundFrame) {
        let _ = self.command_tx.send(Command::Deliver { session, frame });
    }

    /// Waits until the runtime observes completion (EOT/ACKs) for a session.
    pub async fn wait_completion(&self, session: SessionId) -> bool {
        let (reply_tx, reply_rx) = oneshot::channel();
        let _ = self.command_tx.send(Command::Wait {
            session,
            reply: reply_tx,
        });
        reply_rx.await.unwrap_or(false)
    }

    /// Reserves the next session identifier from the runtime's allocator.
    #[allow(dead_code)]
    pub async fn allocate_session_id(&self) -> SessionId {
        let (reply_tx, reply_rx) = oneshot::channel();

        let _ = self
            .command_tx
            .send(Command::AllocateSession { reply: reply_tx });

        reply_rx.await.expect("The session ID.")
    }

    /// Notifies the runtime that the control plane finished setting up the topology.
    pub fn set_topology_ready(&self, ready: bool) {
        let _ = self.command_tx.send(Command::SetTopologyReady { ready });
    }
}

/// Tracks running lossless sessions along with their inboxes and join handles.
/// This is the actor that processes commands and manages session lifecycle.
struct LosslessRuntime {
    processors: ProcessorHandle,
    config: LosslessConfig,
    tasks: AHashMap<SessionId, JoinHandle<()>>,
    inputs: AHashMap<SessionId, mpsc::Sender<InboundFrame>>,
    next_session_id: SessionId,
    topology_ready_tx: watch::Sender<bool>,
    topology_ready: bool,
    command_rx: mpsc::UnboundedReceiver<Command>,
}

impl LosslessRuntime {
    /// Constructs a runtime that can spawn sender/receiver tasks and track their lifetimes.
    fn new(
        processors: ProcessorHandle,
        config: LosslessConfig,
        command_rx: mpsc::UnboundedReceiver<Command>,
    ) -> Self {
        let (topology_ready_tx, _) = watch::channel(false);

        Self {
            processors,
            config,
            tasks: AHashMap::default(),
            inputs: AHashMap::default(),
            next_session_id: 1,
            topology_ready_tx,
            topology_ready: false,
            command_rx,
        }
    }

    /// Main event loop for the lossless runtime actor that processes inbound commands.
    async fn run(&mut self) {
        while let Some(cmd) = self.command_rx.recv().await {
            match cmd {
                Command::StartSender { cfg, reply } => {
                    let sid = self.spawn_sender(cfg);

                    let _ = reply.send(sid);
                }
                Command::StartReceiver { cfg, reply } => {
                    let sid = self.spawn_receiver(cfg);

                    let _ = reply.send(sid);
                }
                Command::Stop { session } => {
                    self.stop(session).await;
                }
                Command::Deliver { session, frame } => {
                    self.deliver_frame(session, frame).await;
                }
                Command::Wait { session, reply } => {
                    // handles a wait command asynchronously without blocking the main loop
                    self.handle_wait(session, reply);
                }
                Command::AllocateSession { reply } => {
                    let sid = self.allocate_session_id();

                    let _ = reply.send(sid);
                }
                Command::SetTopologyReady { ready } => {
                    self.set_topology_ready(ready);
                }
            }
        }
    }

    /// Delivers inbound frames to sessions.
    async fn deliver_frame(&mut self, session: SessionId, frame: InboundFrame) {
        if let Some(tx) = self.input_sender(session) {
            if tx.send(frame).await.is_err() {
                warn!(
                    session_id = session,
                    "Lossless runtime: receiver dropped inbound frame."
                );
            }
        } else {
            warn!(
                session_id = session,
                "Lossless runtime: no receiver for inbound frame."
            );
        }
    }

    /// Handles wait command by spawning a separate task.
    fn handle_wait(&mut self, session: SessionId, reply: oneshot::Sender<bool>) {
        // Take ownership of the task handle. Note: we don't remove inputs here
        // because in-flight frames may still arrive. Cleanup happens in stop()
        // after wait completes.
        let handle = self.take_task(session);

        tokio::spawn(async move {
            if let Some(handle) = handle {
                let _ = handle.await; // ignore join errors; treat as completion
                let _ = reply.send(true);
            } else {
                let _ = reply.send(false);
            }
        });
    }
```

At this point we have the complete dataplane runtime lifecycle from process boot through control-plane synchronization and packet forwarding/transport execution.

### Step 10: adds the Python embedding layer (`python-api`).

The `Dataplane` PyO3 class wraps dataplane runtime startup and exposes methods that map directly to internal packet/session operations.

This keeps Python experiments aligned with the same control/data paths used by the Rust binaries.

```bash
sed -n '1,220p' python-api/src/lib.rs
```

```rust
mod buffer;

#[cfg(feature = "python-extension")]
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use once_cell::sync::OnceCell;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyKeyError, PyRuntimeError};
use pyo3::prelude::PyModuleMethods;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyModule};
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::EnvFilter;

use nextmini::node::conductor::Conductor;
use nextmini::node::config::LocalConfig;
#[cfg(feature = "python-extension")]
use nextmini::node::controller::interface::ControllerInterfaceHandle;
use nextmini::node::packet::Packet;
use nextmini::node::processor::ProcessorHandle;
use nextmini::node::python::interface::{
    PayloadDelivery as RustPayloadDelivery, PythonDelivery, PythonEvent, PythonInterfaceHandle,
};
#[cfg(feature = "python-extension")]
use nextmini::node::session;
#[cfg(feature = "python-extension")]
use nextmini::node::session::api::LosslessRuntimeHandle;
use nextmini::node::{NodeId, NodeIdExt};
#[cfg(feature = "python-extension")]
use nextmini_messages::DataplaneToController;

pub use crate::buffer::{PacketBuilder, PacketView};

static RUNTIME: OnceCell<tokio::runtime::Runtime> = OnceCell::new();
static TRACING: OnceCell<()> = OnceCell::new();

#[cfg(feature = "python-extension")]
type BufferRegistry = Arc<Mutex<HashMap<u64, Arc<Mutex<Vec<u8>>>>>>;

fn rt() -> &'static tokio::runtime::Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("nextmini-py")
            .build()
            .expect("unable to create tokio runtime for nextmini_py")
    })
}

fn init_tracing_subscriber() {
    TRACING.get_or_init(|| {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_thread_ids(true)
            .with_target(true)
            .try_init();
    });
}

static PY_MESSAGE_ID_SEQ: AtomicU64 = AtomicU64::new(1);

#[pyclass]
struct PacketReceiver {
    inner: Arc<Mutex<mpsc::Receiver<PythonDelivery>>>,
}

#[pymethods]
impl PacketReceiver {
    #[pyo3(signature = (timeout_ms=None))]
    fn recv(&self, timeout_ms: Option<u64>, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let inner = self.inner.clone();
        let maybe_delivery = Python::detach(py, move || {
            rt().block_on(async move {
                match timeout_ms {
                    Some(ms) => tokio::time::timeout(
                        std::time::Duration::from_millis(ms),
                        inner.lock().await.recv(),
                    )
                    .await
                    .unwrap_or_default(),
                    None => inner.lock().await.recv().await,
                }
            })
        });
        maybe_delivery
            .map(|delivery| delivery_to_pyobject(py, delivery))
            .transpose()
    }

    fn recv_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let delivery = inner.lock().await.recv().await;
            Python::attach(|py| {
                delivery
                    .map(|delivery| delivery_to_pyobject(py, delivery))
                    .transpose()
            })
        })
    }
}

fn delivery_to_pyobject(py: Python<'_>, delivery: PythonDelivery) -> PyResult<Py<PyAny>> {
    // PythonDelivery is now just PayloadDelivery (type alias)
    let obj = Py::new(py, PyPayloadDelivery::from(delivery))?;

    Ok(obj.into_pyobject(py)?.unbind().into())
}

#[pyclass(name = "PayloadDelivery")]
struct PyPayloadDelivery {
    buffer: PacketView,
    flow_id: u128,
    src_ip: String,
    dst_ip: String,
    src_port: u16,
    dst_port: u16,
    message_id: Option<u64>,
    total_len: Option<u32>,
    fragment_count: Option<u16>,
}

#[pymethods]
impl PyPayloadDelivery {
    #[getter]
    fn payload<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.buffer.inner.as_ref())
    }

    #[getter]
    fn frozen_payload(&self) -> PacketView {
        self.buffer.clone()
    }

    #[getter]
    fn flow_id(&self) -> u128 {
        self.flow_id
    }

    #[getter]
    fn src_ip(&self) -> &str {
        &self.src_ip
    }

    #[getter]
    fn dst_ip(&self) -> &str {
        &self.dst_ip
    }

    #[getter]
    fn src_port(&self) -> u16 {
        self.src_port
    }

    #[getter]
    fn dst_port(&self) -> u16 {
        self.dst_port
    }

    #[getter]
    fn message_id(&self) -> Option<u64> {
        self.message_id
    }

    #[getter]
    fn total_len(&self) -> Option<u32> {
        self.total_len
    }

    #[getter]
    fn fragment_count(&self) -> Option<u16> {
        self.fragment_count
    }
}

impl From<RustPayloadDelivery> for PyPayloadDelivery {
    fn from(payload: RustPayloadDelivery) -> Self {
        Self {
            buffer: PacketView::from_bytes(payload.bytes),
            flow_id: payload.flow_id,
            src_ip: payload.src_ip.to_string(),
            dst_ip: payload.dst_ip.to_string(),
            src_port: payload.src_port,
            dst_port: payload.dst_port,
            message_id: payload.message_id,
            total_len: payload.total_len,
            fragment_count: payload.fragment_count,
        }
    }
}

#[pyclass]
struct Dataplane {
    cfg: LocalConfig,
    py_if: PythonInterfaceHandle,
    processor: ProcessorHandle,
    controller: ControllerInterfaceHandle,
    _join: tokio::task::JoinHandle<()>,
    #[cfg(feature = "python-extension")]
    lossless_runtime: Option<LosslessRuntimeHandle>,
    #[cfg(feature = "python-extension")]
    buffer_registry: BufferRegistry,
    event_stash: Arc<Mutex<VecDeque<PythonEvent>>>,
}

impl Dataplane {
    #[cfg(feature = "python-extension")]
    fn remember_buffer_sink(&self, session_id: u64, buf: Arc<Mutex<Vec<u8>>>) {
```

```bash
sed -n '220,760p' python-api/src/lib.rs
```

```rust
    fn remember_buffer_sink(&self, session_id: u64, buf: Arc<Mutex<Vec<u8>>>) {
        let mut guard = rt().block_on(self.buffer_registry.lock());
        guard.insert(session_id, buf);
    }
}

#[pymethods]
impl Dataplane {
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, buffer, *, block_size=8500, src_port=None, dst_port=None))]
    fn send_data(
        &self,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        buffer: PacketView,
        block_size: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        #[allow(unused_variables)]
        let dest_ip_addr = parse_ipv4(dest_ip)?;
        if receiver_ids.is_empty() {
            return Err(PyRuntimeError::new_err(
                "receiver_ids must contain at least one entry.",
            ));
        }

        if block_size == 0 {
            return Err(PyRuntimeError::new_err("block_size must be positive."));
        }

        let total_bytes = buffer.inner.len() as u64;
        if total_bytes == 0 {
            return Err(PyRuntimeError::new_err(
                "buffer is empty; nothing to transmit.",
            ));
        }

        // Compute deterministic session_id from group_id and source_node_id
        #[allow(unused_variables)]
        let sid = multicast_session_id(group_id, self.cfg.node_id);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let runtime_config = &self.cfg.lossless_runtime_config;
                let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
                let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
                let session_cfg = session::runtime::SessionConfig {
                    session_id: sid,
                    block_size,
                };
                let route = session::runtime::TransportRoute {
                    src_ip: self
                        .cfg
                        .node_id
                        .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                    dst_ip: dest_ip_addr,
                    src_port: sp,
                    dst_port: dp,
                };
                let cfg = session::runtime::SenderRequest {
                    session: session_cfg,
                    route,
                    pacing: runtime_config.data_bucket.clone(),
                    receiver_ids,
                    total_bytes,
                    source_buffer: buffer.inner.clone(),
                    ready_grace_ms: runtime_config.ready_grace_ms,
                };
                let started_sid = rt().block_on(handle.start_sender(cfg)).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "lossless sender preflight rejected session {sid}: {err}"
                    ))
                })?;
                return Ok(started_sid);
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = total_bytes;

        Ok(sid)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, source_node_id, *, src_port=None, dst_port=None))]
    fn receive_data(
        &self,
        group_id: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        // Compute deterministic session_id from group_id and source_node_id
        #[allow(unused_variables)]
        let sid = multicast_session_id(group_id, source_node_id);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let sink_buf = Arc::new(Mutex::new(Vec::new()));
                let cfg = session::runtime::ReceiverRequest {
                    session_id: sid,
                    route: session::runtime::TransportRoute {
                        src_ip: self.cfg.node_id.user_space_ip(
                            self.cfg.user_space_base_addr,
                            self.cfg.local_netmask,
                        ),
                        dst_ip: source_node_id.user_space_ip(
                            self.cfg.user_space_base_addr,
                            self.cfg.local_netmask,
                        ),
                        src_port: src_port.unwrap_or(self.cfg.user_space_client_port),
                        dst_port: dst_port.unwrap_or(self.cfg.user_space_server_port),
                    },
                    local_node_id: self.cfg.node_id,
                    sink_buffer: Some(sink_buf.clone()),
                };
                // Direct registration - both sender and receiver compute same session_id
                let started_sid = rt().block_on(handle.start_receiver(cfg));
                self.remember_buffer_sink(started_sid, sink_buf);
                return Ok(started_sid);
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port);

        Ok(sid)
    }

    // This was an intentional breaking change in the Python receive API:
    // receivers no longer pass expected_bytes or receiver-local block_size.
    // The first sender manifest is now authoritative for receive geometry.

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, source_node_id, *, src_port=None, dst_port=None))]
    fn receive_data_async<'py>(
        &self,
        py: Python<'py>,
        group_id: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Bound<'py, PyAny>> {
        // Compute deterministic session_id from group_id and source_node_id
        let sid = multicast_session_id(group_id, source_node_id);

        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let handle = handle.clone();
                let buffer_registry = self.buffer_registry.clone();
                let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
                let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
                let local_node_id = self.cfg.node_id;
                let base_addr = self.cfg.user_space_base_addr;
                let netmask = self.cfg.local_netmask;

                return future_into_py(py, async move {
                    let sink_buf = Arc::new(Mutex::new(Vec::new()));
                    let cfg = session::runtime::ReceiverRequest {
                        session_id: sid,
                        route: session::runtime::TransportRoute {
                            src_ip: local_node_id.user_space_ip(base_addr, netmask),
                            dst_ip: source_node_id.user_space_ip(base_addr, netmask),
                            src_port: sp,
                            dst_port: dp,
                        },
                        local_node_id,
                        sink_buffer: Some(sink_buf.clone()),
                    };

                    // Direct registration - both sender and receiver compute same session_id
                    let started_sid = handle.start_receiver(cfg).await;

                    {
                        let mut guard = buffer_registry.lock().await;
                        guard.insert(started_sid, sink_buf);
                    }

                    Ok(started_sid)
                });
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port);

        // Fallback if feature disabled (immediate return)
        future_into_py(py, async move {
            info!("receive_data_async: lossless runtime not available, returning immediate sid");
            Ok(sid)
        })
    }

    #[pyo3(signature = (session_id, timeout_ms=None))]
    fn lossless_wait(&self, session_id: u64, timeout_ms: Option<u64>) -> PyResult<bool> {
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let fut = handle.wait_completion(session_id);
                let ok = if let Some(ms) = timeout_ms {
                    rt().block_on(async move {
                        tokio::time::timeout(std::time::Duration::from_millis(ms), fut)
                            .await
                            .unwrap_or(false)
                    })
                } else {
                    rt().block_on(fut)
                };

                // Proactively stop the session to clean up runtime state (tasks, inputs).
                // This prevents stale senders/receivers from holding onto session IDs that
                // may be reused by subsequent lossless transfers (e.g., RL rollouts).
                handle.stop(session_id);

                return Ok(ok);
            }
        }
        // feature disabled ⇒ nothing to wait for
        let _ = (session_id, timeout_ms);
        Ok(false)
    }

    #[pyo3(signature = (session_id, timeout_ms=None))]
    fn lossless_wait_async<'py>(
        &self,
        py: Python<'py>,
        session_id: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let handle = handle.clone();
                return future_into_py(py, async move {
                    let fut = handle.wait_completion(session_id);
                    let ok = if let Some(ms) = timeout_ms {
                        tokio::time::timeout(std::time::Duration::from_millis(ms), fut)
                            .await
                            .unwrap_or(false)
                    } else {
                        fut.await
                    };

                    // After completion, stop the session to drop its task and inputs.
                    // Safe to call even if the session was already cleaned up.
                    handle.stop(session_id);

                    Ok(ok)
                });
            }
        }
        // Fallback
        future_into_py(py, async move {
            info!("lossless_wait_async: lossless runtime not available, returning false");
            Ok(false)
        })
    }

    #[cfg(feature = "python-extension")]
    #[pyo3(signature = (session_id, consume=true))]
    fn get_data_buffer(&self, session_id: u64, consume: bool) -> PyResult<PacketView> {
        let buf_arc = {
            let guard = rt().block_on(self.buffer_registry.lock());
            guard
                .get(&session_id)
                .cloned()
                .ok_or_else(|| PyKeyError::new_err(format!("no buffer for session {session_id}")))?
        };

        let bytes = {
            let mut guard = rt().block_on(buf_arc.lock());
            if consume {
                Bytes::from(std::mem::take(&mut *guard))
            } else {
                Bytes::copy_from_slice(&guard)
            }
        };

        if consume {
            let mut guard = rt().block_on(self.buffer_registry.lock());
            guard.remove(&session_id);
        }

        Ok(PacketView::from_bytes(bytes))
    }

    #[new]
    fn new(config_path: &str) -> PyResult<Self> {
        let toml_str = std::fs::read_to_string(config_path)
            .map_err(|e| PyRuntimeError::new_err(format!("failed to read config: {e}")))?;
        let mut initial_cfg = LocalConfig::from_toml_str(&toml_str)
            .map_err(|e| PyRuntimeError::new_err(format!("failed to parse config: {e}")))?;
        initial_cfg.enable_local_interface = false;
        initial_cfg.config_path = config_path.to_string();
        initial_cfg.populate_runtime_defaults();

        let conductor = rt().block_on(async { Conductor::new(initial_cfg.clone()).await });
        let processor = conductor.processor_handle();
        let mut cfg = conductor.local_config();
        cfg.config_path = config_path.to_string();
        let controller = conductor.controller_handle();

        #[cfg(feature = "python-extension")]
        let lossless_runtime = conductor.lossless_runtime_handle();

        // enters the bindings runtime so tokio::spawn inside PythonInterfaceHandle::new() succeeds
        let py_if = {
            let _rt_guard = rt().enter();

            PythonInterfaceHandle::new(cfg.channel_capacity, cfg.channel_backpressure)
        };

        processor.connect_python_interface(py_if.clone());
        rt().block_on(controller.attach_python_interface(py_if.clone()));

        let join = rt().spawn(async move {
            conductor.run().await;
        });

        #[cfg(feature = "python-extension")]
        let buffer_registry = Arc::new(Mutex::new(HashMap::new()));

        Ok(Self {
            cfg,
            py_if,
            processor,
            controller,
            _join: join,
            #[cfg(feature = "python-extension")]
            lossless_runtime: Some(lossless_runtime),
            #[cfg(feature = "python-extension")]
            buffer_registry,
            event_stash: Arc::new(Mutex::new(VecDeque::new())),
        })
    }

    #[pyo3(signature = (src_node_id, src_port=None, dst_port=None))]
    fn register_receiver_from_node(
        &self,
        py: Python<'_>,
        src_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Py<PacketReceiver>> {
        let src_ip =
            (src_node_id as NodeId).ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask);
        let dst_ip = self.cfg.user_space_address;
        let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
        let flow_id = Packet::flow_id_from_parts(src_ip, sp, dst_ip, dp);
        let rx = rt().block_on(self.py_if.register_receiver(flow_id));
        Py::new(
            py,
            PacketReceiver {
                inner: Arc::new(Mutex::new(rx)),
            },
        )
    }

    #[pyo3(signature = (src_node_id, group_ip, src_port=None, dst_port=None))]
    fn register_receiver_for_group(
        &self,
        py: Python<'_>,
        src_node_id: usize,
        group_ip: &str,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Py<PacketReceiver>> {
        let src_ip =
            (src_node_id as NodeId).ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask);
        let dst_ip = parse_ipv4(group_ip)?;
        let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
        let flow_id = Packet::flow_id_from_parts(src_ip, sp, dst_ip, dp);
        let rx = rt().block_on(self.py_if.register_receiver(flow_id));
        Py::new(
            py,
            PacketReceiver {
                inner: Arc::new(Mutex::new(rx)),
            },
        )
    }

    #[pyo3(signature = (dst_node_id, frozen, src_port=None, dst_port=None))]
    fn send_to_node(
        &self,
        dst_node_id: usize,
        frozen: PacketView,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        let body = frozen.inner.clone();

        let src_ip = self.cfg.user_space_address;
        let dst_ip =
            (dst_node_id as NodeId).ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask);
        let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
        self.transmit_python_payload(src_ip, dst_ip, sp, dp, body)
    }

    #[pyo3(signature = (label))]
    fn create_group(&self, label: String) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::CreateGroup { label })
                .await;
        });
        Ok(())
    }

    #[pyo3(signature = (group_id))]
    fn join_group(&self, group_id: usize) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::JoinGroup { group_id })
                .await;
        });
        Ok(())
    }

    #[pyo3(signature = (group_id))]
    fn leave_group(&self, group_id: usize) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::LeaveGroup { group_id })
                .await;
        });
        self.emit_python_event(PythonEvent::LocalMemberLeft {
            group_id,
            node_id: self.cfg.node_id,
        });
        Ok(())
    }

    /// Set multicast DAG edges for a group (directed edges).
    ///
    /// Intended for external optimizers (e.g. LP solvers) that want the controller to install a
    /// specific multicast tree without rewriting unicast routes.
    #[pyo3(signature = (group_id, edges))]
    fn set_group_routes(&self, group_id: usize, edges: Vec<(u32, u32)>) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::SetGroupRoutes { group_id, edges })
                .await;
        });
        Ok(())
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn group_is_ready(&self, timeout_ms: Option<u64>) -> PyResult<Option<(usize, String, usize)>> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(timeout, |event| {
            matches!(event, PythonEvent::GroupCreated { .. })
        });

        match matched {
            Some(PythonEvent::GroupCreated {
                group_id,
                src_node_id,
                group_ip,
            }) => Ok(Some((group_id, group_ip.to_string(), src_node_id))),
            _ => Ok(None),
        }
    }

    #[pyo3(signature = (group_id, timeout_ms=None))]
    fn wait_for_local_membership(
        &self,
        group_id: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let local_node = self.cfg.node_id;
        let matched = self.wait_for_event_matching(timeout, |event| {
            matches!(
                event,
                PythonEvent::LocalMemberJoined {
                    group_id: gid,
                    node_id
                } if *gid == group_id && *node_id == local_node
            )
        });

        Ok(matched.is_some())
    }

    #[pyo3(signature = (group_id, src_node_id, min_routes=1, timeout_ms=None))]
    fn wait_for_group_routes(
        &self,
        group_id: usize,
        src_node_id: usize,
        min_routes: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(timeout, |event| {
            matches!(
                event,
                PythonEvent::GroupRoutesInstalled {
                    group_id: gid,
                    src_node_id: sid,
                    routes,
                } if *gid == group_id && *sid == src_node_id && routes.len() >= min_routes
            )
        });

        Ok(matched.is_some())
    }

    /// Waits for the topology to be ready (all nodes connected and routes installed).
```

```bash
sed -n '1,220p' python-api/src/buffer.rs
```

```rust
use std::ffi::{c_char, c_int, c_void};

use bytes::{Bytes, BytesMut};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// Mutable builder for constructing packets incrementally.
#[pyclass]
#[derive(Debug)]
pub struct PacketBuilder {
    inner: BytesMut,
}

#[pymethods]
impl PacketBuilder {
    #[new]
    #[pyo3(signature = (size=4096))]
    fn new(size: usize) -> Self {
        Self {
            inner: BytesMut::with_capacity(size),
        }
    }

    fn write(&mut self, data: &Bound<'_, PyBytes>) -> usize {
        let bytes = data.as_bytes();
        self.inner.extend_from_slice(bytes);
        bytes.len()
    }

    fn __len__(&self) -> usize {
        self.inner.len()
    }

    /// Zero-copy conversion to immutable PacketView.
    fn freeze(&mut self) -> PacketView {
        let bytes = std::mem::take(&mut self.inner).freeze();
        PacketView { inner: bytes }
    }
}

/// Read-only, reference-counted view of packet data.
#[pyclass]
#[derive(Clone, Debug)]
pub struct PacketView {
    pub(crate) inner: Bytes,
}

#[pymethods]
impl PacketView {
    #[new]
    fn new(data: &Bound<'_, PyBytes>) -> Self {
        Self {
            inner: Bytes::copy_from_slice(data.as_bytes()),
        }
    }

    #[staticmethod]
    fn from_buffer(data: &Bound<'_, PyBytes>) -> Self {
        Self {
            inner: Bytes::copy_from_slice(data.as_bytes()),
        }
    }

    fn __len__(&self) -> usize {
        self.inner.len()
    }

    fn read<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner)
    }

    #[pyo3(signature = (start, length=None))]
    fn slice(&self, start: usize, length: Option<usize>) -> PyResult<Self> {
        let total = self.inner.len();
        if start > total {
            return Err(PyValueError::new_err(format!(
                "slice start {} exceeds buffer length {}",
                start, total
            )));
        }

        let end = match length {
            Some(len) => start
                .checked_add(len)
                .ok_or_else(|| PyValueError::new_err("slice length overflow"))?,
            None => total,
        };

        if end > total {
            return Err(PyValueError::new_err(format!(
                "slice end {} exceeds buffer length {}",
                end, total
            )));
        }

        Ok(Self {
            inner: self.inner.slice(start..end),
        })
    }

    unsafe fn __getbuffer__(
        slf: PyRefMut<'_, Self>,
        view: *mut pyo3::ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        if view.is_null() {
            return Err(pyo3::exceptions::PyBufferError::new_err(
                "view pointer is null",
            ));
        }

        if (flags & pyo3::ffi::PyBUF_WRITABLE) == pyo3::ffi::PyBUF_WRITABLE {
            return Err(pyo3::exceptions::PyBufferError::new_err(
                "PacketView is read-only",
            ));
        }

        let bytes = &slf.inner;

        // Format string for unsigned char buffer protocol
        static FORMAT: &[u8] = b"B\0";

        unsafe {
            (*view).buf = bytes.as_ptr() as *mut c_void;
            (*view).len = bytes.len() as isize;
            (*view).readonly = 1;
            (*view).itemsize = 1;
            // Format string: "B" = unsigned char (required for proper buffer protocol support)
            (*view).format = FORMAT.as_ptr() as *mut c_char;
            (*view).ndim = 1;
            // For 1D contiguous arrays, shape and strides can be NULL (means C-contiguous)
            // Previously these pointed to stack memory which would be invalid after return
            (*view).shape = std::ptr::null_mut();
            (*view).strides = std::ptr::null_mut();
            (*view).suboffsets = std::ptr::null_mut();
            (*view).internal = std::ptr::null_mut();

            let obj_ptr = slf.into_ptr();
            pyo3::ffi::Py_INCREF(obj_ptr);
            (*view).obj = obj_ptr;
        }

        Ok(())
    }

    unsafe fn __releasebuffer__(&self, _view: *mut pyo3::ffi::Py_buffer) {}
}

impl PacketView {
    /// Internal constructor from Bytes (not exposed to Python)
    pub fn from_bytes(bytes: Bytes) -> Self {
        Self { inner: bytes }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packet_view_empty() {
        Python::attach(|py| {
            let data = PyBytes::new(py, b"");
            let buffer = PacketView::new(&data);
            assert_eq!(buffer.__len__(), 0);
        });
    }

    #[test]
    fn packet_view_read_roundtrip() {
        Python::attach(|py| {
            let original = b"test data";
            let data = PyBytes::new(py, original);
            let buffer = PacketView::new(&data);
            let readback = buffer.read(py);
            assert_eq!(buffer.__len__(), 9);
            assert_eq!(readback.as_bytes(), original);
        });
    }
    #[test]
    fn packet_view_slice_with_length() {
        Python::attach(|py| {
            let data = PyBytes::new(py, b"0123456789");
            let buffer = PacketView::new(&data);
            let sliced = buffer.slice(2, Some(5)).expect("slice");
            assert_eq!(sliced.__len__(), 5);
            assert_eq!(sliced.read(py).as_bytes(), b"23456");
        });
    }

    #[test]
    fn packet_view_slice_to_end() {
        Python::attach(|py| {
            let data = PyBytes::new(py, b"0123456789");
            let buffer = PacketView::new(&data);
            let sliced = buffer.slice(5, None).expect("slice");
            assert_eq!(sliced.__len__(), 5);
            assert_eq!(sliced.read(py).as_bytes(), b"56789");
        });
    }

    #[test]
    fn packet_view_slice_empty() {
        Python::attach(|py| {
            let data = PyBytes::new(py, b"0123456789");
            let buffer = PacketView::new(&data);
            let sliced = buffer.slice(5, Some(0)).expect("slice");
            assert_eq!(sliced.__len__(), 0);
        });
    }

    #[test]
    fn packet_view_slice_at_boundary() {
        Python::attach(|py| {
            let data = PyBytes::new(py, b"0123456789");
            let buffer = PacketView::new(&data);
            // Start at beginning
            let sliced = buffer.slice(0, Some(10)).expect("slice");
            assert_eq!(sliced.read(py).as_bytes(), b"0123456789");
```

End-to-end runtime sequence recap:

1. Controller starts, loads config/DB, and waits for websocket nodes.
2. Dataplane starts, connects to controller, sends `StartUp`.
3. Controller responds with startup config and peer topology hints.
4. The controller sends rates, routes, groups and unfinished flows. Nodes start pending flows when ready.
5. Dataplane local readers + processors + schedulers forward packets, while reporters push metrics and flow events upstream.
6. Database notifications deliver live updates. After a disconnect, the node reconnects and receives its full state again.
7. Python API can embed the same dataplane behavior in-process for experiments and tooling.

Use this page as a code-first map when making changes: start from the step corresponding to your symptom and follow the adjacent modules in this exact order.
