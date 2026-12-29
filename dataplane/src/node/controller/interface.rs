use std::collections::{HashMap, HashSet};
use std::sync::{Arc, PoisonError, RwLock};

use tokio::sync::mpsc;
#[cfg(feature = "python-extension")]
use tokio::sync::watch;
use tokio::time::{Duration, Instant};
use tracing::{error, info, warn};

use nextmini_messages::{
    ControllerToDataplane, DataplaneToController, Flow, FlowTransport, GroupDirectoryEntry,
    GroupId, GroupRoutingTableEntry, GroupTreeEdges, RoutingTableEntry,
};

use crate::node::NodeId;
use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::lossless_unicast::LosslessUnicastFlowManager;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::flow::UserSpaceFlows;
use crate::node::header::{CONTROL, Header, PROBE};
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::network::scope::TransportScope;
use crate::node::network::tbp::{TbpDialer, TbpNodeContext, verify_required_congestion_control};
use crate::node::network::tcp_max::TcpMaxClient;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
#[cfg(feature = "python-extension")]
use crate::node::python::interface::{PythonEvent, PythonInterfaceHandle};
use crate::node::session::api::LosslessRuntimeHandle;
use crate::node::session::runtime::GroupTreeLookup;

#[path = "connection.rs"]
mod connection;

const LOSSLESS_GROUP_ROUTE_QUIET_PERIOD: Duration = Duration::from_millis(500);

/// Tree edge lists of the latest `InstallGroupRoutes` of every group and source.
type GroupTreeCache = Arc<RwLock<HashMap<(u64, NodeId), Vec<GroupTreeEdges>>>>;

#[derive(Clone)]
pub struct ControllerInterfaceHandle {
    pub config: LocalConfig,
    pub processors: ProcessorHandle,
    northbridge_sender: mpsc::UnboundedSender<DataplaneToController>,
    #[cfg(feature = "python-extension")]
    python_interface: watch::Sender<Option<PythonInterfaceHandle>>,
    tbp: Option<Arc<TbpNodeContext>>,
    /// Written before `GroupRoutesInstalled` is published.
    group_trees: GroupTreeCache,
}

/// The handle for the controller interface, which allows sending messages to the controller.
impl ControllerInterfaceHandle {
    pub async fn new(
        config: LocalConfig,
    ) -> Result<
        (
            Self,
            LosslessRuntimeHandle,
            ControllerReporterHandle,
            FlowStatsReporterHandle,
        ),
        String,
    > {
        // creates an unbounded channel, the 'northbridge', for sending messages to the controller
        let (northbridge_sender, northbridge_receiver) = mpsc::unbounded_channel();

        let (config, events) = connection::start(config, northbridge_receiver).await?;
        // The controller chooses the link protocol, so this has to wait for its reply.
        config
            .validate_tbp()
            .map_err(|error| format!("invalid tree backpressure configuration: {error}"))?;
        let tbp = if config.tbp_enabled() {
            verify_required_congestion_control(&config.tcp_edge_tuning)
                .map_err(|error| format!("required congestion control: {error}"))?;
            Some(Arc::new(TbpNodeContext::new(&config)))
        } else {
            None
        };
        let processors = ProcessorHandle::new(config.clone());

        let controller_interface = Self {
            config: config.clone(),
            processors: processors.clone(),
            northbridge_sender,
            #[cfg(feature = "python-extension")]
            python_interface: watch::channel(None).0,
            tbp: tbp.clone(),
            group_trees: GroupTreeCache::default(),
        };

        let reporter = ControllerReporterHandle::new(
            controller_interface.clone(),
            config.metrics_collection_interval,
        );

        let flowstats_reporter =
            FlowStatsReporterHandle::new(controller_interface.clone(), config.clone());

        // passes flowstats reporter to routing table for automatic route assignment reporting
        processors
            .set_flowstats_reporter(flowstats_reporter.clone())
            .await;

        // creates a TCP max client for the processor to use
        let tcp_max_client =
            TcpMaxClient::new(config.clone(), processors.clone(), reporter.clone());
        processors.connect_tcp_max_client(tcp_max_client).await;

        // creates the lossless runtime handle with the correct processors
        let lossless_runtime = LosslessRuntimeHandle::with_tbp(
            processors.clone(),
            config.lossless_runtime_config.clone(),
            tbp.as_ref().map(|tbp| tbp.services()),
            Some(controller_interface.group_tree_lookup()),
        );
        processors.connect_lossless_handle(lossless_runtime.clone());
        if let Some(tbp) = &tbp {
            tbp.connect_runtime(lossless_runtime.clone());
        }

        let receiver = ControllerToDataplaneReceiver::new(
            controller_interface.clone(),
            reporter.clone(),
            flowstats_reporter.clone(),
            lossless_runtime.clone(),
        );
        tokio::spawn(receiver.run(events));

        Ok((
            controller_interface,
            lossless_runtime,
            reporter,
            flowstats_reporter,
        ))
    }

    pub(in crate::node) fn tbp(&self) -> Option<Arc<TbpNodeContext>> {
        self.tbp.clone()
    }

    /// Trees that the controller installed for a group and source, if any.
    #[cfg(any(test, feature = "python-extension"))]
    #[allow(dead_code, reason = "Used by the Python bindings and tests")]
    pub fn group_tree_topologies(
        &self,
        group_id: u64,
        src_node_id: NodeId,
    ) -> Option<Vec<GroupTreeEdges>> {
        self.group_tree_lookup()(group_id, src_node_id)
    }

    fn group_tree_lookup(&self) -> GroupTreeLookup {
        let group_trees = Arc::clone(&self.group_trees);
        Arc::new(move |group_id, src_node_id| {
            let group_trees = group_trees.read().unwrap_or_else(PoisonError::into_inner);
            group_trees.get(&(group_id, src_node_id)).cloned()
        })
    }

    /// Replaces the trees of one group and source. An empty list forgets them.
    fn store_group_trees(
        &self,
        group_id: GroupId,
        src_node_id: NodeId,
        trees: Vec<GroupTreeEdges>,
    ) {
        let mut group_trees = self
            .group_trees
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let key = (group_id as u64, src_node_id);
        if trees.is_empty() {
            group_trees.remove(&key);
        } else {
            group_trees.insert(key, trees);
        }
    }

    /// Forgets the trees of every group that is not in the directory.
    fn retain_group_trees(&self, groups: &[GroupDirectoryEntry]) {
        self.group_trees
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(group_id, _), _| {
                groups
                    .iter()
                    .any(|entry| entry.group_id as u64 == *group_id)
            });
    }

    /// Sends a message to the controller.
    pub async fn send(&self, msg: DataplaneToController) {
        if let Err(e) = self.northbridge_sender.send(msg) {
            error!(
                "Error sending messages to the controller interface actor: {}",
                e
            );
        };
    }

    #[cfg(feature = "python-extension")]
    pub async fn attach_python_interface(&self, interface: PythonInterfaceHandle) {
        self.python_interface.send_replace(Some(interface));
    }
}

/// State survives socket replacements, including any pending flows or delayed admission.
struct ControllerToDataplaneReceiver {
    controller: ControllerInterfaceHandle,
    config: LocalConfig,
    processors: ProcessorHandle,

    // reports metrics to controller
    reporter: ControllerReporterHandle,

    // handles for user-space TCP flows
    user_space_client: UserSpaceFlows,

    #[cfg(feature = "python-extension")]
    python_interface: watch::Receiver<Option<PythonInterfaceHandle>>,

    lossless_runtime: LosslessRuntimeHandle,
    lossless_unicast: LosslessUnicastFlowManager,
    topology_ready: bool,
    lossless_topology_ready: bool,
    pending_tcp_flows: Vec<Flow>,
    pending_lossless_flows: Vec<Flow>,
    accepted_flows: HashSet<i32>,
    routes: Option<Vec<RoutingTableEntry>>,
    directory: Option<Vec<GroupDirectoryEntry>>,
    group_routes: HashMap<usize, (usize, Vec<GroupRoutingTableEntry>)>,
    replayed_groups: HashSet<usize>,
    neighbor_addrs: HashMap<usize, String>,
    connected_scopes: HashSet<(usize, TransportScope)>,
    tbp_dialer: Option<TbpDialer>,
    routes_installed: bool,
    group_directory_installed: bool,
    local_topology_ready_sent: bool,
    local_event_sender: mpsc::UnboundedSender<ControllerLocalEvent>,
    local_event_receiver: mpsc::UnboundedReceiver<ControllerLocalEvent>,
    last_group_route_update_at: Option<Instant>,
    latest_group_route_nonce: u64,
}

enum ControllerLocalEvent {
    AttemptActivateLossless { nonce: u64 },
}

impl ControllerToDataplaneReceiver {
    fn new(
        controller: ControllerInterfaceHandle,
        reporter: ControllerReporterHandle,
        flowstats: FlowStatsReporterHandle,
        lossless_runtime: LosslessRuntimeHandle,
    ) -> Self {
        let config = controller.config.clone();
        let processors = controller.processors.clone();
        let user_space_client =
            UserSpaceFlows::new(config.clone(), processors.clone(), flowstats.clone());
        let lossless_unicast = LosslessUnicastFlowManager::new(
            config.clone(),
            processors.clone(),
            flowstats,
            lossless_runtime.clone(),
        );
        let (local_event_sender, local_event_receiver) = mpsc::unbounded_channel();
        let tbp_dialer = controller.tbp().map(TbpDialer::new);
        Self {
            #[cfg(feature = "python-extension")]
            python_interface: controller.python_interface.subscribe(),
            controller,
            config,
            processors,
            reporter,
            user_space_client,
            lossless_runtime,
            lossless_unicast,
            topology_ready: false,
            lossless_topology_ready: false,
            pending_tcp_flows: Vec::new(),
            pending_lossless_flows: Vec::new(),
            accepted_flows: HashSet::new(),
            routes: None,
            directory: None,
            group_routes: HashMap::new(),
            replayed_groups: HashSet::new(),
            neighbor_addrs: HashMap::new(),
            connected_scopes: HashSet::new(),
            tbp_dialer,
            routes_installed: false,
            group_directory_installed: false,
            local_topology_ready_sent: false,
            local_event_sender,
            local_event_receiver,
            last_group_route_update_at: None,
            latest_group_route_nonce: 0,
        }
    }

    async fn run(mut self, mut events: mpsc::UnboundedReceiver<connection::Event>) {
        loop {
            tokio::select! {
                event = events.recv() => match event {
                    Some(connection::Event::Connected) => self.new_connection(),
                    Some(connection::Event::Message(msg)) => {
                        let msg_kind = controller_msg_name(&msg);
                        info!(node_id = self.config.node_id, msg_kind, "Controller receiver handling control message");
                        self.process_control_msg(msg).await;
                    }
                    None => return,
                },
                Some(event) = self.local_event_receiver.recv() => self.handle_local_event(event).await,
            }
        }
    }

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

    async fn process_control_msg(&mut self, msg: ControllerToDataplane) {
        match msg {
            ControllerToDataplane::AddNode {
                remote_node_id,
                remote_addr,
            } => {
                self.set_node_address(remote_node_id, remote_addr.clone())
                    .await;
                self.ensure_scope_connection(
                    remote_node_id,
                    remote_addr.clone(),
                    TransportScope::Default,
                )
                .await;
                if let Some(dialer) = &mut self.tbp_dialer {
                    dialer.dial(remote_node_id, remote_addr).await;
                }
            }

            ControllerToDataplane::AddNodeAddress {
                remote_node_id,
                remote_addr,
            } => {
                self.set_node_address(remote_node_id, remote_addr).await;
                if let Some(dialer) = &mut self.tbp_dialer {
                    dialer.leave_to(remote_node_id);
                }
            }

            ControllerToDataplane::SetLinkRate { node_id, spec } => {
                info!(
                    "The link rate from node {} to node {} is now set to {} bytes/second, with a bucket size of {} bytes.",
                    self.config.node_id, node_id, spec.rate, spec.bucket_size,
                );

                self.processors.limit_rate(node_id, spec);
            }

            ControllerToDataplane::InstallRoutes { routes } => {
                // Reinstalling the same table would discard the route pins of running flows.
                if self.routes.as_ref() != Some(&routes) {
                    if let Some(tbp) = self.controller.tbp() {
                        tbp.install_unicast_routes(&routes);
                    }
                    self.processors.update_routing_table(routes.clone()).await;
                    self.processors.sync_workers().await;
                    self.routes = Some(routes);
                }
                self.routes_installed = true;
                self.maybe_send_local_topology_ready().await;
            }

            ControllerToDataplane::AddFlows { flows } => {
                let mut tcp_flows = Vec::new();
                let mut lossless_flows = Vec::new();

                for flow in flows {
                    let node_id = self.config.node_id;
                    let target = match flow.flow_spec.transport {
                        FlowTransport::Tcp if flow.src_node_id == node_id => &mut tcp_flows,
                        FlowTransport::LosslessUnicast
                            if flow.src_node_id == node_id || flow.dst_node_id == node_id =>
                        {
                            &mut lossless_flows
                        }
                        _ => continue,
                    };
                    if let Some(controller_id) = flow.controller_id
                        && !self.accepted_flows.insert(controller_id)
                    {
                        info!(
                            node_id,
                            controller_id,
                            "Skipping a known flow. Restart the nodes after --reset-db or a database change."
                        );
                        continue;
                    }
                    target.push(flow);
                }

                if !tcp_flows.is_empty() {
                    if self.topology_ready {
                        self.start_tcp_flows(tcp_flows);
                    } else {
                        info!(
                            "Deferring {} user-space TCP flows on node {} until the topology is ready.",
                            tcp_flows.len(),
                            self.config.node_id
                        );
                        self.pending_tcp_flows.extend(tcp_flows);
                    }
                }

                if !lossless_flows.is_empty() {
                    if self.lossless_topology_ready {
                        info!(
                            "Adding {} lossless unicast flows to node {}.",
                            lossless_flows.len(),
                            self.config.node_id
                        );
                        self.lossless_unicast.add_flows(lossless_flows);
                    } else {
                        info!(
                            "Deferring {} lossless unicast flows on node {} until the topology is ready.",
                            lossless_flows.len(),
                            self.config.node_id
                        );
                        self.pending_lossless_flows.extend(lossless_flows);
                    }
                }
            }

            ControllerToDataplane::TopologyReady => {
                if self.topology_ready {
                    return;
                }
                info!(
                    "Controller signaled that all nodes are connected; topology state is ready on node {}.",
                    self.config.node_id
                );

                self.topology_ready = true;
                // TBP senders check every link themselves, so they need no group routes.
                self.lossless_runtime
                    .set_controller_topology_ready(true)
                    .await;
                info!(
                    node_id = self.config.node_id,
                    group_directory_installed = self.group_directory_installed,
                    "Controller topology-ready arrived; evaluating lossless topology gate"
                );

                // Emit Python event so Python code can wait for topology ready
                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle() {
                    py_if.publish_event(PythonEvent::TopologyReady).await;
                }

                self.flush_pending_tcp_flows();
                self.maybe_activate_lossless_topology().await;
            }

            ControllerToDataplane::GroupCreated {
                group_id,
                group_ip,
                src_node_id,
            } => {
                info!(
                    "Registered multicast group {} ({}) owned by node {}.",
                    group_id, group_ip, src_node_id
                );

                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle() {
                    py_if
                        .publish_event(PythonEvent::GroupCreated {
                            group_id,
                            src_node_id,
                            group_ip,
                        })
                        .await;
                }
            }

            ControllerToDataplane::InstallGroupDirectory { groups } => {
                if self.directory.as_ref() != Some(&groups) {
                    self.controller.retain_group_trees(&groups);
                    self.processors.update_group_directory(groups.clone()).await;
                    #[cfg(feature = "python-extension")]
                    if let Some(py_if) = self.python_handle() {
                        py_if
                            .publish_event(PythonEvent::GroupDirectoryUpdated {
                                entries: groups.clone(),
                            })
                            .await;
                    }
                    self.directory = Some(groups);
                }
                self.group_directory_installed = true;
                self.maybe_activate_lossless_topology().await;
                self.maybe_send_local_topology_ready().await;
            }

            ControllerToDataplane::InstallGroupRoutes {
                group_id,
                src_node_id,
                routes,
                tree_topologies,
            } => {
                // The trees can differ far from this node even if its own routes are equal.
                self.controller
                    .store_group_trees(group_id, src_node_id, tree_topologies);
                // Only the first update can be the snapshot. Later updates
                // complete live Python calls even when their routes are equal.
                if self.replayed_groups.remove(&group_id)
                    && self
                        .group_routes
                        .get(&group_id)
                        .is_some_and(|(src, prior)| *src == src_node_id && prior == &routes)
                {
                    // The previous installation may have preceded a peer's address.
                    self.ensure_tree_scope_connections(&routes).await;
                    return;
                }
                self.deactivate_lossless_topology().await;
                info!(
                    "Installing multicast routes for group {} from src {} on node {} ({} entries).",
                    group_id,
                    src_node_id,
                    self.config.node_id,
                    routes.len()
                );

                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    route_count = routes.len(),
                    "Preparing scoped transports before multicast route install"
                );
                self.ensure_tree_scope_connections(&routes).await;
                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    "Finished preparing scoped transports before multicast route install"
                );
                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    "Waiting for processor workers to sync before multicast route update"
                );
                self.processors.sync_workers().await;
                info!(
                    node_id = self.config.node_id,
                    group_id, src_node_id, "Processor workers synced before multicast route update"
                );

                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    "Broadcasting multicast route update to processor workers"
                );
                self.processors
                    .update_group_routes(group_id, src_node_id, routes.clone())
                    .await;
                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    "Broadcasted multicast route update to processor workers"
                );
                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    "Waiting for processor workers to sync after multicast route update"
                );
                self.processors.sync_workers().await;
                info!(
                    node_id = self.config.node_id,
                    group_id, src_node_id, "Processor workers synced after multicast route update"
                );
                self.last_group_route_update_at = Some(Instant::now());
                self.latest_group_route_nonce += 1;
                self.schedule_lossless_activation_attempt(self.latest_group_route_nonce);
                self.maybe_activate_lossless_topology().await;
                self.maybe_send_local_topology_ready().await;

                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle() {
                    py_if
                        .publish_event(PythonEvent::GroupRoutesInstalled {
                            group_id,
                            src_node_id,
                            routes: routes.clone(),
                        })
                        .await;

                    let node_id = self.config.node_id;
                    for entry in &routes {
                        if entry.next_hops.contains(&node_id) {
                            py_if
                                .publish_event(PythonEvent::LocalMemberJoined { group_id, node_id })
                                .await;
                            break;
                        }
                    }
                }
                self.group_routes.insert(group_id, (src_node_id, routes));
            }

            ControllerToDataplane::ProbeLink {
                remote_node_id,
                probe_id,
                probe_bytes,
            } => {
                self.send_probe(remote_node_id, probe_id, probe_bytes);
            }

            _ => error!("Received a message with an unknown type from the controller."),
        }
    }

    async fn handle_local_event(&mut self, event: ControllerLocalEvent) {
        match event {
            ControllerLocalEvent::AttemptActivateLossless { nonce } => {
                info!(
                    node_id = self.config.node_id,
                    nonce,
                    latest_group_route_nonce = self.latest_group_route_nonce,
                    "Received deferred lossless topology activation event"
                );
                if nonce == self.latest_group_route_nonce {
                    info!(
                        node_id = self.config.node_id,
                        nonce, "Re-checking lossless topology activation after route quiet period"
                    );
                    self.maybe_activate_lossless_topology().await;
                } else {
                    info!(
                        node_id = self.config.node_id,
                        nonce,
                        latest_group_route_nonce = self.latest_group_route_nonce,
                        "Ignoring stale deferred lossless topology activation event"
                    );
                }
            }
        }
    }

    fn schedule_lossless_activation_attempt(&self, nonce: u64) {
        info!(
            node_id = self.config.node_id,
            nonce,
            quiet_period_ms = LOSSLESS_GROUP_ROUTE_QUIET_PERIOD.as_millis(),
            "Scheduling deferred lossless topology activation check"
        );
        let sender = self.local_event_sender.clone();
        let node_id = self.config.node_id;
        tokio::spawn(async move {
            tokio::time::sleep(LOSSLESS_GROUP_ROUTE_QUIET_PERIOD).await;
            info!(
                node_id,
                nonce, "Deferred lossless topology activation timer fired"
            );
            if sender
                .send(ControllerLocalEvent::AttemptActivateLossless { nonce })
                .is_err()
            {
                warn!(
                    node_id,
                    nonce, "Failed to enqueue deferred lossless topology activation event"
                );
            } else {
                info!(
                    node_id,
                    nonce, "Enqueued deferred lossless topology activation event"
                );
            }
        });
    }

    /// Stores the address for links to a node, and the address of its max port for the connector.
    /// All nodes use the same max port.
    async fn set_node_address(&mut self, remote_node_id: usize, remote_addr: String) {
        if let Some(previous) = self.neighbor_addrs.get(&remote_node_id) {
            if previous != &remote_addr {
                self.connected_scopes
                    .retain(|(peer, _)| *peer != remote_node_id);
                self.group_routes.clear();
            } else if self.config.protocol != nextmini_messages::Protocol::Quic
                || self.config.max_server_port == 0
            {
                return;
            }
            // A restarted flow peer can have exactly the same address.
        }
        if let Some((host, _)) = remote_addr.rsplit_once(':') {
            let max_addr = format!("{host}:{}", self.config.max_server_port);
            self.processors
                .add_node_address(remote_node_id, max_addr)
                .await;
        }
        self.neighbor_addrs.insert(remote_node_id, remote_addr);
    }

    async fn ensure_scope_connection(
        &mut self,
        remote_node_id: usize,
        remote_addr: String,
        scope: TransportScope,
    ) {
        if !self.connected_scopes.insert((remote_node_id, scope)) {
            return;
        }

        let link = NetworkInterfaceHandle::connect(
            self.config.clone(),
            remote_node_id,
            remote_addr.clone(),
            scope,
            self.processors.clone(),
            self.reporter.clone(),
        )
        .await;

        match link {
            Ok(scheduler) => {
                let _ = self.processors.add_node(remote_node_id, scope, scheduler);
            }
            Err(error) => {
                self.connected_scopes.remove(&(remote_node_id, scope));
                error!(remote_node_id, %remote_addr, ?scope, %error, "QUIC link failed to start");
            }
        }
    }

    async fn ensure_tree_scope_connections(&mut self, routes: &[GroupRoutingTableEntry]) {
        // With TBP every tree uses the main link.
        if self.config.tbp_enabled() {
            return;
        }
        let mut pending = Vec::new();
        let mut seen = HashSet::new();

        for route in routes {
            let scope = TransportScope::Tree(route.tree_id);
            for &next_hop_id in &route.next_hops {
                if next_hop_id == self.config.node_id {
                    continue;
                }
                if seen.insert((next_hop_id, scope)) {
                    if let Some(remote_addr) = self.neighbor_addrs.get(&next_hop_id).cloned() {
                        pending.push((next_hop_id, remote_addr, scope));
                    } else {
                        warn!(
                            next_hop_id,
                            ?scope,
                            "Missing remote address while preparing scoped transport"
                        );
                    }
                }
            }
        }

        for (next_hop_id, remote_addr, scope) in pending {
            self.ensure_scope_connection(next_hop_id, remote_addr, scope)
                .await;
        }
    }

    /// Include the form byte in the probe size so the requested byte count stays unchanged.
    const PROBE_PAYLOAD_SIZE: usize = 1360;

    fn send_probe(&self, remote_node_id: usize, probe_id: u64, probe_bytes: usize) {
        let num_packets = (probe_bytes / Self::PROBE_PAYLOAD_SIZE).max(1);
        let sender_id = self.config.node_id;
        if sender_id > nextmini_messages::MAX_WIRE_ID
            || remote_node_id > nextmini_messages::MAX_WIRE_ID
        {
            warn!(sender_id, remote_node_id, "Probe endpoints exceed 24 bits");
            return;
        }
        let header = Header {
            kind: CONTROL,
            path: 0,
            hops: 64,
            source: sender_id as u32,
            destination: remote_node_id as u32,
            label: probe_id,
        };
        let mut packets = Vec::with_capacity(num_packets);
        for i in 0..num_packets {
            let mut payload = vec![0u8; Self::PROBE_PAYLOAD_SIZE];
            payload[0] = PROBE;
            payload[1] = u8::from(i == num_packets - 1);
            payload[2..10].copy_from_slice(&probe_id.to_be_bytes());
            payload[10..18].copy_from_slice(&(sender_id as u64).to_be_bytes());
            let mut packet = Packet::from_vec(payload);
            packet.envelope.header = Some(header);
            packets.push(packet);
        }

        info!(
            "Probe {}: sending {} packets (~{} bytes) to node {}.",
            probe_id,
            num_packets,
            num_packets * Self::PROBE_PAYLOAD_SIZE,
            remote_node_id,
        );
        self.processors
            .send_link_probe_packets(remote_node_id, packets);
    }

    async fn maybe_send_local_topology_ready(&mut self) {
        if self.local_topology_ready_sent {
            return;
        }

        if !self.routes_installed || !self.group_directory_installed {
            return;
        }

        self.local_topology_ready_sent = true;
        info!(
            "Local topology ready on node {}; notifying controller.",
            self.config.node_id
        );

        self.controller
            .send(DataplaneToController::NodeTopologyReady {
                node_id: self.config.node_id,
            })
            .await;
    }

    fn start_tcp_flows(&mut self, flows: Vec<Flow>) {
        if flows.is_empty() {
            return;
        }

        info!(
            "Adding {} user-space TCP flows to node {}.",
            flows.len(),
            self.config.node_id
        );
        self.user_space_client.add_flows(flows);
    }

    fn flush_pending_tcp_flows(&mut self) {
        if !self.pending_tcp_flows.is_empty() {
            let pending = std::mem::take(&mut self.pending_tcp_flows);

            info!(
                "Topology ready on node {}; starting {} deferred user-space flows.",
                self.config.node_id,
                pending.len()
            );

            self.start_tcp_flows(pending);
        }
    }

    fn flush_pending_lossless_flows(&mut self) {
        if !self.pending_lossless_flows.is_empty() {
            let pending = std::mem::take(&mut self.pending_lossless_flows);

            info!(
                "Lossless topology ready on node {}; starting {} deferred lossless unicast flows.",
                self.config.node_id,
                pending.len()
            );

            self.lossless_unicast.add_flows(pending);
        }
    }

    async fn maybe_activate_lossless_topology(&mut self) {
        let elapsed_since_last_route_ms = self
            .last_group_route_update_at
            .map(|instant| instant.elapsed().as_millis() as u64);
        info!(
            node_id = self.config.node_id,
            controller_topology_ready = self.topology_ready,
            lossless_topology_ready = self.lossless_topology_ready,
            group_directory_installed = self.group_directory_installed,
            last_group_route_elapsed_ms = elapsed_since_last_route_ms,
            "Evaluating lossless topology activation gate"
        );

        if self.lossless_topology_ready {
            return;
        }

        if !self.topology_ready {
            info!(
                node_id = self.config.node_id,
                "Lossless topology activation is waiting for controller topology-ready"
            );
            return;
        }

        if let Some(last_update_at) = self.last_group_route_update_at
            && last_update_at.elapsed() < LOSSLESS_GROUP_ROUTE_QUIET_PERIOD
        {
            info!(
                node_id = self.config.node_id,
                remaining_quiet_ms = (LOSSLESS_GROUP_ROUTE_QUIET_PERIOD
                    .saturating_sub(last_update_at.elapsed()))
                .as_millis(),
                "Lossless topology activation is waiting for group-route quiet period"
            );
            return;
        }

        if !self.group_directory_installed {
            info!(
                node_id = self.config.node_id,
                group_directory_installed = self.group_directory_installed,
                "Lossless topology activation is waiting for multicast group directory"
            );
            return;
        }

        self.lossless_topology_ready = true;
        info!(
            "Lossless topology ready on node {}; enabling runtime and flows.",
            self.config.node_id
        );
        info!(
            node_id = self.config.node_id,
            pending_lossless_flows = self.pending_lossless_flows.len(),
            "Publishing topology-ready to lossless runtime"
        );
        self.lossless_runtime.set_group_topology_ready(true).await;
        self.flush_pending_lossless_flows();
    }

    async fn deactivate_lossless_topology(&mut self) {
        if !self.lossless_topology_ready {
            return;
        }

        self.lossless_topology_ready = false;
        info!(
            node_id = self.config.node_id,
            "Lossless topology changed; closing runtime admission until worker route sync completes"
        );
        self.lossless_runtime.set_group_topology_ready(false).await;
    }

    #[cfg(feature = "python-extension")]
    fn python_handle(&self) -> Option<PythonInterfaceHandle> {
        self.python_interface.borrow().clone()
    }
}

fn controller_msg_name(msg: &ControllerToDataplane) -> &'static str {
    match msg {
        ControllerToDataplane::StartUp { .. } => "StartUp",
        ControllerToDataplane::AddNode { .. } => "AddNode",
        ControllerToDataplane::AddNodeAddress { .. } => "AddNodeAddress",
        ControllerToDataplane::SetLinkRate { .. } => "SetLinkRate",
        ControllerToDataplane::InstallRoutes { .. } => "InstallRoutes",
        ControllerToDataplane::AddFlows { .. } => "AddFlows",
        ControllerToDataplane::TopologyReady => "TopologyReady",
        ControllerToDataplane::GroupCreated { .. } => "GroupCreated",
        ControllerToDataplane::InstallGroupDirectory { .. } => "InstallGroupDirectory",
        ControllerToDataplane::InstallGroupRoutes { .. } => "InstallGroupRoutes",
        ControllerToDataplane::ProbeLink { .. } => "ProbeLink",
    }
}

#[cfg(test)]
impl ControllerInterfaceHandle {
    pub fn test_handle() -> (Self, mpsc::UnboundedReceiver<DataplaneToController>) {
        let config = LocalConfig::default();
        let processors = ProcessorHandle::new(config.clone());
        let (northbridge_sender, northbridge_receiver) = mpsc::unbounded_channel();

        (
            Self {
                group_trees: GroupTreeCache::default(),
                tbp: None,
                config,
                processors,
                northbridge_sender,
                #[cfg(feature = "python-extension")]
                python_interface: watch::channel(None).0,
            },
            northbridge_receiver,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use bytes::Bytes;
    use nextmini_messages::GroupDirectoryEntry;
    use nextmini_messages::lossless_session::{self, LosslessSessionControl};
    use tokio::net::TcpListener;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::node::network::scope::TransportScope;
    use crate::node::packet::Packet;
    use crate::node::scheduler::sched::{SchedulerHandle, SchedulerReaderMessage};
    use crate::node::session::runtime::{SenderRequest, SessionConfig, TransportRoute};

    fn test_receiver(
        config: LocalConfig,
        processors: ProcessorHandle,
        lossless_runtime: LosslessRuntimeHandle,
    ) -> ControllerToDataplaneReceiver {
        processors.connect_lossless_handle(lossless_runtime.clone());
        let controller = ControllerInterfaceHandle {
            group_trees: GroupTreeCache::default(),
            tbp: None,
            config: config.clone(),
            processors,
            northbridge_sender: mpsc::unbounded_channel().0,
            #[cfg(feature = "python-extension")]
            python_interface: watch::channel(None).0,
        };
        let reporter = ControllerReporterHandle::new(controller.clone(), 3600);
        let flowstats = FlowStatsReporterHandle::new(controller.clone(), config);
        ControllerToDataplaneReceiver::new(controller, reporter, flowstats, lossless_runtime)
    }

    fn state() -> ControllerToDataplaneReceiver {
        let config = LocalConfig {
            node_id: 1,
            num_packet_processors: 1,
            local_address: Ipv4Addr::new(10, 0, 0, 1),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        let runtime =
            LosslessRuntimeHandle::new(processors.clone(), config.lossless_runtime_config.clone());
        test_receiver(config, processors, runtime)
    }

    #[tokio::test]
    async fn repeated_controller_flows_are_accepted_once_while_waiting_for_readiness() {
        use nextmini_messages::{FlowLen, FlowSpec};
        let mut receiver = state();
        let flow = |id, transport| Flow {
            controller_id: Some(id),
            src_node_id: 1,
            dst_node_id: 2,
            route_id: None,
            flow_spec: FlowSpec {
                flow_len: FlowLen::Bytes(1024),
                flow_rate: None,
                flow_weight: None,
                transport,
            },
        };
        for _ in 0..2 {
            receiver
                .process_control_msg(ControllerToDataplane::AddFlows {
                    flows: vec![
                        flow(1, FlowTransport::Tcp),
                        flow(2, FlowTransport::LosslessUnicast),
                    ],
                })
                .await;
        }
        assert_eq!(receiver.pending_tcp_flows.len(), 1);
        assert_eq!(receiver.pending_lossless_flows.len(), 1);
    }

    #[tokio::test]
    async fn equal_routes_preserve_a_running_flows_pin() {
        use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};
        let mut receiver = state();
        let processors = receiver.processors.clone();
        let mut hops = Vec::new();
        let mut routes = Vec::new();
        for id in [2, 3] {
            let (tx, rx) = mpsc::channel(4);
            processors
                .add_node(
                    id,
                    TransportScope::Default,
                    SchedulerHandle::new_for_test(tx, true),
                )
                .unwrap();
            hops.push(rx);
            routes.push(RoutingTableEntry {
                route_id: id,
                next_hops: vec![id],
                src_node_id: 1,
                dst_node_id: 4,
                forward_mode: RouteForwardingMode::Unicast,
            });
        }
        let packet = Packet::build_ipv4_tcp_packet(
            receiver.config.local_address,
            4000,
            Ipv4Addr::new(10, 0, 0, 4),
            5000,
            b"x",
        );
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes {
                routes: routes.clone(),
            })
            .await;
        let [mut left, mut right]: [_; 2] = hops.try_into().unwrap();
        let forward = || async { processors.process_packet(packet.clone()).await };
        forward().await;
        let (pinned, selected) = tokio::select! {
            Some(_) = left.recv() => (3, &mut right),
            Some(_) = right.recv() => (2, &mut left),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("no initial route"),
        };
        processors.pin_route_for_flow(packet.flow_id, pinned);
        processors.sync_workers().await;
        forward().await;
        timeout(Duration::from_secs(1), selected.recv())
            .await
            .expect("flow was not pinned")
            .unwrap();
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes })
            .await;
        forward().await;
        timeout(Duration::from_secs(1), selected.recv())
            .await
            .expect("equal routes lost the pin")
            .unwrap();
    }

    fn group_update(next_hop: usize) -> ControllerToDataplane {
        ControllerToDataplane::InstallGroupRoutes {
            tree_topologies: Vec::new(),
            group_id: 1,
            src_node_id: 1,
            routes: vec![GroupRoutingTableEntry {
                group_id: 1,
                route_id: 9_000_001,
                tree_id: 0,
                src_node_id: 1,
                next_hops: vec![next_hop],
            }],
        }
    }

    #[cfg(feature = "python-extension")]
    #[tokio::test]
    async fn equal_live_group_updates_each_notify_python_of_routes_and_membership() {
        use futures_util::FutureExt;

        let mut receiver = state();
        let python = PythonInterfaceHandle::new(1, false);
        receiver
            .controller
            .attach_python_interface(python.clone())
            .await;
        // Live set_group_routes calls and rapid leave/join can both repeat the same routes.
        for _ in 0..2 {
            receiver.process_control_msg(group_update(1)).await;
            assert!(matches!(
                python.next_event().now_or_never(),
                Some(Some(PythonEvent::GroupRoutesInstalled { group_id: 1, .. }))
            ));
            assert!(matches!(
                python.next_event().now_or_never(),
                Some(Some(PythonEvent::LocalMemberJoined {
                    group_id: 1,
                    node_id: 1
                }))
            ));
            assert!(python.next_event().now_or_never().is_none());
        }
    }

    #[tokio::test]
    async fn an_equal_live_update_dials_a_tree_when_the_address_arrives_late() {
        let mut receiver = state();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        receiver.process_control_msg(group_update(2)).await;
        receiver
            .process_control_msg(ControllerToDataplane::AddNodeAddress {
                remote_node_id: 2,
                remote_addr: peer.local_addr().unwrap().to_string(),
            })
            .await;
        receiver.process_control_msg(group_update(2)).await;
        timeout(Duration::from_secs(2), peer.accept())
            .await
            .expect("missing tree link")
            .unwrap();
    }

    #[tokio::test]
    async fn reannouncing_the_same_address_notifies_the_flow_connector_again() {
        let mut receiver = state();
        receiver.config.protocol = nextmini_messages::Protocol::Quic;
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = peer.local_addr().unwrap().to_string();
        receiver.set_node_address(2, addr.clone()).await;
        // Both sends complete synchronously on this current-thread runtime.
        let before = receiver.processors.connector_message_sender().capacity();
        receiver.set_node_address(2, addr).await;
        assert_eq!(
            receiver.processors.connector_message_sender().capacity(),
            before - 1
        );
    }

    #[tokio::test]
    async fn a_changed_peer_address_invalidates_the_remembered_group_routes() {
        let mut receiver = state();
        let before = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let after = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = |peer: &TcpListener| ControllerToDataplane::AddNodeAddress {
            remote_node_id: 2,
            remote_addr: peer.local_addr().unwrap().to_string(),
        };
        receiver.process_control_msg(address(&before)).await;
        receiver.process_control_msg(group_update(2)).await;
        let nonce = receiver.latest_group_route_nonce;
        assert!(receiver.group_routes.contains_key(&1));
        receiver.new_connection();
        receiver.process_control_msg(address(&after)).await;
        assert!(receiver.group_routes.is_empty());
        receiver.process_control_msg(group_update(2)).await;
        assert_eq!(receiver.latest_group_route_nonce, nonce + 1);
    }

    #[tokio::test]
    async fn replaying_equal_group_routes_leaves_lossless_admission_open() {
        let mut receiver = state();
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory { groups: vec![] })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::TopologyReady)
            .await;
        receiver.process_control_msg(group_update(1)).await;
        let event = timeout(Duration::from_secs(2), receiver.local_event_receiver.recv())
            .await
            .unwrap()
            .unwrap();
        receiver.handle_local_event(event).await;
        assert!(receiver.lossless_topology_ready);
        let nonce = receiver.latest_group_route_nonce;
        receiver.new_connection();
        receiver.process_control_msg(group_update(1)).await;
        assert!(receiver.lossless_topology_ready);
        assert_eq!(receiver.latest_group_route_nonce, nonce);
    }

    #[cfg(feature = "python-extension")]
    #[tokio::test]
    async fn replaying_state_does_not_publish_more_python_events() {
        use futures_util::FutureExt;

        let mut receiver = state();
        let python = PythonInterfaceHandle::new(1, false);
        receiver
            .controller
            .attach_python_interface(python.clone())
            .await;
        for _ in 0..2 {
            receiver.new_connection();
            for control in [
                ControllerToDataplane::InstallGroupDirectory { groups: vec![] },
                ControllerToDataplane::InstallGroupRoutes {
                    tree_topologies: Vec::new(),
                    group_id: 1,
                    src_node_id: 1,
                    routes: vec![],
                },
                ControllerToDataplane::TopologyReady,
            ] {
                receiver.process_control_msg(control).await;
            }
        }
        assert!(matches!(
            python.next_event().await,
            Some(PythonEvent::GroupDirectoryUpdated { .. })
        ));
        assert!(matches!(
            python.next_event().await,
            Some(PythonEvent::GroupRoutesInstalled { .. })
        ));
        assert!(matches!(
            python.next_event().await,
            Some(PythonEvent::TopologyReady)
        ));
        assert!(python.next_event().now_or_never().is_none());
        // Only the first update of this group belongs to the snapshot.
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                tree_topologies: Vec::new(),
                group_id: 1,
                src_node_id: 1,
                routes: vec![],
            })
            .await;
        assert!(matches!(
            python.next_event().now_or_never(),
            Some(Some(PythonEvent::GroupRoutesInstalled { group_id: 1, .. }))
        ));
    }

    #[tokio::test]
    async fn add_node_dials_an_announced_peer_once_and_redials_a_changed_address() {
        let mut receiver = state();
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let add = |listener: &TcpListener| ControllerToDataplane::AddNode {
            remote_node_id: 2,
            remote_addr: listener.local_addr().unwrap().to_string(),
        };
        receiver
            .process_control_msg(ControllerToDataplane::AddNodeAddress {
                remote_node_id: 2,
                remote_addr: first.local_addr().unwrap().to_string(),
            })
            .await;
        receiver.process_control_msg(add(&first)).await;
        let _initial = timeout(Duration::from_secs(1), first.accept())
            .await
            .unwrap()
            .unwrap();
        receiver.process_control_msg(add(&first)).await;
        assert!(
            timeout(Duration::from_millis(50), first.accept())
                .await
                .is_err()
        );
        receiver
            .connected_scopes
            .insert((2, TransportScope::Tree(1)));
        receiver.process_control_msg(add(&second)).await;
        let _replacement = timeout(Duration::from_secs(1), second.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !receiver
                .connected_scopes
                .contains(&(2, TransportScope::Tree(1)))
        );
    }

    #[cfg(feature = "python-extension")]
    #[tokio::test]
    async fn sends_events_only_to_the_latest_attached_python_interface() {
        use futures_util::FutureExt;

        let config = LocalConfig::default();
        let processors = ProcessorHandle::new(config.clone());
        let runtime =
            LosslessRuntimeHandle::new(processors.clone(), config.lossless_runtime_config.clone());
        let mut receiver = test_receiver(config, processors, runtime);
        let controller = receiver.controller.clone();
        let first = PythonInterfaceHandle::new(1, false);
        let second = PythonInterfaceHandle::new(1, false);
        let group = |group_id| ControllerToDataplane::GroupCreated {
            group_id,
            group_ip: Ipv4Addr::new(239, 1, 1, 1),
            src_node_id: 3,
        };
        receiver.process_control_msg(group(1)).await;
        controller.attach_python_interface(first.clone()).await;
        receiver.process_control_msg(group(2)).await;
        controller.attach_python_interface(second.clone()).await;
        receiver.process_control_msg(group(3)).await;
        assert!(matches!(
            first.next_event().now_or_never(),
            Some(Some(PythonEvent::GroupCreated { group_id: 2, .. }))
        ));
        assert!(first.next_event().now_or_never().is_none());
        assert!(matches!(
            second.next_event().now_or_never(),
            Some(Some(PythonEvent::GroupCreated { group_id: 3, .. }))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn startup_holds_sender_until_group_route_workers_ack() {
        const SOURCE_NODE_ID: usize = 1;
        const RECEIVER_NODE_ID: usize = 2;
        const GROUP_ID: usize = 1;
        const SESSION_ID: u64 = 0xA11C_E401;

        let group_ip = Ipv4Addr::new(239, 1, 1, 1);
        let mut config = LocalConfig {
            node_id: SOURCE_NODE_ID,
            num_packet_processors: 3,
            channel_capacity: 8,
            queue_capacity: 8,
            fanout_pending_capacity: Some(1),
            channel_backpressure: true,
            ..Default::default()
        };
        config.lossless_runtime_config.fec_enabled = false;
        config.lossless_runtime_config.ready_grace_ms = 1_000;

        let processors = ProcessorHandle::new(config.clone());
        let lossless_runtime =
            LosslessRuntimeHandle::new(processors.clone(), config.lossless_runtime_config.clone());
        let mut receiver =
            test_receiver(config.clone(), processors.clone(), lossless_runtime.clone());

        let (default_scheduler_sender, mut default_scheduler_receiver) = mpsc::channel(8);
        processors
            .add_node(
                RECEIVER_NODE_ID,
                TransportScope::Default,
                SchedulerHandle::new_for_test(default_scheduler_sender, true),
            )
            .expect("install default test scheduler");
        let (tree_scheduler_sender, mut tree_scheduler_receiver) = mpsc::channel(1);
        processors
            .add_node(
                RECEIVER_NODE_ID,
                TransportScope::Tree(0),
                SchedulerHandle::new_for_test(tree_scheduler_sender, true),
            )
            .expect("install tree test scheduler");
        processors.sync_workers().await;

        let directory = vec![GroupDirectoryEntry {
            group_id: GROUP_ID,
            group_ip,
        }];
        let routes = vec![GroupRoutingTableEntry {
            route_id: 9_000_002,
            tree_id: 0,
            next_hops: vec![RECEIVER_NODE_ID],
            src_node_id: SOURCE_NODE_ID,
            group_id: GROUP_ID,
        }];

        let base_route_nonce = processors.sync_snapshot_for_test().0;
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes: Vec::new() })
            .await;
        let (installed_nonce, installed_ack_count, worker_count) =
            processors.sync_snapshot_for_test();
        assert!(
            installed_nonce > base_route_nonce,
            "base topology readiness must include a worker route-ACK barrier"
        );
        assert_eq!(
            installed_ack_count, worker_count,
            "base routes were marked installed before every worker acknowledged them"
        );
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: Vec::new(),
            })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::TopologyReady)
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory { groups: directory })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                tree_topologies: Vec::new(),
                group_id: GROUP_ID,
                src_node_id: SOURCE_NODE_ID,
                routes: routes.clone(),
            })
            .await;

        let initial_ready_event =
            timeout(Duration::from_secs(2), receiver.local_event_receiver.recv())
                .await
                .expect("initial route quiet-period event")
                .unwrap();
        receiver.handle_local_event(initial_ready_event).await;
        assert!(receiver.lossless_topology_ready);

        let parked_packet = Packet::lossless(
            config.user_space_address,
            group_ip,
            SESSION_ID,
            Some(0),
            b"park".to_vec(),
        );
        for _ in 0..4 {
            processors.process_packet(parked_packet.clone()).await;
        }

        let baseline_nonce = processors.sync_snapshot_for_test().0;
        let update_task = tokio::spawn(async move {
            receiver
                .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                    tree_topologies: Vec::new(),
                    group_id: GROUP_ID,
                    src_node_id: SOURCE_NODE_ID,
                    routes,
                })
                .await;
            receiver
        });

        timeout(Duration::from_secs(2), async {
            loop {
                let (nonce, ack_count, worker_count) = processors.sync_snapshot_for_test();
                if nonce > baseline_nonce && ack_count + 1 == worker_count {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("route update should reach a real N-1/N worker barrier");

        let mut session = lossless_runtime
            .start_sender(SenderRequest {
                group_id: None,
                tbp: None,
                use_tbp: None,
                session: SessionConfig {
                    session_id: SESSION_ID,
                    block_size: 16,
                },
                route: TransportRoute {
                    src_ip: config.user_space_address,
                    dst_ip: group_ip,
                },
                pacing: None,
                receiver_ids: vec![RECEIVER_NODE_ID],
                total_bytes: 16,
                source_buffer: Bytes::from_static(b"abcdefghijklmnop"),
                ready_grace_ms: 1_000,
                peer_report_timeout_ms: 1_000,
            })
            .await
            .expect("start sender behind route barrier");

        assert!(
            timeout(
                Duration::from_millis(100),
                default_scheduler_receiver.recv()
            )
            .await
            .is_err(),
            "sender emitted before the last processor worker acknowledged the route barrier"
        );

        timeout(Duration::from_secs(1), tree_scheduler_receiver.recv())
            .await
            .expect("free the blocked tree scheduler")
            .expect("blocked tree scheduler should still be open");
        let mut receiver = timeout(Duration::from_secs(2), update_task)
            .await
            .expect("route update should finish after the parked worker resumes")
            .expect("route update task should not panic");
        let (_, ack_count, worker_count) = processors.sync_snapshot_for_test();
        assert_eq!(
            ack_count, worker_count,
            "route update returned before the last ACK"
        );

        for _ in 0..3 {
            timeout(Duration::from_secs(1), tree_scheduler_receiver.recv())
                .await
                .expect("drain parked tree packet")
                .expect("tree scheduler should remain open");
        }
        assert!(
            timeout(
                Duration::from_millis(100),
                default_scheduler_receiver.recv()
            )
            .await
            .is_err(),
            "sender emitted before the post-barrier quiet period completed"
        );

        let ready_event = timeout(
            LOSSLESS_GROUP_ROUTE_QUIET_PERIOD + Duration::from_secs(1),
            receiver.local_event_receiver.recv(),
        )
        .await
        .expect("route quiet-period event should fire")
        .expect("local event channel should remain open");
        receiver.handle_local_event(ready_event).await;

        let manifest = timeout(Duration::from_secs(1), default_scheduler_receiver.recv())
            .await
            .expect("sender should emit after the complete route barrier")
            .expect("default scheduler should remain open");
        let SchedulerReaderMessage::InboundPacket(manifest) = manifest else {
            panic!("expected a single packet");
        };
        assert!(matches!(
            lossless_session::decode_control(manifest.bytes()),
            Some((_, LosslessSessionControl::Manifest { .. }))
        ));

        session.abort();
        assert!(matches!(
            timeout(Duration::from_secs(1), session.wait()).await,
            Ok(crate::node::session::api::SessionOutcome::Aborted)
        ));
    }

    #[tokio::test]
    async fn links_and_max_mode_each_use_their_own_port_of_a_node() {
        let links = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let max = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let link_addr = links.local_addr().unwrap().to_string();
        for connects in [true, false] {
            let config = LocalConfig {
                node_id: 1,
                num_packet_processors: 1,
                operating_mode: nextmini_messages::OperatingMode::Max,
                max_server_port: max.local_addr().unwrap().port(),
                ..Default::default()
            };
            let processors = ProcessorHandle::new(config.clone());
            let runtime = LosslessRuntimeHandle::new(
                processors.clone(),
                config.lossless_runtime_config.clone(),
            );
            let mut receiver = test_receiver(config.clone(), processors.clone(), runtime);
            let client = TcpMaxClient::new(config, processors.clone(), receiver.reporter.clone());
            processors.connect_tcp_max_client(client).await;
            let address = if connects {
                ControllerToDataplane::AddNode {
                    remote_node_id: 2,
                    remote_addr: link_addr.clone(),
                }
            } else {
                ControllerToDataplane::AddNodeAddress {
                    remote_node_id: 2,
                    remote_addr: link_addr.clone(),
                }
            };
            let route = nextmini_messages::RoutingTableEntry {
                route_id: 1,
                next_hops: vec![2],
                src_node_id: 1,
                dst_node_id: 2,
                forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
            };
            for message in [
                address,
                ControllerToDataplane::InstallRoutes {
                    routes: vec![route],
                },
            ] {
                receiver.process_control_msg(message).await;
            }
            // Links for multicast trees open later, at this address.
            assert_eq!(receiver.neighbor_addrs[&2], link_addr);

            let (src, dst) = (Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 2));
            let packet = Packet::build_ipv4_tcp_packet(src, 1, dst, 2, b"");
            // The connector may take the first packets before its address and route.
            let send = async {
                loop {
                    processors.process_packet(packet.clone()).await;
                    sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::select! {
                accepted = timeout(Duration::from_secs(2), max.accept()) => {
                    accepted.expect("max mode did not use the max port").unwrap();
                }
                () = send => {}
            }
        }
    }

    #[tokio::test]
    async fn unrelated_groups_do_not_close_lossless_admission() {
        check_group_updates(false).await;
    }

    #[tokio::test]
    async fn second_group_does_not_require_first_group_routes_to_be_resent() {
        check_group_updates(true).await;
    }

    async fn check_group_updates(participant: bool) {
        let config = LocalConfig {
            node_id: 1,
            num_packet_processors: 1,
            ..Default::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        let runtime =
            LosslessRuntimeHandle::new(processors.clone(), config.lossless_runtime_config.clone());
        let mut receiver = test_receiver(config, processors, runtime);
        let directory = |count: u8| ControllerToDataplane::InstallGroupDirectory {
            groups: (1..=count)
                .map(|id| GroupDirectoryEntry {
                    group_id: usize::from(id),
                    group_ip: Ipv4Addr::new(239, 1, 1, id),
                })
                .collect(),
        };
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes: vec![] })
            .await;
        receiver.process_control_msg(directory(1)).await;
        receiver
            .process_control_msg(ControllerToDataplane::TopologyReady)
            .await;
        if !participant {
            assert!(receiver.lossless_topology_ready, "not a member of group 1");
            return;
        }
        for group_id in [1, 2] {
            receiver
                .process_control_msg(directory(group_id as u8))
                .await;
            receiver
                .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                    tree_topologies: Vec::new(),
                    group_id,
                    src_node_id: 1,
                    routes: vec![GroupRoutingTableEntry {
                        group_id,
                        route_id: 9_000_000 + group_id,
                        tree_id: 0,
                        src_node_id: 1,
                        next_hops: vec![1],
                    }],
                })
                .await;
            let event = timeout(Duration::from_secs(2), receiver.local_event_receiver.recv())
                .await
                .unwrap()
                .unwrap();
            receiver.handle_local_event(event).await;
            assert!(receiver.lossless_topology_ready, "group {group_id}");
        }
    }

    #[tokio::test]
    async fn tcp_probe_reports_bandwidth_then_the_same_link_delivers_an_ip_packet() {
        use crate::node::network::interface::{LinkPeer, NetworkStream};
        use crate::node::processor::ProcessorPacket;
        use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};
        use tokio::net::TcpStream;

        let source = state();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let (remote, mut reports) = ControllerInterfaceHandle::test_handle();
        let config = LocalConfig {
            node_id: 2,
            ..Default::default()
        };
        let (processors, mut delivered) =
            ProcessorHandle::new_sequential_stub_for_test(config.clone());
        let scope = TransportScope::Default;
        let _receiver = NetworkInterfaceHandle::new(
            config,
            NetworkStream::Tcp(peer),
            processors,
            ControllerReporterHandle::new(remote, 60),
            LinkPeer::Accepted(1),
            scope,
        )
        .await;
        let sender = NetworkInterfaceHandle::new(
            source.config.clone(),
            NetworkStream::Tcp(stream),
            source.processors.clone(),
            source.reporter.clone(),
            LinkPeer::Accepted(2),
            scope,
        )
        .await;
        source
            .processors
            .add_node(
                2,
                scope,
                SchedulerHandle::new(source.config.clone(), sender),
            )
            .unwrap();
        source
            .processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 42,
                src_node_id: 1,
                dst_node_id: 2,
                next_hops: vec![2],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        source.processors.sync_workers().await;
        source.send_probe(2, 123, 4096);
        let wait = Duration::from_secs(2);
        let result = timeout(wait, reports.recv()).await.unwrap();
        assert!(
            matches!(result, Some(DataplaneToController::ProbeLinkResult {
            probe_id: 123, from_node_id: 1, to_node_id: 2, bandwidth_mbps: rate,
        }) if rate > 0.0 && rate.is_finite())
        );
        let packet =
            Packet::build_ipv4_tcp_packet([10, 0, 0, 1].into(), 11, [10, 0, 0, 2].into(), 22, b"x");
        source.processors.process_packet(packet.clone()).await;
        let Some(ProcessorPacket::ProcessPacket(p)) =
            timeout(wait, delivered.recv()).await.unwrap()
        else {
            panic!("missing packet")
        };
        assert_eq!(p.bytes(), packet.bytes());
    }
    #[tokio::test]
    async fn probe_has_path_zero_and_form_one_without_a_fake_ip_packet() {
        use crate::node::network::interface::{LinkPeer, NetworkStream};
        use tokio::{io::AsyncReadExt, net::TcpStream};
        let source = state();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let scope = TransportScope::Default;
        let link = NetworkInterfaceHandle::new(
            source.config.clone(),
            NetworkStream::Tcp(stream),
            source.processors.clone(),
            source.reporter.clone(),
            LinkPeer::Accepted(2),
            scope,
        )
        .await;
        source
            .processors
            .add_node(2, scope, SchedulerHandle::new(source.config.clone(), link))
            .unwrap();
        source.processors.sync_workers().await;
        source.send_probe(2, 123, 10);
        let mut prefix = [0; 50];
        timeout(Duration::from_secs(2), peer.read_exact(&mut prefix))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            u32::from_be_bytes(prefix[..4].try_into().unwrap()),
            28 + 1360
        );
        assert_eq!(&prefix[4..12], &[5, 0x40, 0x88, 0xb6, 0, 0, 0, 0]);
        assert_eq!(&prefix[32..34], &[1, 1]);
        assert_eq!(&prefix[34..42], &123u64.to_be_bytes());
        assert_eq!(&prefix[42..50], &1u64.to_be_bytes());
    }
}

#[cfg(test)]
#[path = "connection_tests.rs"]
mod connection_tests;
