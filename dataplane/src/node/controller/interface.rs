use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::Ipv4Addr;
use std::sync::{Arc, RwLock};

use ahash::AHashMap;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
#[cfg(feature = "python-extension")]
use tokio::sync::Mutex;
use tokio::sync::{broadcast, mpsc};
use tokio::time::{Duration, Instant, interval, timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async, tungstenite::protocol::Message,
};
use tracing::{debug, error, info, warn};

use nextmini_messages::{
    ControllerToDataplane, DataplaneToController, Flow, FlowTransport, GroupId,
    GroupRoutingTableEntry, GroupTreeEdges, MULTITREE_STRIDE,
};

use crate::node::NodeId;
use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::lossless_unicast::LosslessUnicastFlowManager;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::flow::client::UserSpaceClientHandle;
use crate::node::flow::server::UserSpaceServerHandle;
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::network::scope::TransportScope;
use crate::node::network::tcp::verify_required_congestion_control;
use crate::node::network::tcp_max::TcpMaxClient;
use crate::node::packet::Packet;
use crate::node::processor::{ProcessorHandle, TransportResetEvent, TransportResetReason};
#[cfg(feature = "python-extension")]
use crate::node::python::interface::{PythonEvent, PythonInterfaceHandle};
use crate::node::scheduler::sched::SchedulerHandle;
use crate::node::session::api::LosslessRuntimeHandle;
use crate::node::session::runtime::GroupTreeLookup;

const LOSSLESS_GROUP_ROUTE_QUIET_PERIOD: Duration = Duration::from_millis(500);

/// Delay before re-dialing a neighbor whose `Default` data edge closed; doubles per attempt.
const RESET_REDIAL_INITIAL_DELAY: Duration = Duration::from_millis(100);

/// Upper bound for the delay between re-dials after a closed data edge.
const RESET_REDIAL_MAX_DELAY: Duration = Duration::from_secs(2);

/// Re-dials after a closed data edge before giving up (about a minute); a neighbor that comes
/// back later re-registers, and the controller's `AddNode` dials it again.
const RESET_REDIAL_MAX_ATTEMPTS: u32 = 36;

/// Delay before re-dialing a neighbor after a bounded connect gave up; doubles per attempt.
const DIAL_RETRY_INITIAL_DELAY: Duration = Duration::from_secs(2);

/// Upper bound for the delay between neighbor re-dial attempts.
const DIAL_RETRY_MAX_DELAY: Duration = Duration::from_secs(30);

/// Per-tree edge lists of the latest `InstallGroupRoutes` of every `(group, source)`.
type GroupTreeCache = Arc<RwLock<AHashMap<(u64, NodeId), Vec<GroupTreeEdges>>>>;

#[derive(Clone)]
pub struct ControllerInterfaceHandle {
    pub config: LocalConfig,
    pub processors: ProcessorHandle,
    northbridge_sender: mpsc::UnboundedSender<DataplaneToController>,
    #[cfg(feature = "python-extension")]
    python_interface: Arc<Mutex<Option<PythonInterfaceHandle>>>,
    /// Written by the controller receiver before it publishes `GroupRoutesInstalled`.
    group_trees: GroupTreeCache,
}

/// Handles returned by [`ControllerInterfaceHandle::try_new`].
pub type ControllerInterfaceParts = (
    ControllerInterfaceHandle,
    LosslessRuntimeHandle,
    ControllerReporterHandle,
    FlowStatsReporterHandle,
);

/// The handle for the controller interface, which allows sending messages to the controller.
impl ControllerInterfaceHandle {
    /// Connect to the controller and start the node's actors. Fails on startup errors (an
    /// invalid controller address, a failed StartUp send, an invalid TBP configuration, or a
    /// missing required congestion control); an unreachable controller is retried forever.
    pub async fn try_new(config: LocalConfig) -> Result<ControllerInterfaceParts, String> {
        // creates an unbounded channel, the 'northbridge', for sending messages to the controller
        let (northbridge_sender, northbridge_receiver) = mpsc::unbounded_channel();

        // connects to the controller over WebSockets
        let (config, processors, ws_stream) =
            ControllerInterfaceHandle::try_connect(config).await?;

        let (sender_stream, receiver_stream) = ws_stream.split();

        // initializes the controller sender and receiver
        let mut controller_sender = DataplaneToControllerSender {
            sender_stream,
            northbridge_receiver,
        };

        #[cfg(feature = "python-extension")]
        let python_interface = Arc::new(Mutex::new(None));

        let controller_interface = Self {
            config: config.clone(),
            processors: processors.clone(),
            northbridge_sender,
            #[cfg(feature = "python-extension")]
            python_interface: python_interface.clone(),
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

        // adds flowstats reporter to report flow finish
        let user_space_client = UserSpaceClientHandle::new(
            config.clone(),
            processors.clone(),
            flowstats_reporter.clone(),
        );

        // creates the server handle for the processor to use
        let user_space_server = UserSpaceServerHandle::new(config.clone(), processors.clone());
        processors.connect_server(user_space_server.clone());

        // creates a TCP max client for the processor to use
        let tcp_max_client =
            TcpMaxClient::new(config.clone(), processors.clone(), reporter.clone());
        processors.connect_tcp_max_client(tcp_max_client).await;

        // creates the lossless runtime handle with the correct processors; with TBP enabled it
        // shares the node-wide TBP services (fast-path registry, control plane, data edges)
        let tbp_services = processors
            .transport_registry()
            .tbp()
            .map(|tbp| tbp.services());
        // TBP senders without explicit trees use the family trees of the installed group routes
        let lossless_runtime = LosslessRuntimeHandle::with_group_trees(
            processors.clone(),
            config.lossless_runtime_config.clone(),
            tbp_services,
            Some(controller_interface.group_tree_lookup()),
        );
        // also links the runtime to the TBP control readers for local control delivery
        processors.connect_lossless_handle(lossless_runtime.clone());

        // creates the lossless unicast flow manager with the correct processors
        let lossless_unicast = LosslessUnicastFlowManager::new(
            config.clone(),
            processors.clone(),
            flowstats_reporter.clone(),
            lossless_runtime.clone(),
        );

        let (local_event_sender, local_event_receiver) = mpsc::unbounded_channel();

        let mut controller_receiver = ControllerToDataplaneReceiver {
            controller: controller_interface.clone(),
            config: config.clone(),
            receiver_stream,
            transport_resets: processors.transport_registry().subscribe_resets(),
            transport_resets_open: true,
            processors: processors.clone(),
            reporter: reporter.clone(),
            user_space_client,
            user_space_server,
            #[cfg(feature = "python-extension")]
            python_interface,
            lossless_runtime: lossless_runtime.clone(),
            group_ip_by_id: HashMap::new(),
            lossless_unicast,
            topology_ready: false,
            lossless_topology_ready: false,
            pending_tcp_flows: Vec::new(),
            pending_lossless_flows: Vec::new(),
            expected_neighbor_count: 0,
            connected_neighbor_count: 0,
            assigned_dials: HashMap::new(),
            dialed_neighbors: BTreeSet::new(),
            dial_generations: HashMap::new(),
            dial_retry_initial_delay: DIAL_RETRY_INITIAL_DELAY,
            neighbor_addrs: HashMap::new(),
            connected_scopes: HashSet::new(),
            routes_installed: false,
            group_directory_installed: false,
            installed_group_route_ids: HashSet::new(),
            local_topology_ready_sent: false,
            local_event_sender,
            local_event_receiver,
            last_group_route_update_at: None,
            latest_group_route_nonce: 0,
        };

        tokio::spawn(async move {
            controller_sender.run().await;
        });
        tokio::spawn(async move {
            controller_receiver.run().await;
        });

        Ok((
            controller_interface,
            lossless_runtime,
            reporter,
            flowstats_reporter,
        ))
    }

    /// Connect to the controller (retrying until it answers), send StartUp, apply the
    /// controller's settings, validate the TBP prerequisites, and start the processors.
    pub async fn try_connect(
        mut config: LocalConfig,
    ) -> Result<
        (
            LocalConfig,
            ProcessorHandle,
            WebSocketStream<MaybeTlsStream<TcpStream>>,
        ),
        String,
    > {
        let url = url::Url::parse(&config.controller_addr).map_err(|err| {
            format!(
                "invalid controller address {:?}: {err}",
                config.controller_addr
            )
        })?;
        let mut ws_stream: WebSocketStream<MaybeTlsStream<TcpStream>>;
        let connect_timeout = Duration::from_millis(config.controller_connect_timeout_ms.max(1));

        loop {
            let connect_fut = connect_async(url.as_str());

            match timeout(connect_timeout, connect_fut).await {
                Ok(Ok((ws, _))) => {
                    ws_stream = ws;
                    info!("WebSocket handshake has been successfully completed.");
                    break;
                }
                Ok(Err(e)) => {
                    // Connection attempt failed quickly (e.g., refused, handshake error)
                    warn!("Failed to connect to the controller: {}. Retrying...", e);
                }
                Err(_) => {
                    // Timed out
                    warn!(
                        "Timed out attempting to connect to the controller after {:?}. Retrying...",
                        connect_timeout
                    );
                }
            }

            // Linear backoff with small jitter (0 - 500ms)
            let jitter_ms = rand::random_range(0..500);
            let backoff = Duration::from_secs(2) + Duration::from_millis(jitter_ms);

            tokio::time::sleep(backoff).await;
        }

        let startup_msg = DataplaneToController::StartUp {
            private_network_name: config.private_network_name.clone(),
            private_network_addr: config.private_network_addr.clone()
                + ":"
                + &config.private_network_port.clone(),
            public_network_addr: config.public_network_addr.clone()
                + ":"
                + &config.public_network_port.clone(),
            node_id: config.node_id.to_string().parse().ok(),
        };

        let startup_bytes = rmp_serde::to_vec(&startup_msg)
            .map_err(|err| format!("Failed to encode the startup message: {err}"))?;
        ws_stream
            .send(Message::binary(startup_bytes))
            .await
            .map_err(|err| {
                format!("Failed to send the startup message to the controller: {err}")
            })?;

        // waits for the controller's response
        if let Some(response) = ws_stream.next().await {
            // updates the local configuration with settings from the controller
            config.update(response);
        } else {
            error!("No response has been received from controller.");
        }

        // TBP prerequisites depend on the protocol assigned by the controller
        if let Err(e) = config.validate_tbp() {
            error!(node_id = config.node_id, error = %e, "Invalid TBP configuration.");
            return Err(format!("Invalid TBP configuration: {e}"));
        }
        if config.tbp_enabled()
            && let Err(e) = verify_required_congestion_control(&config.tcp_edge_tuning)
        {
            error!(node_id = config.node_id, error = %e, "Required TCP congestion control is unavailable.");
            return Err(format!(
                "Required TCP congestion control is unavailable: {e}"
            ));
        }

        // starts the processor actor
        let processors = ProcessorHandle::new(config.clone());

        Ok((config, processors, ws_stream))
    }

    /// Family trees of the latest `InstallGroupRoutes` for `(group_id, src_node_id)` (tree ids
    /// as installed by the controller), or `None` when none were installed or the group left
    /// the directory.
    // used by the Python bindings; the dataplane binary never reads it
    #[allow(dead_code)]
    pub fn group_tree_topologies(
        &self,
        group_id: u64,
        src_node_id: NodeId,
    ) -> Option<Vec<GroupTreeEdges>> {
        self.group_trees
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(group_id, src_node_id))
            .cloned()
    }

    /// Shared read access to the group tree cache (for the lossless runtime).
    fn group_tree_lookup(&self) -> GroupTreeLookup {
        let group_trees = Arc::clone(&self.group_trees);
        Arc::new(move |group_id, src_node_id| {
            group_trees
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&(group_id, src_node_id))
                .cloned()
        })
    }

    /// Record (or, when empty, forget) the tree topologies of one group route install.
    fn store_group_tree_topologies(
        &self,
        group_id: GroupId,
        src_node_id: NodeId,
        trees: &[GroupTreeEdges],
    ) {
        let mut cache = self
            .group_trees
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = (group_id as u64, src_node_id);
        if trees.is_empty() {
            cache.remove(&key);
        } else {
            cache.insert(key, trees.to_vec());
        }
    }

    /// Forget the tree topologies of every group missing from the installed directory.
    fn retain_group_tree_topologies(&self, groups: &HashSet<GroupId>) {
        self.group_trees
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|(group_id, _), _| {
                usize::try_from(*group_id).is_ok_and(|group_id| groups.contains(&group_id))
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
        let mut guard = self.python_interface.lock().await;
        *guard = Some(interface);
    }
}

/// An actor used for sending messages from the dataplane to the controller over WebSockets.
pub struct DataplaneToControllerSender {
    northbridge_receiver: mpsc::UnboundedReceiver<DataplaneToController>,
    sender_stream: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
}

impl DataplaneToControllerSender {
    pub async fn run(&mut self) {
        let mut ping_interval = interval(Duration::from_secs(30)); // Send ping every 30 seconds

        loop {
            tokio::select! {
                Some(msg) = self.northbridge_receiver.recv() => {
                    if let Err(e) = self.sender_stream
                        .send(Message::binary(rmp_serde::to_vec(&msg).unwrap()))
                        .await
                    {
                        error!("Failed to send message to controller: {}. Closing sender.", e);
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if let Err(e) = self
                        .sender_stream
                        .send(Message::Ping(Vec::new().into()))
                        .await
                    {
                        warn!("Failed to send ping to controller: {}. Closing sender.", e);
                        break;
                    }
                }
            }
        }

        info!("DataplaneToController sender stopped.");
    }
}

/// An actor used for receiving messages from the controller and broadcasts them to the processors.
pub struct ControllerToDataplaneReceiver {
    controller: ControllerInterfaceHandle,
    config: LocalConfig,
    receiver_stream: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    /// Transport resets of this node's processors: a closed `Default` data edge to a neighbor
    /// this node dials is dialed again.
    transport_resets: broadcast::Receiver<TransportResetEvent>,
    /// Cleared if the reset channel closes (the registry outlives the node, so it never does).
    transport_resets_open: bool,
    processors: ProcessorHandle,

    // reports metrics to controller
    reporter: ControllerReporterHandle,

    // handles for user-space TCP flows
    user_space_client: UserSpaceClientHandle,
    user_space_server: UserSpaceServerHandle,

    #[cfg(feature = "python-extension")]
    python_interface: Arc<Mutex<Option<PythonInterfaceHandle>>>,

    group_ip_by_id: HashMap<GroupId, Ipv4Addr>,
    lossless_runtime: LosslessRuntimeHandle,
    lossless_unicast: LosslessUnicastFlowManager,
    topology_ready: bool,
    lossless_topology_ready: bool,
    pending_tcp_flows: Vec<Flow>,
    pending_lossless_flows: Vec<Flow>,
    expected_neighbor_count: usize,
    connected_neighbor_count: usize,
    /// Neighbors this node was told to dial (`AddNode`) and the address to dial; each counts
    /// once toward topology.
    assigned_dials: HashMap<usize, String>,
    /// Neighbors whose counted (`Default`) transport this node dialed successfully.
    dialed_neighbors: BTreeSet<usize>,
    /// Bumped on every `AddNode` for a neighbor so stale scheduled re-dials are ignored.
    dial_generations: HashMap<usize, u64>,
    dial_retry_initial_delay: Duration,
    neighbor_addrs: HashMap<usize, String>,
    connected_scopes: HashSet<(usize, TransportScope)>,
    routes_installed: bool,
    group_directory_installed: bool,
    installed_group_route_ids: HashSet<GroupId>,
    local_topology_ready_sent: bool,
    local_event_sender: mpsc::UnboundedSender<ControllerLocalEvent>,
    local_event_receiver: mpsc::UnboundedReceiver<ControllerLocalEvent>,
    last_group_route_update_at: Option<Instant>,
    latest_group_route_nonce: u64,
}

enum ControllerLocalEvent {
    AttemptActivateLossless {
        nonce: u64,
    },
    /// Re-dials a neighbor whose bounded connect gave up.
    RetryDial {
        remote_node_id: usize,
        generation: u64,
        attempt: u32,
    },
    /// Re-dials a neighbor whose `Default` data edge closed.
    RedialAfterReset {
        remote_node_id: usize,
        generation: u64,
        attempt: u32,
    },
}

impl ControllerToDataplaneReceiver {
    pub async fn run(&mut self) {
        loop {
            tokio::select! {
                maybe_msg = self.receiver_stream.next() => {
                    let msg = match maybe_msg.unwrap() {
                        Ok(msg) => msg,
                        Err(e) => {
                            error!("Disconnected from the controller. Restarting the node...");
                            error!("{:?}", e);
                            break;
                        }
                    };

                    match msg {
                        Message::Binary(data) => {
                            let ctrl_msg: ControllerToDataplane =
                                rmp_serde::from_slice(&data).expect("Failed to parse control message");
                            let msg_kind = controller_msg_name(&ctrl_msg);
                            info!(
                                node_id = self.config.node_id,
                                msg_kind,
                                "Controller receiver handling control message"
                            );
                            self.process_control_msg(ctrl_msg).await;
                            info!(
                                node_id = self.config.node_id,
                                msg_kind,
                                "Controller receiver finished control message"
                            );
                        }
                        Message::Pong(_) => {
                            continue;
                        }
                        _ => {
                            error!("Received a message that is not a binary or a ping message.");
                        }
                    };
                }
                reset = self.transport_resets.recv(), if self.transport_resets_open => {
                    match reset {
                        Ok(event) => self.on_transport_reset(event),
                        Err(broadcast::error::RecvError::Lagged(skipped)) => warn!(
                            node_id = self.config.node_id,
                            skipped,
                            "Controller receiver lagged behind transport resets; continuing"
                        ),
                        Err(broadcast::error::RecvError::Closed) => {
                            self.transport_resets_open = false;
                        }
                    }
                }
                Some(event) = self.local_event_receiver.recv() => {
                    info!(
                        node_id = self.config.node_id,
                        "Controller receiver handling deferred local event"
                    );
                    self.handle_local_event(event).await;
                    info!(
                        node_id = self.config.node_id,
                        "Controller receiver finished deferred local event"
                    );
                }
            }
        }
    }

    async fn process_control_msg(&mut self, msg: ControllerToDataplane) {
        match msg {
            ControllerToDataplane::AddNode {
                remote_node_id,
                remote_addr,
            } => {
                self.neighbor_addrs
                    .insert(remote_node_id, remote_addr.clone());
                self.dial_neighbor(remote_node_id, remote_addr).await;
            }

            ControllerToDataplane::AddNodeAddress {
                remote_node_id,
                remote_max_server_addr,
            } => {
                self.neighbor_addrs
                    .insert(remote_node_id, remote_max_server_addr.clone());
                self.processors
                    .add_node_address(remote_node_id, remote_max_server_addr)
                    .await;
            }

            ControllerToDataplane::SetLinkRate { node_id, spec } => {
                info!(
                    "The link rate from node {} to node {} is now set to {} bytes/second, with a bucket size of {} bytes.",
                    self.config.node_id, node_id, spec.rate, spec.bucket_size,
                );

                self.processors.limit_rate(node_id, spec);
            }

            ControllerToDataplane::InstallRoutes { routes } => {
                info!(
                    "Installing {} routes on node {}.",
                    routes.len(),
                    self.config.node_id
                );

                // TBP control frames follow the same unicast next hops, hop by hop
                if let Some(tbp) = self.processors.transport_registry().tbp() {
                    tbp.control_plane().install_unicast_routes(&routes);
                }
                self.processors.update_routing_table(routes).await;
                self.processors.sync_workers().await;
                self.routes_installed = true;
                self.maybe_send_local_topology_ready().await;
            }

            ControllerToDataplane::AddFlows { flows } => {
                let mut tcp_flows = Vec::new();
                let mut lossless_flows = Vec::new();

                for flow in &flows {
                    match flow.flow_spec.transport {
                        FlowTransport::Tcp => {
                            if flow.dst_node_id == self.config.node_id {
                                // this node is the server for this flow
                                self.user_space_server.store_flow_spec(flow.clone());
                            }
                            if flow.src_node_id == self.config.node_id {
                                // this node is the client for this flow
                                tcp_flows.push(flow.clone());
                            }
                        }
                        FlowTransport::LosslessUnicast => {
                            if flow.src_node_id == self.config.node_id
                                || flow.dst_node_id == self.config.node_id
                            {
                                lossless_flows.push(flow.clone());
                            }
                        }
                    }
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
                info!(
                    "Controller signaled that all nodes are connected; topology state is ready on node {}.",
                    self.config.node_id
                );

                self.topology_ready = true;
                info!(
                    node_id = self.config.node_id,
                    group_directory_installed = self.group_directory_installed,
                    installed_group_routes = self.installed_group_route_ids.len(),
                    expected_group_routes = self.group_ip_by_id.len(),
                    "Controller topology-ready arrived; evaluating lossless topology gate"
                );

                // TBP senders start now: they never wait for group routes (their startup
                // quorum checks every overlay edge in-band); this gate never closes again
                self.lossless_runtime
                    .set_controller_topology_ready(true)
                    .await;

                // Emit Python event so Python code can wait for topology ready
                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle().await {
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
                if let Some(py_if) = self.python_handle().await {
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
                info!(
                    "Installing multicast group directory ({} entries) on node {}.",
                    groups.len(),
                    self.config.node_id
                );
                if !groups.is_empty() {
                    self.deactivate_lossless_topology().await;
                }
                self.processors.update_group_directory(groups.clone()).await;
                self.controller.retain_group_tree_topologies(
                    &groups.iter().map(|entry| entry.group_id).collect(),
                );
                self.group_ip_by_id.clear();
                self.installed_group_route_ids.clear();
                for entry in &groups {
                    self.group_ip_by_id.insert(entry.group_id, entry.group_ip);
                }

                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle().await {
                    py_if
                        .publish_event(PythonEvent::GroupDirectoryUpdated { entries: groups })
                        .await;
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
                // first: a TBP-Family source may send as soon as `GroupRoutesInstalled` is out
                self.controller.store_group_tree_topologies(
                    group_id,
                    src_node_id,
                    &tree_topologies,
                );
                self.deactivate_lossless_topology().await;
                info!(
                    "Installing multicast routes for group {} from src {} on node {} ({} entries).",
                    group_id,
                    src_node_id,
                    self.config.node_id,
                    routes.len()
                );

                #[cfg(feature = "python-extension")]
                let cloned_routes = routes.clone();

                info!(
                    node_id = self.config.node_id,
                    group_id,
                    src_node_id,
                    route_count = routes.len(),
                    "Preparing scoped transports before multicast route install"
                );
                if self.config.tbp_enabled() {
                    // TBP multiplexes every tree onto the shared `Default` data socket.
                    info!(
                        node_id = self.config.node_id,
                        group_id, src_node_id, "TBP enabled; skipping per-tree scoped transports"
                    );
                } else {
                    self.ensure_tree_scope_connections(&routes).await;
                }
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
                    .update_group_routes(group_id, src_node_id, routes)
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
                self.installed_group_route_ids.insert(group_id);
                self.last_group_route_update_at = Some(Instant::now());
                self.latest_group_route_nonce += 1;
                self.schedule_lossless_activation_attempt(self.latest_group_route_nonce);
                self.maybe_activate_lossless_topology().await;
                self.maybe_send_local_topology_ready().await;

                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle().await {
                    py_if
                        .publish_event(PythonEvent::GroupRoutesInstalled {
                            group_id,
                            src_node_id,
                            routes: cloned_routes.clone(),
                        })
                        .await;

                    let node_id = self.config.node_id;
                    for entry in &cloned_routes {
                        if entry.next_hops.contains(&node_id) {
                            py_if
                                .publish_event(PythonEvent::LocalMemberJoined { group_id, node_id })
                                .await;
                            break;
                        }
                    }
                }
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
            ControllerLocalEvent::RetryDial {
                remote_node_id,
                generation,
                attempt,
            } => {
                if self.dial_generations.get(&remote_node_id) != Some(&generation)
                    || self.dialed_neighbors.contains(&remote_node_id)
                {
                    info!(
                        node_id = self.config.node_id,
                        remote_node_id, generation, "Ignoring stale neighbor re-dial"
                    );
                    return;
                }
                self.attempt_neighbor_dial(remote_node_id, generation, attempt)
                    .await;
            }
            ControllerLocalEvent::RedialAfterReset {
                remote_node_id,
                generation,
                attempt,
            } => {
                if self.dial_generations.get(&remote_node_id) != Some(&generation)
                    || self.dialed_neighbors.contains(&remote_node_id)
                {
                    info!(
                        node_id = self.config.node_id,
                        remote_node_id, generation, "Ignoring stale re-dial after a closed edge"
                    );
                    return;
                }
                let Some(remote_addr) = self.assigned_dials.get(&remote_node_id).cloned() else {
                    return;
                };
                if self
                    .dial_neighbor_transports(remote_node_id, remote_addr)
                    .await
                {
                    info!(
                        node_id = self.config.node_id,
                        remote_node_id, attempt, "Re-dialed a neighbor after its data edge closed"
                    );
                } else if attempt + 1 < RESET_REDIAL_MAX_ATTEMPTS {
                    self.schedule_reset_redial(remote_node_id, generation, attempt + 1);
                } else {
                    error!(
                        node_id = self.config.node_id,
                        remote_node_id,
                        attempts = RESET_REDIAL_MAX_ATTEMPTS,
                        "Giving up re-dialing a neighbor after its data edge closed; waiting for \
                         the controller to announce it again"
                    );
                }
            }
        }
    }

    /// A transport reset: only a closed edge (`EdgeClosed`) is acted on. `Replaced` is emitted
    /// for every re-registration, including this node's own re-dials, so reacting to it would
    /// tear down the edge it just built. The closed scope is forgotten so it can be dialed
    /// again; a closed `Default` edge to a neighbor this node dials (the lower id dials, `Tree`
    /// scopes are dialed per route) un-counts the neighbor and schedules a re-dial of its
    /// transports with a backoff.
    fn on_transport_reset(&mut self, event: TransportResetEvent) {
        let TransportResetEvent {
            scoped_node,
            epoch,
            reason,
        } = event;
        let remote_node_id = scoped_node.remote_node_id;
        let scope = scoped_node.scope;
        if reason != TransportResetReason::EdgeClosed {
            debug!(
                node_id = self.config.node_id,
                remote_node_id,
                ?scope,
                epoch,
                "Transport replaced; nothing to re-dial"
            );
            return;
        }
        self.connected_scopes.remove(&(remote_node_id, scope));
        if scope != TransportScope::Default
            || self.config.node_id >= remote_node_id
            || !self.assigned_dials.contains_key(&remote_node_id)
        {
            info!(
                node_id = self.config.node_id,
                remote_node_id,
                ?scope,
                epoch,
                "Transport closed; not re-dialed from this side"
            );
            return;
        }
        if self.dialed_neighbors.remove(&remote_node_id) {
            self.connected_neighbor_count = self.connected_neighbor_count.saturating_sub(1);
        }
        let generation = {
            let generation = self.dial_generations.entry(remote_node_id).or_default();
            *generation += 1;
            *generation
        };
        warn!(
            node_id = self.config.node_id,
            remote_node_id, epoch, "Data edge to a neighbor closed; re-dialing it"
        );
        self.schedule_reset_redial(remote_node_id, generation, 0);
    }

    fn schedule_reset_redial(&self, remote_node_id: usize, generation: u64, attempt: u32) {
        let delay = RESET_REDIAL_INITIAL_DELAY
            .saturating_mul(2u32.saturating_pow(attempt.min(16)))
            .min(RESET_REDIAL_MAX_DELAY);
        let sender = self.local_event_sender.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = sender.send(ControllerLocalEvent::RedialAfterReset {
                remote_node_id,
                generation,
                attempt,
            });
        });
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

    /// Dials a neighbor the controller assigned to this node (the lower node id of each pair
    /// dials the higher one).
    ///
    /// An `AddNode` for an already connected neighbor means that neighbor re-registered (e.g. it
    /// restarted): all of its transports are dropped and dialed again. With TBP enabled, the
    /// `Control` socket is dialed first and only the `Default` data socket counts toward
    /// topology, so `NodeTopologyReady` never precedes the control socket.
    async fn dial_neighbor(&mut self, remote_node_id: usize, remote_addr: String) {
        if self.dialed_neighbors.remove(&remote_node_id) {
            warn!(
                node_id = self.config.node_id,
                remote_node_id,
                "AddNode for an already connected neighbor (it re-registered); re-dialing all of its transports"
            );
            self.connected_neighbor_count = self.connected_neighbor_count.saturating_sub(1);
            self.connected_scopes
                .retain(|&(scoped_remote, _)| scoped_remote != remote_node_id);
        }

        if self
            .assigned_dials
            .insert(remote_node_id, remote_addr)
            .is_none()
        {
            self.expected_neighbor_count += 1;
        }

        if self.local_topology_ready_sent {
            // A neighbor was (re-)assigned after this node reported readiness; report again once
            // the link is up so the controller's topology-ready gate includes it.
            info!(
                node_id = self.config.node_id,
                remote_node_id,
                "Neighbor assigned after local topology readiness; re-arming readiness report"
            );
            self.local_topology_ready_sent = false;
        }

        // a new generation invalidates re-dials scheduled for an older AddNode
        let generation = {
            let generation = self.dial_generations.entry(remote_node_id).or_default();
            *generation += 1;
            *generation
        };
        self.attempt_neighbor_dial(remote_node_id, generation, 0)
            .await;
    }

    /// Dials an assigned neighbor once and schedules a delayed re-dial if it fails.
    async fn attempt_neighbor_dial(
        &mut self,
        remote_node_id: usize,
        generation: u64,
        attempt: u32,
    ) {
        let Some(remote_addr) = self.assigned_dials.get(&remote_node_id).cloned() else {
            error!(
                node_id = self.config.node_id,
                remote_node_id, "No dial address recorded for neighbor"
            );
            return;
        };

        if !self
            .dial_neighbor_transports(remote_node_id, remote_addr)
            .await
        {
            self.schedule_dial_retry(remote_node_id, generation, attempt);
        }
    }

    /// Dials `Control` (TBP only) then `Default`. Returns whether both are connected.
    async fn dial_neighbor_transports(
        &mut self,
        remote_node_id: usize,
        remote_addr: String,
    ) -> bool {
        if self.config.tbp_enabled()
            && !self
                .ensure_scope_connection(
                    remote_node_id,
                    remote_addr.clone(),
                    TransportScope::Control,
                    false,
                )
                .await
        {
            error!(
                node_id = self.config.node_id,
                remote_node_id,
                "TBP control socket could not be established; not dialing the data socket"
            );
            return false;
        }

        self.ensure_scope_connection(remote_node_id, remote_addr, TransportScope::Default, true)
            .await
    }

    fn schedule_dial_retry(&self, remote_node_id: usize, generation: u64, attempt: u32) {
        let delay = self
            .dial_retry_initial_delay
            .saturating_mul(2u32.saturating_pow(attempt))
            .min(DIAL_RETRY_MAX_DELAY);
        warn!(
            node_id = self.config.node_id,
            remote_node_id,
            retry = attempt + 1,
            delay_ms = delay.as_millis() as u64,
            "Neighbor dial failed; scheduling a re-dial"
        );

        let sender = self.local_event_sender.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = sender.send(ControllerLocalEvent::RetryDial {
                remote_node_id,
                generation,
                attempt: attempt.saturating_add(1),
            });
        });
    }

    async fn record_neighbor_connected(&mut self, remote_node_id: usize) {
        self.connected_neighbor_count += 1;
        self.dialed_neighbors.insert(remote_node_id);
        info!(
            "Dataplane node {} connected to neighbor {} ({}/{} ready).",
            self.config.node_id,
            remote_node_id,
            self.connected_neighbor_count,
            self.expected_neighbor_count
        );
        self.maybe_send_local_topology_ready().await;
    }

    /// Dials a scoped transport unless it is already connected. Returns whether it is connected.
    ///
    /// A failed dial is logged and left unregistered so that a later request can retry it.
    async fn ensure_scope_connection(
        &mut self,
        remote_node_id: usize,
        remote_addr: String,
        scope: TransportScope,
        count_toward_topology: bool,
    ) -> bool {
        if !self.connected_scopes.insert((remote_node_id, scope)) {
            return true;
        }

        let network_interface = match NetworkInterfaceHandle::new_as_client(
            self.config.clone(),
            remote_node_id,
            remote_addr,
            scope,
            self.processors.clone(),
            self.reporter.clone(),
        )
        .await
        {
            Ok(network_interface) => network_interface,
            Err(e) => {
                error!(
                    node_id = self.config.node_id,
                    remote_node_id,
                    ?scope,
                    error = %e,
                    "Failed to establish scoped transport; leaving it unregistered"
                );
                self.connected_scopes.remove(&(remote_node_id, scope));
                return false;
            }
        };

        let scheduler = SchedulerHandle::new(self.config.clone(), network_interface);
        let _ = self.processors.add_node(remote_node_id, scope, scheduler);

        if count_toward_topology {
            self.record_neighbor_connected(remote_node_id).await;
        }
        true
    }

    async fn ensure_tree_scope_connections(&mut self, routes: &[GroupRoutingTableEntry]) {
        let mut pending = Vec::new();
        let mut seen = HashSet::new();

        for route in routes {
            let tree_id = (route.route_id % MULTITREE_STRIDE) as u16;
            let scope = TransportScope::Tree(tree_id);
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
            self.ensure_scope_connection(next_hop_id, remote_addr, scope, false)
                .await;
        }
    }

    /// Probe payload:  [flags:1][probe_id:8][sender_node_id:8][padding]
    /// 1360 bytes of TCP payload + 20 IP + 20 TCP header = 1400-byte virtual packet.
    const PROBE_PAYLOAD_SIZE: usize = 1360;

    fn send_probe(&self, remote_node_id: usize, probe_id: u64, probe_bytes: usize) {
        let num_packets = (probe_bytes / Self::PROBE_PAYLOAD_SIZE).max(1);
        let sender_id = self.config.node_id as u64;
        let mut packets = Vec::with_capacity(num_packets);

        for i in 0..num_packets {
            let is_last = i == num_packets - 1;
            let mut payload = vec![0u8; Self::PROBE_PAYLOAD_SIZE];
            payload[0] = u8::from(is_last); // 0x00 data, 0x01 last
            payload[1..9].copy_from_slice(&probe_id.to_be_bytes());
            payload[9..17].copy_from_slice(&sender_id.to_be_bytes());

            packets.push(Packet::build_ipv4_tcp_packet(
                std::net::Ipv4Addr::new(127, 0, 0, 1),
                0,
                std::net::Ipv4Addr::new(127, 0, 0, 2),
                0,
                &payload,
            ));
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

        if self.connected_neighbor_count < self.expected_neighbor_count {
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
                dialed_neighbors: self.dialed_neighbors.iter().copied().collect(),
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
            installed_group_routes = self.installed_group_route_ids.len(),
            expected_group_routes = self.group_ip_by_id.len(),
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
                group_count = self.group_ip_by_id.len(),
                "Lossless topology activation is waiting for multicast group directory"
            );
            return;
        }

        if self.installed_group_route_ids.len() < self.group_ip_by_id.len() {
            info!(
                node_id = self.config.node_id,
                installed_group_routes = self.installed_group_route_ids.len(),
                expected_group_routes = self.group_ip_by_id.len(),
                "Lossless topology activation is waiting for all multicast group routes"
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
        self.lossless_runtime
            .set_legacy_group_topology_ready(true)
            .await;
        self.flush_pending_lossless_flows();
    }

    async fn deactivate_lossless_topology(&mut self) {
        if !self.lossless_topology_ready {
            return;
        }

        self.lossless_topology_ready = false;
        info!(
            node_id = self.config.node_id,
            "Lossless topology changed; closing legacy sender admission until worker route sync completes"
        );
        self.lossless_runtime
            .set_legacy_group_topology_ready(false)
            .await;
    }

    #[cfg(feature = "python-extension")]
    async fn python_handle(&self) -> Option<PythonInterfaceHandle> {
        self.python_interface.lock().await.clone()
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
        #[cfg(feature = "python-extension")]
        let python_interface = Arc::new(Mutex::new(None));

        (
            Self {
                config,
                processors,
                northbridge_sender,
                #[cfg(feature = "python-extension")]
                python_interface,
                group_trees: GroupTreeCache::default(),
            },
            northbridge_receiver,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use bytes::Bytes;
    use futures_util::StreamExt;
    use nextmini_messages::lossless_session::{self, LosslessSessionControl};
    use nextmini_messages::{GroupDirectoryEntry, MULTITREE_STRIDE};
    use tokio::net::TcpListener;
    use tokio::time::{sleep, timeout};
    use tokio_tungstenite::accept_async;

    use super::*;
    use crate::node::network::scope::{ScopedNode, TransportScope};
    use crate::node::packet::{LosslessTransportMeta, Packet};
    use crate::node::scheduler::sched::{SchedulerHandle, SchedulerReaderMessage};
    use crate::node::session::runtime::{SenderRequest, SessionConfig, TransportRoute};

    async fn test_receiver(
        config: LocalConfig,
        processors: ProcessorHandle,
        lossless_runtime: LosslessRuntimeHandle,
    ) -> (
        ControllerToDataplaneReceiver,
        tokio::task::JoinHandle<()>,
        mpsc::UnboundedReceiver<DataplaneToController>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test websocket listener");
        let addr = listener.local_addr().expect("test listener address");
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept test websocket");
            let _websocket = accept_async(stream)
                .await
                .expect("accept websocket upgrade");
            pending::<()>().await;
        });
        let (websocket, _) = connect_async(format!("ws://{addr}"))
            .await
            .expect("connect test websocket");
        let (_, receiver_stream) = websocket.split();

        let (northbridge_sender, northbridge_receiver) = mpsc::unbounded_channel();
        let controller = ControllerInterfaceHandle {
            config: config.clone(),
            processors: processors.clone(),
            northbridge_sender,
            #[cfg(feature = "python-extension")]
            python_interface: Arc::new(Mutex::new(None)),
            group_trees: GroupTreeCache::default(),
        };
        let reporter = ControllerReporterHandle::new(controller.clone(), 3600);
        let flowstats = FlowStatsReporterHandle::new(controller.clone(), config.clone());
        let user_space_client =
            UserSpaceClientHandle::new(config.clone(), processors.clone(), flowstats.clone());
        let user_space_server = UserSpaceServerHandle::new(config.clone(), processors.clone());
        processors.connect_server(user_space_server.clone());
        processors.connect_lossless_handle(lossless_runtime.clone());
        let lossless_unicast = LosslessUnicastFlowManager::new(
            config.clone(),
            processors.clone(),
            flowstats,
            lossless_runtime.clone(),
        );
        let (local_event_sender, local_event_receiver) = mpsc::unbounded_channel();

        (
            ControllerToDataplaneReceiver {
                controller,
                config,
                receiver_stream,
                transport_resets: processors.transport_registry().subscribe_resets(),
                transport_resets_open: true,
                processors,
                reporter,
                user_space_client,
                user_space_server,
                #[cfg(feature = "python-extension")]
                python_interface: Arc::new(Mutex::new(None)),
                group_ip_by_id: HashMap::new(),
                lossless_runtime,
                lossless_unicast,
                topology_ready: false,
                lossless_topology_ready: false,
                pending_tcp_flows: Vec::new(),
                pending_lossless_flows: Vec::new(),
                expected_neighbor_count: 0,
                connected_neighbor_count: 0,
                assigned_dials: HashMap::new(),
                dialed_neighbors: BTreeSet::new(),
                dial_generations: HashMap::new(),
                dial_retry_initial_delay: DIAL_RETRY_INITIAL_DELAY,
                neighbor_addrs: HashMap::new(),
                connected_scopes: HashSet::new(),
                routes_installed: false,
                group_directory_installed: false,
                installed_group_route_ids: HashSet::new(),
                local_topology_ready_sent: false,
                local_event_sender,
                local_event_receiver,
                last_group_route_update_at: None,
                latest_group_route_nonce: 0,
            },
            server_task,
            northbridge_receiver,
        )
    }

    const TBP_TEST_LOCAL_NODE: usize = 1;
    const TBP_TEST_REMOTE_NODE: usize = 2;
    const TBP_TEST_GROUP_ID: usize = 1;

    fn transport_test_config(node_id: usize, tbp_enabled: bool) -> LocalConfig {
        let mut config = LocalConfig {
            node_id,
            num_packet_processors: 2,
            channel_capacity: 8,
            queue_capacity: 8,
            ..Default::default()
        };
        config.lossless_runtime_config.tbp.enabled = tbp_enabled;
        // keeps the test independent of the host's available congestion controls
        config.tcp_edge_tuning.congestion_control = None;
        config
    }

    /// Starts a real TCP transport server for a remote node and returns its address.
    async fn spawn_remote_transport_server(
        config: LocalConfig,
        processors: ProcessorHandle,
    ) -> (String, tokio::task::JoinHandle<()>) {
        spawn_remote_transport_server_at(config, processors, "127.0.0.1:0").await
    }

    async fn spawn_remote_transport_server_at(
        config: LocalConfig,
        processors: ProcessorHandle,
        bind_addr: &str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind(bind_addr)
            .await
            .expect("bind remote transport listener");
        let addr = listener
            .local_addr()
            .expect("remote transport address")
            .to_string();
        let (controller, _northbridge) = ControllerInterfaceHandle::test_handle();
        let reporter = ControllerReporterHandle::new(controller, 3600);
        let server = crate::node::network::tcp::TcpServer::new(config, processors, reporter);
        let task = tokio::spawn(async move { server.serve(listener).await });
        (addr, task)
    }

    async fn wait_for_registered_scopes(
        processors: &ProcessorHandle,
        expected: &[ScopedNode],
    ) -> Vec<ScopedNode> {
        let wait = timeout(Duration::from_secs(1), async {
            loop {
                let registered = processors.transport_registry().registered_scopes();
                if registered.len() >= expected.len() {
                    return registered;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        wait.unwrap_or_else(|_| processors.transport_registry().registered_scopes())
    }

    fn tree_route_to_remote() -> Vec<GroupRoutingTableEntry> {
        vec![GroupRoutingTableEntry {
            route_id: TBP_TEST_GROUP_ID * MULTITREE_STRIDE,
            next_hops: vec![TBP_TEST_REMOTE_NODE],
            src_node_id: TBP_TEST_LOCAL_NODE,
            group_id: TBP_TEST_GROUP_ID,
        }]
    }

    fn expect_topology_ready(
        northbridge: &mut mpsc::UnboundedReceiver<DataplaneToController>,
    ) -> Vec<usize> {
        match northbridge.try_recv() {
            Ok(DataplaneToController::NodeTopologyReady {
                node_id,
                dialed_neighbors,
            }) => {
                assert_eq!(node_id, TBP_TEST_LOCAL_NODE);
                dialed_neighbors
            }
            other => panic!("expected NodeTopologyReady, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tbp_neighbor_gets_one_control_and_one_default_socket_and_no_tree_sockets() {
        let local_config = transport_test_config(TBP_TEST_LOCAL_NODE, true);
        let remote_config = transport_test_config(TBP_TEST_REMOTE_NODE, true);
        let local_processors = ProcessorHandle::new(local_config.clone());
        let remote_processors = ProcessorHandle::new(remote_config.clone());
        let (remote_addr, remote_server) =
            spawn_remote_transport_server(remote_config, remote_processors.clone()).await;
        let lossless_runtime = LosslessRuntimeHandle::new(
            local_processors.clone(),
            local_config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, ws_task, mut northbridge) = test_receiver(
            local_config.clone(),
            local_processors.clone(),
            lossless_runtime,
        )
        .await;

        // with no neighbors assigned yet, the node reports readiness with no dials
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes: Vec::new() })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: Vec::new(),
            })
            .await;
        assert_eq!(expect_topology_ready(&mut northbridge), Vec::<usize>::new());

        // a later AddNode re-arms readiness; it is reported again once Control and Default are up
        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                remote_addr,
            })
            .await;
        assert_eq!(
            expect_topology_ready(&mut northbridge),
            vec![TBP_TEST_REMOTE_NODE]
        );
        assert_eq!(receiver.expected_neighbor_count, 1);
        assert_eq!(receiver.connected_neighbor_count, 1);

        let local_expected = vec![
            ScopedNode::new(TBP_TEST_REMOTE_NODE, TransportScope::Default),
            ScopedNode::new(TBP_TEST_REMOTE_NODE, TransportScope::Control),
        ];
        let remote_expected = vec![
            ScopedNode::new(TBP_TEST_LOCAL_NODE, TransportScope::Default),
            ScopedNode::new(TBP_TEST_LOCAL_NODE, TransportScope::Control),
        ];
        assert_eq!(
            local_processors.transport_registry().registered_scopes(),
            local_expected
        );
        assert_eq!(
            wait_for_registered_scopes(&remote_processors, &remote_expected).await,
            remote_expected
        );

        // multicast routes must not open per-tree sockets when TBP is enabled
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                group_id: TBP_TEST_GROUP_ID,
                src_node_id: TBP_TEST_LOCAL_NODE,
                routes: tree_route_to_remote(),
                tree_topologies: Vec::new(),
            })
            .await;

        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            receiver.connected_scopes,
            HashSet::from([
                (TBP_TEST_REMOTE_NODE, TransportScope::Control),
                (TBP_TEST_REMOTE_NODE, TransportScope::Default),
            ])
        );
        assert_eq!(
            local_processors.transport_registry().registered_scopes(),
            local_expected
        );
        assert_eq!(
            remote_processors.transport_registry().registered_scopes(),
            remote_expected
        );
        assert_eq!(remote_processors.transport_registry().reset_count(), 0);
        assert!(northbridge.try_recv().is_err());

        // node 2 restarts and re-registers: a fresh AddNode for the connected neighbor re-dials
        // Control and Default to the new process and reports readiness again
        remote_server.abort();
        let restarted_processors =
            ProcessorHandle::new(transport_test_config(TBP_TEST_REMOTE_NODE, true));
        let (restarted_addr, restarted_server) = spawn_remote_transport_server(
            transport_test_config(TBP_TEST_REMOTE_NODE, true),
            restarted_processors.clone(),
        )
        .await;
        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                remote_addr: restarted_addr,
            })
            .await;
        assert_eq!(
            expect_topology_ready(&mut northbridge),
            vec![TBP_TEST_REMOTE_NODE]
        );
        assert_eq!(receiver.expected_neighbor_count, 1);
        assert_eq!(receiver.connected_neighbor_count, 1);
        assert_eq!(
            local_processors.transport_registry().reset_count(),
            2,
            "both the control and the data transport are replaced"
        );
        assert_eq!(
            wait_for_registered_scopes(&restarted_processors, &remote_expected).await,
            remote_expected
        );
        assert_eq!(
            local_processors.transport_registry().registered_scopes(),
            local_expected
        );
        restarted_server.abort();
        ws_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn install_routes_refreshes_the_tbp_control_next_hops() {
        let config = transport_test_config(TBP_TEST_LOCAL_NODE, true);
        let processors = ProcessorHandle::new(config.clone());
        let tbp = processors
            .transport_registry()
            .tbp()
            .cloned()
            .expect("TBP context");
        let lossless_runtime = LosslessRuntimeHandle::new(
            processors.clone(),
            config.lossless_runtime_config.clone(),
            Some(tbp.services()),
        );
        let (mut receiver, ws_task, _northbridge) =
            test_receiver(config, processors.clone(), lossless_runtime).await;

        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes {
                routes: vec![nextmini_messages::RoutingTableEntry {
                    route_id: 1,
                    next_hops: vec![TBP_TEST_REMOTE_NODE],
                    src_node_id: TBP_TEST_LOCAL_NODE,
                    dst_node_id: 3,
                    forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
                }],
            })
            .await;
        assert_eq!(
            tbp.control_plane().routed_next_hop(3),
            Some(TBP_TEST_REMOTE_NODE)
        );

        // a reinstall replaces the snapshot
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes: Vec::new() })
            .await;
        assert_eq!(tbp.control_plane().routed_next_hop(3), None);
        ws_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn failed_neighbor_dial_is_retried_until_the_peer_comes_up() {
        let mut local_config = transport_test_config(TBP_TEST_LOCAL_NODE, true);
        local_config.tcp_connect_retry = crate::node::config::TcpConnectRetry {
            max_attempts: 2,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
            connect_timeout: Duration::from_millis(200),
        };
        let local_processors = ProcessorHandle::new(local_config.clone());
        let lossless_runtime = LosslessRuntimeHandle::new(
            local_processors.clone(),
            local_config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, ws_task, mut northbridge) = test_receiver(
            local_config.clone(),
            local_processors.clone(),
            lossless_runtime,
        )
        .await;
        receiver.dial_retry_initial_delay = Duration::from_millis(50);
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes: Vec::new() })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: Vec::new(),
            })
            .await;
        assert_eq!(expect_topology_ready(&mut northbridge), Vec::<usize>::new());

        // the peer's listener is not up yet: reserve its port and close it
        let peer_addr = {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("reserve peer port");
            listener.local_addr().expect("peer address").to_string()
        };
        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                remote_addr: peer_addr.clone(),
            })
            .await;
        assert!(receiver.connected_scopes.is_empty());
        assert_eq!(receiver.expected_neighbor_count, 1);
        assert_eq!(receiver.connected_neighbor_count, 0);
        assert!(
            northbridge.try_recv().is_err(),
            "no readiness without the link"
        );

        // one scheduled re-dial still fails while the peer is down
        let event = timeout(Duration::from_secs(1), receiver.local_event_receiver.recv())
            .await
            .expect("a re-dial should be scheduled")
            .expect("local event channel open");
        receiver.handle_local_event(event).await;
        assert!(receiver.connected_scopes.is_empty());

        // the peer comes up; the next scheduled re-dial connects Control and Default
        let remote_processors =
            ProcessorHandle::new(transport_test_config(TBP_TEST_REMOTE_NODE, true));
        let (_, remote_server) = spawn_remote_transport_server_at(
            transport_test_config(TBP_TEST_REMOTE_NODE, true),
            remote_processors.clone(),
            &peer_addr,
        )
        .await;
        let event = timeout(Duration::from_secs(1), receiver.local_event_receiver.recv())
            .await
            .expect("another re-dial should be scheduled")
            .expect("local event channel open");
        receiver.handle_local_event(event).await;

        assert_eq!(
            expect_topology_ready(&mut northbridge),
            vec![TBP_TEST_REMOTE_NODE]
        );
        assert_eq!(receiver.connected_neighbor_count, 1);
        let remote_expected = vec![
            ScopedNode::new(TBP_TEST_LOCAL_NODE, TransportScope::Default),
            ScopedNode::new(TBP_TEST_LOCAL_NODE, TransportScope::Control),
        ];
        assert_eq!(
            wait_for_registered_scopes(&remote_processors, &remote_expected).await,
            remote_expected
        );

        remote_server.abort();
        ws_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tbp_edges_are_registered_on_both_sides_and_carry_legacy_traffic() {
        use crate::node::NodeIdExt;
        use crate::node::processor::ProcessorPacket;

        let local_config = transport_test_config(TBP_TEST_LOCAL_NODE, true);
        let remote_config = transport_test_config(TBP_TEST_REMOTE_NODE, true);
        let local_processors = ProcessorHandle::new(local_config.clone());
        // the remote hands every received packet to the test instead of processor workers
        let (remote_processors, mut remote_packets) =
            ProcessorHandle::new_sequential_stub_for_test(remote_config.clone());
        let (remote_addr, remote_server) =
            spawn_remote_transport_server(remote_config, remote_processors.clone()).await;
        let lossless_runtime = LosslessRuntimeHandle::new(
            local_processors.clone(),
            local_config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, ws_task, _northbridge) = test_receiver(
            local_config.clone(),
            local_processors.clone(),
            lossless_runtime,
        )
        .await;

        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes {
                routes: vec![nextmini_messages::RoutingTableEntry {
                    route_id: 1,
                    next_hops: vec![TBP_TEST_REMOTE_NODE],
                    src_node_id: TBP_TEST_LOCAL_NODE,
                    dst_node_id: TBP_TEST_REMOTE_NODE,
                    forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
                }],
            })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                remote_addr,
            })
            .await;

        // both sides register their data and control sockets as edge transports
        let local_edges = local_processors.transport_registry().edges();
        let data_edge = local_edges
            .data_edge(TBP_TEST_REMOTE_NODE)
            .expect("local data edge");
        assert_eq!(data_edge.scope(), TransportScope::Default);
        assert_eq!(
            local_edges
                .control_edge(TBP_TEST_REMOTE_NODE)
                .expect("local control edge")
                .scope(),
            TransportScope::Control
        );
        assert_eq!(local_edges.data_edges_snapshot().len(), 1);
        assert!(data_edge.load().fd() >= 0);
        let remote_edges = remote_processors.transport_registry().edges();
        timeout(Duration::from_secs(1), async {
            while remote_edges.data_edge(TBP_TEST_LOCAL_NODE).is_none()
                || remote_edges.control_edge(TBP_TEST_LOCAL_NODE).is_none()
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("remote data and control edges should be registered");

        // legacy traffic: processor -> fan-out -> scheduler -> edge legacy queue -> socket
        let src_ip =
            TBP_TEST_LOCAL_NODE.ip_addr(local_config.virtual_base_addr, local_config.local_netmask);
        let dst_ip = TBP_TEST_REMOTE_NODE
            .ip_addr(local_config.virtual_base_addr, local_config.local_netmask);
        let packet =
            Packet::build_ipv4_tcp_packet(src_ip, 40_000, dst_ip, 50_000, b"legacy over edge");
        // the AddNode broadcast that installs the fan-out dispatcher is applied asynchronously by
        // the processor workers; wait for them before routing the first packet
        local_processors.sync_workers().await;
        local_processors.process_packet(packet.clone()).await;
        let received = timeout(Duration::from_secs(1), remote_packets.recv())
            .await
            .expect("legacy packet should cross the edge transport")
            .expect("remote packet channel open");
        let ProcessorPacket::ProcessPacket(received) = received else {
            panic!("expected a forwarded packet");
        };
        assert_eq!(received.bytes(), packet.bytes());
        assert_eq!(
            data_edge
                .load()
                .queued_tbp_symbols
                .load(std::sync::atomic::Ordering::Acquire),
            0,
            "legacy traffic must never count as TBP symbols"
        );

        remote_server.abort();
        ws_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn legacy_neighbor_keeps_default_and_tree_sockets_without_control() {
        let local_config = transport_test_config(TBP_TEST_LOCAL_NODE, false);
        let remote_config = transport_test_config(TBP_TEST_REMOTE_NODE, false);
        let local_processors = ProcessorHandle::new(local_config.clone());
        let remote_processors = ProcessorHandle::new(remote_config.clone());
        let (remote_addr, remote_server) =
            spawn_remote_transport_server(remote_config, remote_processors.clone()).await;
        let lossless_runtime = LosslessRuntimeHandle::new(
            local_processors.clone(),
            local_config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, ws_task, _northbridge) = test_receiver(
            local_config.clone(),
            local_processors.clone(),
            lossless_runtime,
        )
        .await;

        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                remote_addr,
            })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                group_id: TBP_TEST_GROUP_ID,
                src_node_id: TBP_TEST_LOCAL_NODE,
                routes: tree_route_to_remote(),
                tree_topologies: Vec::new(),
            })
            .await;

        let local_expected = vec![
            ScopedNode::new(TBP_TEST_REMOTE_NODE, TransportScope::Default),
            ScopedNode::new(TBP_TEST_REMOTE_NODE, TransportScope::Tree(0)),
        ];
        let remote_expected = vec![
            ScopedNode::new(TBP_TEST_LOCAL_NODE, TransportScope::Default),
            ScopedNode::new(TBP_TEST_LOCAL_NODE, TransportScope::Tree(0)),
        ];
        assert_eq!(
            local_processors.transport_registry().registered_scopes(),
            local_expected
        );
        assert_eq!(
            wait_for_registered_scopes(&remote_processors, &remote_expected).await,
            remote_expected
        );

        remote_server.abort();
        ws_task.abort();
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
        let lossless_runtime = LosslessRuntimeHandle::new(
            processors.clone(),
            config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, server_task, _northbridge) =
            test_receiver(config.clone(), processors.clone(), lossless_runtime.clone()).await;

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
            route_id: GROUP_ID * MULTITREE_STRIDE,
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
                group_id: GROUP_ID,
                src_node_id: SOURCE_NODE_ID,
                routes: routes.clone(),
                tree_topologies: Vec::new(),
            })
            .await;

        sleep(LOSSLESS_GROUP_ROUTE_QUIET_PERIOD + Duration::from_millis(20)).await;
        let initial_ready_event = receiver
            .local_event_receiver
            .recv()
            .await
            .expect("initial route quiet-period event");
        receiver.handle_local_event(initial_ready_event).await;
        assert!(receiver.lossless_topology_ready);

        let parked_packet = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            config.user_space_address,
            45000,
            group_ip,
            46000,
            Some(LosslessTransportMeta {
                session_id: SESSION_ID,
                tree_id: Some(0),
            }),
            b"park",
        );
        for _ in 0..4 {
            processors.process_packet(parked_packet.clone()).await;
        }

        let baseline_nonce = processors.sync_snapshot_for_test().0;
        let update_task = tokio::spawn(async move {
            receiver
                .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                    group_id: GROUP_ID,
                    src_node_id: SOURCE_NODE_ID,
                    routes,
                    tree_topologies: Vec::new(),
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
                session: SessionConfig {
                    session_id: SESSION_ID,
                    block_size: 16,
                },
                route: TransportRoute {
                    src_ip: config.user_space_address,
                    dst_ip: group_ip,
                    src_port: 45000,
                    dst_port: 46000,
                },
                pacing: None,
                receiver_ids: vec![RECEIVER_NODE_ID],
                total_bytes: 16,
                source_buffer: Bytes::from_static(b"abcdefghijklmnop"),
                ready_grace_ms: 1_000,
                peer_report_timeout_ms: 1_000,
                tbp: None,
                use_tbp: None,
                group_id: None,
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
        let SchedulerReaderMessage::InboundPacket(manifest) = manifest;
        assert!(matches!(
            manifest
                .tcp_payload()
                .and_then(lossless_session::decode_control),
            Some((_, LosslessSessionControl::Manifest { .. }))
        ));

        session.abort();
        assert!(matches!(
            timeout(Duration::from_secs(1), session.wait()).await,
            Ok(crate::node::session::api::SessionOutcome::Aborted)
        ));
        server_task.abort();
    }

    /// The controller's `TopologyReady` opens the TBP sender gate at once, with group
    /// routes still missing and no quiet period; only legacy senders wait for the group gate,
    /// and later group directory or route changes never close the TBP gate.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn topology_ready_opens_the_tbp_gate_without_group_routes() {
        let config = LocalConfig {
            node_id: 1,
            num_packet_processors: 2,
            ..Default::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        let lossless_runtime = LosslessRuntimeHandle::new(
            processors.clone(),
            config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, server_task, _northbridge) =
            test_receiver(config, processors, lossless_runtime.clone()).await;
        let directory = vec![GroupDirectoryEntry {
            group_id: 1,
            group_ip: Ipv4Addr::new(239, 1, 1, 1),
        }];
        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes { routes: Vec::new() })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: directory.clone(),
            })
            .await;
        receiver
            .process_control_msg(ControllerToDataplane::TopologyReady)
            .await;
        let snapshot = lossless_runtime.snapshot_for_test().await;
        assert!(snapshot.controller_topology_ready, "TBP gate open at once");
        assert!(
            !snapshot.legacy_group_topology_ready,
            "legacy gate waits for every group's routes"
        );

        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupRoutes {
                group_id: 1,
                src_node_id: 1,
                routes: Vec::new(),
                tree_topologies: Vec::new(),
            })
            .await;
        let quiet = timeout(
            LOSSLESS_GROUP_ROUTE_QUIET_PERIOD + Duration::from_secs(1),
            receiver.local_event_receiver.recv(),
        )
        .await
        .expect("route quiet-period event")
        .expect("local event channel open");
        receiver.handle_local_event(quiet).await;
        let snapshot = lossless_runtime.snapshot_for_test().await;
        assert!(snapshot.controller_topology_ready);
        assert!(snapshot.legacy_group_topology_ready);

        // a new group closes only the legacy gate
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory { groups: directory })
            .await;
        let snapshot = lossless_runtime.snapshot_for_test().await;
        assert!(snapshot.controller_topology_ready);
        assert!(!snapshot.legacy_group_topology_ready);
        server_task.abort();
    }

    /// Only a closed `Default` data edge to a neighbor this node dials (the lower id)
    /// is re-dialed. `Replaced` (every re-registration, this node's own re-dials included),
    /// `Tree` scopes and neighbors that dial this node never trigger a re-dial.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn closed_data_edges_are_redialed_but_replaced_ones_never_are() {
        let local_config = transport_test_config(TBP_TEST_LOCAL_NODE, true);
        let remote_config = transport_test_config(TBP_TEST_REMOTE_NODE, true);
        let local_processors = ProcessorHandle::new(local_config.clone());
        let remote_processors = ProcessorHandle::new(remote_config.clone());
        let (remote_addr, remote_server) =
            spawn_remote_transport_server(remote_config, remote_processors.clone()).await;
        let lossless_runtime = LosslessRuntimeHandle::new(
            local_processors.clone(),
            local_config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, ws_task, _northbridge) = test_receiver(
            local_config.clone(),
            local_processors.clone(),
            lossless_runtime,
        )
        .await;
        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                remote_addr,
            })
            .await;
        assert_eq!(receiver.connected_neighbor_count, 1);
        let connected = receiver.connected_scopes.clone();
        let no_event = |receiver: &mut ControllerToDataplaneReceiver| {
            assert!(
                receiver.local_event_receiver.try_recv().is_err(),
                "no re-dial scheduled"
            );
        };
        let reset = |scope, reason| TransportResetEvent {
            scoped_node: ScopedNode::new(TBP_TEST_REMOTE_NODE, scope),
            epoch: 2,
            reason,
        };

        // Replaced: nothing changes and nothing is re-dialed
        receiver.on_transport_reset(reset(
            TransportScope::Default,
            TransportResetReason::Replaced,
        ));
        sleep(RESET_REDIAL_INITIAL_DELAY * 3).await;
        no_event(&mut receiver);
        assert_eq!(receiver.connected_scopes, connected);
        assert_eq!(receiver.connected_neighbor_count, 1);

        // a closed Tree scope is forgotten but not re-dialed as a neighbor
        receiver
            .connected_scopes
            .insert((TBP_TEST_REMOTE_NODE, TransportScope::Tree(0)));
        receiver.on_transport_reset(reset(
            TransportScope::Tree(0),
            TransportResetReason::EdgeClosed,
        ));
        assert_eq!(receiver.connected_scopes, connected);
        // neighbors with a lower id dial this node
        receiver.on_transport_reset(TransportResetEvent {
            scoped_node: ScopedNode::new(0, TransportScope::Default),
            epoch: 1,
            reason: TransportResetReason::EdgeClosed,
        });
        sleep(RESET_REDIAL_INITIAL_DELAY * 3).await;
        no_event(&mut receiver);
        assert_eq!(receiver.connected_neighbor_count, 1);

        // a closed Default edge, as reported by the transport registry
        local_processors
            .transport_registry()
            .report_edge_closed(ScopedNode::new(
                TBP_TEST_REMOTE_NODE,
                TransportScope::Default,
            ));
        let event = timeout(Duration::from_secs(1), receiver.transport_resets.recv())
            .await
            .expect("the receiver is subscribed to transport resets")
            .expect("reset channel open");
        assert_eq!(event.reason, TransportResetReason::EdgeClosed);
        receiver.on_transport_reset(event);
        assert_eq!(receiver.connected_neighbor_count, 0);
        assert!(!receiver.dialed_neighbors.contains(&TBP_TEST_REMOTE_NODE));
        assert!(
            !receiver
                .connected_scopes
                .contains(&(TBP_TEST_REMOTE_NODE, TransportScope::Default))
        );
        let redial = timeout(Duration::from_secs(1), receiver.local_event_receiver.recv())
            .await
            .expect("a re-dial is scheduled")
            .expect("local event channel open");
        assert!(matches!(
            redial,
            ControllerLocalEvent::RedialAfterReset {
                remote_node_id: TBP_TEST_REMOTE_NODE,
                attempt: 0,
                ..
            }
        ));
        receiver.handle_local_event(redial).await;
        assert_eq!(receiver.connected_neighbor_count, 1);
        assert!(receiver.dialed_neighbors.contains(&TBP_TEST_REMOTE_NODE));
        assert!(
            receiver
                .connected_scopes
                .contains(&(TBP_TEST_REMOTE_NODE, TransportScope::Default))
        );
        // the re-dial registered a new Default transport: the resulting Replaced is ignored
        let mut replaced = None;
        while let Ok(Ok(event)) =
            timeout(Duration::from_millis(200), receiver.transport_resets.recv()).await
        {
            if event.reason == TransportResetReason::Replaced {
                replaced = Some(event);
            }
            receiver.on_transport_reset(event);
        }
        assert!(replaced.is_some(), "the re-dial replaced the old transport");
        sleep(RESET_REDIAL_INITIAL_DELAY * 3).await;
        no_event(&mut receiver);
        assert_eq!(receiver.connected_neighbor_count, 1);

        remote_server.abort();
        ws_task.abort();
    }

    /// `InstallGroupRoutes` caches its tree topologies per `(group, source)` (replacing the
    /// previous install; an empty list forgets it) and `InstallGroupDirectory` prunes the
    /// entries of every group that left the directory.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn group_route_installs_cache_trees_and_directory_updates_prune_them() {
        let config = LocalConfig {
            node_id: 1,
            num_packet_processors: 2,
            ..Default::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        let lossless_runtime = LosslessRuntimeHandle::new(
            processors.clone(),
            config.lossless_runtime_config.clone(),
            None,
        );
        let (mut receiver, server_task, _northbridge) =
            test_receiver(config, processors, lossless_runtime).await;
        let controller = receiver.controller.clone();
        let trees = |src: u32| {
            vec![
                GroupTreeEdges {
                    tree_id: 0,
                    edges: vec![(src, 2), (2, 3)],
                },
                GroupTreeEdges {
                    tree_id: 5,
                    edges: vec![(src, 3), (3, 2)],
                },
            ]
        };
        let directory = |groups: &[GroupId]| {
            groups
                .iter()
                .map(|&group_id| GroupDirectoryEntry {
                    group_id,
                    group_ip: Ipv4Addr::new(239, 1, 1, group_id as u8),
                })
                .collect::<Vec<_>>()
        };
        let install_routes = |group_id: GroupId, src_node_id: NodeId, tree_topologies| {
            ControllerToDataplane::InstallGroupRoutes {
                group_id,
                src_node_id,
                routes: Vec::new(),
                tree_topologies,
            }
        };

        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: directory(&[1, 2]),
            })
            .await;
        for (group_id, src_node_id) in [(1, 1), (2, 1), (2, 4)] {
            receiver
                .process_control_msg(install_routes(
                    group_id,
                    src_node_id,
                    trees(src_node_id as u32),
                ))
                .await;
        }
        assert_eq!(controller.group_tree_topologies(1, 1), Some(trees(1)));
        assert_eq!(controller.group_tree_topologies(2, 1), Some(trees(1)));
        assert_eq!(controller.group_tree_topologies(2, 4), Some(trees(4)));
        assert_eq!(controller.group_tree_topologies(1, 4), None);
        assert_eq!(controller.group_tree_topologies(3, 1), None);

        // a later install replaces the trees; an install without trees forgets them
        let replaced = vec![GroupTreeEdges {
            tree_id: 7,
            edges: vec![(1, 3)],
        }];
        receiver
            .process_control_msg(install_routes(1, 1, replaced.clone()))
            .await;
        assert_eq!(controller.group_tree_topologies(1, 1), Some(replaced));
        receiver
            .process_control_msg(install_routes(2, 1, Vec::new()))
            .await;
        assert_eq!(controller.group_tree_topologies(2, 1), None);
        assert_eq!(controller.group_tree_topologies(2, 4), Some(trees(4)));

        // group 1 leaves the directory: its trees go, group 2's stay
        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: directory(&[2]),
            })
            .await;
        assert_eq!(controller.group_tree_topologies(1, 1), None);
        assert_eq!(controller.group_tree_topologies(2, 4), Some(trees(4)));

        receiver
            .process_control_msg(ControllerToDataplane::InstallGroupDirectory {
                groups: Vec::new(),
            })
            .await;
        assert_eq!(controller.group_tree_topologies(2, 4), None);
        server_task.abort();
    }
}
