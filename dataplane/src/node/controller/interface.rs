use std::collections::{HashMap, HashSet};

use futures_util::{StreamExt, stream::FuturesUnordered};
#[cfg(feature = "python-extension")]
use tokio::sync::watch;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Duration, Instant, timeout_at};
use tokio_util::task::AbortOnDropHandle;
use tracing::{error, info, warn};

use nextmini_messages::{
    ControllerToDataplane, DataplaneToController, Flow, FlowTransport, GroupDirectoryEntry,
    GroupRoutingTableEntry, Protocol, RoutingTableEntry, TunnelPeer,
};

use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::lossless_unicast::LosslessUnicastFlowManager;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::flow::UserSpaceFlows;
use crate::node::header::{CONTROL, Header, PROBE};
use crate::node::home::Home;
use crate::node::network::neighbor::Neighbor;
use crate::node::network::quic;
use crate::node::network::tcp_max::TcpMaxClient;
use crate::node::network::wireguard::owner::{self, Tunnel, Update};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
#[cfg(feature = "python-extension")]
use crate::node::python::interface::{PythonEvent, PythonInterfaceHandle};

#[path = "connection.rs"]
mod connection;

const LOSSLESS_GROUP_ROUTE_QUIET_PERIOD: Duration = Duration::from_millis(500);
const FIRST_LINK_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct ControllerInterfaceHandle {
    pub config: LocalConfig,
    pub processors: ProcessorHandle,
    northbridge_sender: mpsc::UnboundedSender<DataplaneToController>,
    #[cfg(feature = "python-extension")]
    python_interface: watch::Sender<Option<PythonInterfaceHandle>>,
}

/// The handle for the controller interface, which allows sending messages to the controller.
impl ControllerInterfaceHandle {
    pub async fn new(
        config: LocalConfig,
    ) -> Result<
        (
            Self,
            ControllerReporterHandle,
            FlowStatsReporterHandle,
            Option<(Tunnel, AbortOnDropHandle<()>)>,
        ),
        String,
    > {
        // creates an unbounded channel, the 'northbridge', for sending messages to the controller
        let (northbridge_sender, northbridge_receiver) = mpsc::unbounded_channel();

        let (config, events, secret) = connection::start(config, northbridge_receiver).await?;
        let processors = ProcessorHandle::new(config.clone());

        let controller_interface = Self {
            config: config.clone(),
            processors: processors.clone(),
            northbridge_sender,
            #[cfg(feature = "python-extension")]
            python_interface: watch::channel(None).0,
        };

        let reporter = ControllerReporterHandle::new(
            controller_interface.clone(),
            config.metrics_collection_interval,
        );

        let sockets = secret.as_ref().map(|_| owner::bind(&config)).transpose()?;
        quic::check_side_ports(&config)?;
        let links = match secret.zip(sockets) {
            Some((secret, sockets)) => {
                let (config, processors) = (config.clone(), processors.clone());
                // macOS carried a quarter more on the node's workers than on one thread.
                let home = if cfg!(target_os = "linux") {
                    Home::start_until("wireguard", std::future::pending())
                        .map_err(|e| format!("cannot start the WireGuard thread: {e}"))?
                } else {
                    Home::workers()
                };
                let reporter = reporter.clone();
                let links = owner::start(home, config, secret, sockets, processors, reporter)?;
                Some(links)
            }
            None => None,
        };

        let flowstats_reporter =
            FlowStatsReporterHandle::new(controller_interface.clone(), config.clone());

        // passes flowstats reporter to routing table for automatic route assignment reporting
        processors
            .set_flowstats_reporter(flowstats_reporter.clone(), reporter.clone())
            .await;

        // creates a TCP max client for the processor to use
        let tcp_max_client =
            TcpMaxClient::new(config.clone(), processors.clone(), reporter.clone());
        processors.connect_tcp_max_client(tcp_max_client).await;

        let mut receiver = ControllerToDataplaneReceiver::new(
            controller_interface.clone(),
            reporter.clone(),
            flowstats_reporter.clone(),
        );
        receiver.tunnel = links.as_ref().map(|(tunnel, _)| tunnel.clone());
        tokio::spawn(receiver.run(events));

        Ok((controller_interface, reporter, flowstats_reporter, links))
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
    /// The task with the WireGuard links, and on the entry with the Tailscale clients. Other
    /// links are dialed from here.
    tunnel: Option<Tunnel>,
    /// The app can lose the entry's key while the controller restarts.
    renew_clients: bool,
    /// One task for each neighbor that this node has to dial.
    links: HashMap<usize, AbortOnDropHandle<()>>,
    /// Flows start once every node is ready, so the report and the start wait for these links.
    /// A neighbor that has gone again must not hold them up for longer than the deadline.
    first_links: FuturesUnordered<oneshot::Receiver<()>>,
    first_links_deadline: Instant,
    /// The controller's signal, until the links above are there.
    start_signal: bool,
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
    ) -> Self {
        let config = controller.config.clone();
        let processors = controller.processors.clone();
        let user_space_client =
            UserSpaceFlows::new(config.clone(), processors.clone(), flowstats.clone());
        let lossless_unicast =
            LosslessUnicastFlowManager::new(config.clone(), processors.clone(), flowstats);
        let (local_event_sender, local_event_receiver) = mpsc::unbounded_channel();
        Self {
            #[cfg(feature = "python-extension")]
            python_interface: controller.python_interface.subscribe(),
            controller,
            config,
            processors,
            reporter,
            user_space_client,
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
            tunnel: None,
            renew_clients: false,
            links: HashMap::new(),
            first_links: FuturesUnordered::new(),
            first_links_deadline: Instant::now(),
            start_signal: false,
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
                () = all_or_late(&mut self.first_links, self.first_links_deadline),
                    if !self.first_links.is_empty() => self.first_links_ended().await,
            }
        }
    }

    /// The links are there or given up. From here on, the node can report and start.
    async fn first_links_ended(&mut self) {
        self.maybe_send_local_topology_ready().await;
        if std::mem::take(&mut self.start_signal) {
            self.topology_ready = true;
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
        }
        if self.topology_ready {
            self.flush_pending_tcp_flows();
            self.maybe_activate_lossless_topology().await;
        }
        if self.lossless_topology_ready {
            self.flush_pending_lossless_flows().await;
        }
    }

    fn new_connection(&mut self) {
        self.renew_clients = true;
        self.routes_installed = false;
        self.group_directory_installed = false;
        self.local_topology_ready_sent = false;
        self.replayed_groups = self.group_routes.keys().copied().collect();
    }

    async fn process_control_msg(&mut self, msg: ControllerToDataplane) {
        match msg {
            ControllerToDataplane::AddNode {
                remote_node_id,
                remote_addr,
                tunnel,
            } => {
                if self.config.protocol == Protocol::WireGuard {
                    let address = Some(remote_addr.as_str());
                    self.set_tunnel_peer(remote_node_id, tunnel, address).await;
                    if self.config.uses_quic() {
                        self.set_node_address(remote_node_id, remote_addr).await;
                    }
                    return;
                }
                let known = self.neighbor_addrs.get(&remote_node_id);
                let moved = known.is_some_and(|known| known != &remote_addr);
                self.set_node_address(remote_node_id, remote_addr.clone())
                    .await;
                self.ensure_connection(remote_node_id, remote_addr, moved);
            }

            ControllerToDataplane::AddNodeAddress {
                remote_node_id,
                remote_addr,
                tunnel,
            } => match self.config.protocol {
                Protocol::WireGuard => self.set_tunnel_peer(remote_node_id, tunnel, None).await,
                _ => self.set_node_address(remote_node_id, remote_addr).await,
            },

            ControllerToDataplane::SetClients { clients, access } => match &self.tunnel {
                Some(tunnel) => {
                    tunnel
                        .update(Update::Clients(
                            clients,
                            access,
                            std::mem::take(&mut self.renew_clients),
                        ))
                        .await
                }
                None => error!("Ignored Tailscale clients, because this node is not the entry"),
            },

            ControllerToDataplane::SetExits { exits } => {
                if self.config.allow_exit {
                    self.processors.set_exit_ranges(exits.private.clone());
                }
                if let Some(tunnel) = &self.tunnel {
                    tunnel.update(Update::Exits(exits)).await;
                }
            }

            ControllerToDataplane::SetRelay { servers } => match &self.tunnel {
                Some(tunnel) => tunnel.update(Update::Relay(servers)).await,
                None => error!("Ignored a Tailscale relay, because this node is not the entry"),
            },

            ControllerToDataplane::SetLinkRate { node_id, spec } => {
                info!(
                    "The link rate from node {} to node {} is now set to {} bytes/second, with a bucket size of {} bytes.",
                    self.config.node_id, node_id, spec.rate, spec.bucket_size,
                );

                self.processors.limit_rate(node_id, spec).await;
            }

            ControllerToDataplane::InstallRoutes { routes } => {
                // Reinstalling the same table would discard the route pins of running flows.
                if self.routes.as_ref() != Some(&routes) {
                    self.processors.update_routing_table(routes.clone()).await;
                    self.processors.sync_workers().await;
                    if let Some(tunnel) = &self.tunnel {
                        tunnel.update(Update::Routes(routes.clone())).await;
                    }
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
                    if self.topology_ready && self.first_links.is_empty() {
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
                    if self.lossless_topology_ready && self.first_links.is_empty() {
                        info!(
                            "Adding {} lossless unicast flows to node {}.",
                            lossless_flows.len(),
                            self.config.node_id
                        );
                        self.lossless_unicast.add_flows(lossless_flows).await;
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

                self.start_signal = true;
                if self.first_links.is_empty() {
                    self.first_links_ended().await;
                }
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

            ControllerToDataplane::GroupRefused { call, reason } => {
                warn!(node_id = self.config.node_id, %call, reason, "The controller refused a group call");
                #[cfg(feature = "python-extension")]
                if let Some(py_if) = self.python_handle() {
                    py_if
                        .publish_event(PythonEvent::GroupRefused { call, reason })
                        .await;
                }
            }

            ControllerToDataplane::InstallGroupDirectory { groups } => {
                if self.directory.as_ref() != Some(&groups) {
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
            } => {
                // Only the first update can be the snapshot. Later updates
                // complete live Python calls even when their routes are equal.
                if self.replayed_groups.remove(&group_id)
                    && self
                        .group_routes
                        .get(&group_id)
                        .is_some_and(|(src, prior)| *src == src_node_id && prior == &routes)
                {
                    return;
                }
                self.deactivate_lossless_topology();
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

    /// The connector needs the port for transfers even on a network without a max port.
    /// All nodes use the same max port, and beside WireGuard links the same transfer port.
    async fn set_node_address(&mut self, remote_node_id: usize, remote_addr: String) {
        if let Some(previous) = self.neighbor_addrs.get(&remote_node_id) {
            if previous != &remote_addr {
                self.links.remove(&remote_node_id);
            } else if !self.config.uses_quic() {
                return;
            }
            // A restarted flow peer can have exactly the same address.
        }
        if let Some((host, _)) = remote_addr.rsplit_once(':') {
            let max_addr = format!("{host}:{}", self.config.max_server_port);
            let transfer_addr = match self.config.protocol {
                Protocol::WireGuard => format!("{host}:{}", self.config.transfer_port),
                _ => remote_addr.clone(),
            };
            self.processors
                .add_node_address(remote_node_id, max_addr, transfer_addr)
                .await;
        }
        self.neighbor_addrs.insert(remote_node_id, remote_addr);
    }

    /// The controller names an address only for a neighbour. The others are behind relays.
    async fn set_tunnel_peer(&self, id: usize, peer: Option<TunnelPeer>, address: Option<&str>) {
        let update = peer.and_then(|peer| Update::peer(id, peer, address));
        match (&self.tunnel, update) {
            (Some(tunnel), Some(update)) => tunnel.update(update).await,
            _ => error!(
                node_id = id,
                "Ignored a node without a WireGuard key or address"
            ),
        }
    }

    fn ensure_connection(&mut self, id: usize, address: String, moved: bool) {
        if self.links.contains_key(&id) {
            return;
        }
        let neighbor = Neighbor {
            config: self.config.clone(),
            id,
            address,
            processors: self.processors.clone(),
            reporter: self.reporter.clone(),
        };
        let (task, connected) = neighbor.keep(moved);
        self.links.insert(id, task);
        if self.first_links.is_empty() {
            self.first_links_deadline = Instant::now() + FIRST_LINK_TIMEOUT;
        }
        self.first_links.push(connected);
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
            packet.envelope = crate::node::packet::Envelope::Link(header);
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

        if !self.routes_installed || !self.group_directory_installed || !self.first_links.is_empty()
        {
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

    async fn flush_pending_lossless_flows(&mut self) {
        if !self.pending_lossless_flows.is_empty() && self.first_links.is_empty() {
            let pending = std::mem::take(&mut self.pending_lossless_flows);

            info!(
                "Lossless topology ready on node {}; starting {} deferred lossless unicast flows.",
                self.config.node_id,
                pending.len()
            );

            self.lossless_unicast.add_flows(pending).await;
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
            "Lossless topology ready on node {}; enabling flows.",
            self.config.node_id
        );
        self.flush_pending_lossless_flows().await;
    }

    fn deactivate_lossless_topology(&mut self) {
        if !self.lossless_topology_ready {
            return;
        }

        self.lossless_topology_ready = false;
        info!(
            node_id = self.config.node_id,
            "Lossless topology changed; deferring new flows until worker route sync completes"
        );
    }

    #[cfg(feature = "python-extension")]
    fn python_handle(&self) -> Option<PythonInterfaceHandle> {
        self.python_interface.borrow().clone()
    }
}

/// Ends with an empty list, after the last link or at the deadline.
async fn all_or_late(links: &mut FuturesUnordered<oneshot::Receiver<()>>, deadline: Instant) {
    let _ = timeout_at(deadline, async { while links.next().await.is_some() {} }).await;
    links.clear();
}

fn controller_msg_name(msg: &ControllerToDataplane) -> &'static str {
    match msg {
        ControllerToDataplane::StartUp { .. } => "StartUp",
        ControllerToDataplane::AddNode { .. } => "AddNode",
        ControllerToDataplane::AddNodeAddress { .. } => "AddNodeAddress",
        ControllerToDataplane::SetClients { .. } => "SetClients",
        ControllerToDataplane::SetExits { .. } => "SetExits",
        ControllerToDataplane::SetRelay { .. } => "SetRelay",
        ControllerToDataplane::SetLinkRate { .. } => "SetLinkRate",
        ControllerToDataplane::InstallRoutes { .. } => "InstallRoutes",
        ControllerToDataplane::AddFlows { .. } => "AddFlows",
        ControllerToDataplane::TopologyReady => "TopologyReady",
        ControllerToDataplane::GroupCreated { .. } => "GroupCreated",
        ControllerToDataplane::GroupRefused { .. } => "GroupRefused",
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
                config,
                processors,
                northbridge_sender,
                #[cfg(feature = "python-extension")]
                python_interface: watch::channel(None).0,
            },
            northbridge_receiver,
        )
    }

    /// Carries out one message of the controller as a node with this tunnel does.
    pub(crate) async fn receive(tunnel: Tunnel, message: ControllerToDataplane) {
        let (controller, _messages) = Self::test_handle();
        let reporter = ControllerReporterHandle::new(controller.clone(), 3600);
        let config = controller.config.clone();
        let flowstats = FlowStatsReporterHandle::new(controller.clone(), config);
        let mut receiver = ControllerToDataplaneReceiver::new(controller, reporter, flowstats);
        receiver.tunnel = Some(tunnel);
        receiver.process_control_msg(message).await;
    }
}

#[cfg(test)]
mod tests {
    use crate::node::processor::ProcessorMessage;
    use std::net::Ipv4Addr;

    use nextmini_messages::GroupDirectoryEntry;
    use tokio::net::TcpListener;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::node::network::interface::NetworkInterfaceHandle;
    use crate::node::packet::Packet;
    use crate::node::scheduler::sched::SchedulerHandle;

    fn test_receiver(
        config: LocalConfig,
        processors: ProcessorHandle,
    ) -> ControllerToDataplaneReceiver {
        let controller = ControllerInterfaceHandle {
            config: config.clone(),
            processors,
            northbridge_sender: mpsc::unbounded_channel().0,
            #[cfg(feature = "python-extension")]
            python_interface: watch::channel(None).0,
        };
        let reporter = ControllerReporterHandle::new(controller.clone(), 3600);
        let flowstats = FlowStatsReporterHandle::new(controller.clone(), config);
        ControllerToDataplaneReceiver::new(controller, reporter, flowstats)
    }

    fn state() -> ControllerToDataplaneReceiver {
        let config = LocalConfig {
            node_id: 1,
            num_packet_processors: 1,
            local_address: Ipv4Addr::new(10, 0, 0, 1),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        test_receiver(config, processors)
    }

    #[tokio::test]
    async fn a_reconnected_controller_waits_for_the_first_client_list_to_renew_sessions() {
        let mut receiver = state();
        receiver.new_connection();
        assert!(receiver.renew_clients);
        receiver
            .process_control_msg(ControllerToDataplane::SetExits {
                exits: Default::default(),
            })
            .await;
        assert!(receiver.renew_clients);
    }

    #[tokio::test]
    async fn a_node_without_python_logs_the_refusal_of_a_group_call() {
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let mut receiver = state();
        let guard = tracing::subscriber::set_default(subscriber);
        let call = nextmini_messages::GroupCall::Join(5);
        let reason = "group 5 does not exist".into();
        receiver
            .process_control_msg(ControllerToDataplane::GroupRefused { call, reason })
            .await;
        drop(guard);
        let log = std::io::read_to_string(reader).unwrap();
        assert!(
            log.contains("WARN") && log.contains("join_group(5)"),
            "{log}"
        );
        assert!(log.contains("group 5 does not exist"), "{log}");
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
    async fn a_transfer_keeps_its_pinned_path_and_link_port_after_the_table_changes() {
        use crate::node::transfer::route;
        let mut node = state();
        node.config.max_server_port = 0;
        let addr = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let link = addr.local_addr().unwrap().to_string();
        node.set_node_address(2, link.clone()).await;
        let path = |next| RoutingTableEntry {
            route_id: 10 * next,
            src_node_id: 1,
            dst_node_id: 4,
            next_hops: vec![next],
            forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
        };
        let id = Packet::lossless_flow_id([192, 168, 0, 1].into(), [192, 168, 0, 4].into(), 99);
        let p = &node.processors;
        p.update_routing_table(vec![path(2), path(3)]).await;
        let rate = nextmini_messages::TokenBucketSpec {
            rate: 5000,
            bucket_size: 500,
        };
        p.limit_rate(2, rate.clone()).await;
        let (open, via_two) = route(p, id, Some(20), None, 7, 42, 4096).await.unwrap();
        p.limit_rate(2, rate).await;
        let (_, again) = route(p, id, Some(20), None, 7, 42, 4096).await.unwrap();
        let first = via_two[0].0.rate.as_ref().unwrap();
        assert!(first.same_channel(again[0].0.rate.as_ref().unwrap()));
        let (other, absent) = route(p, id, Some(30), None, 8, 42, 4096).await.unwrap();
        assert_eq!(other.header.path, 30);
        assert!(absent.is_empty());
        p.update_routing_table(vec![path(3)]).await;
        assert!(route(p, id, Some(20), None, 9, 42, 4096).await.is_err());
        assert_eq!(open.header.path, 20);
        assert_eq!(open.header.label, 99);
        assert!(
            matches!(&via_two[..], [(peer, crate::node::transfer::Link::Tcp(addr))] if peer.id == 2 && *addr == link)
        );
    }

    #[tokio::test]
    async fn transfer_connector_uses_the_directory_and_lowest_installed_tree() {
        use crate::node::transfer::route;
        let mut node = state();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        node.set_node_address(2, listener.local_addr().unwrap().to_string())
            .await;
        let group_ip = "239.1.2.3".parse().unwrap();
        let table = &node.processors;
        table
            .update_group_directory(vec![GroupDirectoryEntry {
                group_id: 17,
                group_ip,
            }])
            .await;
        let entry = |tree_id: u16, next| GroupRoutingTableEntry {
            route_id: nextmini_messages::FIRST_TREE_PATH + 17 * 256 + usize::from(tree_id),
            tree_id,
            next_hops: vec![next],
            src_node_id: 1,
            group_id: 17,
        };
        table
            .update_group_routes(17, 1, vec![entry(5, 3), entry(2, 2)])
            .await;
        let id = Packet::lossless_flow_id([192, 168, 0, 1].into(), group_ip, 123);
        let (open, next) = route(table, id, None, None, 42, 103, 4096).await.unwrap();
        assert_eq!(open.header.path as usize, entry(2, 2).route_id);
        assert_eq!(open.header.destination, 17);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].0.id, 2);
        let (explicit, _) = route(table, id, None, Some(5), 42, 103, 4096)
            .await
            .unwrap();
        assert_eq!(explicit.header.path as usize, entry(5, 3).route_id);
        assert_eq!(explicit.header.label, open.header.label);
        assert!(
            route(table, id, None, Some(3), 42, 103, 4096)
                .await
                .is_err()
        );
        for size in [(4 << 20) + 1, usize::MAX] {
            let error = route(table, id, None, None, 42, 103, size)
                .await
                .err()
                .unwrap();
            assert!(error.contains("4194304"), "{error}");
        }
        table.update_group_routes(17, 1, vec![]).await;
        assert!(route(table, id, None, None, 42, 103, 4096).await.is_err());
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
                .add_node(id, SchedulerHandle::new_for_test(tx, true))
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
        let python = PythonInterfaceHandle::default();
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
    async fn a_group_with_two_trees_keeps_one_link_to_a_neighbor() {
        let mut receiver = state();
        let mut messages = receiver.processors.watch_workers();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = peer.local_addr().unwrap();
        let routes = [0, 1].map(|tree_id| GroupRoutingTableEntry {
            group_id: 1,
            route_id: 9_000_001 + usize::from(tree_id),
            tree_id,
            src_node_id: 1,
            next_hops: vec![2],
        });
        let trees = || ControllerToDataplane::InstallGroupRoutes {
            group_id: 1,
            src_node_id: 1,
            routes: routes.to_vec(),
        };
        receiver
            .process_control_msg(ControllerToDataplane::AddNode {
                remote_node_id: 2,
                remote_addr: addr.to_string(),
                tunnel: None,
            })
            .await;
        while receiver.first_links.next().await.is_some() {}
        receiver.process_control_msg(trees()).await;
        // The controller sends the same routes again after a reconnect.
        receiver.new_connection();
        receiver.process_control_msg(trees()).await;

        let mut links = 0;
        while let Ok(message) = messages.try_recv() {
            links += usize::from(matches!(message, ProcessorMessage::AddNode { .. }));
        }
        assert_eq!(links, 1, "links at the dialer");
        // A listener accepts in order, so this connection follows every link.
        let last = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (_link, _) = peer.accept().await.unwrap();
        let (_, next) = peer.accept().await.unwrap();
        assert_eq!(next, last.local_addr().unwrap(), "links at the listener");
    }

    #[tokio::test]
    async fn reannouncing_the_same_address_notifies_the_flow_connector_again() {
        let mut receiver = state();
        receiver.config.protocol = nextmini_messages::Protocol::Quic;
        receiver.config.max_server_port = 0;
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
        let python = PythonInterfaceHandle::default();
        receiver
            .controller
            .attach_python_interface(python.clone())
            .await;
        for _ in 0..2 {
            receiver.new_connection();
            for control in [
                ControllerToDataplane::InstallGroupDirectory { groups: vec![] },
                ControllerToDataplane::InstallGroupRoutes {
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
            tunnel: None,
        };
        receiver
            .process_control_msg(ControllerToDataplane::AddNodeAddress {
                remote_node_id: 2,
                remote_addr: first.local_addr().unwrap().to_string(),
                tunnel: None,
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
        receiver.process_control_msg(add(&second)).await;
        let _replacement = timeout(Duration::from_secs(1), second.accept())
            .await
            .unwrap()
            .unwrap();
    }

    /// Like a node that comes back while the others run, which gets the signal to start at once.
    #[tokio::test(start_paused = true)]
    async fn neighbors_out_of_reach_share_one_wait_and_hold_up_only_the_start() {
        use nextmini_messages::{FlowLen, FlowSpec};
        let (mut controller, mut reports) = ControllerInterfaceHandle::test_handle();
        controller.config.num_packet_processors = 1;
        controller.processors = ProcessorHandle::new(controller.config.clone());
        let mut workers = controller.processors.watch_workers();
        let reporter = ControllerReporterHandle::new(controller.clone(), 3600);
        let config = controller.config.clone();
        let flowstats = FlowStatsReporterHandle::new(controller.clone(), config.clone());
        let receiver = ControllerToDataplaneReceiver::new(controller, reporter, flowstats);
        let (events, queue) = mpsc::unbounded_channel();
        let start = Instant::now();
        let _task = AbortOnDropHandle::new(tokio::spawn(receiver.run(queue)));
        let report = tokio::spawn(async move { (reports.recv().await, start.elapsed()) });

        let out_of_reach = |id| ControllerToDataplane::AddNode {
            remote_node_id: id,
            remote_addr: "127.0.0.1:1".into(),
            tunnel: None,
        };
        let flow = Flow {
            controller_id: Some(1),
            src_node_id: config.node_id,
            dst_node_id: 2,
            route_id: None,
            flow_spec: FlowSpec {
                flow_len: FlowLen::Bytes(1024),
                flow_rate: None,
                flow_weight: None,
                transport: FlowTransport::Tcp,
            },
        };
        for message in [
            out_of_reach(2),
            out_of_reach(3),
            out_of_reach(4),
            ControllerToDataplane::InstallRoutes { routes: vec![] },
            ControllerToDataplane::InstallGroupDirectory { groups: vec![] },
            ControllerToDataplane::AddFlows { flows: vec![flow] },
            ControllerToDataplane::TopologyReady,
        ] {
            let _ = events.send(connection::Event::Message(message));
        }
        let (mut routes, mut flow) = (None, None);
        while flow.is_none() {
            let message = timeout(10 * FIRST_LINK_TIMEOUT, workers.recv()).await;
            match message.expect("no flow").unwrap() {
                ProcessorMessage::UpdateRoutingTable(_) => routes = Some(start.elapsed()),
                ProcessorMessage::ConnectUserSpaceSender { .. } => flow = Some(start.elapsed()),
                _ => {}
            }
        }
        let (report, reported) = report.await.unwrap();
        assert!(
            matches!(
                report,
                Some(DataplaneToController::NodeTopologyReady { .. })
            ),
            "{report:?}"
        );
        assert!(routes.unwrap() < Duration::from_secs(5), "{routes:?}");
        let expected = FIRST_LINK_TIMEOUT..FIRST_LINK_TIMEOUT + Duration::from_secs(5);
        assert!(expected.contains(&flow.unwrap()), "{flow:?}");
        assert!(expected.contains(&reported), "{reported:?}");
    }

    #[cfg(feature = "python-extension")]
    #[tokio::test]
    async fn sends_events_only_to_the_latest_attached_python_interface() {
        use futures_util::FutureExt;

        let config = LocalConfig::default();
        let processors = ProcessorHandle::new(config.clone());
        let mut receiver = test_receiver(config, processors);
        let controller = receiver.controller.clone();
        let first = PythonInterfaceHandle::default();
        let second = PythonInterfaceHandle::default();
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

    /// The sender with which the workers confirm. It closes when the caller has all confirmations.
    /// A count of its copies would come too early, because a worker drops its own only after that.
    async fn next_request(
        updates: &mut mpsc::UnboundedReceiver<ProcessorMessage>,
    ) -> mpsc::UnboundedSender<()> {
        let request = async {
            loop {
                if let ProcessorMessage::Sync(done) = updates.recv().await.expect("workers ended") {
                    return done;
                }
            }
        };
        let request = timeout(Duration::from_secs(5), request).await;
        request.expect("nobody asked the workers to confirm")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_group_route_update_waits_for_every_worker_and_defers_flows_until_routes_are_quiet() {
        use nextmini_messages::{FlowLen, FlowSpec};
        const SOURCE_NODE_ID: usize = 1;
        const RECEIVER_NODE_ID: usize = 2;
        const GROUP_ID: usize = 1;

        let group_ip = Ipv4Addr::new(239, 1, 1, 1);
        let config = LocalConfig {
            node_id: SOURCE_NODE_ID,
            num_packet_processors: 3,
            channel_capacity: 8,
            queue_capacity: Some(8),
            fanout_pending_capacity: Some(1),
            channel_backpressure: true,
            ..Default::default()
        };
        let mut processors = ProcessorHandle::new(config.clone());
        let mut updates = processors.watch_workers();
        let mut receiver = test_receiver(config.clone(), processors.clone());

        let (scheduler_sender, mut scheduler_receiver) = mpsc::channel(1);
        processors
            .add_node(
                RECEIVER_NODE_ID,
                SchedulerHandle::new_for_test(scheduler_sender, true),
            )
            .expect("install test scheduler");
        processors.sync_workers().await;
        next_request(&mut updates).await;

        let routes = vec![GroupRoutingTableEntry {
            route_id: 9_000_002,
            tree_id: 0,
            next_hops: vec![RECEIVER_NODE_ID],
            src_node_id: SOURCE_NODE_ID,
            group_id: GROUP_ID,
        }];
        let update = |routes| ControllerToDataplane::InstallGroupRoutes {
            group_id: GROUP_ID,
            src_node_id: SOURCE_NODE_ID,
            routes,
        };

        receiver
            .process_control_msg(ControllerToDataplane::InstallRoutes {
                routes: vec![RoutingTableEntry {
                    route_id: 1,
                    next_hops: vec![RECEIVER_NODE_ID],
                    src_node_id: SOURCE_NODE_ID,
                    dst_node_id: RECEIVER_NODE_ID,
                    forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
                }],
            })
            .await;
        assert!(
            next_request(&mut updates).await.is_closed(),
            "base routes were marked installed before every worker had them"
        );
        for message in [
            ControllerToDataplane::InstallGroupDirectory {
                groups: vec![GroupDirectoryEntry {
                    group_id: GROUP_ID,
                    group_ip,
                }],
            },
            ControllerToDataplane::TopologyReady,
            update(routes.clone()),
        ] {
            receiver.process_control_msg(message).await;
        }
        let quiet = LOSSLESS_GROUP_ROUTE_QUIET_PERIOD + Duration::from_secs(1);
        let event = timeout(quiet, receiver.local_event_receiver.recv())
            .await
            .expect("initial route quiet-period event")
            .unwrap();
        receiver.handle_local_event(event).await;
        assert!(receiver.lossless_topology_ready);

        // The fourth packet finds the scheduler, its drain task and the pending slot full.
        let parked = Packet::build_ipv4_tcp_packet(config.user_space_address, 1, group_ip, 2, b"p");
        for _ in 0..4 {
            processors.process_packet(parked.clone()).await;
        }

        while updates.try_recv().is_ok() {}
        let message = update(routes);
        let update_task = tokio::spawn(async move {
            receiver.process_control_msg(message).await;
            receiver
        });
        let request = next_request(&mut updates).await;
        timeout(Duration::from_secs(2), async {
            while request.strong_count() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the route update should wait for exactly one worker");
        sleep(Duration::from_millis(100)).await;
        assert!(
            !request.is_closed() && !update_task.is_finished(),
            "the update passed the barrier without its last worker"
        );

        timeout(Duration::from_secs(1), scheduler_receiver.recv())
            .await
            .expect("free the blocked scheduler")
            .expect("blocked scheduler should still be open");
        let mut receiver = timeout(Duration::from_secs(2), update_task)
            .await
            .expect("route update should finish after the parked worker resumes")
            .expect("route update task should not panic");
        assert!(
            request.is_closed() && next_request(&mut updates).await.is_closed(),
            "the route update returned before the last worker had it"
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        receiver.set_node_address(RECEIVER_NODE_ID, address).await;
        receiver
            .process_control_msg(ControllerToDataplane::AddFlows {
                flows: vec![Flow {
                    controller_id: Some(1),
                    src_node_id: SOURCE_NODE_ID,
                    dst_node_id: RECEIVER_NODE_ID,
                    route_id: None,
                    flow_spec: FlowSpec {
                        flow_len: FlowLen::Bytes(16),
                        flow_rate: None,
                        flow_weight: None,
                        transport: FlowTransport::LosslessUnicast,
                    },
                }],
            })
            .await;
        assert_eq!(receiver.pending_lossless_flows.len(), 1);
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "the transfer started before the quiet period completed"
        );

        let event = timeout(quiet, receiver.local_event_receiver.recv())
            .await
            .expect("route quiet-period event should fire")
            .expect("local event channel should remain open");
        receiver.handle_local_event(event).await;
        assert!(receiver.pending_lossless_flows.is_empty());
        timeout(Duration::from_secs(1), listener.accept())
            .await
            .expect("the transfer should start after the quiet period")
            .unwrap();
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
            let mut receiver = test_receiver(config.clone(), processors.clone());
            let client = TcpMaxClient::new(config, processors.clone(), receiver.reporter.clone());
            processors.connect_tcp_max_client(client).await;
            let address = if connects {
                ControllerToDataplane::AddNode {
                    remote_node_id: 2,
                    remote_addr: link_addr.clone(),
                    tunnel: None,
                }
            } else {
                ControllerToDataplane::AddNodeAddress {
                    remote_node_id: 2,
                    remote_addr: link_addr.clone(),
                    tunnel: None,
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
        let mut receiver = test_receiver(config, processors);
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
        let (processors, mut delivered) = ProcessorHandle::new_stub_for_test(config.clone());
        let _receiver = NetworkInterfaceHandle::new(
            config,
            NetworkStream::Tcp(peer),
            processors,
            ControllerReporterHandle::new(remote, 60),
            LinkPeer::Accepted(1),
        )
        .await;
        let sender = NetworkInterfaceHandle::new(
            source.config.clone(),
            NetworkStream::Tcp(stream),
            source.processors.clone(),
            source.reporter.clone(),
            LinkPeer::Accepted(2),
        )
        .await;
        source
            .processors
            .add_node(2, SchedulerHandle::new(source.config.clone(), sender))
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
        let link = NetworkInterfaceHandle::new(
            source.config.clone(),
            NetworkStream::Tcp(stream),
            source.processors.clone(),
            source.reporter.clone(),
            LinkPeer::Accepted(2),
        )
        .await;
        source
            .processors
            .add_node(2, SchedulerHandle::new(source.config.clone(), link))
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
