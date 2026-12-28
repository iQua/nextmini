//! Sequential workers keep a flow on one lane. Each configured FEC or Cloudcast
//! tree uses lane `tree_id + 1` when available. Ordinary flows hash across the
//! remaining lanes. Concurrent workers share a single queue.
//!
//! With backpressure enabled a full egress queue can stall a whole lane,
//! including transit traffic, and two peers can end up waiting on each other.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use ahash::AHashMap;
use jumphash::JumpHasher;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::SendError;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, timeout};
use tracing::{debug, error, info, warn};

use nextmini_messages::{
    GroupDirectoryEntry, GroupId, GroupRoutingTableEntry, INVALID, OperatingMode,
    RoutingTableEntry, TokenBucketSpec,
};

use crate::node::config::{Feature, LocalConfig};
use crate::node::connector::Connector;
use crate::node::connector::ConnectorMessage;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::flow::{UserSpaceSender, UserSpaceServer};
use crate::node::home::{self, Changes, Homes};
use crate::node::local::interface::LocalInterfaceHandle;
use crate::node::network::scope::{ScopedNode, TransportScope};
use crate::node::network::tcp_max::TcpMaxClient;
use crate::node::packet::{Packet, PacketPath};
#[cfg(feature = "python-extension")]
use crate::node::python::interface::PythonInterfaceHandle;
use crate::node::route::RoutingTable;
use crate::node::run::Run;
use crate::node::scheduler::sched::SchedulerHandle;
use crate::node::session::api::{InboundFrame as LosslessInboundFrame, LosslessRuntimeHandle};
use crate::node::{FlowId, FlowIdExt, NodeId};

// Keep tree-aware ingress hashing deterministic and aligned with FlowIdExt::hash.
const FLOW_TREE_HASH_KEY_0: u64 = 0x1234567890ABCDEF;
const FLOW_TREE_HASH_KEY_1: u64 = 0xFEDCBA0987654321;
const PROCESSOR_CONTROL_BROADCAST_CAPACITY: usize = 1024;
const FANOUT_STATS_LOG_MASK: u64 = (1 << 12) - 1;

#[derive(Debug)]
struct SyncTracker {
    current_nonce: AtomicU64,
    ack_count: AtomicUsize,
    notify: Notify,
}

impl SyncTracker {
    fn new() -> Self {
        Self {
            current_nonce: AtomicU64::new(0),
            ack_count: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    fn begin(&self, nonce: u64) {
        self.ack_count.store(0, Ordering::Release);
        self.current_nonce.store(nonce, Ordering::Release);
    }

    fn note_ack(&self, nonce: u64) {
        if self.current_nonce.load(Ordering::Acquire) == nonce {
            self.ack_count.fetch_add(1, Ordering::AcqRel);
            self.notify.notify_waiters();
        }
    }
}

// Message types for the processor actor.
#[derive(Debug)]
pub enum ProcessorPacket {
    ProcessPacket(Packet),
    /// Only the first reserved slot carries the run.
    ProcessRun(Option<Run>),
    SendLinkProbePackets {
        node_id: NodeId,
        packets: Vec<Packet>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SendOutcome {
    Queued,
    WouldBlock,
    Closed,
}

/// Describes how lossless/FEC senders can interpret non-blocking processor ingress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LosslessIngressContract {
    /// Non-blocking submission is supported and `WouldBlock` is scoped to the
    /// tree-selected ingress lane. Collaborative multi-tree FEC is allowed.
    TreeVisibleNonBlocking,
    /// Non-blocking submission is supported, but all trees collapse onto one
    /// shared queue. `WouldBlock` is global and collaborative multi-tree FEC
    /// must be treated as unsupported on this path.
    SharedQueueNonBlocking,
}

/// Result of a non-blocking lossless submission attempt at processor ingress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LosslessIngressSubmission {
    pub contract: LosslessIngressContract,
    pub outcome: SendOutcome,
}

#[derive(Debug, Clone)]
pub enum ProcessorMessage {
    UpdateRoutingTable(Vec<RoutingTableEntry>),
    UpdateGroupDirectory(Vec<GroupDirectoryEntry>),
    UpdateGroupRoutes {
        group_id: GroupId,
        src_node_id: NodeId,
        routes: Vec<GroupRoutingTableEntry>,
    },
    AddNode {
        scoped_node: ScopedNode,
        scheduler: SchedulerHandle,
        /// Present only with backpressure. Otherwise nothing waits for a full scheduler.
        dispatcher: Option<FanoutDispatcher>,
    },
    ConnectLocalInterface(LocalInterfaceHandle),
    ConnectServerHandle(Arc<UserSpaceServer>),
    ConnectUserSpaceSender {
        flow_id: FlowId,
        sender: UserSpaceSender,
    },
    DisconnectUserSpaceSender(FlowId),
    RateLimit(NodeId, TokenBucketSpec),
    SetFlowWeight(FlowId, usize),
    PinRouteForFlow(FlowId, usize),
    SetFlowStatsReporter(Box<FlowStatsReporterHandle>),
    #[cfg(feature = "python-extension")]
    ConnectPythonInterface(PythonInterfaceHandle),
    ConnectLosslessHandle(LosslessRuntimeHandle),
    Sync(u64),
}

#[derive(Clone, Debug)]
pub enum ProcessorHandle {
    Sequential(SequentialProcHandle),
    Concurrent(ConcurrentProcHandle),
}

impl ProcessorHandle {
    pub fn new(config: LocalConfig) -> Self {
        match config.feature {
            Feature::Sequential => ProcessorHandle::Sequential(SequentialProcHandle::new(config)),
            Feature::Concurrent => ProcessorHandle::Concurrent(ConcurrentProcHandle::new(config)),
        }
    }

    #[cfg(test)]
    pub(crate) fn new_sequential_stub_for_test(
        config: LocalConfig,
    ) -> (Self, mpsc::Receiver<ProcessorPacket>) {
        let capacity = config.channel_capacity.max(1);
        let (packet_sender, packet_receiver) = mpsc::channel(capacity);
        let (connector_packet_sender, _connector_packet_receiver) = mpsc::channel(capacity);
        let (connector_message_sender, _connector_message_receiver) = mpsc::channel(capacity);
        let (broadcast_sender, _) = broadcast::channel(capacity);
        let handle = SequentialProcHandle {
            homes: None,
            config,
            broadcast_sender,
            packet_senders: vec![packet_sender],
            ordinary_lanes: Arc::from([0]),
            drops_since_last_log: 0,
            last_drop_log: Instant::now(),
            connector_packet_sender,
            connector_message_sender,
            sync_tracker: Arc::new(SyncTracker::new()),
            next_sync_nonce: Arc::new(AtomicU64::new(1)),
        };

        (ProcessorHandle::Sequential(handle), packet_receiver)
    }

    pub(super) fn homes(&self) -> Option<&Homes> {
        match self {
            Self::Sequential(handle) => handle.homes.as_ref(),
            Self::Concurrent(handle) => handle.homes.as_ref(),
        }
    }

    pub fn broadcast_sender(&self) -> &broadcast::Sender<ProcessorMessage> {
        match self {
            ProcessorHandle::Sequential(handle) => &handle.broadcast_sender,
            ProcessorHandle::Concurrent(handle) => &handle.broadcast_sender,
        }
    }

    pub fn connector_message_sender(&self) -> &mpsc::Sender<ConnectorMessage> {
        match self {
            ProcessorHandle::Sequential(handle) => &handle.connector_message_sender,
            ProcessorHandle::Concurrent(handle) => &handle.connector_message_sender,
        }
    }

    pub fn add_node(
        &self,
        node_id: NodeId,
        scope: TransportScope,
        scheduler: SchedulerHandle,
    ) -> Result<(), SendError<ProcessorMessage>> {
        let scoped_node = ScopedNode::new(node_id, scope);
        let config = match self {
            ProcessorHandle::Sequential(handle) => &handle.config,
            ProcessorHandle::Concurrent(handle) => &handle.config,
        };
        let dispatcher = config.channel_backpressure.then(|| {
            FanoutDispatcher::new(
                scoped_node,
                scheduler.clone(),
                config.effective_fanout_pending_capacity(),
            )
        });
        let _ = self.broadcast_sender().send(ProcessorMessage::AddNode {
            scoped_node,
            scheduler,
            dispatcher,
        })?;

        Ok(())
    }

    pub fn send_link_probe_packets(&self, node_id: NodeId, packets: Vec<Packet>) {
        match self {
            ProcessorHandle::Sequential(handle) => handle.send_link_probe_packets(node_id, packets),
            ProcessorHandle::Concurrent(handle) => handle.send_link_probe_packets(node_id, packets),
        }
    }

    // connects the local interface to the processor
    pub fn connect_local_interface(&self, local_interface: LocalInterfaceHandle) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::ConnectLocalInterface(local_interface))
        {
            error!(
                "Error connecting the processors to the local interface: {}.",
                e
            );
        };
    }

    /// Connects the client handle to the processor.
    pub fn connect_user_space_sender(&self, flow_id: FlowId, sender: UserSpaceSender) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::ConnectUserSpaceSender { flow_id, sender })
        {
            error!(
                "Error connecting the client handle to the processors: {}.",
                e
            );
        };
    }

    /// Connects the in-process Python interface so local packets can be delivered directly.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn connect_python_interface(&self, interface: PythonInterfaceHandle) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::ConnectPythonInterface(interface))
        {
            error!(
                "Error sending the ConnectPythonInterface message to the processors: {}",
                e
            );
        };
    }

    pub fn connect_lossless_handle(&self, handle: LosslessRuntimeHandle) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::ConnectLosslessHandle(handle))
        {
            error!(
                "Error sending the ConnectLosslessHandle message to the processors: {}",
                e
            );
        };
    }

    /// Disconnects the user-space packet sender from the processor's hashmap of senders.
    /// This is needed when a user-space TCP flow finishes.
    pub fn disconnect_user_space_sender(&self, flow_id: FlowId) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::DisconnectUserSpaceSender(flow_id))
        {
            error!(
                "Error sending the DisconnectUserSpaceSender message to the processors: {}",
                e
            );
        }
    }

    pub async fn update_routing_table(&self, routes: Vec<RoutingTableEntry>) {
        // broadcasts to all processors
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::UpdateRoutingTable(routes.clone()))
        {
            error!(
                "Error sending the UpdateRoutingTable message to the processors: {}",
                e
            );
        };

        // sends to the connector
        if let Err(e) = self
            .connector_message_sender()
            .send(ConnectorMessage::UpdateRoutingTable(routes))
            .await
        {
            error!(
                "Error sending the UpdateRoutingTable message to the connector: {}",
                e
            );
        }
    }

    pub async fn update_group_directory(&self, groups: Vec<GroupDirectoryEntry>) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::UpdateGroupDirectory(groups))
        {
            error!(
                "Error sending the UpdateGroupDirectory message to the processors: {}",
                e
            );
        }
    }

    pub async fn update_group_routes(
        &self,
        group_id: GroupId,
        src_node_id: NodeId,
        routes: Vec<GroupRoutingTableEntry>,
    ) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::UpdateGroupRoutes {
                group_id,
                src_node_id,
                routes,
            })
        {
            error!(
                "Error sending the UpdateGroupRoutes message to the processors: {}",
                e
            );
        }
    }

    pub async fn sync_workers(&self) {
        match self {
            ProcessorHandle::Sequential(handle) => handle.sync_workers().await,
            ProcessorHandle::Concurrent(handle) => handle.sync_workers().await,
        }
    }

    #[cfg(test)]
    pub(crate) fn sync_snapshot_for_test(&self) -> (u64, usize, usize) {
        match self {
            ProcessorHandle::Sequential(handle) => (
                handle.sync_tracker.current_nonce.load(Ordering::Acquire),
                handle.sync_tracker.ack_count.load(Ordering::Acquire),
                handle.packet_senders.len(),
            ),
            ProcessorHandle::Concurrent(handle) => (
                handle.sync_tracker.current_nonce.load(Ordering::Acquire),
                handle.sync_tracker.ack_count.load(Ordering::Acquire),
                handle.worker_count,
            ),
        }
    }

    /// Each existing scope gets its own bucket. A new or replacement scheduler
    /// needs a fresh rate update and does not share other scopes' budgets.
    pub fn limit_rate(&self, node_id: NodeId, spec: TokenBucketSpec) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::RateLimit(node_id, spec))
        {
            error!(
                "Error sending the SetRateLimiter message to the processors: {}",
                e
            );
        };
    }

    pub async fn process_packet(&self, packet: Packet) {
        match self {
            ProcessorHandle::Sequential(handle) => handle.process_packet(packet).await,
            ProcessorHandle::Concurrent(handle) => handle.process_packet(packet).await,
        }
    }

    /// Processes packets that arrived together, in their order.
    #[cfg(any(target_os = "linux", test))]
    pub async fn process_packets(&mut self, packets: Vec<Packet>) {
        for run in Run::split(packets) {
            self.process_run(run).await;
        }
    }

    pub async fn process_run(&mut self, run: Run) {
        // With backpressure, each packet waits for a place of its own.
        if let ProcessorHandle::Sequential(handle) = self
            && handle.config.operating_mode == OperatingMode::Normal
            && !handle.config.channel_backpressure
        {
            return handle.process_run(run);
        }
        for packet in run.into_packets() {
            self.process_packet(packet).await;
        }
    }

    pub fn try_process_packet(&self, packet: Packet) -> SendOutcome {
        match self {
            ProcessorHandle::Sequential(handle) => handle.try_process_packet(packet),
            ProcessorHandle::Concurrent(handle) => handle.try_process_packet(packet),
        }
    }

    /// Returns how a lossless sender should interpret non-blocking submission
    /// for this packet's ingress path.
    pub fn lossless_ingress_contract(&self, packet: &Packet) -> LosslessIngressContract {
        match self {
            ProcessorHandle::Sequential(handle) => handle.lossless_ingress_contract(packet),
            ProcessorHandle::Concurrent(handle) => handle.lossless_ingress_contract(packet),
        }
    }

    /// Non-blocking packet submission for lossless/FEC senders. The returned
    /// contract makes it explicit whether `WouldBlock` is tree-specific or a
    /// shared-queue/global signal for the selected ingress path.
    pub fn try_submit_lossless_packet(&self, packet: Packet) -> LosslessIngressSubmission {
        let contract = self.lossless_ingress_contract(&packet);
        let outcome = self.try_process_packet(packet);
        LosslessIngressSubmission { contract, outcome }
    }

    #[allow(
        dead_code,
        reason = "Used by Python bindings when this module is built as a library."
    )]
    pub fn process_packet_blocking(&self, packet: Packet) {
        match self {
            ProcessorHandle::Sequential(handle) => handle.process_packet_blocking(packet),
            ProcessorHandle::Concurrent(handle) => handle.process_packet_blocking(packet),
        }
    }

    pub fn connect_server(&self, server: Arc<UserSpaceServer>) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::ConnectServerHandle(server))
        {
            error!(
                "Error sending the ConnectServerHandle message to the processors: {}",
                e
            );
        };
    }

    pub fn set_flow_weight(&self, flow_id: FlowId, weight: usize) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::SetFlowWeight(flow_id, weight))
        {
            error!(
                "Error sending the SetFlowWeight message to the processors: {}",
                e
            );
        };
    }

    /// Pins a specific route for a flow, bypassing normal route selection.
    pub fn pin_route_for_flow(&self, flow_id: FlowId, route_id: usize) {
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::PinRouteForFlow(flow_id, route_id))
        {
            error!(
                "Error sending the PinRouteForFlow message to the processors: {}",
                e
            );
        };
    }

    pub async fn set_flowstats_reporter(&self, flowstats_reporter: FlowStatsReporterHandle) {
        let broadcast_reporter = flowstats_reporter.clone();
        if let Err(e) = self
            .broadcast_sender()
            .send(ProcessorMessage::SetFlowStatsReporter(Box::new(
                broadcast_reporter,
            )))
        {
            error!(
                "Error sending the SetFlowStatsReporter message to the processors: {}",
                e
            );
        };

        if let Err(e) = self
            .connector_message_sender()
            .send(ConnectorMessage::SetFlowStatsReporter(Box::new(
                flowstats_reporter,
            )))
            .await
        {
            error!(
                "Error sending the SetFlowStatsReporter message to the connector: {}",
                e
            );
        };
    }

    pub async fn add_node_address(&self, node_id: NodeId, remote_addr: String) {
        if let Err(e) = self
            .connector_message_sender()
            .send(ConnectorMessage::AddNodeAddress(node_id, remote_addr))
            .await
        {
            error!(
                "Error sending the AddNodeAddress message to the connector: {}",
                e
            );
        }
    }

    pub async fn connect_tcp_max_client(&self, tcp_max_client: TcpMaxClient) {
        if let Err(e) = self
            .connector_message_sender()
            .send(ConnectorMessage::ConnectTcpMaxClient(Box::new(
                tcp_max_client,
            )))
            .await
        {
            error!(
                "Error sending the ConnectTcpMaxClient message to the connector: {}",
                e
            );
        }
    }

    pub(super) async fn route_flow(
        &self,
        flow_id: FlowId,
    ) -> (super::connector::FlowRoute, Option<NodeId>) {
        let (reply, route) = tokio::sync::oneshot::channel();
        let _ = self
            .connector_message_sender()
            .send(ConnectorMessage::RouteFlow { flow_id, reply })
            .await;
        route
            .await
            .unwrap_or((super::connector::FlowRoute::None, None))
    }

    pub async fn inbound_max_request(&self, flow_id: FlowId, stream: TcpStream) {
        if let Err(e) = self
            .connector_message_sender()
            .send(ConnectorMessage::InboundMaxRequest(flow_id, stream))
            .await
        {
            error!(
                "Error sending the InboundMaxRequest message to the connector: {}",
                e
            );
        }
    }
}

#[derive(Clone, Debug)]
pub struct SequentialProcHandle {
    // Each TUN or QUIC reader owns its handle and counts drops across all lanes.
    drops_since_last_log: usize,
    last_drop_log: Instant,
    homes: Option<Homes>,
    config: LocalConfig,
    broadcast_sender: broadcast::Sender<ProcessorMessage>,
    packet_senders: Vec<mpsc::Sender<ProcessorPacket>>,
    ordinary_lanes: Arc<[usize]>,
    connector_packet_sender: mpsc::Sender<ProcessorPacket>,
    connector_message_sender: mpsc::Sender<ConnectorMessage>,
    sync_tracker: Arc<SyncTracker>,
    next_sync_nonce: Arc<AtomicU64>,
}

impl SequentialProcHandle {
    // Reserve configured tree lanes once, outside the packet path. Lane zero
    // always remains available, even when every other lane belongs to a tree.
    fn ordinary_lanes(config: &LocalConfig, lane_count: usize) -> Arc<[usize]> {
        let lossless = &config.lossless_runtime_config;
        let trees = if lossless.fec_enabled || lossless.session_mode.is_cloudcast() {
            lossless.fec_default_tree_ids.as_slice()
        } else {
            &[]
        };
        (0..lane_count)
            .filter(|&lane| !trees.iter().any(|&tree| usize::from(tree) + 1 == lane))
            .collect()
    }

    pub fn new(config: LocalConfig) -> Self {
        let (broadcast_sender, _) = broadcast::channel(
            config
                .channel_capacity
                .max(PROCESSOR_CONTROL_BROADCAST_CAPACITY),
        );
        let mut packet_senders = Vec::with_capacity(config.num_packet_processors);
        let (sync_ack_sender, mut sync_ack_receiver) = mpsc::unbounded_channel();
        let sync_tracker = Arc::new(SyncTracker::new());
        let next_sync_nonce = Arc::new(AtomicU64::new(1));
        let sync_tracker_task = sync_tracker.clone();
        tokio::spawn(async move {
            while let Some(nonce) = sync_ack_receiver.recv().await {
                sync_tracker_task.note_ack(nonce);
            }
        });

        let homes = home::channel(&config);
        for _ in 0..config.num_packet_processors {
            // creates an mpsc channel for each processor
            let (packet_sender, packet_receiver) = mpsc::channel(config.channel_capacity);
            packet_senders.push(packet_sender);

            let proc = Processor::new(
                PacketReceiver::Sequential(packet_receiver),
                broadcast_sender.subscribe(),
                sync_ack_sender.clone(),
                config.clone(),
            );

            proc.spawn(homes.as_ref().map(Homes::subscribe));
        }

        // creates a packet channel for the connector
        let (connector_packet_sender, connector_packet_receiver) =
            mpsc::channel(config.channel_capacity);

        // creates a message channel for the connector
        let (connector_message_sender, connector_message_receiver) =
            mpsc::channel(config.channel_capacity);

        // creates a new connector
        let mut connector = Connector::new(
            connector_packet_receiver,
            connector_message_receiver,
            config.clone(),
        );

        // spawns a single connector task
        tokio::spawn(async move {
            connector.run().await;
        });

        Self {
            homes,
            drops_since_last_log: 0,
            last_drop_log: Instant::now(),
            ordinary_lanes: Self::ordinary_lanes(&config, packet_senders.len()),
            config,
            broadcast_sender,
            packet_senders,
            connector_packet_sender,
            connector_message_sender,
            sync_tracker,
            next_sync_nonce,
        }
    }

    async fn sync_workers(&self) {
        let worker_count = self.packet_senders.len();
        if worker_count == 0 {
            return;
        }

        let nonce = self.next_sync_nonce.fetch_add(1, Ordering::Relaxed);
        info!(
            nonce,
            worker_count, "Starting sequential processor worker sync"
        );
        self.sync_tracker.begin(nonce);
        if let Err(e) = self.broadcast_sender.send(ProcessorMessage::Sync(nonce)) {
            error!("Error sending the Sync message to the processors: {}", e);
            return;
        }

        while self.sync_tracker.ack_count.load(Ordering::Acquire) < worker_count {
            let notified = self.sync_tracker.notify.notified();
            if self.sync_tracker.ack_count.load(Ordering::Acquire) >= worker_count {
                break;
            }
            if timeout(Duration::from_millis(200), notified).await.is_err() {
                warn!(
                    nonce,
                    ack_count = self.sync_tracker.ack_count.load(Ordering::Acquire),
                    worker_count,
                    "Still waiting for sequential processor worker sync acknowledgements"
                );
            }
        }
        info!(
            nonce,
            worker_count, "Finished sequential processor worker sync"
        );
    }

    pub async fn process_packet(&self, packet: Packet) {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());

        // sends through the processor for local delivery
        if dst_node_id == self.config.node_id {
            self.send_to_processor(packet).await;
        } else {
            // sends according to the operating mode
            match self.config.operating_mode {
                OperatingMode::Normal => {
                    self.send_to_processor(packet).await;
                }
                OperatingMode::Max => {
                    self.send_to_connector(packet).await;
                }
            }
        }
    }

    pub fn try_process_packet(&self, packet: Packet) -> SendOutcome {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());

        // sends through the processor for local delivery
        if dst_node_id == self.config.node_id {
            self.try_send_to_processor(packet)
        } else {
            // sends according to the operating mode
            match self.config.operating_mode {
                OperatingMode::Normal => self.try_send_to_processor(packet),
                OperatingMode::Max => self.try_send_to_connector(packet),
            }
        }
    }

    fn lossless_ingress_contract(&self, packet: &Packet) -> LosslessIngressContract {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());
        let uses_processor_ingress = dst_node_id == self.config.node_id
            || matches!(self.config.operating_mode, OperatingMode::Normal);
        if uses_processor_ingress
            && let TransportScope::Tree(tree_id) = TransportScope::from_packet(packet)
            && usize::from(tree_id) + 1 < self.packet_senders.len()
        {
            return LosslessIngressContract::TreeVisibleNonBlocking;
        }
        LosslessIngressContract::SharedQueueNonBlocking
    }

    fn select_processor_ingress_lane(&self, path: PacketPath) -> usize {
        let lane_count = self.packet_senders.len();
        if lane_count <= 1 {
            return 0;
        }
        match path.tree_id.into() {
            TransportScope::Default => {
                self.ordinary_lanes[path.flow_id.hash(self.ordinary_lanes.len())]
            }
            TransportScope::Tree(tree_id) if usize::from(tree_id) + 1 < lane_count => {
                usize::from(tree_id) + 1
            }
            TransportScope::Tree(tree_id) => {
                let hasher = JumpHasher::new_with_keys(FLOW_TREE_HASH_KEY_0, FLOW_TREE_HASH_KEY_1);
                hasher.slot(&(path.flow_id, tree_id), lane_count as u32) as usize
            }
        }
    }

    fn process_run(&mut self, run: Run) {
        let lane = self.select_processor_ingress_lane(run.path);
        let dropped = run.try_send(
            &self.packet_senders[lane],
            ProcessorPacket::ProcessRun,
            ProcessorPacket::ProcessPacket,
        );
        if dropped > 0 {
            self.drops_since_last_log += dropped;
            let now = Instant::now();
            if now.duration_since(self.last_drop_log) >= Duration::from_millis(500) {
                warn!(
                    node_id = self.config.node_id,
                    dropped = self.drops_since_last_log,
                    "Processor channel full or closed"
                );
                self.drops_since_last_log = 0;
                self.last_drop_log = now;
            }
        }
    }

    async fn send_to_processor(&self, packet: Packet) {
        let idx = self.select_processor_ingress_lane(packet.path());
        let sender = &self.packet_senders[idx];

        if self.config.channel_backpressure {
            if let Err(e) = sender.send(ProcessorPacket::ProcessPacket(packet)).await {
                error!("SequentialProcHandle: processor channel closed; dropping packet: {e}");
            }
        } else if let Err(e) = sender.try_send(ProcessorPacket::ProcessPacket(packet)) {
            warn!("SequentialProcHandle: processor channel full; dropping packet: {e}");
        }
    }

    async fn send_to_connector(&self, packet: Packet) {
        if self.config.channel_backpressure {
            if let Err(e) = self
                .connector_packet_sender
                .send(ProcessorPacket::ProcessPacket(packet))
                .await
            {
                error!("SequentialProcHandle: connector channel closed; dropping packet: {e}");
            }
        } else if let Err(e) = self
            .connector_packet_sender
            .try_send(ProcessorPacket::ProcessPacket(packet))
        {
            warn!("SequentialProcHandle: connector channel full; dropping packet: {e}");
        }
    }

    fn send_link_probe_packets(&self, node_id: NodeId, packets: Vec<Packet>) {
        let msg = ProcessorPacket::SendLinkProbePackets { node_id, packets };
        let _ = self.packet_senders[0].try_send(msg);
    }

    fn try_send_to_processor(&self, packet: Packet) -> SendOutcome {
        let idx = self.select_processor_ingress_lane(packet.path());
        let sender = &self.packet_senders[idx];
        map_tokio_try_send_outcome(sender.try_send(ProcessorPacket::ProcessPacket(packet)))
    }

    fn try_send_to_connector(&self, packet: Packet) -> SendOutcome {
        map_tokio_try_send_outcome(
            self.connector_packet_sender
                .try_send(ProcessorPacket::ProcessPacket(packet)),
        )
    }

    /// For sync producers (Python API, TCP readers, and QUIC readers).
    pub fn process_packet_blocking(&self, packet: Packet) {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());

        if dst_node_id == self.config.node_id {
            self.send_to_processor_blocking(packet);
        } else {
            match self.config.operating_mode {
                OperatingMode::Normal => {
                    self.send_to_processor_blocking(packet);
                }
                OperatingMode::Max => {
                    self.send_to_connector_blocking(packet);
                }
            }
        }
    }

    fn send_to_processor_blocking(&self, packet: Packet) {
        let idx = self.select_processor_ingress_lane(packet.path());
        let sender = &self.packet_senders[idx];

        if self.config.channel_backpressure {
            if let Err(e) = sender.blocking_send(ProcessorPacket::ProcessPacket(packet)) {
                warn!(
                    "SequentialProcHandle: blocking send to processor failed; dropping packet: {e}"
                );
            }
        } else if let Err(e) = sender.try_send(ProcessorPacket::ProcessPacket(packet)) {
            warn!("SequentialProcHandle: processor channel full; dropping packet: {e}");
        }
    }

    fn send_to_connector_blocking(&self, packet: Packet) {
        if self.config.channel_backpressure {
            if let Err(e) = self
                .connector_packet_sender
                .blocking_send(ProcessorPacket::ProcessPacket(packet))
            {
                warn!(
                    "SequentialProcHandle: blocking send to connector failed; dropping packet: {e}"
                );
            }
        } else if let Err(e) = self
            .connector_packet_sender
            .try_send(ProcessorPacket::ProcessPacket(packet))
        {
            warn!("SequentialProcHandle: connector channel full; dropping packet: {e}");
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConcurrentProcHandle {
    homes: Option<Homes>,
    config: LocalConfig,
    broadcast_sender: broadcast::Sender<ProcessorMessage>,
    packet_sender: flume::Sender<ProcessorPacket>,
    connector_packet_sender: mpsc::Sender<ProcessorPacket>,
    connector_message_sender: mpsc::Sender<ConnectorMessage>,
    worker_count: usize,
    sync_tracker: Arc<SyncTracker>,
    next_sync_nonce: Arc<AtomicU64>,
}

impl ConcurrentProcHandle {
    pub fn new(config: LocalConfig) -> Self {
        let (broadcast_sender, _) = broadcast::channel(
            config
                .channel_capacity
                .max(PROCESSOR_CONTROL_BROADCAST_CAPACITY),
        );
        let worker_count = config.num_packet_processors;
        let (packet_sender, packet_receiver) = flume::bounded(config.channel_capacity);
        let (sync_ack_sender, mut sync_ack_receiver) = mpsc::unbounded_channel();
        let sync_tracker = Arc::new(SyncTracker::new());
        let next_sync_nonce = Arc::new(AtomicU64::new(1));
        let sync_tracker_task = sync_tracker.clone();
        tokio::spawn(async move {
            while let Some(nonce) = sync_ack_receiver.recv().await {
                sync_tracker_task.note_ack(nonce);
            }
        });

        let homes = home::channel(&config);
        for _ in 0..config.num_packet_processors {
            let proc = Processor::new(
                PacketReceiver::Concurrent(packet_receiver.clone()),
                broadcast_sender.subscribe(),
                sync_ack_sender.clone(),
                config.clone(),
            );

            proc.spawn(homes.as_ref().map(Homes::subscribe));
        }

        // creates a new connector
        let (connector_packet_sender, connector_packet_receiver) =
            mpsc::channel(config.channel_capacity);
        let (connector_message_sender, connector_message_receiver) =
            mpsc::channel(config.channel_capacity);

        let mut connector = Connector::new(
            connector_packet_receiver,
            connector_message_receiver,
            config.clone(),
        );

        tokio::spawn(async move {
            connector.run().await;
        });

        Self {
            homes,
            config,
            broadcast_sender,
            packet_sender,
            connector_packet_sender,
            connector_message_sender,
            worker_count,
            sync_tracker,
            next_sync_nonce,
        }
    }

    async fn sync_workers(&self) {
        if self.worker_count == 0 {
            return;
        }

        let nonce = self.next_sync_nonce.fetch_add(1, Ordering::Relaxed);
        info!(
            nonce,
            worker_count = self.worker_count,
            "Starting concurrent processor worker sync"
        );
        self.sync_tracker.begin(nonce);
        if let Err(e) = self.broadcast_sender.send(ProcessorMessage::Sync(nonce)) {
            error!("Error sending the Sync message to the processors: {}", e);
            return;
        }

        while self.sync_tracker.ack_count.load(Ordering::Acquire) < self.worker_count {
            let notified = self.sync_tracker.notify.notified();
            if self.sync_tracker.ack_count.load(Ordering::Acquire) >= self.worker_count {
                break;
            }
            if timeout(Duration::from_millis(200), notified).await.is_err() {
                warn!(
                    nonce,
                    ack_count = self.sync_tracker.ack_count.load(Ordering::Acquire),
                    worker_count = self.worker_count,
                    "Still waiting for concurrent processor worker sync acknowledgements"
                );
            }
        }
        info!(
            nonce,
            worker_count = self.worker_count,
            "Finished concurrent processor worker sync"
        );
    }

    pub async fn process_packet(&self, packet: Packet) {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());

        // sends through the processor for local delivery
        if dst_node_id == self.config.node_id {
            self.send_to_processor(packet).await;
        } else {
            // sends according to the operating mode
            match self.config.operating_mode {
                OperatingMode::Normal => {
                    self.send_to_processor(packet).await;
                }
                OperatingMode::Max => {
                    self.send_to_connector(packet).await;
                }
            }
        }
    }

    pub fn try_process_packet(&self, packet: Packet) -> SendOutcome {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());

        // sends through the processor for local delivery
        if dst_node_id == self.config.node_id {
            self.try_send_to_processor(packet)
        } else {
            // sends according to the operating mode
            match self.config.operating_mode {
                OperatingMode::Normal => self.try_send_to_processor(packet),
                OperatingMode::Max => self.try_send_to_connector(packet),
            }
        }
    }

    fn lossless_ingress_contract(&self, _packet: &Packet) -> LosslessIngressContract {
        LosslessIngressContract::SharedQueueNonBlocking
    }

    pub fn process_packet_blocking(&self, packet: Packet) {
        let dst_node_id = self.config.ip_to_node_id(packet.flow_id.dst_ip());

        if dst_node_id == self.config.node_id {
            self.send_to_processor_blocking(packet);
        } else {
            match self.config.operating_mode {
                OperatingMode::Normal => {
                    self.send_to_processor_blocking(packet);
                }
                OperatingMode::Max => {
                    self.send_to_connector_blocking(packet);
                }
            }
        }
    }

    async fn send_to_processor(&self, packet: Packet) {
        if self.config.channel_backpressure {
            if let Err(e) = self
                .packet_sender
                .send_async(ProcessorPacket::ProcessPacket(packet))
                .await
            {
                warn!("ConcurrentProcHandle: flume channel closed; dropping packet: {e}");
            }
        } else if let Err(e) = self
            .packet_sender
            .try_send(ProcessorPacket::ProcessPacket(packet))
        {
            warn!("ConcurrentProcHandle: flume channel full; dropping packet: {e}");
        }
    }

    async fn send_to_connector(&self, packet: Packet) {
        if self.config.channel_backpressure {
            if let Err(e) = self
                .connector_packet_sender
                .send(ProcessorPacket::ProcessPacket(packet))
                .await
            {
                warn!("ConcurrentProcHandle: connector channel closed; dropping packet: {e}");
            }
        } else if let Err(e) = self
            .connector_packet_sender
            .try_send(ProcessorPacket::ProcessPacket(packet))
        {
            warn!("ConcurrentProcHandle: connector channel full; dropping packet: {e}");
        }
    }

    fn send_link_probe_packets(&self, node_id: NodeId, packets: Vec<Packet>) {
        let msg = ProcessorPacket::SendLinkProbePackets { node_id, packets };
        let _ = self.packet_sender.try_send(msg);
    }

    fn try_send_to_processor(&self, packet: Packet) -> SendOutcome {
        map_flume_try_send_outcome(
            self.packet_sender
                .try_send(ProcessorPacket::ProcessPacket(packet)),
        )
    }

    fn try_send_to_connector(&self, packet: Packet) -> SendOutcome {
        map_tokio_try_send_outcome(
            self.connector_packet_sender
                .try_send(ProcessorPacket::ProcessPacket(packet)),
        )
    }

    fn send_to_processor_blocking(&self, packet: Packet) {
        if self.config.channel_backpressure {
            if let Err(e) = self
                .packet_sender
                .send(ProcessorPacket::ProcessPacket(packet))
            {
                warn!(
                    "ConcurrentProcHandle: blocking send to flume channel failed; dropping packet: {e}"
                );
            }
        } else if let Err(e) = self
            .packet_sender
            .try_send(ProcessorPacket::ProcessPacket(packet))
        {
            warn!("ConcurrentProcHandle: flume channel full; dropping packet: {e}");
        }
    }

    fn send_to_connector_blocking(&self, packet: Packet) {
        if self.config.channel_backpressure {
            if let Err(e) = self
                .connector_packet_sender
                .blocking_send(ProcessorPacket::ProcessPacket(packet))
            {
                warn!(
                    "ConcurrentProcHandle: blocking send to connector failed; dropping packet: {e}"
                );
            }
        } else if let Err(e) = self
            .connector_packet_sender
            .try_send(ProcessorPacket::ProcessPacket(packet))
        {
            warn!("ConcurrentProcHandle: connector channel full; dropping packet: {e}");
        }
    }
}

fn map_tokio_try_send_outcome<T>(result: Result<(), mpsc::error::TrySendError<T>>) -> SendOutcome {
    match result {
        Ok(()) => SendOutcome::Queued,
        Err(mpsc::error::TrySendError::Full(_)) => SendOutcome::WouldBlock,
        Err(mpsc::error::TrySendError::Closed(_)) => SendOutcome::Closed,
    }
}

fn map_flume_try_send_outcome<T>(result: Result<(), flume::TrySendError<T>>) -> SendOutcome {
    match result {
        Ok(()) => SendOutcome::Queued,
        Err(flume::TrySendError::Full(_)) => SendOutcome::WouldBlock,
        Err(flume::TrySendError::Disconnected(_)) => SendOutcome::Closed,
    }
}

pub enum PacketReceiver {
    Sequential(mpsc::Receiver<ProcessorPacket>),
    Concurrent(flume::Receiver<ProcessorPacket>),
}

impl PacketReceiver {
    pub async fn recv(&mut self) -> Option<ProcessorPacket> {
        match self {
            PacketReceiver::Sequential(receiver) => receiver.recv().await,
            PacketReceiver::Concurrent(receiver) => receiver.recv_async().await.ok(),
        }
    }

    pub fn try_recv(&mut self) -> Option<ProcessorPacket> {
        match self {
            PacketReceiver::Sequential(receiver) => receiver.try_recv().ok(),
            PacketReceiver::Concurrent(receiver) => receiver.try_recv().ok(),
        }
    }
}

/// Process-wide admission lane shared by every processor worker for one scoped node.
///
/// The single drain task is the cross-worker merge point: Sequential lane affinity preserves
/// per-path FIFO, while Concurrent mode keeps its pre-existing reorder window. Pending memory is
/// bounded by `scoped_nodes × (fanout_pending_capacity + 1)` packets before scheduler buffering.
#[derive(Clone, Debug)]
pub struct FanoutDispatcher {
    sender: mpsc::Sender<Packet>,
    stats: Arc<FanoutDispatcherStats>,
    abort_handle: tokio::task::AbortHandle,
}

#[derive(Debug)]
struct FanoutDispatcherStats {
    scoped_node: ScopedNode,
    admitted_packets: AtomicU64,
    stall_entries: AtomicU64,
    pending_high_water: AtomicUsize,
    cumulative_blocked_nanos: AtomicU64,
}

impl FanoutDispatcherStats {
    fn new(scoped_node: ScopedNode) -> Self {
        Self {
            scoped_node,
            admitted_packets: AtomicU64::new(0),
            stall_entries: AtomicU64::new(0),
            pending_high_water: AtomicUsize::new(0),
            cumulative_blocked_nanos: AtomicU64::new(0),
        }
    }

    fn record_admitted(&self, pending: usize) {
        self.pending_high_water
            .fetch_max(pending, Ordering::Relaxed);
        let admitted = self.admitted_packets.fetch_add(1, Ordering::Relaxed) + 1;
        if admitted & FANOUT_STATS_LOG_MASK == 0 {
            self.log();
        }
    }

    fn record_stall_entry(&self) {
        let stall_entries = self.stall_entries.fetch_add(1, Ordering::Relaxed) + 1;
        // Report the first park immediately so a lane that never unblocks is still visible.
        if stall_entries == 1 || stall_entries & FANOUT_STATS_LOG_MASK == 0 {
            self.log();
        }
    }

    fn record_blocked(&self, duration: Duration) {
        let nanos = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
        self.cumulative_blocked_nanos
            .fetch_add(nanos, Ordering::Relaxed);
    }

    fn log(&self) {
        debug!(
            remote_node_id = self.scoped_node.remote_node_id,
            scope = ?self.scoped_node.scope,
            admitted_packets = self.admitted_packets.load(Ordering::Relaxed),
            stall_entries = self.stall_entries.load(Ordering::Relaxed),
            pending_high_water = self.pending_high_water.load(Ordering::Relaxed),
            cumulative_blocked_ms = self.cumulative_blocked_nanos.load(Ordering::Relaxed)
                / 1_000_000,
            "Child-scoped fan-out dispatcher statistics"
        );
    }
}

impl FanoutDispatcher {
    fn new(scoped_node: ScopedNode, scheduler: SchedulerHandle, capacity: usize) -> Self {
        let (sender, mut receiver) = mpsc::channel(capacity);
        let stats = Arc::new(FanoutDispatcherStats::new(scoped_node));
        let drain_task = tokio::spawn(async move {
            while let Some(packet) = receiver.recv().await {
                // Closed schedulers retain the pre-existing SchedulerHandle log-and-drop behavior.
                scheduler.send(packet).await;
            }
        });
        let abort_handle = drain_task.abort_handle();
        drop(drain_task);

        Self {
            sender,
            stats,
            abort_handle,
        }
    }

    fn abort(&self) {
        self.abort_handle.abort();
    }

    async fn send(&self, packet: Packet) {
        match self.sender.try_send(packet) {
            Ok(()) => {
                self.record_pending();
            }
            Err(mpsc::error::TrySendError::Full(packet)) => {
                self.stats.record_stall_entry();
                let blocked_at = Instant::now();
                let result = self.sender.send(packet).await;
                self.stats.record_blocked(blocked_at.elapsed());
                match result {
                    Ok(()) => self.record_pending(),
                    Err(e) => {
                        error!("FanoutDispatcher: channel closed; dropping packet: {e}");
                    }
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                error!("FanoutDispatcher: channel closed; dropping packet");
            }
        }
    }

    fn record_pending(&self) {
        self.stats.record_admitted(
            self.sender
                .max_capacity()
                .saturating_sub(self.sender.capacity()),
        );
    }
}

// Processes packets and forwards them to the next hop.
struct Processor {
    config: LocalConfig,

    // receives packets from the network interface, local interface, or user-space TCP flows
    packet_receiver: PacketReceiver,

    // receives messages from the broadcast channel (from the controller interface or the conductor)
    broadcast_receiver: broadcast::Receiver<ProcessorMessage>,

    // the local TUN interface
    local_interface: Option<Arc<LocalInterfaceHandle>>,

    // channel senders for packets in user-space TCP flows
    user_space_senders: AHashMap<FlowId, UserSpaceSender>,

    // the user-space TCP server handle
    server: Option<Arc<UserSpaceServer>>,

    // the routing table
    routing_table: RoutingTable,

    // optional flow stats reporter for route telemetry
    flowstats_reporter: Option<FlowStatsReporterHandle>,

    // schedulers keyed by remote node and transport scope
    schedulers: AHashMap<ScopedNode, SchedulerHandle>,

    // child-scoped pending lanes keyed by the same remote node and transport scope
    fanout_dispatchers: AHashMap<ScopedNode, FanoutDispatcher>,

    // optional in-process Python delivery path
    #[cfg(feature = "python-extension")]
    python_interface: Option<PythonInterfaceHandle>,
    lossless_handle: Option<LosslessRuntimeHandle>,
    sync_ack_sender: mpsc::UnboundedSender<u64>,
}

impl Processor {
    pub fn new(
        packet_receiver: PacketReceiver,
        broadcast_receiver: broadcast::Receiver<ProcessorMessage>,
        sync_ack_sender: mpsc::UnboundedSender<u64>,
        config: LocalConfig,
    ) -> Self {
        Self {
            packet_receiver,
            broadcast_receiver,
            local_interface: None,
            user_space_senders: AHashMap::new(),
            server: None,
            routing_table: RoutingTable::new(config.clone()),
            flowstats_reporter: None,
            schedulers: AHashMap::new(),
            fanout_dispatchers: AHashMap::new(),
            config,
            #[cfg(feature = "python-extension")]
            python_interface: None,
            lossless_handle: None,
            sync_ack_sender,
        }
    }

    fn spawn(mut self, homes: Option<Changes>) {
        let Some(mut changes) = homes else {
            tokio::spawn(async move { self.run(std::future::pending()).await });
            return;
        };
        let next = changes.borrow_and_update().clone();
        if let Some(home) = next {
            home.spawn(async move {
                if self.run(changes.changed()).await {
                    self.spawn(Some(changes));
                }
            });
        }
    }

    // Select only while waiting for a message. A lossless send inside a handler
    // can wait for room and must finish on this thread before the lane moves.
    async fn run(
        &mut self,
        moved: impl Future<Output = Result<(), tokio::sync::watch::error::RecvError>>,
    ) -> bool {
        tokio::pin!(moved);
        loop {
            tokio::select! {
                result = &mut moved => return result.is_ok(),
                // waits for the first packet or a broadcast message
                Some(first_msg) = self.packet_receiver.recv() => {
                    self.handle_packet_message(first_msg).await;

                    // starts processing queued packet messages in batches
                    while let Some(msg) = self.packet_receiver.try_recv() {
                        self.handle_packet_message(msg).await;
                        tokio::task::consume_budget().await;
                    }
                }
                recv_result = self.broadcast_receiver.recv() => {
                    match recv_result {
                        Ok(broadcast_msg) => self.handle_message(broadcast_msg).await,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!(skipped, "Processor control broadcast lagged");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                else => break,
            }
        }
        false
    }

    async fn handle_packet_message(&mut self, msg: ProcessorPacket) {
        match msg {
            ProcessorPacket::ProcessPacket(packet) => {
                self.process_packet(packet).await;
            }
            ProcessorPacket::ProcessRun(Some(run)) => self.process_run(run).await,
            ProcessorPacket::ProcessRun(None) => {}
            ProcessorPacket::SendLinkProbePackets { node_id, packets } => {
                self.send_link_probe_packets(node_id, packets);
            }
        }
    }

    fn send_link_probe_packets(&self, node_id: NodeId, packets: Vec<Packet>) {
        if let Some(scheduler) = self
            .schedulers
            .get(&ScopedNode::new(node_id, TransportScope::Default))
        {
            scheduler.send_link_probe_packets(packets);
        }
    }

    async fn handle_message(&mut self, msg: ProcessorMessage) {
        match msg {
            ProcessorMessage::UpdateRoutingTable(routes) => {
                self.routing_table.install_routes(routes);
            }
            ProcessorMessage::UpdateGroupDirectory(groups) => {
                self.routing_table.install_group_directory(groups);
            }
            ProcessorMessage::UpdateGroupRoutes {
                group_id,
                src_node_id,
                routes,
            } => {
                self.routing_table
                    .install_group_routes(group_id, src_node_id, routes);
            }
            ProcessorMessage::AddNode {
                scoped_node,
                scheduler,
                dispatcher,
            } => {
                if let Some(dispatcher) = dispatcher
                    && let Some(replaced) = self.fanout_dispatchers.insert(scoped_node, dispatcher)
                {
                    // Reconnects re-register the scoped node. Abort the old drain task so packets
                    // queued for the dead scheduler are discarded instead of leaking into the new
                    // connection, matching pre-dispatcher replacement semantics.
                    replaced.abort();
                }
                self.schedulers.insert(scoped_node, scheduler);
            }
            ProcessorMessage::ConnectLocalInterface(local_interface) => {
                self.local_interface = Some(Arc::new(local_interface));
            }
            ProcessorMessage::ConnectUserSpaceSender { flow_id, sender } => {
                self.user_space_senders.insert(flow_id, sender);
            }
            ProcessorMessage::DisconnectUserSpaceSender(flow_id) => {
                self.user_space_senders.remove(&flow_id);
            }
            ProcessorMessage::RateLimit(node_id, spec) => {
                for (scoped_node, scheduler) in self.schedulers.iter() {
                    if scoped_node.remote_node_id == node_id {
                        scheduler.limit_rate(spec.clone());
                    }
                }
            }
            ProcessorMessage::ConnectServerHandle(user_space_server) => {
                self.server = Some(user_space_server);
            }
            ProcessorMessage::SetFlowWeight(flow_id, weight) => {
                // updates the flow weight for all schedulers
                for scheduler in self.schedulers.values_mut() {
                    scheduler.set_flow_weight(flow_id, weight);
                }
            }
            ProcessorMessage::PinRouteForFlow(flow_id, route_id) => {
                if let Err(e) = self.routing_table.pin_route_for_flow(flow_id, route_id) {
                    warn!(
                        "Failed to pin route {} for flow {:032x}: {}",
                        route_id, flow_id, e
                    );
                }
            }
            ProcessorMessage::SetFlowStatsReporter(flowstats_reporter) => {
                self.flowstats_reporter = Some(*flowstats_reporter);
            }
            #[cfg(feature = "python-extension")]
            ProcessorMessage::ConnectPythonInterface(interface) => {
                self.python_interface = Some(interface);
            }
            ProcessorMessage::ConnectLosslessHandle(handle) => {
                self.lossless_handle = Some(handle);
            }
            ProcessorMessage::Sync(nonce) => {
                let _ = self.sync_ack_sender.send(nonce);
            }
        }
    }

    /// Forwards a run without backpressure. It stays together on its way to one link or to the TUN
    /// interface.
    async fn process_run(&mut self, run: Run) {
        let PacketPath {
            flow_id,
            lossless,
            tree_id,
        } = run.path;
        let next_hops = self.routing_table.get_next_hops_by_flow_and_tree(
            flow_id,
            tree_id,
            self.flowstats_reporter.as_ref(),
        );
        if let Ok(next_hops) = next_hops
            && let [next_hop_id] = next_hops[..]
        {
            if next_hop_id == self.routing_table.local_id {
                if !lossless
                    && flow_id.dst_ip() == self.config.local_address
                    && let Some(local_interface) = &self.local_interface
                {
                    return local_interface.write_run(run);
                }
            } else if let Some(scheduler) = self
                .schedulers
                .get(&ScopedNode::new(next_hop_id, tree_id.into()))
            {
                return scheduler.send_run(run);
            }
        }
        for packet in run.into_packets() {
            self.process_packet(packet).await;
        }
    }

    /// Processes inbound packets for outbound delivery.
    async fn process_packet(&mut self, packet: Packet) {
        let fec_tree_id = packet.lossless_fec_tree_id();
        self.forward_packet(packet, fec_tree_id).await;
    }

    async fn forward_packet(&mut self, packet: Packet, fec_tree_id: Option<u16>) {
        let packet_flow_id = packet.flow_id;

        let reporter = self.flowstats_reporter.as_ref();
        match self.routing_table.get_next_hops_by_flow_and_tree(
            packet_flow_id,
            fec_tree_id,
            reporter,
        ) {
            Ok(next_hops) => {
                if next_hops.is_empty() {
                    error!("No next hops available for flow {}.", packet_flow_id);
                    return;
                }

                let last = next_hops.len() - 1;
                let mut primary_packet = Some(packet);

                for (idx, next_hop_id) in next_hops.into_iter().enumerate() {
                    let pkt = if idx == last {
                        primary_packet
                            .take()
                            .expect("packet already dispatched to last hop")
                    } else {
                        primary_packet
                            .as_ref()
                            .expect("packet missing during multicast fan-out")
                            .clone()
                    };

                    self.send_packet(pkt, next_hop_id).await;
                }
            }
            Err(e) => {
                if let Some(tree_id) = fec_tree_id
                    && e.contains("Unknown multicast tree route")
                {
                    warn!(
                        flow_id = packet_flow_id,
                        tree_id,
                        reason = %e,
                        "Dropping packet because multicast tree route is unknown"
                    );
                    return;
                }
                error!("Error resolving route for flow {}: {}", packet_flow_id, e);
            }
        }
    }

    /// Locates a channel sender for delivering packets in user-space flows, based on the flow ID.
    fn user_space_sender(&mut self, packet: &Packet) -> Option<UserSpaceSender> {
        let id = packet.flow_id;
        if let Some(sender) = self.user_space_senders.get(&id)
            && !sender.is_closed()
        {
            return Some(sender.clone());
        }
        if id.dst_port() != self.config.user_space_server_port {
            return None;
        }
        let sender = self.server.as_ref()?.add_server(packet)?;
        self.user_space_senders.insert(id, sender.clone());
        Some(sender)
    }

    /// Sends a packet to its destined next hop, including local delivery to the TUN interface,
    /// a user-space TCP client, or a user-space TCP server.
    async fn send_packet(&mut self, packet: Packet, next_hop_id: NodeId) {
        #[allow(unused_mut)]
        let mut packet = packet;

        // checks if the next hop is the dst node
        if next_hop_id == self.routing_table.local_id {
            // if possible, deliver to the lossless transport subsystem
            packet = match self.try_deliver_lossless(packet).await {
                Ok(()) => return,
                Err(packet) => packet,
            };

            // local TUN delivery: use the destination IP address to distinguish between the TUN interface
            // and user-space TCP clients or servers
            if packet.flow_id.dst_ip() == self.config.local_address {
                if let Some(ref local_interface) = self.local_interface {
                    local_interface.write_packet(packet);
                } else {
                    error!("The local interface has not yet been connected.");
                }
            } else {
                #[cfg(feature = "python-extension")]
                if let Some(ref py_if) = self.python_interface {
                    match py_if.deliver(packet).await {
                        Ok(()) => return,
                        Err(returned_packet) => {
                            packet = returned_packet;
                        }
                    }
                }

                let dest = self.user_space_sender(&packet);
                if let Some(sender) = dest
                    && sender.try_send(packet).is_err()
                {
                    error!("Failed to send a packet in user-space flows to its local destination.");
                }
            }
        } else {
            let scope = TransportScope::from_packet(&packet);
            let key = ScopedNode::new(next_hop_id, scope);
            if let Some(dispatcher) = self.fanout_dispatchers.get(&key) {
                dispatcher.send(packet).await;
            } else if let Some(scheduler) = self.schedulers.get(&key) {
                scheduler.send(packet).await;
            } else {
                error!(
                    next_hop_id,
                    ?scope,
                    "No scheduler available for scoped remote transport"
                );
            }
        }
    }

    /// Hand a lossless-session packet to the session runtime, or give it back when it is not one.
    ///
    /// Delivery consumes the packet so its TCP payload can move to the session runtime as a
    /// zero-copy view.
    async fn try_deliver_lossless(&mut self, packet: Packet) -> Result<(), Packet> {
        let Some(handle) = self.lossless_handle.clone() else {
            return Err(packet);
        };
        let Some(session_id) = packet.lossless_session_id() else {
            return Err(packet);
        };

        let src_node = self.config.ip_to_node_id(packet.flow_id.src_ip());
        let peer_id = if src_node == INVALID {
            None
        } else {
            Some(src_node)
        };

        let bytes = packet.into_tcp_payload_bytes()?;

        handle
            .deliver(session_id, LosslessInboundFrame { bytes, peer_id })
            .await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use nextmini_messages::MULTITREE_STRIDE;

    use super::*;
    use crate::node::scheduler::sched::SchedulerReaderMessage;

    fn base_config(operating_mode: OperatingMode) -> LocalConfig {
        LocalConfig {
            node_id: 1,
            local_address: Ipv4Addr::new(10, 0, 0, 1),
            operating_mode,
            channel_capacity: 1,
            num_packet_processors: 1,
            channel_backpressure: true,
            ..Default::default()
        }
    }

    fn make_packet(dst_ip: Ipv4Addr) -> Packet {
        Packet::build_ipv4_tcp_packet(Ipv4Addr::new(10, 0, 0, 9), 4000, dst_ip, 5000, b"x")
    }

    fn make_fec_packet(dst_ip: Ipv4Addr, tree_id: u16) -> Packet {
        Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 9),
            4000,
            dst_ip,
            5000,
            Some(crate::node::packet::LosslessTransportMeta {
                session_id: 17,
                tree_id: Some(tree_id),
            }),
            b"x",
        )
    }

    fn make_multicast_fec_packet(dst_ip: Ipv4Addr, tree_id: u16, sequence: u8) -> Packet {
        Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            dst_ip,
            5000,
            Some(crate::node::packet::LosslessTransportMeta {
                session_id: 17,
                tree_id: Some(tree_id),
            }),
            &[sequence],
        )
    }

    fn packet_sequence(packet: &Packet) -> u8 {
        *packet
            .tcp_payload()
            .and_then(|payload| payload.first())
            .expect("forwarded packet should carry its sequence")
    }

    async fn recv_scheduler_sequence(receiver: &mut mpsc::Receiver<SchedulerReaderMessage>) -> u8 {
        let SchedulerReaderMessage::InboundPacket(packet) = receiver
            .recv()
            .await
            .expect("scheduler channel closed before packet arrived")
        else {
            panic!("expected a single packet");
        };
        packet_sequence(&packet)
    }

    async fn wait_for_dispatcher_capacity(dispatcher: &FanoutDispatcher, capacity: usize) {
        timeout(Duration::from_secs(1), async {
            while dispatcher.sender.capacity() != capacity {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dispatcher did not reach the expected pending capacity");
    }

    fn make_sequential_handle_with_lanes(
        config: LocalConfig,
        packet_senders: Vec<mpsc::Sender<ProcessorPacket>>,
        connector_packet_sender: mpsc::Sender<ProcessorPacket>,
    ) -> SequentialProcHandle {
        let (broadcast_sender, _) = broadcast::channel(1);
        let (connector_message_sender, _) = mpsc::channel(1);
        SequentialProcHandle {
            homes: None,
            drops_since_last_log: 0,
            last_drop_log: Instant::now(),
            ordinary_lanes: SequentialProcHandle::ordinary_lanes(&config, packet_senders.len()),
            config,
            broadcast_sender,
            packet_senders,
            connector_packet_sender,
            connector_message_sender,
            sync_tracker: Arc::new(SyncTracker::new()),
            next_sync_nonce: Arc::new(AtomicU64::new(1)),
        }
    }

    fn make_sequential_handle(
        config: LocalConfig,
        packet_sender: mpsc::Sender<ProcessorPacket>,
        connector_packet_sender: mpsc::Sender<ProcessorPacket>,
    ) -> SequentialProcHandle {
        make_sequential_handle_with_lanes(config, vec![packet_sender], connector_packet_sender)
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_reports_many_dropped_runs_at_most_twice_a_second() {
        let (lines, logs) = mpsc::unbounded_channel();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || {
                lines.send(()).unwrap();
                std::io::sink()
            })
            .finish();
        let _log = tracing::subscriber::set_default(subscriber);
        let mut config = base_config(OperatingMode::Normal);
        config.channel_backpressure = false;
        let (mut reader, _queue) = ProcessorHandle::new_sequential_stub_for_test(config);
        for _ in 0..2 {
            for _ in 0..100 {
                reader
                    .process_packets(vec![make_packet([10, 0, 0, 2].into())])
                    .await;
            }
            tokio::time::advance(Duration::from_millis(500)).await;
        }
        reader
            .process_packets(vec![make_packet([10, 0, 0, 2].into())])
            .await;
        assert_eq!(logs.len(), 2);
    }

    #[tokio::test]
    async fn runs_and_single_packets_of_one_flow_share_a_lane_in_order() {
        use ProcessorPacket::{ProcessPacket, ProcessRun};

        let mut config = base_config(OperatingMode::Normal);
        config.channel_backpressure = false;
        let (tx_a, a) = mpsc::channel(4);
        let (tx_b, b) = mpsc::channel(4);
        let mut handle = ProcessorHandle::Sequential(make_sequential_handle_with_lanes(
            config,
            vec![tx_a, tx_b],
            mpsc::channel(1).0,
        ));
        let (src, dst) = ([10, 0, 0, 1].into(), [10, 0, 0, 3].into());
        let packet = |id| Packet::build_ipv4_tcp_packet(src, 4000, dst, 5000, &[id]);
        handle.process_packet(packet(0)).await;
        handle.process_packets((1..=9).map(packet).collect()).await;
        handle.process_packet(packet(10)).await;

        let (mut lane, other) = if a.is_empty() { (b, a) } else { (a, b) };
        assert!(other.is_empty());
        let [
            ProcessPacket(first),
            ProcessRun(Some(run)),
            ProcessRun(None),
            ProcessPacket(last),
        ] = std::array::from_fn(|_| lane.try_recv().unwrap())
        else {
            panic!("expected a run between two single packets");
        };
        let packets = std::iter::once(first)
            .chain(run.into_packets())
            .chain([last]);
        assert!(packets.map(|p| packet_sequence(&p)).eq(0..=10));
    }

    async fn multicast_processor(
        mut config: LocalConfig,
        group_ip: Ipv4Addr,
        tree_id: u16,
        next_hops: Vec<NodeId>,
    ) -> Processor {
        const GROUP_ID: GroupId = 7;
        config.node_id = 2;
        config.local_address = Ipv4Addr::new(10, 0, 0, 2);
        config.virtual_base_addr = Ipv4Addr::new(10, 0, 0, 0);
        config.local_netmask = Ipv4Addr::new(255, 255, 255, 0);
        let (_packet_sender, packet_receiver) = mpsc::channel(1);
        let (_broadcast_sender, broadcast_receiver) = broadcast::channel(8);
        let (sync_ack_sender, _sync_ack_receiver) = mpsc::unbounded_channel();
        let mut processor = Processor::new(
            PacketReceiver::Sequential(packet_receiver),
            broadcast_receiver,
            sync_ack_sender,
            config,
        );

        processor
            .handle_message(ProcessorMessage::UpdateGroupDirectory(vec![
                GroupDirectoryEntry {
                    group_id: GROUP_ID,
                    group_ip,
                },
            ]))
            .await;
        processor
            .handle_message(ProcessorMessage::UpdateGroupRoutes {
                group_id: GROUP_ID,
                src_node_id: 1,
                routes: vec![GroupRoutingTableEntry {
                    route_id: GROUP_ID * MULTITREE_STRIDE + usize::from(tree_id),
                    next_hops,
                    src_node_id: 1,
                    group_id: GROUP_ID,
                }],
            })
            .await;
        processor
    }

    #[tokio::test]
    async fn a_busy_lane_gives_the_refill_task_a_turn_before_the_queue_empties() {
        let (tx, rx) = mpsc::channel(1024);
        let (_control, updates) = broadcast::channel(1);
        let mut lane = Processor::new(
            PacketReceiver::Sequential(rx),
            updates,
            mpsc::unbounded_channel().0,
            LocalConfig::default(),
        );
        let mut running = std::pin::pin!(lane.run(std::future::pending()));
        for _ in 0..tx.max_capacity() {
            tx.try_send(ProcessorPacket::ProcessRun(None)).unwrap();
        }

        // Poll one turn at a time so even a lane that never yields under load
        // runs out of messages and lets the refill task report the failure.
        for _ in 0..3 {
            let sender = tx.clone();
            let refill = tokio::spawn(async move {
                let free = sender.capacity();
                assert!(
                    (1..sender.max_capacity()).contains(&free),
                    "{free} free slots"
                );
                for _ in 0..free {
                    sender.try_send(ProcessorPacket::ProcessRun(None)).unwrap();
                }
            });
            assert!(futures_util::poll!(&mut running).is_pending());
            refill.await.unwrap();
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_lane_finishes_a_blocked_lossless_send_before_moving() {
        use crate::node::home::{self, Home};
        use nextmini_messages::Protocol;

        let group = [10, 0, 0, 200].into();
        let mut config = base_config(OperatingMode::Normal);
        config.protocol = Protocol::Quic;
        let homes = home::channel(&config).unwrap();
        let mut changes = homes.subscribe();
        let mut lane = multicast_processor(config, group, 3, vec![4]).await;
        let (out, mut link) = mpsc::channel(1);
        let scheduler = SchedulerHandle::new_for_test(out, true);
        scheduler.send(make_multicast_fec_packet(group, 3, 0)).await;
        lane.schedulers
            .insert(ScopedNode::new(4, TransportScope::Tree(3)), scheduler);
        let (tx, rx) = mpsc::channel(1);
        lane.packet_receiver = PacketReceiver::Sequential(rx);
        let (_control, rx) = broadcast::channel(1);
        lane.broadcast_receiver = rx;
        tx.try_send(ProcessorPacket::ProcessPacket(make_multicast_fec_packet(
            group, 3, 1,
        )))
        .unwrap();

        let mut running = std::pin::pin!(lane.run(changes.changed()));
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(tx.capacity(), 1, "the lane must own the second packet");
        let next = Home::start("quic", homes.subscribe()).unwrap();
        next.established(&homes);
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(recv_scheduler_sequence(&mut link).await, 0);
        assert!(timeout(Duration::from_secs(1), running).await.unwrap());
        assert_eq!(link.len(), 1);
        assert_eq!(recv_scheduler_sequence(&mut link).await, 1);
    }

    #[tokio::test]
    async fn runs_use_their_tree_on_every_next_hop() {
        use SchedulerReaderMessage::{InboundPacket, InboundRun};
        use TransportScope::{Default, Tree};

        let group_ip = [10, 0, 0, 200].into();
        for hops in [vec![3], vec![3, 4]] {
            let mut config = base_config(OperatingMode::Normal);
            config.channel_backpressure = false;
            let mut processor = multicast_processor(config, group_ip, 3, hops.clone()).await;
            let mut links = Vec::new();
            for (node, scope) in [(3, Default), (3, Tree(3)), (4, Tree(3))] {
                let (tx, rx) = mpsc::channel(4);
                let key = ScopedNode::new(node, scope);
                processor
                    .schedulers
                    .insert(key, SchedulerHandle::new_for_test(tx, false));
                links.push((node, scope, rx));
            }

            let packets = (0..2)
                .map(|n| make_multicast_fec_packet(group_ip, 3, n))
                .collect();
            let run = Run::split(packets).next().unwrap();
            processor.process_run(run).await;
            for (node, scope, mut rx) in links {
                let mut ids = Vec::new();
                while let Ok(message) = rx.try_recv() {
                    match message {
                        InboundPacket(p) => ids.push(packet_sequence(&p)),
                        InboundRun(Some(run)) => {
                            ids.extend(run.into_packets().map(|p| packet_sequence(&p)))
                        }
                        InboundRun(None) => {}
                    }
                }
                let expected: &[u8] = if scope == Tree(3) && hops.contains(&node) {
                    &[0, 1]
                } else {
                    &[]
                };
                assert_eq!(ids, expected, "hops {hops:?}, node {node}, scope {scope:?}");
            }
        }
    }

    #[tokio::test]
    async fn child_scoped_fanout_isolates_blocked_first_child_and_preserves_fifo() {
        const TREE_ID: u16 = 3;
        const BLOCKED_CHILD: NodeId = 3;
        const HEALTHY_CHILD: NodeId = 4;
        const PACKET_COUNT: usize = 2;
        const FANOUT_PENDING_CAPACITY: usize = 1;
        const COMPLETION_BOUND: Duration = Duration::from_secs(1);

        let group_ip = Ipv4Addr::new(10, 0, 0, 200);
        let mut config = base_config(OperatingMode::Normal);
        // Capacity one makes the single packet visible in the blocked scheduler deterministic:
        // its second packet waits in the dispatcher drain until the first packet is consumed.
        config.fanout_pending_capacity = Some(FANOUT_PENDING_CAPACITY);

        let mut processor = multicast_processor(
            config,
            group_ip,
            TREE_ID,
            vec![BLOCKED_CHILD, HEALTHY_CHILD],
        )
        .await;

        let (blocked_sender, mut blocked_receiver) = mpsc::channel(1);
        processor
            .handle_message({
                let scoped_node = ScopedNode::new(BLOCKED_CHILD, TransportScope::Tree(TREE_ID));
                let scheduler = SchedulerHandle::new_for_test(blocked_sender, true);
                ProcessorMessage::AddNode {
                    scoped_node,
                    dispatcher: Some(FanoutDispatcher::new(
                        scoped_node,
                        scheduler.clone(),
                        FANOUT_PENDING_CAPACITY,
                    )),
                    scheduler,
                }
            })
            .await;

        let (healthy_sender, mut healthy_receiver) = mpsc::channel(1);
        processor
            .handle_message({
                let scoped_node = ScopedNode::new(HEALTHY_CHILD, TransportScope::Tree(TREE_ID));
                let scheduler = SchedulerHandle::new_for_test(healthy_sender, true);
                ProcessorMessage::AddNode {
                    scoped_node,
                    dispatcher: Some(FanoutDispatcher::new(
                        scoped_node,
                        scheduler.clone(),
                        FANOUT_PENDING_CAPACITY,
                    )),
                    scheduler,
                }
            })
            .await;

        let forward_task = tokio::spawn(async move {
            for sequence in 0..PACKET_COUNT as u8 {
                processor
                    .process_packet(make_multicast_fec_packet(group_ip, TREE_ID, sequence))
                    .await;
            }
        });

        let healthy_sequences = timeout(COMPLETION_BOUND, async {
            let mut sequences = Vec::with_capacity(PACKET_COUNT);
            while sequences.len() < PACKET_COUNT {
                let SchedulerReaderMessage::InboundPacket(packet) = healthy_receiver
                    .recv()
                    .await
                    .expect("healthy child scheduler channel closed")
                else {
                    panic!("expected a single packet");
                };
                sequences.push(packet_sequence(&packet));
            }
            sequences
        })
        .await
        .expect("healthy child did not receive all packets within the HOL bound");

        assert_eq!(healthy_sequences, vec![0, 1]);
        assert_eq!(
            blocked_receiver.len(),
            1,
            "blocked child scheduler should remain full"
        );
        timeout(COMPLETION_BOUND, forward_task)
            .await
            .expect("child-scoped fan-out should finish admission within the bound")
            .expect("fan-out task panicked");

        let blocked_sequences = timeout(COMPLETION_BOUND, async {
            let mut sequences = Vec::with_capacity(PACKET_COUNT);
            while sequences.len() < PACKET_COUNT {
                sequences.push(recv_scheduler_sequence(&mut blocked_receiver).await);
            }
            sequences
        })
        .await
        .expect("blocked child did not eventually receive all admitted packets");
        assert_eq!(blocked_sequences, vec![0, 1]);
    }

    #[tokio::test]
    async fn fanout_capacity_exhaustion_parks_producer_without_dropping() {
        const SENTINEL: u8 = u8::MAX;
        const TREE_ID: u16 = 7;
        const COMPLETION_BOUND: Duration = Duration::from_secs(1);

        let dst_ip = Ipv4Addr::new(10, 0, 0, 3);
        let scoped_node = ScopedNode::new(3, TransportScope::Tree(TREE_ID));
        let (scheduler_sender, mut scheduler_receiver) = mpsc::channel(1);
        scheduler_sender
            .try_send(SchedulerReaderMessage::InboundPacket(
                make_multicast_fec_packet(dst_ip, TREE_ID, SENTINEL),
            ))
            .expect("failed to prefill scheduler channel");
        let scheduler = SchedulerHandle::new_for_test(scheduler_sender, true);
        let dispatcher = FanoutDispatcher::new(scoped_node, scheduler, 1);

        dispatcher
            .send(make_multicast_fec_packet(dst_ip, TREE_ID, 0))
            .await;
        wait_for_dispatcher_capacity(&dispatcher, 1).await;
        dispatcher
            .send(make_multicast_fec_packet(dst_ip, TREE_ID, 1))
            .await;

        let parked_dispatcher = dispatcher.clone();
        let parked_send = tokio::spawn(async move {
            parked_dispatcher
                .send(make_multicast_fec_packet(dst_ip, TREE_ID, 2))
                .await;
        });
        timeout(COMPLETION_BOUND, async {
            while dispatcher.stats.stall_entries.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("producer did not park after exhausting pending capacity");
        assert!(!parked_send.is_finished());

        assert_eq!(
            recv_scheduler_sequence(&mut scheduler_receiver).await,
            SENTINEL
        );
        let mut sequences = Vec::new();
        for _ in 0..3 {
            sequences.push(
                timeout(
                    COMPLETION_BOUND,
                    recv_scheduler_sequence(&mut scheduler_receiver),
                )
                .await
                .expect("backpressured packet was dropped"),
            );
        }
        timeout(COMPLETION_BOUND, parked_send)
            .await
            .expect("parked producer did not resume")
            .expect("parked producer task panicked");
        assert_eq!(sequences, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn packets_reach_the_scheduler_directly_without_backpressure() {
        let mut config = base_config(OperatingMode::Normal);
        config.channel_backpressure = false;
        let next_hop = 3;
        let (_packet_sender, packet_receiver) = mpsc::channel(1);
        let (broadcast_sender, broadcast_receiver) = broadcast::channel(8);
        let (sync_ack_sender, _sync_ack_receiver) = mpsc::unbounded_channel();
        let mut processor = Processor::new(
            PacketReceiver::Sequential(packet_receiver),
            broadcast_receiver,
            sync_ack_sender,
            config.clone(),
        );
        let (processor_sender, _processor_receiver) = mpsc::channel(1);
        let (connector_sender, _connector_receiver) = mpsc::channel(1);
        let mut handle = make_sequential_handle(config, processor_sender, connector_sender);
        let mut messages = broadcast_sender.subscribe();
        handle.broadcast_sender = broadcast_sender;
        let (scheduler_sender, mut scheduler_receiver) = mpsc::channel(1);
        ProcessorHandle::Sequential(handle)
            .add_node(
                next_hop,
                TransportScope::Default,
                SchedulerHandle::new_for_test(scheduler_sender, false),
            )
            .unwrap();
        processor.handle_message(messages.try_recv().unwrap()).await;

        // No other task gets a turn here, so the scheduler must have the first packet at once.
        // It has room for one packet, and the second one is dropped.
        for port in [4000, 4001] {
            let packet = Packet::build_ipv4_tcp_packet(
                Ipv4Addr::new(10, 0, 0, 1),
                port,
                Ipv4Addr::new(10, 0, 0, 3),
                5000,
                b"x",
            );
            processor.send_packet(packet, next_hop).await;
            assert_eq!(scheduler_receiver.len(), 1);
        }
        let SchedulerReaderMessage::InboundPacket(packet) = scheduler_receiver.try_recv().unwrap()
        else {
            panic!("expected a single packet");
        };
        assert_eq!(packet.flow_id.src_port(), 4000);
    }

    #[tokio::test]
    async fn max_mode_delivers_runs_as_ordered_individual_packets_to_the_connector() {
        let mut config = base_config(OperatingMode::Max);
        config.channel_backpressure = false;
        let (processor, mut local) = mpsc::channel(4);
        let (connector, mut remote) = mpsc::channel(4);
        let mut handle =
            ProcessorHandle::Sequential(make_sequential_handle(config, processor, connector));
        let packet = |id| {
            Packet::build_ipv4_tcp_packet(
                [10, 0, 0, 1].into(),
                4000,
                [10, 0, 0, 2].into(),
                5000,
                &[id],
            )
        };
        handle.process_packets(vec![packet(1), packet(2)]).await;
        handle.process_packet(packet(3)).await;
        handle.process_packets(vec![packet(4)]).await;
        assert!(local.try_recv().is_err());
        for id in 1..=4 {
            let ProcessorPacket::ProcessPacket(packet) = remote.try_recv().unwrap() else {
                panic!("max mode must queue ordinary packets");
            };
            assert_eq!(packet_sequence(&packet), id);
        }
        assert!(remote.try_recv().is_err());
    }

    #[tokio::test]
    async fn lossless_run_waits_for_each_place_on_its_tree_lane() {
        let config = base_config(OperatingMode::Normal);
        let (ordinary, mut other) = mpsc::channel(1);
        let (tree, mut lane) = mpsc::channel(1);
        let mut handle = ProcessorHandle::Sequential(make_sequential_handle_with_lanes(
            config,
            vec![ordinary, tree],
            mpsc::channel(1).0,
        ));
        let packets = (0..3)
            .map(|n| make_multicast_fec_packet([10, 0, 0, 200].into(), 0, n))
            .collect();
        let mut sending = std::pin::pin!(handle.process_packets(packets));
        for id in 0..3 {
            let polled = futures_util::poll!(&mut sending);
            assert_eq!(polled.is_ready(), id == 2);
            let ProcessorPacket::ProcessPacket(packet) = lane.try_recv().unwrap() else {
                panic!("backpressure must admit one packet at a time");
            };
            assert_eq!(packet_sequence(&packet), id);
            assert_eq!(packet.lossless_session_id(), Some(17));
        }
        assert!(other.try_recv().is_err());
        assert!(lane.try_recv().is_err());
    }

    #[tokio::test]
    async fn packets_that_arrive_together_reach_their_link_together() {
        let config = LocalConfig {
            channel_backpressure: false,
            channel_capacity: 8,
            ..base_config(OperatingMode::Normal)
        };
        let next_hop = 3;
        let mut handle = ProcessorHandle::new(config);
        let route = RoutingTableEntry {
            route_id: 1,
            next_hops: vec![next_hop],
            src_node_id: 1,
            dst_node_id: next_hop,
            forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
        };
        handle.update_routing_table(vec![route]).await;
        let (scheduler_sender, mut scheduler_receiver) = mpsc::channel(8);
        let scheduler = SchedulerHandle::new_for_test(scheduler_sender, false);
        handle
            .add_node(next_hop, TransportScope::Default, scheduler)
            .unwrap();
        handle.sync_workers().await;

        let packet = |port, payload: &[u8]| {
            let (src, dst) = (Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 3));
            Packet::build_ipv4_tcp_packet(src, port, dst, 5000, payload)
        };
        let sent = [(4000, b"a"), (4000, b"b"), (4001, b"c"), (4000, b"d")];
        handle
            .process_packets(
                sent.iter()
                    .map(|(port, payload)| packet(*port, *payload))
                    .collect(),
            )
            .await;

        let mut runs = Vec::new();
        for _ in 0..3 {
            let message = timeout(Duration::from_secs(1), scheduler_receiver.recv()).await;
            let Ok(Some(SchedulerReaderMessage::InboundRun(Some(run)))) = message else {
                panic!("expected a run");
            };
            let payload = |packet: Packet| packet.tcp_payload().unwrap()[0] as char;
            runs.push(run.into_packets().map(payload).collect::<String>());
        }
        assert_eq!(runs, ["ab", "c", "d"]);
        assert!(scheduler_receiver.is_empty());
    }

    #[tokio::test]
    async fn fanout_pending_capacity_is_independent_of_scheduler_channel_capacity() {
        const SENTINEL: u8 = u8::MAX;
        const TREE_ID: u16 = 7;
        const FANOUT_PENDING_CAPACITY: usize = 3;

        let config = LocalConfig {
            channel_capacity: 1,
            fanout_pending_capacity: Some(FANOUT_PENDING_CAPACITY),
            ..Default::default()
        };
        let dst_ip = Ipv4Addr::new(10, 0, 0, 3);
        let scoped_node = ScopedNode::new(3, TransportScope::Tree(TREE_ID));
        let (scheduler_sender, mut scheduler_receiver) = mpsc::channel(config.channel_capacity);
        scheduler_sender
            .try_send(SchedulerReaderMessage::InboundPacket(
                make_multicast_fec_packet(dst_ip, TREE_ID, SENTINEL),
            ))
            .expect("failed to prefill scheduler channel");
        let scheduler = SchedulerHandle::new_for_test(scheduler_sender, true);
        let dispatcher = FanoutDispatcher::new(
            scoped_node,
            scheduler,
            config.effective_fanout_pending_capacity(),
        );

        dispatcher
            .send(make_multicast_fec_packet(dst_ip, TREE_ID, 0))
            .await;
        wait_for_dispatcher_capacity(&dispatcher, FANOUT_PENDING_CAPACITY).await;
        for sequence in 1..=FANOUT_PENDING_CAPACITY as u8 {
            dispatcher
                .send(make_multicast_fec_packet(dst_ip, TREE_ID, sequence))
                .await;
        }

        assert_eq!(dispatcher.sender.max_capacity(), FANOUT_PENDING_CAPACITY);
        assert_eq!(dispatcher.sender.capacity(), 0);

        assert_eq!(
            recv_scheduler_sequence(&mut scheduler_receiver).await,
            SENTINEL
        );
        for expected in 0..=FANOUT_PENDING_CAPACITY as u8 {
            assert_eq!(
                timeout(
                    Duration::from_secs(1),
                    recv_scheduler_sequence(&mut scheduler_receiver),
                )
                .await
                .expect("buffered packet did not reach scheduler"),
                expected
            );
        }
    }

    #[tokio::test]
    async fn fanout_dispatcher_is_shared_and_replacement_aborts_old_drain() {
        let config = base_config(OperatingMode::Normal);
        let (_packet_sender, packet_receiver) = mpsc::channel(1);
        let (_broadcast_sender, broadcast_receiver) = broadcast::channel(1);
        let (sync_ack_sender, _sync_ack_receiver) = mpsc::unbounded_channel();
        let mut processor = Processor::new(
            PacketReceiver::Sequential(packet_receiver),
            broadcast_receiver,
            sync_ack_sender,
            config,
        );
        let scoped_node = ScopedNode::new(3, TransportScope::Tree(7));

        let (old_scheduler_sender, _old_scheduler_receiver) = mpsc::channel(1);
        let old_scheduler = SchedulerHandle::new_for_test(old_scheduler_sender, true);
        let old_dispatcher = FanoutDispatcher::new(scoped_node, old_scheduler.clone(), 1);
        let shared_dispatcher = old_dispatcher.clone();
        assert!(
            old_dispatcher
                .sender
                .same_channel(&shared_dispatcher.sender),
            "dispatcher clones should share one pending lane"
        );
        assert!(Arc::ptr_eq(&old_dispatcher.stats, &shared_dispatcher.stats));
        processor
            .handle_message(ProcessorMessage::AddNode {
                scoped_node,
                scheduler: old_scheduler,
                dispatcher: Some(shared_dispatcher),
            })
            .await;

        let (new_scheduler_sender, _new_scheduler_receiver) = mpsc::channel(1);
        let new_scheduler = SchedulerHandle::new_for_test(new_scheduler_sender, true);
        processor
            .handle_message(ProcessorMessage::AddNode {
                scoped_node,
                dispatcher: Some(FanoutDispatcher::new(scoped_node, new_scheduler.clone(), 1)),
                scheduler: new_scheduler,
            })
            .await;
        tokio::task::yield_now().await;

        assert!(old_dispatcher.abort_handle.is_finished());
    }

    fn make_concurrent_handle(
        config: LocalConfig,
        packet_sender: flume::Sender<ProcessorPacket>,
        connector_packet_sender: mpsc::Sender<ProcessorPacket>,
    ) -> ConcurrentProcHandle {
        let (broadcast_sender, _) = broadcast::channel(1);
        let (connector_message_sender, _) = mpsc::channel(1);
        ConcurrentProcHandle {
            homes: None,
            config,
            broadcast_sender,
            packet_sender,
            connector_packet_sender,
            connector_message_sender,
            worker_count: 1,
            sync_tracker: Arc::new(SyncTracker::new()),
            next_sync_nonce: Arc::new(AtomicU64::new(1)),
        }
    }

    #[test]
    fn sequential_try_process_packet_routes_local_packets_to_processor_in_max_mode() {
        let config = base_config(OperatingMode::Max);
        let local_ip = config.local_address;

        let (processor_sender, _processor_receiver) = mpsc::channel(1);
        processor_sender
            .try_send(ProcessorPacket::ProcessPacket(make_packet(local_ip)))
            .expect("failed to fill processor lane");

        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);

        let handle = make_sequential_handle(config, processor_sender, connector_sender);
        assert_eq!(
            handle.try_process_packet(make_packet(local_ip)),
            SendOutcome::WouldBlock
        );
    }

    #[test]
    fn sequential_try_process_packet_routes_remote_packets_to_connector_in_max_mode() {
        let config = base_config(OperatingMode::Max);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (processor_sender, processor_receiver) = mpsc::channel(1);
        drop(processor_receiver);

        let (connector_sender, _connector_receiver) = mpsc::channel(1);
        connector_sender
            .try_send(ProcessorPacket::ProcessPacket(make_packet(remote_ip)))
            .expect("failed to fill connector lane");

        let handle = make_sequential_handle(config, processor_sender, connector_sender);
        assert_eq!(
            handle.try_process_packet(make_packet(remote_ip)),
            SendOutcome::WouldBlock
        );
    }

    #[test]
    fn sequential_try_process_packet_reports_closed_when_processor_lane_closed() {
        let config = base_config(OperatingMode::Normal);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (processor_sender, processor_receiver) = mpsc::channel(1);
        drop(processor_receiver);
        let (connector_sender, _connector_receiver) = mpsc::channel(1);

        let handle = make_sequential_handle(config, processor_sender, connector_sender);
        assert_eq!(
            handle.try_process_packet(make_packet(remote_ip)),
            SendOutcome::Closed
        );
    }

    #[test]
    fn sequential_ingress_spreads_flows_and_keeps_each_on_its_hashed_lane() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 4;
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (processor_senders, mut receivers): (Vec<_>, Vec<_>) = (0..config
            .num_packet_processors)
            .map(|_| mpsc::channel(1))
            .unzip();
        let (connector_sender, _connector_receiver) = mpsc::channel(1);
        let handle = make_sequential_handle_with_lanes(config, processor_senders, connector_sender);

        let mut used = [false; 4];
        for port in 4000..4256 {
            for payload in [b"first".as_slice(), b"second"] {
                let packet = Packet::build_ipv4_tcp_packet(
                    Ipv4Addr::new(10, 0, 0, 9),
                    port,
                    remote_ip,
                    5000,
                    payload,
                );
                let lane = packet.flow_id.hash(receivers.len());
                assert_eq!(handle.try_process_packet(packet), SendOutcome::Queued);
                assert!(
                    matches!(
                        receivers[lane].try_recv(),
                        Ok(ProcessorPacket::ProcessPacket(_))
                    ),
                    "flow from port {port} did not reach lane {lane}"
                );
                used[lane] = true;
            }
        }
        assert!(used.into_iter().all(|used| used));

        for tree in 0..3 {
            assert_eq!(
                handle.select_processor_ingress_lane(make_fec_packet(remote_ip, tree).path()),
                usize::from(tree) + 1
            );
        }
    }

    #[test]
    fn ordinary_flows_avoid_configured_tree_lanes() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 5;
        config.lossless_runtime_config.fec_enabled = true;
        config.lossless_runtime_config.fec_default_tree_ids = vec![0, 2];
        let senders = (0..5).map(|_| mpsc::channel(1).0).collect();
        let handle = make_sequential_handle_with_lanes(config, senders, mpsc::channel(1).0);
        let dst = Ipv4Addr::new(10, 0, 0, 2);
        for port in 4000..4256 {
            let packet =
                Packet::build_ipv4_tcp_packet(Ipv4Addr::new(10, 0, 0, 9), port, dst, 5000, b"data");
            assert_eq!(
                handle.select_processor_ingress_lane(packet.path()),
                [0, 2, 4][packet.flow_id.hash(3)]
            );
        }
        assert_eq!(
            handle.select_processor_ingress_lane(make_fec_packet(dst, 0).path()),
            1
        );
        assert_eq!(
            handle.select_processor_ingress_lane(make_fec_packet(dst, 2).path()),
            3
        );
    }

    #[test]
    fn sequential_lossless_ingress_contract_is_tree_visible_on_dedicated_lane() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 4;
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let mut processor_senders = Vec::new();
        for _ in 0..config.num_packet_processors {
            let (sender, receiver) = mpsc::channel(1);
            drop(receiver);
            processor_senders.push(sender);
        }
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);
        let handle = make_sequential_handle_with_lanes(config, processor_senders, connector_sender);
        let packet = make_fec_packet(remote_ip, 1);

        assert_eq!(
            handle.lossless_ingress_contract(&packet),
            LosslessIngressContract::TreeVisibleNonBlocking
        );
    }

    #[test]
    fn sequential_lossless_ingress_contract_is_shared_with_one_lane() {
        let config = base_config(OperatingMode::Normal);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);
        let (processor_sender, processor_receiver) = mpsc::channel(1);
        drop(processor_receiver);
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);
        let handle = make_sequential_handle(config, processor_sender, connector_sender);

        assert_eq!(
            handle.lossless_ingress_contract(&make_fec_packet(remote_ip, 0)),
            LosslessIngressContract::SharedQueueNonBlocking
        );
    }

    #[test]
    fn sequential_lossless_ingress_contract_is_shared_on_hashed_lane() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 4;
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);
        let mut processor_senders = Vec::new();
        for _ in 0..config.num_packet_processors {
            let (sender, receiver) = mpsc::channel(1);
            drop(receiver);
            processor_senders.push(sender);
        }
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);
        let handle = make_sequential_handle_with_lanes(config, processor_senders, connector_sender);

        assert_eq!(
            handle.lossless_ingress_contract(&make_fec_packet(remote_ip, 7)),
            LosslessIngressContract::SharedQueueNonBlocking
        );
    }

    #[test]
    fn sequential_try_process_packet_exposes_per_tree_backpressure_domains() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 4;
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let mut processor_senders = Vec::new();
        // Keep receivers alive so lanes can become Full instead of Closed.
        let mut _processor_receivers = Vec::new();
        for _ in 0..config.num_packet_processors {
            let (sender, receiver) = mpsc::channel(1);
            processor_senders.push(sender);
            _processor_receivers.push(receiver);
        }
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);
        let handle = make_sequential_handle_with_lanes(config, processor_senders, connector_sender);

        let blocked_tree = 0;
        let writable_tree = 1;
        let blocked_lane =
            handle.select_processor_ingress_lane(make_fec_packet(remote_ip, blocked_tree).path());
        let writable_lane =
            handle.select_processor_ingress_lane(make_fec_packet(remote_ip, writable_tree).path());
        assert_ne!(blocked_lane, writable_lane);
        handle.packet_senders[blocked_lane]
            .try_send(ProcessorPacket::ProcessPacket(make_packet(remote_ip)))
            .expect("failed to fill selected tree lane");

        let blocked_attempt = ProcessorHandle::Sequential(handle.clone())
            .try_submit_lossless_packet(make_fec_packet(remote_ip, blocked_tree));
        assert_eq!(
            blocked_attempt.contract,
            LosslessIngressContract::TreeVisibleNonBlocking
        );
        assert_eq!(blocked_attempt.outcome, SendOutcome::WouldBlock);

        let writable_attempt = ProcessorHandle::Sequential(handle)
            .try_submit_lossless_packet(make_fec_packet(remote_ip, writable_tree));
        assert_eq!(
            writable_attempt.contract,
            LosslessIngressContract::TreeVisibleNonBlocking
        );
        assert_eq!(writable_attempt.outcome, SendOutcome::Queued);
    }

    #[test]
    fn sequential_process_packet_blocking_routes_fec_tree_to_selected_lane() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 4;
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let mut processor_senders = Vec::new();
        let mut processor_receivers = Vec::new();
        for _ in 0..config.num_packet_processors {
            let (sender, receiver) = mpsc::channel(1);
            processor_senders.push(sender);
            processor_receivers.push(receiver);
        }
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);
        let handle = make_sequential_handle_with_lanes(config, processor_senders, connector_sender);

        let packet = make_fec_packet(remote_ip, 3);
        let expected_lane = handle.select_processor_ingress_lane(packet.path());
        handle.process_packet_blocking(packet);

        for (idx, receiver) in processor_receivers.iter_mut().enumerate() {
            let recv_result = receiver.try_recv();
            if idx == expected_lane {
                assert!(
                    recv_result.is_ok(),
                    "expected selected lane to receive packet"
                );
            } else {
                assert!(
                    matches!(recv_result, Err(mpsc::error::TryRecvError::Empty)),
                    "unexpected packet on non-selected lane {idx}"
                );
            }
        }
    }

    #[test]
    fn sequential_max_remote_lossless_ingress_contract_uses_shared_queue() {
        let config = base_config(OperatingMode::Max);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (processor_sender, processor_receiver) = mpsc::channel(1);
        drop(processor_receiver);
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);

        let handle = make_sequential_handle(config, processor_sender, connector_sender);
        let packet = make_fec_packet(remote_ip, 9);

        assert_eq!(
            handle.lossless_ingress_contract(&packet),
            LosslessIngressContract::SharedQueueNonBlocking
        );
    }

    #[test]
    fn concurrent_try_process_packet_routes_remote_packets_to_connector_in_max_mode() {
        let config = base_config(OperatingMode::Max);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (packet_sender, packet_receiver) = flume::bounded(1);
        drop(packet_receiver);

        let (connector_sender, _connector_receiver) = mpsc::channel(1);
        connector_sender
            .try_send(ProcessorPacket::ProcessPacket(make_packet(remote_ip)))
            .expect("failed to fill connector lane");

        let handle = make_concurrent_handle(config, packet_sender, connector_sender);
        assert_eq!(
            handle.try_process_packet(make_packet(remote_ip)),
            SendOutcome::WouldBlock
        );
    }

    #[test]
    fn concurrent_try_process_packet_reports_closed_when_processor_lane_closed() {
        let config = base_config(OperatingMode::Normal);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (packet_sender, packet_receiver) = flume::bounded(1);
        drop(packet_receiver);
        let (connector_sender, _connector_receiver) = mpsc::channel(1);

        let handle = make_concurrent_handle(config, packet_sender, connector_sender);
        assert_eq!(
            handle.try_process_packet(make_packet(remote_ip)),
            SendOutcome::Closed
        );
    }

    #[test]
    fn concurrent_try_submit_lossless_packet_reports_shared_queue_backpressure() {
        let config = base_config(OperatingMode::Normal);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (packet_sender, _packet_receiver) = flume::bounded(1);
        let (connector_sender, connector_receiver) = mpsc::channel(1);
        drop(connector_receiver);

        packet_sender
            .try_send(ProcessorPacket::ProcessPacket(make_packet(remote_ip)))
            .expect("failed to fill shared concurrent ingress queue");

        let handle = make_concurrent_handle(config, packet_sender, connector_sender);
        let attempt = ProcessorHandle::Concurrent(handle)
            .try_submit_lossless_packet(make_fec_packet(remote_ip, 5));

        assert_eq!(
            attempt.contract,
            LosslessIngressContract::SharedQueueNonBlocking
        );
        assert_eq!(attempt.outcome, SendOutcome::WouldBlock);
    }

    #[test]
    fn processor_handle_try_process_packet_reports_queued() {
        let config = base_config(OperatingMode::Normal);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (processor_sender, _processor_receiver) = mpsc::channel(1);
        let (connector_sender, _connector_receiver) = mpsc::channel(1);
        let inner = make_sequential_handle(config, processor_sender, connector_sender);
        let handle = ProcessorHandle::Sequential(inner);

        assert_eq!(
            handle.try_process_packet(make_packet(remote_ip)),
            SendOutcome::Queued
        );
    }

    #[test]
    fn processor_handle_try_submit_lossless_packet_reports_contract_and_outcome() {
        let config = base_config(OperatingMode::Normal);
        let remote_ip = Ipv4Addr::new(10, 0, 0, 2);

        let (processor_sender, _processor_receiver) = mpsc::channel(1);
        let (connector_sender, _connector_receiver) = mpsc::channel(1);
        let inner = make_sequential_handle(config, processor_sender, connector_sender);
        let handle = ProcessorHandle::Sequential(inner);

        let attempt = handle.try_submit_lossless_packet(make_fec_packet(remote_ip, 3));
        assert_eq!(
            attempt.contract,
            LosslessIngressContract::SharedQueueNonBlocking
        );
        assert_eq!(attempt.outcome, SendOutcome::Queued);
    }
}
