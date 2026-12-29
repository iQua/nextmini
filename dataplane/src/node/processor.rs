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
use crate::node::header::Header;
use crate::node::home::{self, Changes, Homes};
use crate::node::local::interface::LocalInterfaceHandle;
use crate::node::network::framing::Drops;
use crate::node::network::scope::{ScopedNode, TransportScope};
use crate::node::network::tcp_max::TcpMaxClient;
use crate::node::packet::{Envelope, Packet};
#[cfg(feature = "python-extension")]
use crate::node::python::interface::PythonInterfaceHandle;
use crate::node::route::{HopBuffer, RoutingTable};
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

fn uses_connector(config: &LocalConfig, packet: &Packet) -> bool {
    config.operating_mode == OperatingMode::Max
        && !packet.envelope.lossless
        && packet.envelope.header.is_none()
        && config.ip_to_node_id(packet.flow_id.dst_ip()) != config.node_id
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
            drops: Drops::default(),
            connector_packet_sender,
            connector_message_sender,
            sync_tracker: Arc::new(SyncTracker::new()),
            next_sync_nonce: Arc::new(AtomicU64::new(1)),
        };

        (ProcessorHandle::Sequential(handle), packet_receiver)
    }

    pub(super) fn config(&self) -> &LocalConfig {
        match self {
            Self::Sequential(handle) => &handle.config,
            Self::Concurrent(handle) => &handle.config,
        }
    }

    pub(super) fn is_local(&self, flow_id: FlowId) -> bool {
        let config = self.config();
        config.ip_to_node_id(flow_id.dst_ip()) == config.node_id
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
        let config = self.config();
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

    /// Each link or TUN reader owns a handle and counts all of its queue drops together.
    pub(crate) async fn process_input(&mut self, packet: Packet) {
        let id = packet.flow_id;
        if !self.enqueue(packet).await {
            let drops = match self {
                Self::Sequential(h) => &mut h.drops,
                Self::Concurrent(h) => &mut h.drops,
            };
            drops.add(
                1,
                "processor or connector channel full or closed",
                None,
                Some(id),
            );
        }
    }

    pub async fn process_packet(&self, packet: Packet) {
        let flow_id = packet.flow_id;
        if !self.enqueue(packet).await {
            warn!(
                flow_id,
                "Local packet dropped because the processor or connector channel is full or closed"
            );
        }
    }

    async fn enqueue(&self, packet: Packet) -> bool {
        if !self.config().channel_backpressure {
            return self.try_process_packet(packet) == SendOutcome::Queued;
        }
        let connector = uses_connector(self.config(), &packet);
        match self {
            Self::Sequential(h) => {
                let sender = if connector {
                    &h.connector_packet_sender
                } else {
                    &h.packet_senders[h.select_processor_ingress_lane(&packet)]
                };
                sender
                    .send(ProcessorPacket::ProcessPacket(packet))
                    .await
                    .is_ok()
            }
            Self::Concurrent(h) => {
                let message = ProcessorPacket::ProcessPacket(packet);
                if connector {
                    h.connector_packet_sender.send(message).await.is_ok()
                } else {
                    h.packet_sender.send_async(message).await.is_ok()
                }
            }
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
            self.process_input(packet).await;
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
        reason = "Synchronous entry point for Rust callers outside the Tokio runtime."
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
        header: Option<Header>,
    ) -> (super::connector::FlowRoute, Option<NodeId>) {
        let (reply, route) = tokio::sync::oneshot::channel();
        let _ = self
            .connector_message_sender()
            .send(ConnectorMessage::RouteFlow(flow_id, header, reply))
            .await;
        route
            .await
            .unwrap_or((super::connector::FlowRoute::None, None))
    }
}

#[derive(Clone, Debug)]
pub struct SequentialProcHandle {
    drops: Drops,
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
            drops: Drops::default(),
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

    pub fn try_process_packet(&self, packet: Packet) -> SendOutcome {
        if uses_connector(&self.config, &packet) {
            self.try_send_to_connector(packet)
        } else {
            self.try_send_to_processor(packet)
        }
    }

    fn lossless_ingress_contract(&self, packet: &Packet) -> LosslessIngressContract {
        if !uses_connector(&self.config, packet)
            && let Some(tree_id) = packet.lossless_fec_tree_id()
            && usize::from(tree_id) + 1 < self.packet_senders.len()
        {
            return LosslessIngressContract::TreeVisibleNonBlocking;
        }
        LosslessIngressContract::SharedQueueNonBlocking
    }

    fn select_processor_ingress_lane(&self, packet: &Packet) -> usize {
        self.ingress_lane(packet.flow_id, packet.envelope)
    }

    fn ingress_lane(&self, flow_id: FlowId, envelope: Envelope) -> usize {
        let lane_count = self.packet_senders.len();
        if lane_count <= 1 {
            return 0;
        }
        // The source knows the endpoint addresses before the first hop. A link
        // reader only knows the session label. Both must select the same lane.
        let flow_id = if envelope.lossless {
            u128::from(flow_id as u64)
        } else {
            flow_id
        };
        match envelope.scope {
            TransportScope::Default | TransportScope::TbpData | TransportScope::TbpControl => {
                self.ordinary_lanes[flow_id.hash(self.ordinary_lanes.len())]
            }
            TransportScope::Tree(tree_id) if usize::from(tree_id) + 1 < lane_count => {
                usize::from(tree_id) + 1
            }
            TransportScope::Tree(tree_id) => {
                let hasher = JumpHasher::new_with_keys(FLOW_TREE_HASH_KEY_0, FLOW_TREE_HASH_KEY_1);
                hasher.slot(&(flow_id, tree_id), lane_count as u32) as usize
            }
        }
    }

    fn process_run(&mut self, run: Run) {
        let lane = self.ingress_lane(run.flow_id, run.envelope);
        let dropped = run.try_send(
            &self.packet_senders[lane],
            ProcessorPacket::ProcessRun,
            ProcessorPacket::ProcessPacket,
        );
        if dropped > 0 {
            self.drops
                .add(dropped, "processor channel full or closed", None, None);
        }
    }

    fn send_link_probe_packets(&self, node_id: NodeId, packets: Vec<Packet>) {
        let msg = ProcessorPacket::SendLinkProbePackets { node_id, packets };
        let _ = self.packet_senders[0].try_send(msg);
    }

    fn try_send_to_processor(&self, packet: Packet) -> SendOutcome {
        let idx = self.select_processor_ingress_lane(&packet);
        let sender = &self.packet_senders[idx];
        map_tokio_try_send_outcome(sender.try_send(ProcessorPacket::ProcessPacket(packet)))
    }

    fn try_send_to_connector(&self, packet: Packet) -> SendOutcome {
        map_tokio_try_send_outcome(
            self.connector_packet_sender
                .try_send(ProcessorPacket::ProcessPacket(packet)),
        )
    }

    /// Blocking sends must run outside the Tokio runtime.
    pub fn process_packet_blocking(&self, packet: Packet) {
        if uses_connector(&self.config, &packet) {
            self.send_to_connector_blocking(packet);
        } else {
            self.send_to_processor_blocking(packet);
        }
    }

    fn send_to_processor_blocking(&self, packet: Packet) {
        let idx = self.select_processor_ingress_lane(&packet);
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
    drops: Drops,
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
            drops: Drops::default(),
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

    pub fn try_process_packet(&self, packet: Packet) -> SendOutcome {
        if uses_connector(&self.config, &packet) {
            self.try_send_to_connector(packet)
        } else {
            self.try_send_to_processor(packet)
        }
    }

    fn lossless_ingress_contract(&self, _packet: &Packet) -> LosslessIngressContract {
        LosslessIngressContract::SharedQueueNonBlocking
    }

    pub fn process_packet_blocking(&self, packet: Packet) {
        if uses_connector(&self.config, &packet) {
            self.send_to_connector_blocking(packet);
        } else {
            self.send_to_processor_blocking(packet);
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
    fn new(scoped_node: ScopedNode, mut scheduler: SchedulerHandle, capacity: usize) -> Self {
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
    local_interface: Option<LocalInterfaceHandle>,

    // channel senders for packets in user-space TCP flows
    user_space_senders: AHashMap<FlowId, UserSpaceSender>,

    // the user-space TCP server handle
    server: Option<Arc<UserSpaceServer>>,

    // the routing table
    routing_table: RoutingTable,
    drops: Drops,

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
            drops: Drops::default(),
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
                self.local_interface = Some(local_interface);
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

    fn next_hops(
        &mut self,
        flow_id: &mut FlowId,
        envelope: &mut Envelope,
        count: usize,
    ) -> Option<HopBuffer> {
        let local = self.routing_table.local_id;
        let tree = envelope.scope.tree_id();
        if self.config.tbp_enabled() {
            // This node opens no per-tree links. The path in the header still names the tree.
            envelope.scope = TransportScope::Default;
        }
        if let Some(header) = &mut envelope.header {
            let mut hops = match self.routing_table.follow(*header, flow_id) {
                Ok(hops) => hops,
                Err(reason) => {
                    self.drops.add(count, reason, Some(*header), Some(*flow_id));
                    return None;
                }
            };
            if hops.iter().any(|&hop| hop != local) && !header.advance() {
                self.drops
                    .add(count, "hop limit reached", Some(*header), Some(*flow_id));
                // A member of a multicast tree can also be a relay.
                hops.retain(|hop| *hop == local);
            }
            return (!hops.is_empty()).then_some(hops);
        }

        if self.config.ip_to_node_id(flow_id.dst_ip()) == local {
            return Some(HopBuffer::from(&[local][..]));
        }
        let path = if envelope.lossless {
            self.routing_table.choose_lossless_path(flow_id, tree)
        } else {
            self.routing_table
                .choose_path(*flow_id, tree, self.flowstats_reporter.as_ref())
        };
        match path {
            Ok((header, hops)) => {
                envelope.header = Some(header);
                Some(hops)
            }
            Err(reason) => {
                self.drops.add(count, &reason, None, Some(*flow_id));
                None
            }
        }
    }

    /// Keep a run together on its way to one link or to the TUN interface.
    async fn process_run(&mut self, mut run: Run) {
        let count = run.count();
        let Some(hops) = self.next_hops(&mut run.flow_id, &mut run.envelope, count) else {
            return;
        };
        if let [next_hop_id] = hops[..] {
            if next_hop_id == self.routing_table.local_id {
                if !run.envelope.lossless
                    && run.flow_id.dst_ip() == self.config.local_address
                    && let Some(local_interface) = &mut self.local_interface
                {
                    if let Some(header) = run.envelope.header
                        && (!self.routing_table.matches_inner(header, run.flow_id)
                            || !run.addresses_match())
                    {
                        self.drops.add(
                            count,
                            "inner addresses outside path",
                            Some(header),
                            Some(run.flow_id),
                        );
                        return;
                    }
                    return local_interface.write_run(run);
                }
            } else if let Some(scheduler) = self
                .schedulers
                .get_mut(&ScopedNode::new(next_hop_id, run.envelope.scope))
            {
                return scheduler.send_run(run);
            }
        }
        for packet in run.into_packets() {
            self.forward_packet(packet, &hops).await;
        }
    }

    async fn process_packet(&mut self, mut packet: Packet) {
        if let Some(hops) = self.next_hops(&mut packet.flow_id, &mut packet.envelope, 1) {
            self.forward_packet(packet, &hops).await;
        }
    }

    async fn forward_packet(&mut self, packet: Packet, hops: &[NodeId]) {
        let Some((&last, others)) = hops.split_last() else {
            error!(flow_id = packet.flow_id, "No next hops available");
            return;
        };
        for &hop in others {
            self.send_packet(packet.clone(), hop).await;
        }
        self.send_packet(packet, last).await;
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
        let mut packet = packet;
        if next_hop_id == self.routing_table.local_id {
            if let Some(session_id) = packet.lossless_session_id() {
                let Some(handle) = &self.lossless_handle else {
                    self.drops.add(
                        1,
                        "no session runtime",
                        packet.envelope.header,
                        Some(packet.flow_id),
                    );
                    return;
                };
                let source = packet.envelope.header.map_or_else(
                    || self.config.ip_to_node_id(packet.flow_id.src_ip()),
                    |header| header.source as NodeId,
                );
                let frame = LosslessInboundFrame {
                    bytes: packet.into_bytes(),
                    peer_id: (source != INVALID).then_some(source),
                };
                handle.deliver(session_id, frame).await;
                return;
            }
            if let Some(header) = packet.envelope.header {
                packet.check_delivery_flow();
                if !self.routing_table.matches_inner(header, packet.flow_id) {
                    self.drops.add(
                        1,
                        "inner addresses outside path",
                        Some(header),
                        Some(packet.flow_id),
                    );
                    return;
                }
            }
            // local TUN delivery: use the destination IP address to distinguish between the TUN interface
            // and user-space TCP clients or servers
            if packet.flow_id.dst_ip() == self.config.local_address {
                if let Some(ref mut local_interface) = self.local_interface {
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
                    && let Err(err) = sender.try_send(packet)
                {
                    let packet = err.into_inner();
                    self.drops.add(
                        1,
                        "user-space queue full or closed",
                        packet.envelope.header,
                        Some(packet.flow_id),
                    );
                }
            }
        } else {
            let scope = packet.envelope.scope;
            let key = ScopedNode::new(next_hop_id, scope);
            if let Some(dispatcher) = self.fanout_dispatchers.get(&key) {
                dispatcher.send(packet).await;
            } else if let Some(scheduler) = self.schedulers.get_mut(&key) {
                scheduler.send(packet).await;
            } else {
                self.drops.add(
                    1,
                    "no scheduler for scoped transport",
                    packet.envelope.header,
                    Some(packet.flow_id),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use crate::node::header::{Header, MAX_HOPS, TEST_HEADER};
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
        Packet::lossless([10, 0, 0, 9].into(), dst_ip, 17, Some(tree_id), vec![b'x'])
    }

    fn make_multicast_fec_packet(dst_ip: Ipv4Addr, tree_id: u16, sequence: u8) -> Packet {
        Packet::lossless(
            [10, 0, 0, 1].into(),
            dst_ip,
            17,
            Some(tree_id),
            vec![sequence],
        )
    }

    fn packet_sequence(packet: &Packet) -> u8 {
        if packet.envelope.lossless {
            packet.bytes()[0]
        } else {
            packet
                .tcp_payload()
                .expect("forwarded packet should carry its sequence")[0]
        }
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
            drops: Drops::default(),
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

    #[tokio::test]
    async fn a_local_producer_warns_with_each_flow_id_when_the_queue_is_full() {
        let mut config = base_config(OperatingMode::Normal);
        config.channel_backpressure = false;
        let (producer, queue) = ProcessorHandle::new_sequential_stub_for_test(config);
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        producer
            .process_packet(make_packet([10, 0, 0, 2].into()))
            .await;
        let dropped = [3, 4].map(|dst| make_packet([10, 0, 0, dst].into()));
        let ids = dropped.each_ref().map(|packet| packet.flow_id);
        for packet in dropped {
            producer.process_packet(packet).await;
        }
        drop(guard);
        let log = std::io::read_to_string(reader).unwrap();
        assert_eq!(queue.len(), 1);
        assert_eq!(log.matches("WARN").count(), 2, "{log}");
        for id in ids {
            assert!(log.contains(&format!("flow_id={id}")), "{log}");
        }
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
        for expected in 1..=2 {
            for _ in 0..100 {
                reader
                    .process_packets(vec![make_packet([10, 0, 0, 2].into())])
                    .await;
            }
            assert_eq!(logs.len(), expected);
            tokio::time::advance(Duration::from_millis(500)).await;
        }
        reader
            .process_packets(vec![make_packet([10, 0, 0, 2].into())])
            .await;
        assert_eq!(logs.len(), 3);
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
                    route_id: 9_000_001,
                    tree_id,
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
        let mut scheduler = SchedulerHandle::new_for_test(out, true);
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
    async fn runs_use_their_tree_on_every_next_hop_or_the_main_link_with_tbp() {
        use SchedulerReaderMessage::{InboundPacket, InboundRun};
        use TransportScope::{Default, Tree};

        let group_ip = [10, 0, 0, 200].into();
        for (tbp, hops) in [
            (false, vec![3]),
            (false, vec![3, 4]),
            (true, vec![3]),
            (true, vec![3, 4]),
        ] {
            let mut config = base_config(OperatingMode::Normal);
            config.channel_backpressure = false;
            config.lossless_runtime_config.tbp.enabled = tbp;
            let mut processor = multicast_processor(config, group_ip, 3, hops.clone()).await;
            let used = if tbp { Default } else { Tree(3) };
            let mut links = Vec::new();
            for (node, scope) in [(3, Default), (3, Tree(3)), (4, Default), (4, Tree(3))] {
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
                let expected: &[u8] = if scope == used && hops.contains(&node) {
                    &[0, 1]
                } else {
                    &[]
                };
                assert_eq!(
                    ids, expected,
                    "tbp {tbp}, hops {hops:?}, node {node}, scope {scope:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_relay_with_tbp_sends_the_frames_of_a_tree_link_on_the_main_link() {
        let group_ip = [10, 0, 0, 200].into();
        let mut config = base_config(OperatingMode::Normal);
        config.lossless_runtime_config.tbp.enabled = true;
        let mut relay = multicast_processor(config, group_ip, 3, vec![4]).await;
        let mut main = link(&mut relay, 4);
        relay
            .process_packet(make_multicast_fec_packet(group_ip, 3, 7))
            .await;
        let mut packet = take(&mut main);
        // as it arrives from a neighbor without TBP
        packet.envelope.scope = TransportScope::Tree(3);
        relay.process_packet(packet).await;
        assert_eq!(packet_sequence(&take(&mut main)), 7);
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
            drops: Drops::default(),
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
                handle.select_processor_ingress_lane(&make_fec_packet(remote_ip, tree)),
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
                handle.select_processor_ingress_lane(&packet),
                [0, 2, 4][packet.flow_id.hash(3)]
            );
        }
        assert_eq!(
            handle.select_processor_ingress_lane(&make_fec_packet(dst, 0)),
            1
        );
        assert_eq!(
            handle.select_processor_ingress_lane(&make_fec_packet(dst, 2)),
            3
        );
    }

    #[test]
    fn main_link_lossless_lane_hashes_only_the_session_label() {
        let mut config = base_config(OperatingMode::Normal);
        config.num_packet_processors = 4;
        let senders = (0..4).map(|_| mpsc::channel(1).0).collect();
        let handle = make_sequential_handle_with_lanes(config, senders, mpsc::channel(1).0);
        for label in 0..32 {
            let packet = Packet::from_link(
                Header {
                    kind: 0x88b5,
                    label,
                    ..TEST_HEADER
                },
                TransportScope::Default,
                vec![0; 32].into(),
            );
            assert_eq!(
                handle.select_processor_ingress_lane(&packet),
                u128::from(label).hash(4)
            );
        }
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
            handle.select_processor_ingress_lane(&make_fec_packet(remote_ip, blocked_tree));
        let writable_lane =
            handle.select_processor_ingress_lane(&make_fec_packet(remote_ip, writable_tree));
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
        let expected_lane = handle.select_processor_ingress_lane(&packet);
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

    fn path(number: usize, hops: &[NodeId]) -> RoutingTableEntry {
        RoutingTableEntry {
            route_id: number,
            src_node_id: 1,
            dst_node_id: 2,
            next_hops: hops.to_vec(),
            forward_mode: nextmini_messages::RouteForwardingMode::Unicast,
        }
    }

    fn worker(node: NodeId, routes: Vec<RoutingTableEntry>) -> Processor {
        let config = LocalConfig {
            node_id: node,
            local_address: [10, 0, 0, node as u8].into(),
            ..base_config(OperatingMode::Normal)
        };
        let mut worker = Processor::new(
            PacketReceiver::Sequential(mpsc::channel(1).1),
            broadcast::channel(1).1,
            mpsc::unbounded_channel().0,
            config,
        );
        worker.routing_table.install_routes(routes);
        worker
    }

    fn link(worker: &mut Processor, node: NodeId) -> mpsc::Receiver<SchedulerReaderMessage> {
        let (tx, rx) = mpsc::channel(16);
        worker.schedulers.insert(
            ScopedNode::new(node, TransportScope::Default),
            SchedulerHandle::new_for_test(tx, false),
        );
        rx
    }

    fn take(rx: &mut mpsc::Receiver<SchedulerReaderMessage>) -> Packet {
        let SchedulerReaderMessage::InboundPacket(packet) = rx.try_recv().expect("missing packet")
        else {
            panic!("expected one packet");
        };
        packet
    }

    fn ip(src: u8, dst: u8) -> Packet {
        Packet::build_ipv4_tcp_packet(
            [192, 168, 0, src].into(),
            4100,
            [192, 168, 0, dst].into(),
            5200,
            b"x",
        )
    }

    fn arriving(header: Header) -> Packet {
        let mut packet = ip(1, 2);
        packet.envelope.header = Some(header);
        packet
    }

    fn sink(worker: &mut Processor, id: FlowId) -> mpsc::Receiver<Packet> {
        let (tx, rx) = mpsc::channel(8);
        worker.user_space_senders.insert(id, tx);
        rx
    }

    #[tokio::test]
    async fn pinned_path_beats_the_relays_own_choice_over_three_nodes() {
        let packet = ip(1, 2);
        let id = packet.flow_id;
        let mut first = worker(1, vec![path(1, &[3]), path(2, &[3])]);
        let mut last = worker(2, vec![path(1, &[2]), path(2, &[2])]);
        let (own, _) = first.routing_table.choose_path(id, None, None).unwrap();
        let pinned = 3 - own.path;
        let mut relay = worker(
            3,
            vec![path(own.path as usize, &[4]), path(pinned as usize, &[2])],
        );
        let (_, own_hops) = relay.routing_table.choose_path(id, None, None).unwrap();
        assert_eq!(&own_hops[..], &[4]);
        let mut a = link(&mut first, 3);
        let b = link(&mut relay, 4);
        let mut c = link(&mut relay, 2);
        let mut delivered = sink(&mut last, id);
        first
            .handle_message(ProcessorMessage::PinRouteForFlow(id, pinned as usize))
            .await;
        first.process_packet(packet.clone()).await;
        let chosen = take(&mut a);
        let header = chosen.envelope.header.unwrap();
        assert_eq!(
            (header.path, header.source, header.destination, header.hops),
            (pinned, 1, 2, MAX_HOPS)
        );
        relay.process_packet(chosen).await;
        assert!(b.is_empty());
        let forwarded = take(&mut c);
        assert_eq!(
            forwarded.envelope.header,
            Some(Header {
                hops: MAX_HOPS - 1,
                ..header
            })
        );
        last.process_packet(forwarded).await;
        assert_eq!(delivered.try_recv().unwrap().bytes(), packet.bytes());
    }

    #[tokio::test]
    async fn relay_follows_the_wire_label_and_decrements_a_run_once() {
        use crate::node::network::framing::{RunFinder, write_records};

        let mut relay = worker(3, vec![path(1, &[4, 5])]);
        let mut even = link(&mut relay, 4);
        let mut odd = link(&mut relay, 5);
        for (label, output) in [(0, &mut even), (1, &mut odd)] {
            let header = Header {
                label,
                hops: 2,
                ..TEST_HEADER
            };
            let packets = vec![arriving(header); 9];
            let mut input = Vec::new();
            write_records(&mut input, &packets, &mut None)
                .await
                .unwrap();
            let mut runs = Vec::new();
            RunFinder::new(TransportScope::Default)
                .add(input.into(), &mut runs)
                .unwrap();
            assert_eq!(runs.len(), 1);
            let loose = Run::split(packets).next().unwrap();
            for run in [loose, runs.pop().unwrap()] {
                relay.process_run(run).await;
                let SchedulerReaderMessage::InboundRun(Some(run)) = output.try_recv().unwrap()
                else {
                    panic!("missing run")
                };
                assert_eq!(run.count(), 9);
                let packets: Vec<_> = run.into_packets().collect();
                for packet in &packets {
                    assert_eq!(packet.envelope.header, Some(Header { hops: 1, ..header }));
                }
                let mut wire = Vec::new();
                write_records(&mut wire, &packets, &mut None).await.unwrap();
                assert_eq!(wire.len(), Header::LEN + 9 * (4 + packets[0].packet_size));
                assert_eq!(
                    Header::parse(&wire[4..]),
                    Some(Header { hops: 1, ..header })
                );
                // The nine packets reserved two slots in the queue.
                assert!(matches!(
                    output.try_recv(),
                    Ok(SchedulerReaderMessage::InboundRun(None))
                ));
            }
        }
    }

    #[tokio::test]
    async fn bad_or_replaced_paths_drop_without_affecting_the_next_packet() {
        let mut relay = worker(3, vec![path(1, &[2])]);
        let mut output = link(&mut relay, 2);
        for bad in [
            Header {
                path: 0,
                ..TEST_HEADER
            },
            Header {
                path: 99,
                ..TEST_HEADER
            },
            Header {
                source: 9,
                ..TEST_HEADER
            },
            Header {
                destination: 9,
                ..TEST_HEADER
            },
            Header {
                hops: 1,
                ..TEST_HEADER
            },
            Header {
                hops: 0,
                ..TEST_HEADER
            },
        ] {
            relay.process_packet(arriving(bad)).await;
            assert!(output.is_empty(), "{bad:?}");
            relay.process_packet(arriving(TEST_HEADER)).await;
            assert_eq!(take(&mut output).envelope.header.unwrap().hops, 63);
        }
        relay.routing_table.install_routes(vec![path(2, &[2])]);
        relay.process_packet(arriving(TEST_HEADER)).await;
        assert!(output.is_empty());
        relay
            .process_packet(arriving(Header {
                path: 2,
                ..TEST_HEADER
            }))
            .await;
        assert_eq!(take(&mut output).envelope.header.unwrap().path, 2);
    }

    #[tokio::test]
    async fn a_packet_crosses_200_hops() {
        let original = ip(1, 2);
        let mut packet = original.clone();
        let mut node = 1;
        for next in (3..=201).chain([2]) {
            let mut relay = worker(node, vec![path(1, &[next])]);
            let mut output = link(&mut relay, next);
            relay.process_packet(packet).await;
            packet = take(&mut output);
            node = next;
        }
        assert_eq!(packet.envelope.header.unwrap().hops, 255 - 199);
        let mut last = worker(2, vec![path(1, &[2])]);
        let mut delivered = sink(&mut last, original.flow_id);
        last.process_packet(packet).await;
        assert_eq!(delivered.try_recv().unwrap().bytes(), original.bytes());
    }

    #[tokio::test]
    async fn two_node_loop_stops_at_the_hop_limit() {
        let mut a = worker(1, vec![path(1, &[3])]);
        let mut b = worker(3, vec![path(1, &[1])]);
        let mut ab = link(&mut a, 3);
        let mut ba = link(&mut b, 1);
        a.process_packet(ip(1, 2)).await;
        for hops in (1..=MAX_HOPS).rev() {
            let (worker, incoming) = if hops % 2 == MAX_HOPS % 2 {
                (&mut b, &mut ab)
            } else {
                (&mut a, &mut ba)
            };
            let packet = take(incoming);
            assert_eq!(packet.envelope.header.unwrap().hops, hops);
            worker.process_packet(packet).await;
        }
        assert!(ab.is_empty() && ba.is_empty());
    }

    #[tokio::test]
    async fn both_ends_receive_a_copy_but_only_local_delivery_survives_the_last_hop() {
        let mut route = path(1, &[2, 4]);
        route.forward_mode = nextmini_messages::RouteForwardingMode::Multicast;
        let mut a = worker(2, vec![route]);
        let mut b = worker(4, vec![path(1, &[4])]);
        let mut output = link(&mut a, 4);
        let mut local = sink(&mut a, ip(1, 2).flow_id);
        let mut distant = sink(&mut b, ip(1, 2).flow_id);
        for hops in [2, 1, 0] {
            a.process_packet(arriving(Header {
                hops,
                ..TEST_HEADER
            }))
            .await;
            assert!(local.try_recv().is_ok());
            if hops == 2 {
                let copy = take(&mut output);
                assert_eq!(copy.envelope.header.unwrap().hops, 1);
                b.process_packet(copy).await;
                assert!(distant.try_recv().is_ok());
            }
            assert!(output.is_empty());
        }
    }

    #[tokio::test]
    async fn unchosen_local_packets_need_no_route_and_path_zero_does_not_reset() {
        let mut last = worker(2, vec![]);
        let mut local = sink(&mut last, ip(1, 2).flow_id);
        last.process_packet(arriving(Header {
            path: 0,
            ..TEST_HEADER
        }))
        .await;
        last.process_packet(arriving(TEST_HEADER)).await;
        assert!(local.is_empty());
        last.process_packet(ip(1, 2)).await;
        assert!(local.try_recv().unwrap().envelope.header.is_none());
    }

    #[tokio::test]
    async fn last_node_checks_each_inner_address_even_in_one_wire_run() {
        use crate::node::network::framing::{RunFinder, write_records};
        let mut last = worker(
            2,
            vec![
                path(1, &[2]),
                RoutingTableEntry {
                    src_node_id: 7,
                    ..path(2, &[2])
                },
            ],
        );
        let mut good = sink(&mut last, ip(1, 2).flow_id);
        let bad = sink(&mut last, ip(7, 2).flow_id);
        let mut packets = [ip(1, 2), ip(7, 2), ip(1, 7), ip(1, 2)];
        for packet in &mut packets {
            packet.envelope.header = Some(TEST_HEADER);
        }
        last.process_packet(packets[1].clone()).await;
        assert!(bad.is_empty());
        let mut bytes = Vec::new();
        write_records(&mut bytes, &packets, &mut None)
            .await
            .unwrap();
        let mut runs = Vec::new();
        RunFinder::new(TransportScope::Default)
            .add(bytes.into(), &mut runs)
            .unwrap();
        assert_eq!(runs.len(), 1);
        last.process_run(runs.pop().unwrap()).await;
        for _ in 0..2 {
            assert_eq!(good.try_recv().unwrap().bytes(), packets[0].bytes());
        }
        assert!(good.is_empty() && bad.is_empty());
    }

    #[tokio::test]
    async fn max_relay_keeps_incoming_packets_and_lossless_off_the_connector() {
        let config = base_config(OperatingMode::Max);
        let (tx, mut local) = mpsc::channel(4);
        let (cx, remote) = mpsc::channel(4);
        let handle = ProcessorHandle::Sequential(make_sequential_handle(config, tx, cx));
        let mut packet = ip(2, 1);
        packet.envelope.header = Some(TEST_HEADER);
        handle.process_packet(packet).await;
        assert!(local.try_recv().is_ok());
        handle
            .process_packet(make_fec_packet([10, 0, 0, 2].into(), 1))
            .await;
        assert!(local.try_recv().is_ok());
        assert!(remote.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn full_tun_and_scheduler_queues_report_totals_for_packets_and_runs() {
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let (mut tun, _local) = LocalInterfaceHandle::test_writer();
        let (tx, _remote) = mpsc::channel(8);
        let mut scheduler = SchedulerHandle::new_for_test(tx, false);
        for _ in 0..9 {
            tun.write_packet(ip(1, 2));
            scheduler.send(ip(1, 2)).await;
        }
        let run = || Run::split(vec![ip(1, 2); 17]).next().unwrap();
        tun.write_run(run());
        scheduler.send_run(run());
        tokio::time::advance(Duration::from_millis(500)).await;
        tun.write_packet(ip(1, 2));
        scheduler.send(ip(1, 2)).await;
        drop(guard);
        let log = std::io::read_to_string(reader).unwrap();
        assert_eq!(log.lines().count(), 4, "{log}");
        assert_eq!(log.matches("drops=19").count(), 2, "{log}");
        assert!(!log.contains("ERROR"), "{log}");
    }

    #[tokio::test(start_paused = true)]
    async fn packet_drop_warnings_are_limited_to_twice_per_second_per_reader_and_worker() {
        let (tx, logs) = mpsc::unbounded_channel();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || {
                tx.send(()).unwrap();
                std::io::sink()
            })
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let mut relay = worker(3, vec![path(1, &[2])]);
        let mut last = worker(2, vec![path(1, &[2])]);
        let _full = sink(&mut last, ip(1, 2).flow_id);
        let mut config = base_config(OperatingMode::Max);
        config.channel_backpressure = false;
        let (tx, _local) = mpsc::channel(1);
        let (cx, _remote) = mpsc::channel(1);
        let mut input = ProcessorHandle::Sequential(make_sequential_handle(config, tx, cx));
        for _ in 0..2 {
            for _ in 0..16 {
                input
                    .process_packets(vec![ip(1, 2), arriving(TEST_HEADER)])
                    .await;
                last.process_packet(arriving(TEST_HEADER)).await;
                relay.process_packet(arriving(TEST_HEADER)).await;
                relay
                    .process_packet(arriving(Header {
                        path: 99,
                        ..TEST_HEADER
                    }))
                    .await;
            }
            tokio::time::advance(Duration::from_millis(500)).await;
        }
        assert_eq!(relay.drops.count, 64);
        assert_eq!(last.drops.count, 24);
        assert_eq!(logs.len(), 6);
    }

    #[tokio::test]
    async fn relay_sends_manifest_on_the_main_link_while_the_lowest_tree_is_stalled() {
        use nextmini_messages::lossless_session::{
            LosslessSessionControl, LosslessSessionManifest, LosslessSessionMode, encode_control,
        };
        let group = [239, 1, 2, 3].into();
        let mut relay =
            multicast_processor(base_config(OperatingMode::Normal), group, 0, vec![4]).await;
        let mut main = link(&mut relay, 4);
        let (tx, stalled) = mpsc::channel(1);
        let mut tree = SchedulerHandle::new_for_test(tx, true);
        tree.send(make_multicast_fec_packet(group, 0, 0)).await;
        relay
            .schedulers
            .insert(ScopedNode::new(4, TransportScope::Tree(0)), tree);
        let header = Header {
            kind: 0x88b5,
            path: 9_000_001,
            destination: 7,
            label: 0x0123_4567_89ab_cdef,
            ..TEST_HEADER
        };
        let manifest = LosslessSessionControl::Manifest {
            manifest: LosslessSessionManifest {
                tbp: None,
                block_size: 8500,
                total_bytes: 100,
                total_blocks: 1,
                mode: LosslessSessionMode::Plain,
            },
        };
        for control in [
            manifest,
            LosslessSessionControl::SourceDone {
                per_tree_sent: Vec::new(),
                round_id: 2,
            },
        ] {
            let frame = encode_control(header.label, &control);
            let input = Packet::from_link(header, TransportScope::Default, frame.clone().into());
            timeout(Duration::from_secs(1), relay.process_packet(input))
                .await
                .unwrap();
            let output = take(&mut main);
            assert_eq!(output.envelope.scope, TransportScope::Default);
            assert_eq!(output.envelope.header, Some(Header { hops: 63, ..header }));
            assert_eq!(output.flow_id, 0xc0a8_0001_ef01_0203_0123_4567_89ab_cdef);
            assert_eq!(output.bytes(), frame);
        }
        assert_eq!(stalled.len(), 1);
    }

    #[tokio::test]
    async fn lossless_without_runtime_skips_tun_and_user_space_even_for_local_runs() {
        let (tun, output) = LocalInterfaceHandle::test_writer();
        let mut last = worker(2, vec![path(1, &[2])]);
        last.local_interface = Some(tun);
        for dst in [[10, 0, 0, 2], [192, 168, 0, 2]] {
            let packet = make_fec_packet(dst.into(), 0);
            let user = sink(&mut last, packet.flow_id);
            last.process_packet(packet.clone()).await;
            last.process_run(Run::split(vec![packet.clone(), packet]).next().unwrap())
                .await;
            assert!(output.is_empty());
            assert!(user.is_empty());
        }
        assert_eq!(last.drops.count, 6);
    }

    #[tokio::test]
    #[cfg(feature = "python-extension")]
    async fn lossless_without_runtime_skips_registered_python_receivers() {
        let mut last = worker(2, vec![]);
        let packet = make_fec_packet([192, 168, 0, 2].into(), 0);
        let python = PythonInterfaceHandle::new(1, false);
        let receiver = python.register_receiver(packet.flow_id).await;
        last.python_interface = Some(python);
        last.process_packet(packet).await;
        assert!(receiver.is_empty());
        assert_eq!(last.drops.count, 1);
    }

    #[tokio::test]
    async fn lossless_source_and_relay_use_path_addresses_and_the_pinned_session() {
        let session_id = 0x0000_ffff_0102_0304;
        let expected = 0xc0a8_0001_c0a8_0002_0000_ffff_0102_0304;
        let mut source = worker(1, vec![path(1, &[4]), path(2, &[3])]);
        source
            .routing_table
            .pin_route_for_flow(expected, 2)
            .unwrap();
        let mut first = link(&mut source, 3);
        let mut relay = worker(3, vec![path(2, &[2])]);
        let mut second = link(&mut relay, 2);
        let payload =
            nextmini_messages::lossless_session::encode_block_data(session_id, 1, b"data");
        let packet = Packet::lossless(
            [10, 0, 0, 1].into(),
            [10, 0, 0, 2].into(),
            session_id,
            None,
            payload.clone(),
        );
        source.process_packet(packet).await;
        let sent = take(&mut first);
        let header = sent.envelope.header.unwrap();
        assert_eq!(
            (header.kind, header.path, header.label),
            (0x88b5, 2, session_id)
        );
        assert_eq!(sent.flow_id, expected);
        let input = Packet::from_link(header, TransportScope::Default, payload.clone().into());
        relay.process_packet(input).await;
        let forwarded = take(&mut second);
        assert_eq!(forwarded.flow_id, expected);
        assert_eq!(forwarded.bytes(), payload);
    }

    #[tokio::test]
    async fn multicast_control_uses_the_chosen_tree_on_the_main_link() {
        let group = [239, 1, 2, 3].into();
        let mut relay =
            multicast_processor(base_config(OperatingMode::Normal), group, 3, vec![4]).await;
        let tree = |route_id, tree_id, node| GroupRoutingTableEntry {
            route_id,
            tree_id,
            src_node_id: 1,
            group_id: 7,
            next_hops: vec![node],
        };
        relay.routing_table.install_group_routes(
            7,
            1,
            vec![tree(9_000_002, 1, 5), tree(9_000_001, 3, 4)],
        );
        let mut chosen = link(&mut relay, 4);
        let lowest = link(&mut relay, 5);
        let header = Header {
            kind: 0x88b5,
            path: 9_000_001,
            destination: 7,
            ..TEST_HEADER
        };
        let packet = Packet::from_link(header, TransportScope::Default, b"control".to_vec().into());
        relay.process_packet(packet).await;
        assert!(lowest.is_empty());
        assert_eq!(take(&mut chosen).envelope.scope, TransportScope::Default);
    }

    #[tokio::test]
    async fn tun_drops_a_run_with_a_wrong_inner_address_even_after_a_chunk_boundary() {
        use crate::node::local::interface::LocalInterfaceMessage;
        use crate::node::network::framing::{RunFinder, write_records};
        let (tun, mut output) = LocalInterfaceHandle::test_writer();
        let mut last = worker(2, vec![path(1, &[2])]);
        last.local_interface = Some(tun);
        let packets = [1, 1, 9, 1].map(|src| {
            let mut packet = Packet::build_ipv4_tcp_packet(
                [10, 0, 0, src].into(),
                22,
                [10, 0, 0, 2].into(),
                33,
                b"x",
            );
            packet.envelope.header = Some(TEST_HEADER);
            packet
        });
        for start in [1, 0] {
            let mut bytes = Vec::new();
            let mut header = None;
            write_records(&mut bytes, &packets[start..], &mut header)
                .await
                .unwrap();
            let mut chunk = bytes::Bytes::from(bytes);
            let mut finder = RunFinder::new(TransportScope::Default);
            let mut runs = Vec::new();
            if start == 0 {
                finder
                    .add(chunk.split_to(32 + packets[0].packet_size), &mut runs)
                    .unwrap();
                assert!(runs.pop().unwrap().addresses_match());
                assert_ne!(chunk[0] & 0x80, 0);
            }
            finder.add(chunk, &mut runs).unwrap();
            assert_eq!(runs.len(), 1);
            let run = runs.pop().unwrap();
            assert_eq!(run.count(), 3);
            let before = last.drops.count;
            last.process_run(run).await;
            assert!(output.is_empty());
            assert_eq!(last.drops.count - before, 3);

            let mut next = Vec::new();
            write_records(&mut next, &packets[..2], &mut header)
                .await
                .unwrap();
            finder.add(next.into(), &mut runs).unwrap();
            last.process_run(runs.pop().unwrap()).await;
            let LocalInterfaceMessage::WriteRun(Some(good)) = output.try_recv().unwrap() else {
                panic!("missing valid run")
            };
            assert_eq!(good.count(), 2);
            assert!(good.into_packets().all(|p| p.bytes() == packets[0].bytes()));
        }
    }
}
