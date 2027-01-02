use std::collections::HashSet;
use std::collections::hash_map::Entry;
#[cfg(test)]
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Instant;

use ahash::AHashMap;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{Duration, interval};
use tracing::{debug, error, info, warn};

use nextmini_messages::{
    AppFlow, DataplaneToController, FlowFinishedInfo, RouteAssignment, UserFlowStart,
};

use crate::node::config::LocalConfig;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::packet::Packet;
use crate::node::{FlowId, FlowIdExt, NodeId};

/// Returns the current time in milliseconds since the Unix epoch.
#[cfg(not(test))]
#[inline]
fn current_time_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[cfg(test)]
#[inline]
fn current_time_millis() -> i64 {
    TEST_TIME_MILLIS.load(Ordering::Relaxed)
}

#[cfg(test)]
#[allow(clippy::disallowed_types)]
static TEST_TIME_MILLIS: AtomicI64 = AtomicI64::new(0);

#[cfg(test)]
pub(super) fn set_current_time_millis_for_test(value: i64) {
    TEST_TIME_MILLIS.store(value, Ordering::Relaxed);
}

pub struct AppFlowStart {
    pub flow_id: FlowId,
    pub src_node_id: NodeId,
    pub dst_node_id: NodeId,
    pub start_time: i64,
}

pub struct RouteAssigned {
    pub flow_id: FlowId,
    pub assignment_time: i64,
    pub route_id: usize,
}

pub struct FlowFinished {
    pub flow_id: FlowId,
    pub finish_time: i64,
    pub controller_id: Option<i32>,
}

pub struct UserSpaceFlowStart {
    pub flow_id: FlowId,
    pub controller_id: i32,
    pub start_time: i64,
}

pub enum FlowStatsMessage {
    AppFlowStart(AppFlowStart),
    UserFlowStart(UserSpaceFlowStart),
    ForgetUserFlow(FlowId),
    RouteAssigned(RouteAssigned),
    FlowFinished(FlowFinished),
    FlowFinishedWithData(AppFlowStart),
    TunSyn(FlowId),
    PeerReset(FlowId, i64),
}

// Bound each reader's memory. Collisions cause extra reports, never a missed start.
const TUN_REPORT_SLOTS: usize = 32;
// Retry periodically in case another reader saw the previous connection end.
const TUN_REPORT_INTERVAL: Duration = Duration::from_secs(1);

/// Each TUN reader remembers its own starts. The reporter still owns flow lifetime.
#[derive(Default)]
pub(crate) struct TunReports {
    slots: [Option<(FlowId, Instant)>; TUN_REPORT_SLOTS],
    last: usize,
}

impl TunReports {
    pub(crate) fn report(
        &mut self,
        reporter: &FlowStatsReporterHandle,
        packet: &Packet,
        now: Instant,
    ) {
        let id = packet.flow_id;
        // A peer reset ends the flow at the writer, outside this reader's cache.
        let flags = packet.tcp_flags().unwrap_or(0);
        if flags & Packet::TCP_SYN != 0 {
            self.slots[id.hash(TUN_REPORT_SLOTS)] = None;
            let _ = reporter.sender.send(FlowStatsMessage::TunSyn(id));
        }
        let finished = flags & (Packet::TCP_FIN | Packet::TCP_RST) != 0;
        // Consecutive packets of the same flow need no hash.
        if self.slots[self.last].is_none_or(|(flow, _)| flow != id) {
            if !finished && !packet.is_tcp_data() {
                return;
            }
            self.last = id.hash(self.slots.len());
        }
        let slot = &mut self.slots[self.last];
        if finished {
            if slot.is_some_and(|(flow, _)| flow == id) {
                *slot = None;
            }
            if packet.is_tcp_data() {
                return reporter.report_data(id, FlowStatsMessage::FlowFinishedWithData);
            }
            reporter.report_flow_finished(id, None);
        } else if slot.is_none_or(|(flow, since)| {
            flow != id || now.duration_since(since) >= TUN_REPORT_INTERVAL
        }) && packet.is_tcp_data()
        {
            reporter.report_app_flow(id);
            *slot = Some((id, now));
        }
    }
}

#[derive(Debug, Clone)]
pub struct FlowStatsReporterHandle {
    sender: UnboundedSender<FlowStatsMessage>,
    config: LocalConfig,
}

impl FlowStatsReporterHandle {
    pub fn new(controller: ControllerInterfaceHandle, config: LocalConfig) -> Self {
        let (sender, receiver) = unbounded_channel();

        let mut flowstats_reporter = FlowStatsReporter::new(controller, receiver);

        tokio::spawn(async move {
            flowstats_reporter.run().await;
        });

        Self { sender, config }
    }

    /// Report route assigned for a flow.
    pub fn report_route_assigned(&self, flow_id: FlowId, route_id: usize) {
        if let Err(e) = self
            .sender
            .send(FlowStatsMessage::RouteAssigned(RouteAssigned {
                flow_id,
                assignment_time: current_time_millis(),
                route_id,
            }))
        {
            error!(
                "Error sending route assigned message to the flowstats reporter: {}.",
                e
            );
        }
    }

    /// Report app flow start for a flow.
    pub fn report_app_flow(&self, flow_id: FlowId) {
        self.report_data(flow_id, FlowStatsMessage::AppFlowStart);
    }
    fn report_data(&self, flow_id: FlowId, app_message: fn(AppFlowStart) -> FlowStatsMessage) {
        let Some((src_node_id, dst_node_id)) = self.config.try_extract_node_ids_from_flow(flow_id)
        else {
            warn!(
                "FlowStatsReporter: skipping flow with unknown IP(s) {} -> {}",
                flow_id.src_ip(),
                flow_id.dst_ip()
            );
            return;
        };

        self.report_between(flow_id, src_node_id, dst_node_id, app_message);
    }

    pub(crate) fn report_exit_flow(&self, flow_id: FlowId, exit: NodeId) {
        self.report_between(
            flow_id,
            self.config.node_id,
            exit,
            FlowStatsMessage::AppFlowStart,
        );
    }

    fn report_between(
        &self,
        flow_id: FlowId,
        src_node_id: NodeId,
        dst_node_id: NodeId,
        app_message: fn(AppFlowStart) -> FlowStatsMessage,
    ) {
        let start_time = current_time_millis();

        if let Err(e) = self
            .sender
            // Only the reporter knows if a FIN with data also starts the flow.
            .send(app_message(AppFlowStart {
                flow_id,
                src_node_id,
                dst_node_id,
                start_time,
            }))
        {
            error!(
                "Error sending an AppFlowStart message to FlowStatsReporter: {}.",
                e
            );
        }
    }

    // A peer FIN leaves the local sender open. A reset ends both directions.
    pub(crate) fn report_peer_resets(&self, packets: &[Packet]) {
        for id in packets.iter().filter_map(Packet::tcp_reset_flow) {
            let reset = FlowStatsMessage::PeerReset(id.reverse(), current_time_millis());
            let _ = self.sender.send(reset);
        }
    }

    /// Report flow finished for a flow.
    pub fn report_flow_finished(&self, flow_id: FlowId, controller_id: Option<i32>) {
        if let Err(e) = self
            .sender
            .send(FlowStatsMessage::FlowFinished(FlowFinished {
                flow_id,
                finish_time: current_time_millis(),
                controller_id,
            }))
        {
            error!(
                "Error sending a FlowFinished message to FlowStatsReporter: {}.",
                e
            );
        }
    }

    pub(super) fn forget_user_flow(&self, flow_id: FlowId) {
        let _ = self.sender.send(FlowStatsMessage::ForgetUserFlow(flow_id));
    }

    /// Report the start of a user-space flow (controller-managed).
    pub fn report_user_flow_start(&self, flow_id: FlowId, controller_id: i32) {
        if let Err(e) = self
            .sender
            .send(FlowStatsMessage::UserFlowStart(UserSpaceFlowStart {
                flow_id,
                controller_id,
                start_time: current_time_millis(),
            }))
        {
            error!(
                "Error sending a UserFlowStart message to FlowStatsReporter: {}.",
                e
            );
        }
    }
}

#[derive(Debug)]
struct PendingRoute {
    route_id: Option<usize>,
}

#[derive(Debug)]
struct AppFlowEntry {
    flow_id: FlowId,
    start_time: i64,
    finish_time: Option<i64>,
    src_node_id: NodeId,
    dst_node_id: NodeId,
    route_id: Option<usize>,
    controller_id: Option<i32>,
    stage: AppStage,
    wait_for_syn: bool,
    pending: AppPending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppStage {
    Active,
    Finished,
}

#[derive(Debug, Default)]
struct AppPending {
    send_start: bool,
    route_updates: HashSet<usize>,
    send_finish: bool,
}

#[derive(Debug)]
struct UserFlowEntry {
    flow_id: FlowId,
    controller_id: i32,
    start_time: i64,
    stage: UserStage,
    pending_start: bool,
    pending_finish: Option<FlowFinishedInfo>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UserStage {
    Active,
    Finished,
}

#[derive(Debug, Default)]
struct FlowStore {
    entries: AHashMap<FlowId, FlowEntry>,
    replaced: FlushOutput,
}

#[derive(Debug)]
enum FlowEntry {
    Pending(PendingRoute),
    App(AppFlowEntry),
    User(UserFlowEntry),
}

#[derive(Debug, Default)]
struct FlushOutput {
    app_flows: Vec<AppFlow>,
    assignments: Vec<RouteAssignment>,
    finishes: Vec<FlowFinishedInfo>,
    user_starts: Vec<UserFlowStart>,
}

impl AppFlowEntry {
    fn new(start: AppFlowStart, pending_route: Option<usize>) -> Self {
        let mut pending = AppPending::default();
        if let Some(route_id) = pending_route {
            pending.route_updates.insert(route_id);
        }

        Self {
            flow_id: start.flow_id,
            start_time: start.start_time,
            finish_time: None,
            src_node_id: start.src_node_id,
            dst_node_id: start.dst_node_id,
            route_id: pending_route,
            controller_id: None,
            stage: AppStage::Active,
            wait_for_syn: false,
            pending,
        }
    }

    fn apply_route_assignment(
        &mut self,
        route_id: usize,
        assignment_time: i64,
    ) -> RouteUpdateResult {
        if assignment_time < self.start_time {
            return RouteUpdateResult::IgnoredLate;
        }

        if self.route_id == Some(route_id) {
            return RouteUpdateResult::Unchanged;
        }

        self.route_id = Some(route_id);
        self.pending.route_updates.insert(route_id);

        match self.stage {
            AppStage::Active => RouteUpdateResult::AppliedActive,
            AppStage::Finished => RouteUpdateResult::AppliedFinished,
        }
    }

    fn mark_finished(&mut self, finish_time: i64, controller_id: Option<i32>) -> FlowFinishStatus {
        if finish_time < self.start_time {
            return FlowFinishStatus::Late;
        }

        if matches!(self.stage, AppStage::Finished) {
            return FlowFinishStatus::Duplicate;
        }

        self.finish_time = Some(finish_time);
        self.controller_id = controller_id;
        self.stage = AppStage::Finished;
        self.pending.send_finish = true;

        FlowFinishStatus::Accepted
    }

    fn flush_into(&mut self, output: &mut FlushOutput) {
        let flow_id = self.flow_id.to_be_bytes();
        if self.pending.send_start {
            output.app_flows.push(AppFlow {
                flow_id,
                src_node_id: self.src_node_id,
                dst_node_id: self.dst_node_id,
                start_time: self.start_time,
            });
            self.pending.send_start = false;
        }
        for route_id in self.pending.route_updates.drain() {
            output.assignments.push(RouteAssignment {
                flow_id,
                route_id,
                time: self.start_time,
            });
        }
        if self.pending.send_finish
            && let Some(finish_time) = self.finish_time
        {
            output.finishes.push(FlowFinishedInfo {
                flow_id,
                controller_id: self.controller_id,
                start_time: self.start_time,
                finish_time,
            });
            self.pending.send_finish = false;
        }
    }
}

impl UserFlowEntry {
    fn new(start: UserSpaceFlowStart) -> Self {
        Self {
            flow_id: start.flow_id,
            controller_id: start.controller_id,
            start_time: start.start_time,
            stage: UserStage::Active,
            pending_start: true,
            pending_finish: None,
        }
    }

    fn finish(&mut self, finish_time: i64, controller_id: i32) -> UserFinishStatus {
        if self.controller_id != controller_id {
            self.controller_id = controller_id;
            self.pending_finish = Some(self.finished_info(finish_time));
            self.stage = UserStage::Finished;
            UserFinishStatus::ControllerMismatch
        } else {
            self.pending_finish = Some(self.finished_info(finish_time));
            self.stage = UserStage::Finished;
            UserFinishStatus::Ok
        }
    }

    fn finished_without_start(flow_id: FlowId, controller_id: i32, finish_time: i64) -> Self {
        let mut entry = Self {
            flow_id,
            controller_id,
            start_time: finish_time,
            stage: UserStage::Finished,
            pending_start: false,
            pending_finish: None,
        };
        entry.pending_finish = Some(entry.finished_info(finish_time));
        entry
    }

    fn finished_info(&self, finish_time: i64) -> FlowFinishedInfo {
        FlowFinishedInfo {
            flow_id: self.flow_id.to_be_bytes(),
            controller_id: Some(self.controller_id),
            start_time: self.start_time,
            finish_time,
        }
    }
}

impl FlowStore {
    fn handle_app_flow_start(&mut self, app_flow: AppFlowStart) {
        let flow_id = app_flow.flow_id;

        let pending_route = match self.entries.get_mut(&flow_id) {
            Some(FlowEntry::Pending(pending)) => pending.route_id,
            Some(FlowEntry::App(entry)) if entry.stage == AppStage::Active => return,
            Some(FlowEntry::App(entry)) if entry.wait_for_syn => return,
            Some(FlowEntry::App(entry)) => {
                // A short connection can end and reuse its ports between two flushes.
                entry.flush_into(&mut self.replaced);
                None
            }
            _ => None,
        };

        let mut entry = AppFlowEntry::new(app_flow, pending_route);
        entry.pending.send_start = true;
        self.entries.insert(flow_id, FlowEntry::App(entry));
    }

    fn handle_route_assigned(&mut self, route: RouteAssigned) {
        match self.entries.entry(route.flow_id) {
            Entry::Occupied(mut occupied) => match occupied.get_mut() {
                FlowEntry::App(app_entry) => {
                    match app_entry.apply_route_assignment(route.route_id, route.assignment_time) {
                        RouteUpdateResult::AppliedActive => debug!(
                            "RouteAssigned processed for active flow: flow_id={:?}, route_id={}",
                            route.flow_id, route.route_id
                        ),
                        RouteUpdateResult::AppliedFinished => debug!(
                            "RouteAssigned processed for finished flow: flow_id={:?}, route_id={}",
                            route.flow_id, route.route_id
                        ),
                        RouteUpdateResult::IgnoredLate => debug!(
                            "Ignored a late RouteAssigned event for a reused FlowId {:?}",
                            route.flow_id
                        ),
                        RouteUpdateResult::Unchanged => {}
                    }
                }
                FlowEntry::Pending(pending) => {
                    let replaced = pending.route_id.replace(route.route_id);
                    if replaced.is_some() {
                        debug!(
                            "Updated pending route assignment for flow {:?} before start.",
                            route.flow_id
                        );
                    }
                }
                FlowEntry::User(_) => {
                    debug!(
                        "Ignoring route assignment for user-space flow {:?}.",
                        route.flow_id
                    );
                }
            },
            Entry::Vacant(vacant) => {
                vacant.insert(FlowEntry::Pending(PendingRoute {
                    route_id: Some(route.route_id),
                }));
            }
        };
    }

    fn handle_flow_finished(&mut self, flow_finished: FlowFinished) {
        let flow_id = flow_finished.flow_id;
        let finish_time = flow_finished.finish_time;
        let mut untracked_user_finish = None;

        match self.entries.entry(flow_id) {
            Entry::Occupied(mut occupied) => match occupied.get_mut() {
                FlowEntry::App(app_entry) => {
                    match app_entry.mark_finished(finish_time, flow_finished.controller_id) {
                        FlowFinishStatus::Accepted => {
                            info!(
                                "Flow {:?} finished. Queued for sending (route_id: {:?}), flow_id now available for reuse.",
                                flow_id, app_entry.route_id
                            );
                        }
                        FlowFinishStatus::Late => {
                            info!(
                                "Ignored a late FlowFinished event for a reused FlowId {:?}",
                                flow_id
                            );
                        }
                        FlowFinishStatus::Duplicate => {}
                    }
                    return;
                }
                FlowEntry::Pending(_) => {
                    if let Some(controller_id) = flow_finished.controller_id {
                        debug!(
                            "Removed pending route for user-space flow {:?} after it finished.",
                            flow_id
                        );
                        untracked_user_finish = Some(controller_id);
                        occupied.remove();
                    } else {
                        // ACK-only directions can get a route without starting an app flow.
                        debug!(
                            "Removed pending route for flow {:?} because it finished before AppFlowStart.",
                            flow_id
                        );
                        occupied.remove();
                    }
                }
                FlowEntry::User(user_entry) => {
                    if let Some(controller_id) = flow_finished.controller_id {
                        match user_entry.finish(finish_time, controller_id) {
                            UserFinishStatus::ControllerMismatch => {
                                error!("Controller ID mismatch for flow {}.", flow_id);
                            }
                            UserFinishStatus::Ok => {}
                        }
                        info!(
                            "Flow {:?} finished (user space). Queued for sending with start_time {}.",
                            flow_id, user_entry.start_time
                        );
                    } else {
                        warn!(
                            "Flow {:?} finished without controller id while tracked as user flow.",
                            flow_id
                        );
                    }
                    return;
                }
            },
            Entry::Vacant(_) => {
                if let Some(controller_id) = flow_finished.controller_id {
                    untracked_user_finish = Some(controller_id);
                }
            }
        }

        if let Some(controller_id) = untracked_user_finish {
            error!(
                "User-space flow {:?} finished without a recorded start.",
                flow_id
            );
            let entry = UserFlowEntry::finished_without_start(flow_id, controller_id, finish_time);
            info!(
                "Flow {:?} finished (user space). Queued for sending with start_time {}.",
                flow_id, entry.start_time
            );
            self.entries.insert(flow_id, FlowEntry::User(entry));
        }
    }

    fn handle_user_flow_start(&mut self, user_flow_start: UserSpaceFlowStart) {
        let flow_id = user_flow_start.flow_id;

        if let Some(existing) = self.entries.insert(
            flow_id,
            FlowEntry::User(UserFlowEntry::new(user_flow_start)),
        ) && let FlowEntry::User(prev) = existing
        {
            warn!(
                "Replacing existing user-space flow start for {:?}. Old start_time: {}, controller_id: {}",
                flow_id, prev.start_time, prev.controller_id
            );
        }
    }

    fn flush(&mut self, now_ms: i64) -> FlushOutput {
        const TTL_MS: i64 = 30_000;
        let mut output = std::mem::take(&mut self.replaced);

        self.entries.retain(|_flow_id, entry| match entry {
            FlowEntry::Pending(_) => true,
            FlowEntry::App(app_entry) => {
                app_entry.flush_into(&mut output);

                if matches!(app_entry.stage, AppStage::Finished)
                    && let Some(finish_time) = app_entry.finish_time
                    && now_ms - finish_time > TTL_MS
                {
                    return false;
                }

                true
            }
            FlowEntry::User(user_entry) => {
                if user_entry.pending_start {
                    output.user_starts.push(UserFlowStart {
                        controller_id: user_entry.controller_id,
                        flow_id: user_entry.flow_id.to_be_bytes(),
                        start_time: user_entry.start_time,
                    });
                    user_entry.pending_start = false;
                }

                if let Some(info) = user_entry.pending_finish.take() {
                    output.finishes.push(info);
                }

                !matches!(user_entry.stage, UserStage::Finished)
            }
        });

        output
    }

    #[cfg(test)]
    fn pending_route(&self, flow_id: FlowId) -> Option<usize> {
        self.entries.get(&flow_id).and_then(|entry| match entry {
            FlowEntry::Pending(pending) => pending.route_id,
            FlowEntry::App(app_entry) if matches!(app_entry.stage, AppStage::Active) => {
                app_entry.route_id
            }
            _ => None,
        })
    }

    #[cfg(test)]
    fn app_entry(&self, flow_id: FlowId) -> Option<&AppFlowEntry> {
        self.entries.get(&flow_id).and_then(|entry| match entry {
            FlowEntry::App(app_entry) => Some(app_entry),
            _ => None,
        })
    }

    #[cfg(test)]
    fn has_finished_app_entry(&self, flow_id: FlowId) -> bool {
        self.entries.get(&flow_id).is_some_and(|entry| match entry {
            FlowEntry::App(app_entry) => matches!(app_entry.stage, AppStage::Finished),
            _ => false,
        })
    }
}

#[derive(Debug)]
enum RouteUpdateResult {
    AppliedActive,
    AppliedFinished,
    IgnoredLate,
    Unchanged,
}

#[derive(Debug)]
enum FlowFinishStatus {
    Accepted,
    Late,
    Duplicate,
}

#[derive(Debug)]
enum UserFinishStatus {
    Ok,
    ControllerMismatch,
}

struct FlowStatsReporter {
    controller: ControllerInterfaceHandle,
    receiver: UnboundedReceiver<FlowStatsMessage>,
    flows: FlowStore,
}

impl FlowStatsReporter {
    fn new(
        controller: ControllerInterfaceHandle,
        receiver: UnboundedReceiver<FlowStatsMessage>,
    ) -> Self {
        Self {
            controller,
            receiver,
            flows: FlowStore::default(),
        }
    }

    pub async fn run(&mut self) {
        // transmits all buffered flow stats every 1 second
        let mut flowstats_tick = interval(Duration::from_secs(1));

        loop {
            tokio::select! {
                Some(msg) = self.receiver.recv() => {
                    self.handle_message(msg);
                }
                _ = flowstats_tick.tick() => {
                    self.flush().await;
                }
            }
        }
    }

    fn handle_message(&mut self, msg: FlowStatsMessage) {
        match msg {
            FlowStatsMessage::TunSyn(id) => {
                if let Some(FlowEntry::App(app)) = self.flows.entries.get_mut(&id) {
                    app.wait_for_syn = false;
                }
            }
            FlowStatsMessage::PeerReset(id, time) => {
                // The reader can still have data queued for the old connection.
                if let Some(FlowEntry::App(app)) = self.flows.entries.get_mut(&id)
                    && let FlowFinishStatus::Accepted = app.mark_finished(time, None)
                {
                    app.wait_for_syn = true;
                }
            }
            FlowStatsMessage::AppFlowStart(app_flow) => {
                self.flows.handle_app_flow_start(app_flow);
            }
            FlowStatsMessage::RouteAssigned(route_assigned) => {
                self.flows.handle_route_assigned(route_assigned);
            }
            FlowStatsMessage::FlowFinishedWithData(start) => {
                let (id, time) = (start.flow_id, start.start_time);
                if let Some(FlowEntry::Pending(_)) = self.flows.entries.get(&id) {
                    self.flows.handle_app_flow_start(start);
                }
                if let Some(FlowEntry::App(app)) = self.flows.entries.get_mut(&id) {
                    app.mark_finished(time, None);
                }
            }
            FlowStatsMessage::FlowFinished(flow_finished) => {
                self.flows.handle_flow_finished(flow_finished);
            }
            FlowStatsMessage::UserFlowStart(user_flow_start) => {
                self.flows.handle_user_flow_start(user_flow_start);
            }
            FlowStatsMessage::ForgetUserFlow(id) => {
                if let Some(FlowEntry::User(flow)) = self.flows.entries.get_mut(&id) {
                    // Flush any pending start, then drop the entry without a finish report.
                    flow.stage = UserStage::Finished;
                }
            }
        }
    }

    async fn flush(&mut self) {
        let now_ms = current_time_millis();
        let FlushOutput {
            app_flows,
            assignments,
            finishes,
            user_starts,
        } = self.flows.flush(now_ms);

        if app_flows.is_empty()
            && assignments.is_empty()
            && finishes.is_empty()
            && user_starts.is_empty()
        {
            return;
        }

        if !app_flows.is_empty() {
            debug!("Sending {} AppFlowStart messages", app_flows.len());
            let msg = DataplaneToController::AppFlowStart {
                appflows: app_flows,
            };
            self.controller.send(msg).await;
        }

        if !user_starts.is_empty() {
            debug!("Sending {} UserFlowStart messages.", user_starts.len());
            let msg = DataplaneToController::UserFlowStart { flows: user_starts };
            self.controller.send(msg).await;
        }

        if !assignments.is_empty() {
            debug!("Sending {} RouteAssigned messages.", assignments.len());
            let msg = DataplaneToController::RouteAssigned { assignments };
            self.controller.send(msg).await;
        }

        if !finishes.is_empty() {
            debug!("Sending {} FlowFinished messages.", finishes.len());
            let msg = DataplaneToController::FlowFinished { flows: finishes };
            self.controller.send(msg).await;
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_types)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use tokio::sync::Mutex;
    use tokio::sync::mpsc::unbounded_channel;

    static TEST_TIME_LOCK: Mutex<()> = Mutex::const_new(());

    fn tun_packet(port: u16, payload: &[u8], flags: u8) -> Packet {
        let (src, dst) = (Ipv4Addr::new(10, 0, 0, 2), Ipv4Addr::new(10, 0, 0, 3));
        let packet = Packet::build_ipv4_tcp_packet(src, port, dst, 5000, payload);
        let mut bytes = packet.bytes().to_vec();
        bytes[33] = flags;
        Packet::from_vec(bytes)
    }

    #[tokio::test]
    async fn peer_reset_finishes_only_the_matching_sender_once() {
        let _guard = TEST_TIME_LOCK.lock().await;
        let (sender, receiver) = unbounded_channel();
        let config = LocalConfig::default();
        let handle = FlowStatsReporterHandle { sender, config };
        let mut reporter =
            FlowStatsReporter::new(ControllerInterfaceHandle::test_handle().0, receiver);
        let mut tun = TunReports::default();
        let now = Instant::now();
        let data = tun_packet(39789, b"data", 0x18);
        let peer = |port, flags| {
            let mut bytes = tun_packet(port, b"", flags).bytes().to_vec();
            bytes[12..20].rotate_left(4);
            bytes[20..24].rotate_left(2);
            Packet::from_vec(bytes)
        };
        let mut replay = |at, sent: &[Packet], received: &[Packet]| {
            set_current_time_millis_for_test(at);
            for packet in sent {
                tun.report(&handle, packet, now + Duration::from_millis(at as u64));
            }
            handle.report_peer_resets(received);
            while let Ok(msg) = reporter.receiver.try_recv() {
                reporter.handle_message(msg);
            }
            reporter.flows.flush(at)
        };
        let started = replay(10, &[data.clone(), tun_packet(40467, b"more", 0x18)], &[]);
        assert_eq!(started.app_flows.len(), 2);
        // The timed iperf3 run had both RST+ACK and a peer FIN followed by bare resets.
        let end = replay(3010, &[], &[peer(40467, 0x11), peer(39789, 0x14)]);
        assert_eq!(end.finishes.len(), 1);
        assert_eq!(end.finishes[0].flow_id, data.flow_id.to_be_bytes());
        assert_eq!(end.finishes[0].finish_time, 3010);
        let mut reset = peer(40467, 0x04);
        let second = reset.flow_id.reverse();
        reset.flow_id = data.flow_id.reverse(); // A run carries its first packet's ID.
        // A queued data segment can reach the reader just after the writer saw the reset.
        let resets = [peer(39789, 0x04), reset];
        let next = replay(3011, std::slice::from_ref(&data), &resets);
        assert!(next.app_flows.is_empty());
        assert_eq!(next.finishes.len(), 1);
        assert_eq!(next.finishes[0].flow_id, second.to_be_bytes());
        assert_eq!(next.finishes[0].finish_time, 3011);
        let reused = replay(3020, &[tun_packet(39789, b"", 0x02), data], &[]);
        assert_eq!(reused.app_flows.len(), 1);
    }

    #[test]
    fn an_exit_reports_the_real_addresses_and_the_two_nodes_of_an_internet_flow() {
        let (sender, mut receiver) = unbounded_channel();
        let config = LocalConfig {
            node_id: 4,
            allow_exit: true,
            entry: Some(1),
            virtual_base_addr: [10, 0, 0, 0].into(),
            local_netmask: [255, 255, 0, 0].into(),
            ..LocalConfig::default()
        };
        let handle = FlowStatsReporterHandle { sender, config };
        let server = [203, 0, 113, 2].into();
        let client = [10, 0, 128, 1].into();
        let packet = Packet::build_ipv4_tcp_packet(server, 80, client, 4000, b"body");
        TunReports::default().report(&handle, &packet, Instant::now());
        let FlowStatsMessage::AppFlowStart(start) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(start.flow_id, packet.flow_id);
        assert_eq!((start.src_node_id, start.dst_node_id), (4, 1));
    }

    #[test]
    fn routes_of_client_flows_are_not_reported() {
        let (sender, mut receiver) = unbounded_channel();
        let config = LocalConfig {
            node_id: 2,
            entry: Some(2),
            virtual_base_addr: [10, 0, 0, 0].into(),
            local_netmask: [255, 255, 0, 0].into(),
            ..LocalConfig::default()
        };
        let mut routes = crate::node::route::RoutingTable::new(config.clone());
        routes.install_routes(vec![nextmini_messages::RoutingTableEntry {
            route_id: 7,
            next_hops: vec![3],
            src_node_id: 2,
            dst_node_id: 3,
            forward_mode: Default::default(),
        }]);
        let handle = FlowStatsReporterHandle { sender, config };
        for (source, reported) in [([10, 0, 128, 1], false), ([10, 0, 0, 2], true)] {
            let id = Packet::lossless_flow_id(source.into(), [10, 0, 0, 3].into(), 1);
            routes.choose_path(id, None, Some(&handle)).unwrap();
            assert_eq!(receiver.try_recv().is_ok(), reported);
        }
    }

    #[tokio::test]
    async fn ack_only_direction_releases_its_route_at_debug() {
        let (sender, receiver) = unbounded_channel();
        let config = LocalConfig {
            node_id: 2,
            ..LocalConfig::default()
        };
        let mut routes = crate::node::route::RoutingTable::new(config.clone());
        routes.install_routes(vec![nextmini_messages::RoutingTableEntry {
            route_id: 7,
            next_hops: vec![3],
            src_node_id: 2,
            dst_node_id: 3,
            forward_mode: Default::default(),
        }]);
        let handle = FlowStatsReporterHandle { sender, config };
        let mut tun = TunReports::default();
        let ack = tun_packet(5201, b"", 0x10);
        let id = ack.flow_id;
        let now = Instant::now();
        tun.report(&handle, &ack, now);
        routes.choose_path(id, None, Some(&handle)).unwrap();
        tun.report(&handle, &tun_packet(5201, b"", 0x11), now);

        let (controller, reports) = ControllerInterfaceHandle::test_handle();
        let mut reporter = FlowStatsReporter::new(controller, receiver);
        let route = reporter.receiver.try_recv().unwrap();
        reporter.handle_message(route);
        assert_eq!(reporter.flows.pending_route(id), Some(7));
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let finish = reporter.receiver.try_recv().unwrap();
            reporter.handle_message(finish);
            assert!(reporter.flows.entries.is_empty());
            assert!(reporter.receiver.is_empty());
        });
        let log = std::io::read_to_string(reader).unwrap();
        assert!(log.contains("DEBUG") && !log.contains("ERROR"), "{log}");
        reporter.flush().await;
        assert!(reports.is_empty());
        handle.report_route_assigned(id, 7);
        (0..2).for_each(|_| tun.report(&handle, &tun_packet(5201, b"x", 0x19), now));
        while let Ok(msg) = reporter.receiver.try_recv() {
            reporter.handle_message(msg);
        }
        assert_eq!(reporter.flows.flush(0).app_flows.len(), 1);
    }

    #[test]
    fn tun_reader_reports_data_once_per_second_across_reads() {
        let (sender, mut rx) = unbounded_channel();
        let reporter = FlowStatsReporterHandle {
            sender,
            config: LocalConfig::default(),
        };
        let mut reports = TunReports::default();
        let first = tun_packet(1, b"data", 0x10);
        let now = Instant::now();
        for ms in 0..1000 {
            reports.report(&reporter, &first, now + Duration::from_millis(ms));
        }
        assert!(
            matches!(rx.try_recv(), Ok(FlowStatsMessage::AppFlowStart(f)) if f.flow_id == first.flow_id)
        );
        assert!(rx.is_empty());
        let later = now + Duration::from_secs(1);
        reports.report(&reporter, &tun_packet(1, b"", 0x10), later);
        assert!(rx.is_empty());
        reports.report(&reporter, &first, later);
        assert!(
            matches!(rx.try_recv(), Ok(FlowStatsMessage::AppFlowStart(f)) if f.flow_id == first.flow_id)
        );
        assert!(rx.is_empty());
    }

    #[test]
    fn tun_reader_reports_new_flows_and_reuse_after_fin_or_reset_immediately() {
        let (sender, mut rx) = unbounded_channel();
        let reporter = FlowStatsReporterHandle {
            sender,
            config: LocalConfig::default(),
        };
        let now = Instant::now();
        let packet = tun_packet(1, b"data", 0x10);
        let other = tun_packet(2, b"data", 0x10);
        for finish in [
            tun_packet(1, b"", Packet::TCP_FIN),
            tun_packet(1, b"", Packet::TCP_RST),
            tun_packet(1, b"end", 0x11),
            tun_packet(1, b"end", 0x14),
        ] {
            let mut reports = TunReports::default();
            reports.report(&reporter, &tun_packet(1, b"", 0x10), now);
            for p in [&packet, &other] {
                reports.report(&reporter, p, now);
                assert!(
                    matches!(rx.try_recv(), Ok(FlowStatsMessage::AppFlowStart(f)) if f.flow_id == p.flow_id)
                );
            }
            reports.report(&reporter, &finish, now);
            assert!(
                matches!(rx.try_recv(), Ok(FlowStatsMessage::FlowFinished(FlowFinished { flow_id, .. }) | FlowStatsMessage::FlowFinishedWithData(AppFlowStart { flow_id, .. })) if flow_id == packet.flow_id)
            );
            reports.report(&reporter, &packet, now);
            assert!(
                matches!(rx.try_recv(), Ok(FlowStatsMessage::AppFlowStart(f)) if f.flow_id == packet.flow_id)
            );
            reports.report(&reporter, &packet, now);
            assert!(rx.is_empty());
        }
    }

    #[test]
    fn tun_reader_never_suppresses_a_different_flow_on_a_collision() {
        let (sender, mut rx) = unbounded_channel();
        let reporter = FlowStatsReporterHandle {
            sender,
            config: LocalConfig::default(),
        };
        let mut reports = TunReports::default();
        let now = Instant::now();
        let first = tun_packet(1, b"data", 0x10);
        let slots = reports.slots.len();
        let key = first.flow_id.hash(slots);
        let find = |collides| {
            (2..=u16::MAX)
                .map(|port| tun_packet(port, b"data", 0x10))
                .find(|p| (p.flow_id.hash(slots) == key) == collides)
                .unwrap()
        };
        let other = find(false);
        let collision = find(true);
        for p in [&first, &other, &first, &collision, &first] {
            reports.report(&reporter, p, now);
        }
        for p in [&first, &other, &collision, &first] {
            assert!(
                matches!(rx.try_recv(), Ok(FlowStatsMessage::AppFlowStart(f)) if f.flow_id == p.flow_id)
            );
        }
        assert!(rx.is_empty());
    }

    #[tokio::test]
    async fn pending_route_survives_long_gap_before_start() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(0);

        let (controller, mut controller_rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller.clone(), receiver);

        let flow_id: FlowId = 42;
        let route_id = 7;

        reporter.handle_message(FlowStatsMessage::RouteAssigned(RouteAssigned {
            flow_id,
            assignment_time: 0,
            route_id,
        }));

        assert_eq!(
            reporter.flows.pending_route(flow_id),
            Some(route_id),
            "pending route should be buffered before start"
        );

        set_current_time_millis_for_test(35_000);
        reporter.flush().await;

        assert_eq!(
            reporter.flows.pending_route(flow_id),
            Some(route_id),
            "pending route was evicted before AppFlowStart"
        );

        set_current_time_millis_for_test(40_000);
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 40_000,
        }));

        let stats = reporter
            .flows
            .app_entry(flow_id)
            .expect("flow should be tracked as active after AppFlowStart");
        assert_eq!(
            stats.route_id,
            Some(route_id),
            "route assignment should be retained until flow start"
        );

        reporter.flush().await;

        let app_flow_msg = controller_rx
            .recv()
            .await
            .expect("expected AppFlowStart message");
        if let DataplaneToController::AppFlowStart { appflows } = app_flow_msg {
            assert_eq!(appflows.len(), 1);
            assert_eq!(appflows[0].flow_id, flow_id.to_be_bytes());
            assert_eq!(appflows[0].start_time, 40_000);
        } else {
            panic!("first message should be AppFlowStart");
        }

        let assignment_msg = controller_rx
            .recv()
            .await
            .expect("expected RouteAssigned message");
        if let DataplaneToController::RouteAssigned { assignments } = assignment_msg {
            assert_eq!(assignments.len(), 1);
            assert_eq!(assignments[0].flow_id, flow_id.to_be_bytes());
            assert_eq!(assignments[0].route_id, route_id);
            assert_eq!(assignments[0].time, 40_000);
        } else {
            panic!("second message should be RouteAssigned");
        }
    }

    #[test]
    fn port_reuse_keeps_each_unsent_finish_until_the_next_flush() {
        let mut store = FlowStore::default();
        let start = |start_time| AppFlowStart {
            flow_id: 42,
            src_node_id: 1,
            dst_node_id: 2,
            start_time,
        };
        store.handle_app_flow_start(start(900));
        assert_eq!(store.flush(1000).app_flows.len(), 1);

        // The second connection starts and ends entirely between flushes.
        for time in [1100, 1300] {
            store.handle_route_assigned(RouteAssigned {
                flow_id: 42,
                assignment_time: time,
                route_id: 7,
            });
            store.handle_flow_finished(FlowFinished {
                flow_id: 42,
                finish_time: time,
                controller_id: None,
            });
            store.handle_app_flow_start(start(time + 100));
        }
        let next = store.flush(2000);
        let finishes: Vec<_> = next
            .finishes
            .iter()
            .map(|f| (f.start_time, f.finish_time))
            .collect();
        assert_eq!(finishes, [(900, 1100), (1200, 1300)]);
        let starts: Vec<_> = next.app_flows.iter().map(|f| f.start_time).collect();
        assert_eq!(starts, [1200, 1400]);
        let routes: Vec<_> = next
            .assignments
            .iter()
            .map(|a| (a.time, a.route_id))
            .collect();
        assert_eq!(routes, [(900, 7), (1200, 7)]);
        let later = store.flush(3000);
        assert!(
            later.finishes.is_empty() && later.app_flows.is_empty() && later.assignments.is_empty()
        );
    }

    #[tokio::test]
    async fn test_flowid_reuse_with_late_finish() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // First flow starts and finishes
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 42,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 1000,
        }));

        set_current_time_millis_for_test(2000);
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 42,
            finish_time: 2000,
            controller_id: None,
        }));

        reporter.flush().await;
        rx.recv().await; // AppFlowStart
        rx.recv().await; // FlowFinished

        // FlowId reused with new flow
        set_current_time_millis_for_test(3000);
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 42,
            src_node_id: 3,
            dst_node_id: 4,
            start_time: 3000,
        }));

        // Late finish from old flow arrives (timestamp earlier than new start)
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 42,
            finish_time: 1999, // Before new start!
            controller_id: None,
        }));

        reporter.flush().await;

        // Should only see new flow start, late finish should be ignored
        let msg = rx.recv().await.unwrap();
        if let DataplaneToController::AppFlowStart { appflows } = msg {
            assert_eq!(appflows.len(), 1);
            assert_eq!(appflows[0].start_time, 3000);
        }

        // No FlowFinished should be sent (late one ignored)
        assert!(rx.try_recv().is_err(), "Late finish should be ignored");
    }

    #[tokio::test]
    async fn test_duplicate_app_flow_start() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // First start
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 42,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 1000,
        }));

        // Duplicate start (should be ignored while flow is active)
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 42,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 1100,
        }));

        reporter.flush().await;

        // Should only get one AppFlowStart
        let msg = rx.recv().await.unwrap();
        if let DataplaneToController::AppFlowStart { appflows } = msg {
            assert_eq!(appflows.len(), 1);
            assert_eq!(appflows[0].start_time, 1000); // First one
        }

        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_route_changes_for_active_flow() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // Flow starts
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 42,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 1000,
        }));

        // First route assignment
        reporter.handle_message(FlowStatsMessage::RouteAssigned(RouteAssigned {
            flow_id: 42,
            assignment_time: 1100,
            route_id: 5,
        }));

        // Route changes to different path
        reporter.handle_message(FlowStatsMessage::RouteAssigned(RouteAssigned {
            flow_id: 42,
            assignment_time: 1200,
            route_id: 7,
        }));

        reporter.flush().await;

        rx.recv().await; // AppFlowStart
        let msg = rx.recv().await.unwrap();

        // Should receive both route assignments (order-agnostic)
        if let DataplaneToController::RouteAssigned { assignments } = msg {
            assert_eq!(assignments.len(), 2);
            let mut ids: Vec<_> = assignments.iter().map(|a| a.route_id).collect();
            ids.sort();
            assert_eq!(ids, vec![5, 7]);
        } else {
            panic!("Expected RouteAssigned");
        }
    }

    #[tokio::test]
    async fn test_user_flow_without_start() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // User flow finishes without a start event
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 99,
            finish_time: 1000,
            controller_id: Some(1),
        }));

        reporter.flush().await;

        // Should send finish with finish_time as start_time
        let msg = rx.recv().await.unwrap();
        if let DataplaneToController::FlowFinished { flows } = msg {
            assert_eq!(flows.len(), 1);
            assert_eq!(flows[0].start_time, 1000); // start_time = finish_time
            assert_eq!(flows[0].finish_time, 1000);
            assert_eq!(flows[0].controller_id, Some(1));
        } else {
            panic!("Expected FlowFinished");
        }
    }

    #[tokio::test]
    async fn test_user_flow_controller_id_mismatch() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // User flow starts with controller_id = 1
        reporter.handle_message(FlowStatsMessage::UserFlowStart(UserSpaceFlowStart {
            flow_id: 42,
            controller_id: 1,
            start_time: 1000,
        }));

        // Finishes with different controller_id = 2 (should warn but handle)
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 42,
            finish_time: 2000,
            controller_id: Some(2),
        }));

        reporter.flush().await;

        rx.recv().await; // UserFlowStart
        let msg = rx.recv().await.unwrap();

        if let DataplaneToController::FlowFinished { flows } = msg {
            assert_eq!(flows.len(), 1);
            assert_eq!(flows[0].controller_id, Some(2)); // Uses finish controller_id
            assert_eq!(flows[0].start_time, 1000); // Uses start time
        } else {
            panic!("Expected FlowFinished");
        }
    }

    #[tokio::test]
    async fn test_finished_flow_ttl_cleanup() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // Flow 1 completes
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 1,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 1000,
        }));
        set_current_time_millis_for_test(2000);
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 1,
            finish_time: 2000,
            controller_id: None,
        }));

        reporter.flush().await;
        rx.recv().await; // Clear messages

        // Flow 2 completes much later
        set_current_time_millis_for_test(10000);
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 2,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 10000,
        }));
        set_current_time_millis_for_test(11000);
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 2,
            finish_time: 11000,
            controller_id: None,
        }));

        // Time advances beyond TTL for flow 1 (30s)
        set_current_time_millis_for_test(35000);
        reporter.flush().await;

        // Flow 1 should be cleaned up (finished > 30s ago)
        assert!(
            !reporter.flows.has_finished_app_entry(1),
            "first flow should be cleaned up"
        );
        // Flow 2 should still be there
        assert!(
            reporter.flows.has_finished_app_entry(2),
            "second flow should remain"
        );
    }

    #[tokio::test]
    async fn test_batch_send_multiple_flows() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // Start 10 flows simultaneously
        for i in 1..=10 {
            reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
                flow_id: i,
                src_node_id: 1,
                dst_node_id: 2,
                start_time: 1000 + i as i64,
            }));
        }

        reporter.flush().await;

        // All 10 should be sent in a single batched message
        let msg = rx.recv().await.unwrap();
        if let DataplaneToController::AppFlowStart { appflows } = msg {
            assert_eq!(appflows.len(), 10, "Should batch all 10 flow starts");
        } else {
            panic!("Expected batched AppFlowStart");
        }
    }

    #[tokio::test]
    async fn test_route_assignment_for_finished_flow() {
        let _guard = TEST_TIME_LOCK.lock().await;
        set_current_time_millis_for_test(1000);
        let (controller, mut rx) = ControllerInterfaceHandle::test_handle();
        let (_sender, receiver) = unbounded_channel();
        let mut reporter = FlowStatsReporter::new(controller, receiver);

        // Flow starts and finishes quickly
        reporter.handle_message(FlowStatsMessage::AppFlowStart(AppFlowStart {
            flow_id: 42,
            src_node_id: 1,
            dst_node_id: 2,
            start_time: 1000,
        }));

        set_current_time_millis_for_test(2000);
        reporter.handle_message(FlowStatsMessage::FlowFinished(FlowFinished {
            flow_id: 42,
            finish_time: 2000,
            controller_id: None,
        }));

        reporter.flush().await;
        rx.recv().await; // AppFlowStart
        rx.recv().await; // FlowFinished

        // Route assigned after flow already finished
        reporter.handle_message(FlowStatsMessage::RouteAssigned(RouteAssigned {
            flow_id: 42,
            assignment_time: 2100,
            route_id: 5,
        }));

        reporter.flush().await;

        // Route should be assigned to finished flow
        let msg = rx.recv().await.unwrap();
        if let DataplaneToController::RouteAssigned { assignments } = msg {
            assert_eq!(assignments.len(), 1);
            assert_eq!(assignments[0].route_id, 5);
            assert_eq!(assignments[0].time, 1000); // Uses flow start_time
        } else {
            panic!("Expected RouteAssigned for finished flow");
        }
    }
}
