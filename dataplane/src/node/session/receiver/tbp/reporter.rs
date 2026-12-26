//! `TbpReporterTask`: per-session `TbpReport` emitter.
//!
//! A report is sent when `report_period` elapsed since the last one, when any tree count,
//! edge queue or inbound backlog moved by at least `report_m` symbols and `report_min`
//! elapsed, or when `object_complete` flipped. With `inbound_backlog`, a report also lists the
//! unread bytes (in symbols) of the data connection from every in-neighbor of the session. It reads only atomics and the edge-load view, so decoding never
//! delays it. `report_seq` increases strictly from 1 (the report sent at manifest install).
//!
//! Sampling and timestamping happen under the state lock, so a higher `report_seq` never
//! carries older counts or an earlier `node_mono_ns`, and `object_complete` never goes back to
//! false. A report that would exceed the control frame limit is truncated, never panics.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use nextmini_messages::lossless_session::{
    LOSSLESS_MAX_FRAMED_PACKET_SIZE, LosslessSessionControl, control_packet_len,
};

use crate::node::NodeId;
use crate::node::config::LosslessTbpParams;
use crate::node::session::fast_path::{SessionFastPath, TbpControlSender, TbpEdgeLoad};

use super::TbpSessionStats;

/// Smallest periodic interval honoured by the reporter (guards against a zero config).
const MIN_REPORT_PERIOD: Duration = Duration::from_millis(1);

#[derive(Default)]
struct ReporterState {
    seq: u64,
    last_at: Option<Instant>,
    last_edges: Vec<(NodeId, u32)>,
    last_in_edges: Vec<(NodeId, u32)>,
    last_trees: Vec<u64>,
    last_complete: bool,
    truncation_logged: bool,
}

struct ReportSample {
    edges: Vec<(NodeId, u32)>,
    in_edges: Vec<(NodeId, u32)>,
    trees: Vec<u64>,
    complete: bool,
}

pub(crate) struct TbpReporter {
    fast_path: Arc<SessionFastPath>,
    control: Arc<dyn TbpControlSender>,
    edges: Arc<dyn TbpEdgeLoad>,
    source_node: NodeId,
    out_edges: Vec<NodeId>,
    /// In-neighbors of the session's directed edges; empty without `inbound_backlog`.
    in_edges: Vec<NodeId>,
    frame_bytes: usize,
    period: Duration,
    min_gap: Duration,
    threshold: u64,
    epoch: Instant,
    stats: Arc<TbpSessionStats>,
    state: Mutex<ReporterState>,
}

impl TbpReporter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        fast_path: Arc<SessionFastPath>,
        control: Arc<dyn TbpControlSender>,
        edges: Arc<dyn TbpEdgeLoad>,
        source_node: NodeId,
        out_edges: Vec<NodeId>,
        in_edges: Vec<NodeId>,
        frame_bytes: usize,
        params: &LosslessTbpParams,
        stats: Arc<TbpSessionStats>,
    ) -> Self {
        let period = params.report_period().max(MIN_REPORT_PERIOD);
        Self {
            fast_path,
            control,
            edges,
            source_node,
            out_edges,
            in_edges: if params.inbound_backlog {
                in_edges
            } else {
                Vec::new()
            },
            frame_bytes,
            period,
            min_gap: params.report_min_gap().min(period),
            threshold: params.report_threshold(),
            epoch: Instant::now(),
            stats,
            state: Mutex::new(ReporterState::default()),
        }
    }

    pub(crate) fn fast_path(&self) -> &Arc<SessionFastPath> {
        &self.fast_path
    }

    fn sample(&self) -> ReportSample {
        let live = self.edges.live_data_edges();
        let edges = self
            .out_edges
            .iter()
            .filter(|dst| live.contains(dst))
            .filter_map(|dst| {
                self.edges
                    .queue_symbols(*dst, self.frame_bytes)
                    .map(|queue| (*dst, queue))
            })
            .collect();
        let in_edges = self
            .in_edges
            .iter()
            .filter_map(|src| {
                self.edges
                    .inbound_symbols(*src, self.frame_bytes)
                    .map(|unread| (*src, unread))
            })
            .collect();
        let (trees, complete) = if self.fast_path.is_receiver {
            (
                self.fast_path
                    .rx_tree_counts
                    .iter()
                    .map(|count| count.load(Ordering::Acquire))
                    .collect(),
                self.fast_path.all_blocks_decoded.load(Ordering::Acquire),
            )
        } else {
            (Vec::new(), false)
        };
        ReportSample {
            edges,
            in_edges,
            trees,
            complete,
        }
    }

    fn moved(&self, state: &ReporterState, sample: &ReportSample) -> bool {
        let list_moved = |now: &[(NodeId, u32)], last: &[(NodeId, u32)]| {
            now.iter().any(|(node, queue)| {
                let previous = last
                    .iter()
                    .find(|(last_node, _)| last_node == node)
                    .map_or(0, |(_, queue)| *queue);
                queue.abs_diff(previous) as u64 >= self.threshold
            })
        };
        list_moved(&sample.edges, &state.last_edges)
            || list_moved(&sample.in_edges, &state.last_in_edges)
            || sample.trees.iter().enumerate().any(|(tree, count)| {
                count.abs_diff(state.last_trees.get(tree).copied().unwrap_or(0)) >= self.threshold
            })
    }

    /// Send a report immediately (manifest install and duplicate manifests). Returns its seq.
    pub(crate) fn send_now(&self) -> u64 {
        let mut state = self.state.lock().expect("reporter state poisoned");
        let now = Instant::now();
        let sample = self.sample();
        self.emit(&mut state, now, sample)
    }

    /// Apply the cadence rule now and return when the next report could become due.
    pub(crate) fn tick(&self) -> Instant {
        let mut state = self.state.lock().expect("reporter state poisoned");
        let now = Instant::now();
        let sample = self.sample();
        let Some(last_at) = state.last_at else {
            self.emit(&mut state, now, sample);
            return now + self.period;
        };
        let since = now.saturating_duration_since(last_at);
        let moved = self.moved(&state, &sample);
        let complete_flipped = sample.complete && !state.last_complete;
        if since >= self.period || complete_flipped || (moved && since >= self.min_gap) {
            self.emit(&mut state, now, sample);
            return now + self.period;
        }
        if moved {
            last_at + self.min_gap
        } else {
            last_at + self.period
        }
    }

    fn emit(&self, state: &mut ReporterState, now: Instant, mut sample: ReportSample) -> u64 {
        state.seq += 1;
        // object completion is monotone
        sample.complete |= state.last_complete;
        let mut edges: Vec<(u32, u32)> = sample
            .edges
            .iter()
            .map(|(dst, queue)| (u32::try_from(*dst).unwrap_or(u32::MAX), *queue))
            .collect();
        let mut trees: Vec<(u16, u64)> = sample
            .trees
            .iter()
            .enumerate()
            .filter(|(_, count)| **count > 0)
            .map(|(tree, count)| (tree as u16, *count))
            .collect();
        let mut in_edges: Vec<(u32, u32)> = sample
            .in_edges
            .iter()
            .map(|(src, unread)| (u32::try_from(*src).unwrap_or(u32::MAX), *unread))
            .collect();
        let full = (edges.len(), trees.len(), in_edges.len());
        fit_report_lists(&mut edges, &mut trees, &mut in_edges);
        if (edges.len(), trees.len(), in_edges.len()) != full
            && !std::mem::replace(&mut state.truncation_logged, true)
        {
            error!(
                session_id = self.fast_path.session_id,
                edges = full.0,
                trees = full.1,
                in_edges = full.2,
                kept_edges = edges.len(),
                kept_trees = trees.len(),
                kept_in_edges = in_edges.len(),
                "TBP report exceeds the control frame limit; truncating it"
            );
        }
        let report = LosslessSessionControl::TbpReport {
            report_seq: state.seq,
            node_mono_ns: u64::try_from(now.saturating_duration_since(self.epoch).as_nanos())
                .unwrap_or(u64::MAX),
            receiver: self.fast_path.is_receiver,
            object_complete: sample.complete,
            edges,
            trees,
            in_edges,
        };
        match self
            .control
            .send_control(self.fast_path.session_id, self.source_node, &report)
        {
            Ok(()) => {
                self.stats.reports_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                let previous = self
                    .stats
                    .control_send_errors
                    .fetch_add(1, Ordering::Relaxed);
                if previous == 0 {
                    warn!(
                        session_id = self.fast_path.session_id,
                        source_node = self.source_node,
                        error = %err,
                        "TBP reporter failed to send TbpReport"
                    );
                } else {
                    debug!(
                        session_id = self.fast_path.session_id,
                        error = %err,
                        "TBP reporter failed to send TbpReport"
                    );
                }
            }
        }
        state.last_at = Some(now);
        state.last_edges = sample.edges;
        state.last_in_edges = sample.in_edges;
        state.last_trees = sample.trees;
        state.last_complete = sample.complete;
        state.seq
    }
}

/// Truncates report lists so the `TbpReport` fits one control frame: tree counts keep
/// priority, then out-edges; inbound backlogs are dropped first.
pub(super) fn fit_report_lists(
    edges: &mut Vec<(u32, u32)>,
    trees: &mut Vec<(u16, u64)>,
    in_edges: &mut Vec<(u32, u32)>,
) {
    let report = |edges: Vec<(u32, u32)>, trees: Vec<(u16, u64)>, in_edges: Vec<(u32, u32)>| {
        control_packet_len(&LosslessSessionControl::TbpReport {
            report_seq: 0,
            node_mono_ns: 0,
            receiver: false,
            object_complete: false,
            edges,
            trees,
            in_edges,
        })
    };
    let base = report(Vec::new(), Vec::new(), Vec::new());
    let edge_len = report(vec![(0, 0)], Vec::new(), Vec::new()) - base;
    let tree_len = report(Vec::new(), vec![(0, 0)], Vec::new()) - base;
    // the first inbound entry also carries the list header
    let in_header_len = report(Vec::new(), Vec::new(), vec![(0, 0)]) - base - edge_len;
    let list_cap = usize::from(u16::MAX);
    let budget = LOSSLESS_MAX_FRAMED_PACKET_SIZE.saturating_sub(base);
    trees.truncate((budget / tree_len).min(list_cap));
    let edge_budget = budget - trees.len() * tree_len;
    edges.truncate((edge_budget / edge_len).min(list_cap));
    let in_budget = (edge_budget - edges.len() * edge_len).saturating_sub(in_header_len);
    in_edges.truncate((in_budget / edge_len).min(list_cap));
}

/// Reporter loop: wakes on `report_wakeup` (every `report_m` symbols, completion) or on the
/// next cadence deadline.
pub(crate) async fn run_reporter(reporter: Arc<TbpReporter>, shutdown: CancellationToken) {
    loop {
        let next = reporter.tick();
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = reporter.fast_path().report_wakeup.notified() => {}
            _ = tokio::time::sleep_until(next) => {}
        }
    }
}
