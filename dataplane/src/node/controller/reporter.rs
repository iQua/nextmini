use ahash::AHashMap;
use time::OffsetDateTime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{Duration, interval};
use tracing::error;

use nextmini_messages::{DataplaneToController, Metric};

use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::{FlowId, NodeId};

pub struct FlowMetric {
    pub flow_id: FlowId,
    pub local_node_id: NodeId,
    pub remote_node_id: NodeId,
    pub bytes: usize,
}

pub enum FlowMetricMessage {
    FlowMetric(FlowMetric),
    ProbeResult {
        probe_id: u64,
        from_node_id: usize,
        to_node_id: usize,
        bandwidth_mbps: f64,
    },
}

#[derive(Debug, Clone)]
pub struct ControllerReporterHandle {
    sender: UnboundedSender<FlowMetricMessage>,
}

impl ControllerReporterHandle {
    pub fn new(controller: ControllerInterfaceHandle, interval_secs: u64) -> Self {
        let (sender, receiver) = unbounded_channel();

        let mut reporter = ControllerReporter::new(controller, receiver, interval_secs);

        tokio::spawn(async move {
            reporter.run().await;
        });

        Self { sender }
    }

    /// Takes the reports and drops them. It has no timer, which a paused clock would jump to.
    #[cfg(test)]
    pub(crate) fn without_timer() -> Self {
        let (sender, mut receiver) = unbounded_channel();
        tokio::spawn(async move { while receiver.recv().await.is_some() {} });
        Self { sender }
    }

    pub fn send_probe_result(
        &self,
        probe_id: u64,
        from_node_id: usize,
        to_node_id: usize,
        bandwidth_mbps: f64,
    ) {
        if let Err(e) = self.sender.send(FlowMetricMessage::ProbeResult {
            probe_id,
            from_node_id,
            to_node_id,
            bandwidth_mbps,
        }) {
            error!(
                "Error sending probe result to the controller reporter: {}",
                e
            );
        }
    }

    pub fn send(&self, metrics: Vec<FlowMetric>) {
        for metric in metrics {
            if let Err(e) = self.sender.send(FlowMetricMessage::FlowMetric(metric)) {
                error!(
                    "Error sending a flow metric to the controller reporter: {}",
                    e
                );
            }
        }
    }
}

pub struct ControllerReporter {
    controller: ControllerInterfaceHandle,
    receiver: UnboundedReceiver<FlowMetricMessage>,
    flow_metrics: AHashMap<(FlowId, NodeId, NodeId), u64>,
    interval_secs: u64,
}

impl ControllerReporter {
    pub fn new(
        controller: ControllerInterfaceHandle,
        receiver: UnboundedReceiver<FlowMetricMessage>,
        interval_secs: u64,
    ) -> Self {
        Self {
            controller,
            receiver,
            flow_metrics: AHashMap::default(),
            interval_secs: interval_secs.max(1),
        }
    }

    pub async fn run(&mut self) {
        // transmits metrics every interval
        let mut metrics_tick = interval(Duration::from_secs(self.interval_secs));

        loop {
            tokio::select! {
                // receives new metrics data
                Some(msg) = self.receiver.recv() => {
                    match msg {
                        FlowMetricMessage::ProbeResult { probe_id, from_node_id, to_node_id, bandwidth_mbps } => {
                            self.controller.send(DataplaneToController::ProbeLinkResult {
                                probe_id,
                                from_node_id,
                                to_node_id,
                                bandwidth_mbps,
                            }).await;
                        }
                        FlowMetricMessage::FlowMetric(metric) => {
                            let link = (metric.flow_id, metric.local_node_id, metric.remote_node_id);
                            *self.flow_metrics.entry(link).or_default() += metric.bytes as u64;
                        }
                    }
                }
                // timer tick: calculates flow rates and transmits to the controller
                _ = metrics_tick.tick() => {
                    if !self.flow_metrics.is_empty() {
                        let now = OffsetDateTime::now_utc();
                        let mut metrics: Vec<_> = self.flow_metrics
                            .drain()
                            .map(|((flow_id, local_node_id, remote_node_id), bytes)| Metric {
                                flow_id: flow_id.to_be_bytes(),
                                bytes,
                                local_node_id,
                                remote_node_id,
                                time_read: now,
                            })
                            .collect();
                        // The controller closes the connection on a message above 16 MiB.
                        while !metrics.is_empty() {
                            let metrics = metrics.split_off(metrics.len().saturating_sub(10_000));
                            self.controller.send(DataplaneToController::Metrics { metrics }).await;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn reports_large_byte_totals_separately_for_each_next_hop() {
        let (controller, mut reports) = ControllerInterfaceHandle::test_handle();
        let reporter = ControllerReporterHandle::new(controller, 5);
        let sample = |remote_node_id, bytes| FlowMetric {
            flow_id: 1,
            local_node_id: 2,
            remote_node_id,
            bytes,
        };

        // Drain the initial interval tick before sending a complete reporting window.
        reporter.send(vec![sample(3, 1)]);
        reports.recv().await.unwrap();
        reporter.send(vec![
            sample(3, 2_000_000_000),
            sample(4, 42),
            sample(3, 3_000_000_000),
        ]);
        let DataplaneToController::Metrics { metrics } = reports.recv().await.unwrap() else {
            panic!("expected metrics");
        };
        let mut totals: Vec<_> = metrics
            .iter()
            .map(|metric| (metric.remote_node_id, metric.bytes))
            .collect();
        totals.sort_unstable();
        assert_eq!(totals, [(3, 5_000_000_000), (4, 42)]);
    }

    #[tokio::test(start_paused = true)]
    async fn many_flows_are_reported_in_several_messages() {
        let (controller, mut reports) = ControllerInterfaceHandle::test_handle();
        let reporter = ControllerReporterHandle::new(controller, 5);
        let sample = |flow_id| FlowMetric {
            flow_id,
            local_node_id: 2,
            remote_node_id: 3,
            bytes: 1,
        };
        // The first report comes at once, so that the next one holds all flows.
        reporter.send(vec![sample(0)]);
        reports.recv().await.unwrap();
        reporter.send((0..25_000).map(sample).collect());
        let mut flows = std::collections::HashSet::new();
        while flows.len() < 25_000 {
            let DataplaneToController::Metrics { metrics } = reports.recv().await.unwrap() else {
                panic!("expected metrics");
            };
            assert!(metrics.len() <= 10_000, "{}", metrics.len());
            flows.extend(metrics.iter().map(|metric| metric.flow_id));
        }
    }
}
