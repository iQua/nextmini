//! Controller-facing orchestration for lossless unicast flows.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use tracing::{error, info, warn};

use nextmini_messages::{Flow, FlowLen, Protocol, TokenBucketSpec};

use crate::node::config::LocalConfig;
use crate::node::connector::ConnectorMessage;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::transfer::{self, Options};
use crate::node::{FlowId, NodeIdExt};

/// Manages controller-assigned lossless unicast flows on a dataplane node.
#[derive(Clone)]
pub struct LosslessUnicastFlowManager {
    cfg: LocalConfig,
    processors: ProcessorHandle,
    flowstats: FlowStatsReporterHandle,
}

impl LosslessUnicastFlowManager {
    pub fn new(
        cfg: LocalConfig,
        processors: ProcessorHandle,
        flowstats: FlowStatsReporterHandle,
    ) -> Self {
        Self {
            cfg,
            processors,
            flowstats,
        }
    }

    /// Both ends receive the same Flow, including its controller ID and length.
    pub async fn add_flows(&self, flows: Vec<Flow>) {
        let connector = self.processors.connector_message_sender();
        for flow in flows {
            let Some(total) = flow_bytes(&flow).filter(|n| *n > 0) else {
                continue;
            };
            let key = session_id_for_flow(&flow);
            let sender = flow.src_node_id == self.cfg.node_id;
            if matches!(self.cfg.protocol, Protocol::Udp | Protocol::WireGuard) {
                if sender {
                    let controller_id = flow.controller_id;
                    let protocol = &self.cfg.protocol;
                    error!(
                        controller_id,
                        ?protocol,
                        "Lossless transfers need TCP or QUIC links"
                    );
                }
                continue;
            }
            if flow.dst_node_id == self.cfg.node_id {
                let request = ConnectorMessage::ExpectTransfer(key, total);
                if connector.send(request).await.is_err() {
                    error!(key, "Receiver connector stopped");
                }
            }
            if sender {
                self.run_sender_flow(flow, key, total);
            }
        }
    }

    fn run_sender_flow(&self, flow: Flow, key: u64, total: u64) {
        let cfg = self.cfg.clone();
        let processors = self.processors.clone();
        let flowstats = self.flowstats.clone();

        tokio::spawn(async move {
            let flow_id = flow_id_for_unicast(&cfg, &flow, rand::random());
            let dst = flow.dst_node_id;
            if let Some(controller_id) = flow.controller_id {
                flowstats.report_user_flow_start(flow_id, controller_id);
            }
            info!(%flow_id, dst, total, "Lossless sender started");
            let send = async {
                let config = &cfg.lossless_runtime_config;
                let pacing = bucket_from_flow_rate(
                    flow.flow_spec.flow_rate,
                    config.default_block_size,
                    &config.data_bucket,
                );
                let size = transfer::plain_size(config.default_block_size, pacing.as_ref());
                let route =
                    transfer::route(&processors, flow_id, flow.route_id, None, key, total, size);
                let (open, mut next) = route.await?;
                for (peer, _) in &mut next {
                    peer.pacing = pacing.clone();
                }
                transfer::send(open, next, Options::new(&cfg))
                    .await
                    .map_err(|e| e.to_string())
            };
            match send.await {
                Ok(outcome) if outcome.lost.is_empty() => {
                    flowstats.report_flow_finished(flow_id, flow.controller_id);
                }
                failure => {
                    flowstats.forget_user_flow(flow_id);
                    warn!(%flow_id, dst, ?failure, "Lossless transfer failed");
                }
            }
        });
    }
}

/// The receiver key is stable. Each new send chooses a fresh transfer number.
fn session_id_for_flow(flow: &Flow) -> u64 {
    let mut hasher = DefaultHasher::new();
    flow.controller_id.hash(&mut hasher);
    flow.src_node_id.hash(&mut hasher);
    flow.dst_node_id.hash(&mut hasher);
    flow.flow_spec.flow_len.hash(&mut hasher);
    let raw = hasher.finish() & 0x7FFF_FFFF_FFFF_FFFF;
    raw | 0x8000_0000_0000_0000
}

/// Converts user-visible flow specs into the exact number of bytes to send.
fn flow_bytes(flow: &Flow) -> Option<u64> {
    match flow.flow_spec.flow_len {
        FlowLen::Bytes(bytes) => Some(bytes as u64),
        FlowLen::Duration(secs) => {
            let Some(rate) = flow.flow_spec.flow_rate else {
                warn!(
                    controller_id = flow.controller_id,
                    "LosslessUnicastFlow: duration-based flow without flow_rate"
                );
                return None;
            };
            let seconds = secs.max(0.0);
            let bytes = (seconds * rate as f64).round();
            Some(bytes.max(0.0) as u64)
        }
    }
}

/// Builds a per-flow token bucket so bandwidth can be shaped in line with the
/// controller's desired rate, falling back to the lossless defaults when no
/// rate override was provided.
fn bucket_from_flow_rate(
    flow_rate: Option<usize>,
    block_size: usize,
    default_bucket: &Option<TokenBucketSpec>,
) -> Option<TokenBucketSpec> {
    if let Some(rate) = flow_rate {
        let mut spec = TokenBucketSpec {
            rate,
            bucket_size: usize::MAX,
        };
        // About 50 ms of the rate, but room for one record of this transfer.
        spec.bucket_size = transfer::plain_size(block_size, Some(&spec)).max(rate / 20);
        Some(spec)
    } else {
        default_bucket.clone()
    }
}

fn flow_id_for_unicast(cfg: &LocalConfig, flow: &Flow, session_id: u64) -> FlowId {
    let src_ip = flow
        .src_node_id
        .ip_addr(cfg.user_space_base_addr, cfg.local_netmask);
    let dst_ip = flow
        .dst_node_id
        .ip_addr(cfg.user_space_base_addr, cfg.local_netmask);

    Packet::lossless_flow_id(src_ip, dst_ip, session_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    use nextmini_messages::{FlowSpec, FlowTransport};

    fn lossless_flow(flow_len: FlowLen) -> Flow {
        Flow {
            controller_id: Some(17),
            src_node_id: 3,
            dst_node_id: 7,
            route_id: Some(11),
            flow_spec: FlowSpec {
                flow_len,
                flow_rate: Some(200),
                flow_weight: Some(5),
                transport: FlowTransport::LosslessUnicast,
            },
        }
    }

    #[tokio::test(start_paused = true)]
    async fn missing_receiver_reports_a_start_but_no_finish() {
        use crate::node::controller::interface::ControllerInterfaceHandle;
        use nextmini_messages::DataplaneToController::UserFlowStart;
        use tokio::time::{Duration, timeout};

        let (controller, mut reports) = ControllerInterfaceHandle::test_handle();
        let flow = lossless_flow(FlowLen::Bytes(4096));
        let mut cfg = controller.config.clone();
        cfg.node_id = flow.src_node_id;
        cfg.num_packet_processors = 1;
        let processors = ProcessorHandle::new(cfg.clone());
        let stats = FlowStatsReporterHandle::new(controller, cfg.clone());
        LosslessUnicastFlowManager::new(cfg, processors, stats)
            .add_flows(vec![flow])
            .await;
        assert!(matches!(reports.recv().await, Some(UserFlowStart { .. })));
        let next = timeout(Duration::from_secs(17), reports.recv()).await;
        assert!(next.is_err());
    }

    #[test]
    fn session_id_for_flow_is_deterministic() {
        let flow = lossless_flow(FlowLen::Bytes(4096));
        assert_eq!(session_id_for_flow(&flow), session_id_for_flow(&flow));
    }

    #[test]
    fn lossless_app_flow_id_contains_both_addresses_and_the_full_session() {
        let flow = lossless_flow(FlowLen::Bytes(4096));
        let session = session_id_for_flow(&flow);
        let cfg = LocalConfig::default();
        assert_eq!(
            flow_id_for_unicast(&cfg, &flow, session),
            0xc0a8_0003_c0a8_0007_0000_0000_0000_0000 | u128::from(session),
        );
    }

    #[test]
    fn flow_bytes_returns_exact_byte_length() {
        let flow = lossless_flow(FlowLen::Bytes(4096));
        assert_eq!(flow_bytes(&flow), Some(4096));
    }

    #[test]
    fn flow_bytes_derives_duration_length_from_rate() {
        let flow = lossless_flow(FlowLen::Duration(2.5));
        assert_eq!(flow_bytes(&flow), Some(500));
    }

    #[test]
    fn flow_bytes_rejects_duration_without_rate() {
        let mut flow = lossless_flow(FlowLen::Duration(2.5));
        flow.flow_spec.flow_rate = None;
        assert_eq!(flow_bytes(&flow), None);
    }

    #[test]
    fn bucket_from_flow_rate_uses_override_or_default() {
        let default = Some(TokenBucketSpec {
            rate: 100,
            bucket_size: 300,
        });

        // 50 ms of the rate. A slow flow's records, a tenth of a second each, need more.
        for (rate, bucket_size) in [(10_000_000, 500_000), (1_000_000, 100_000), (250, 25)] {
            assert_eq!(
                bucket_from_flow_rate(Some(rate), 8500, &default),
                Some(TokenBucketSpec { rate, bucket_size })
            );
        }
        assert_eq!(bucket_from_flow_rate(None, 8500, &default), default);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flow_rate_holds_from_the_first_record_on() {
        use crate::node::scheduler::token_bucket::TokenBucket;
        use tokio::time::Instant;

        for rate in [10_000, 1_000_000, 10_000_000, 1_000_000_000] {
            let spec = bucket_from_flow_rate(Some(rate), 8500, &None).unwrap();
            // A block with its header, as the sender charges it.
            let record = transfer::plain_size(8500, Some(&spec)) + 12;
            let records = (2 * rate).div_ceil(record);
            let mut bucket = TokenBucket::new(spec);
            let start = Instant::now();
            for _ in 0..records {
                bucket.wait_for_record(record).await.unwrap();
            }
            // Two seconds of data, of which at most a tenth of a second passes at once.
            let seconds = start.elapsed().as_secs_f64();
            let expected = (records * record) as f64 / rate as f64;
            assert!(
                (expected - 0.11..expected * 1.02).contains(&seconds),
                "rate {rate}: {seconds} s for {expected} s of data"
            );
        }
    }
}
