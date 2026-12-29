//! Block-oriented lossless session support for the dataplane.
//!
//! This subsystem owns the sender and receiver tasks used for bulk transfers,
//! the shared block geometry helpers, the optional fountain code adapter, and
//! the background runtime that coordinates active sessions.

pub mod api;
pub mod control;
pub mod fast_path;
pub mod fec;
mod fec_policy;
pub mod plan;
pub mod receiver;
pub mod runtime;
pub mod sender;
pub(crate) mod synthetic;
#[cfg(test)]
pub(crate) mod tbp_test_support;
pub(crate) mod timing;

#[cfg(test)]
mod test_link {
    use nextmini_messages::lossless_session::{self, LosslessSessionControl};
    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};
    use tokio::sync::mpsc;
    use tokio::time::{Duration, timeout};

    use super::runtime::TransportRoute;
    use crate::node::config::LocalConfig;
    use crate::node::network::scope::TransportScope;
    use crate::node::processor::ProcessorHandle;
    use crate::node::scheduler::sched::{SchedulerHandle, SchedulerReaderMessage};
    use crate::node::{NodeId, NodeIdExt};

    pub type Feedback = mpsc::Receiver<SchedulerReaderMessage>;

    /// Observe receiver feedback on its unicast link to the source.
    pub async fn capture(
        receiver: NodeId,
        source: NodeId,
    ) -> (ProcessorHandle, TransportRoute, Feedback) {
        let cfg = LocalConfig {
            node_id: receiver,
            n_nodes: source.max(receiver) + 1,
            num_packet_processors: 1,
            channel_capacity: 2048,
            ..Default::default()
        };
        let route = TransportRoute {
            src_ip: receiver.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            dst_ip: source.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
        };
        let processors = ProcessorHandle::new(cfg);
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![source],
                src_node_id: receiver,
                dst_node_id: source,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let (tx, rx) = mpsc::channel(8);
        processors
            .add_node(
                source,
                TransportScope::Default,
                SchedulerHandle::new_for_test(tx, true),
            )
            .unwrap();
        processors.sync_workers().await;
        (processors, route, rx)
    }

    pub async fn recv_control(rx: &mut Feedback) -> LosslessSessionControl {
        let Some(SchedulerReaderMessage::InboundPacket(packet)) =
            timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("timed out waiting for feedback")
        else {
            panic!("expected a control frame");
        };
        let (header, control) =
            lossless_session::decode_control(packet.bytes()).expect("decode control");
        assert_eq!(packet.lossless_session_id(), Some(header.session_id));
        control
    }
}
