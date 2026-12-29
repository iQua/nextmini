#![allow(dead_code)]

use std::net::Ipv4Addr;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::timeout;

use nextmini::node::NodeIdExt;
use nextmini::node::config::LocalConfig;
use nextmini::node::network::scope::TransportScope;
use nextmini::node::packet::Packet;
use nextmini::node::processor::ProcessorHandle;
use nextmini::node::scheduler::sched::{SchedulerHandle, SchedulerReaderMessage};
use nextmini::node::session::api::InboundFrame;
use nextmini::node::session::runtime::{SessionConfig, TransportRoute};
use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionHeader, LosslessSessionKind,
    LosslessSessionManifest, LosslessSessionMode, NeedReport,
};
use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};

pub type PacketReceiver = mpsc::Receiver<SchedulerReaderMessage>;

pub struct PacketCaptureHarness {
    pub cfg: LocalConfig,
    pub processors: ProcessorHandle,
    pub packet_rx: PacketReceiver,
    pub dst_ip: Ipv4Addr,
}

impl PacketCaptureHarness {
    pub fn session_config(&self, session_id: u64, block_size: usize) -> SessionConfig {
        SessionConfig {
            session_id,
            block_size,
        }
    }

    pub fn route(&self) -> TransportRoute {
        TransportRoute {
            src_ip: self
                .cfg
                .node_id
                .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
            dst_ip: self.dst_ip,
        }
    }
}

pub async fn packet_capture(
    local_node_id: usize,
    peer_node_id: usize,
    num_packet_processors: usize,
    channel_capacity: usize,
) -> PacketCaptureHarness {
    let cfg = LocalConfig {
        node_id: local_node_id,
        n_nodes: local_node_id.max(peer_node_id) + 1,
        num_packet_processors,
        channel_capacity,
        user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
        local_netmask: Ipv4Addr::new(255, 255, 255, 0),
        ..Default::default()
    };
    let processors = ProcessorHandle::new(cfg.clone());

    let dst_ip = peer_node_id.ip_addr(cfg.user_space_base_addr, cfg.local_netmask);

    processors
        .update_routing_table(vec![RoutingTableEntry {
            route_id: 1,
            next_hops: vec![peer_node_id],
            src_node_id: cfg.node_id,
            dst_node_id: peer_node_id,
            forward_mode: RouteForwardingMode::Unicast,
        }])
        .await;

    // Capture the main link and the trees used by these sessions at scheduler ingress.
    let (packet_tx, packet_rx) = mpsc::channel(2048);
    let scheduler = SchedulerHandle::new_for_test(packet_tx, true);
    processors
        .add_node(peer_node_id, TransportScope::Default, scheduler.clone())
        .unwrap();
    for tree in [0, 1, 3, 5, 7, 9] {
        processors
            .add_node(peer_node_id, TransportScope::Tree(tree), scheduler.clone())
            .unwrap();
    }
    processors.sync_workers().await;

    PacketCaptureHarness {
        cfg,
        processors,
        packet_rx,
        dst_ip,
    }
}

pub fn captured_packet(message: SchedulerReaderMessage) -> Packet {
    let SchedulerReaderMessage::InboundPacket(packet) = message else {
        panic!("expected one outgoing session frame");
    };
    let (header, _) =
        LosslessSessionHeader::decode_from(packet.bytes()).expect("expected a raw lossless frame");
    assert_eq!(packet.lossless_session_id(), Some(header.session_id));
    packet
}

pub async fn recv_packet(packet_rx: &mut PacketReceiver) -> Packet {
    let message = timeout(Duration::from_secs(5), packet_rx.recv())
        .await
        .expect("timed out waiting for lossless packet")
        .expect("lossless packet channel closed");
    captured_packet(message)
}

pub fn ready_frame(session_id: u64, peer_id: usize) -> InboundFrame {
    control_frame(session_id, peer_id, LosslessSessionControl::Ready)
}

pub fn manifest_frame(
    session_id: u64,
    peer_id: usize,
    block_size: u32,
    total_bytes: u64,
    total_blocks: u64,
) -> InboundFrame {
    control_frame(
        session_id,
        peer_id,
        LosslessSessionControl::Manifest {
            manifest: LosslessSessionManifest {
                block_size,
                total_bytes,
                total_blocks,
                mode: LosslessSessionMode::Plain,
                tbp: None,
            },
        },
    )
}

pub fn block_data_frame(
    session_id: u64,
    peer_id: usize,
    block_id: u64,
    payload: &[u8],
) -> InboundFrame {
    InboundFrame {
        bytes: lossless_session::encode_block_data(session_id, block_id, payload).into(),
        peer_id: Some(peer_id),
    }
}

pub fn plain_status_frame(
    session_id: u64,
    peer_id: usize,
    round_id: u32,
    report: NeedReport,
) -> InboundFrame {
    control_frame(
        session_id,
        peer_id,
        LosslessSessionControl::Need { round_id, report },
    )
}

pub fn fec_status_frame(
    session_id: u64,
    peer_id: usize,
    round_id: u32,
    report: NeedReport,
) -> InboundFrame {
    control_frame(
        session_id,
        peer_id,
        LosslessSessionControl::Need { round_id, report },
    )
}

pub fn source_done_frame(session_id: u64, peer_id: usize, round_id: u32) -> InboundFrame {
    control_frame(
        session_id,
        peer_id,
        LosslessSessionControl::SourceDone {
            round_id,
            per_tree_sent: Vec::new(),
        },
    )
}

fn control_frame(session_id: u64, peer_id: usize, control: LosslessSessionControl) -> InboundFrame {
    InboundFrame {
        bytes: lossless_session::encode_control(session_id, &control).into(),
        peer_id: Some(peer_id),
    }
}

pub fn legacy_control_frame(
    session_id: u64,
    peer_id: usize,
    ctrl_kind: u8,
    body: &[u8],
) -> InboundFrame {
    let mut bytes = vec![0u8; LosslessSessionHeader::LEN + body.len()];
    LosslessSessionHeader {
        magic: lossless_session::LOSSLESS_SESSION_MAGIC,
        version: lossless_session::LOSSLESS_SESSION_VERSION,
        kind: LosslessSessionKind::Control,
        ctrl_kind,
        session_id,
        body_len: body.len() as u32,
    }
    .encode_into(&mut bytes[..LosslessSessionHeader::LEN]);
    bytes[LosslessSessionHeader::LEN..].copy_from_slice(body);
    InboundFrame {
        bytes: bytes.into(),
        peer_id: Some(peer_id),
    }
}
