mod common;

use std::time::Duration;

use bytes::Bytes;
use futures_util::poll;
use nextmini::node::packet::Packet;
use nextmini::node::processor::SendOutcome;
use nextmini::node::scheduler::queue::SchedulerQueue;
use nextmini::node::scheduler::wrr::WrrQueue;
use nextmini::node::session::api::SessionOutcome;
use nextmini::node::session::runtime::SenderConfig;
use nextmini::node::session::sender;
use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionFecMode, LosslessSessionManifest,
    LosslessSessionMode, NeedReport,
};
use tokio::sync::mpsc;
use tokio::time::timeout;

#[tokio::test]
async fn non_fec_flow_not_starved() {
    let mut capture = common::packet_capture(1, 2, 1, 8).await;
    let sid = 42;
    let route = capture.route();
    let cfg = SenderConfig {
        session: capture.session_config(sid, 16),
        route,
        pacing: None,
        receiver_ids: vec![2],
        source_buffer: Bytes::from_static(b"abcdefghijklmnop"),
        manifest: LosslessSessionManifest {
            tbp: None,
            block_size: 16,
            total_bytes: 16,
            total_blocks: 1,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(8, vec![0])),
        },
        ready_grace_ms: 500,
        peer_report_timeout_ms: 1500,
        topology_ready: None,
        cloudcast: None,
    };
    let (tx, rx) = mpsc::channel(2);
    tx.send(common::ready_frame(sid, 2)).await.unwrap();
    let mut send = Box::pin(sender::run(cfg, rx, capture.processors.clone()));
    // On this single-threaded runtime no processor drains ingress during the initial poll.
    // The manifest and seven symbols fit. The eighth symbol must be retried.
    assert!(poll!(&mut send).is_pending());
    let other = || Packet::build_ipv4_tcp_packet(route.src_ip, 0, route.src_ip, 0, b"other");
    assert_eq!(
        capture.processors.try_process_packet(other()),
        SendOutcome::WouldBlock
    );
    let sender = tokio::spawn(send);

    let manifest = common::recv_packet(&mut capture.packet_rx).await;
    assert!(matches!(
        lossless_session::decode_control(manifest.bytes()),
        Some((_, LosslessSessionControl::Manifest { .. }))
    ));
    let queue = WrrQueue::new(4);
    let fec_flow = Packet::flow_id_from_parts(route.src_ip, 0, route.dst_ip, 0) | u128::from(sid);
    assert_eq!(manifest.flow_id, fec_flow);
    let other_flow = other().flow_id;
    queue.set_flow_weight(fec_flow, 2);
    queue.set_flow_weight(other_flow, 1);
    let mut batch = Vec::new();
    let mut received = Vec::new();
    for id in 0..8 {
        let packet = common::recv_packet(&mut capture.packet_rx).await;
        let (_, symbol, bytes) = lossless_session::decode_block_symbol(packet.bytes()).unwrap();
        assert_eq!((symbol.block_id, symbol.symbol_id), (0, id));
        assert_eq!(packet.lossless_fec_tree_id(), Some(symbol.tree_id));
        received.extend_from_slice(bytes);
        if let Err(blocked) = queue.enqueue(packet) {
            queue.enqueue(other()).unwrap();
            batch.clear();
            queue.collect_packets(&mut batch, 3);
            assert_eq!(batch.iter().filter(|p| p.flow_id == other_flow).count(), 1);
            assert_eq!(batch.iter().filter(|p| p.flow_id == fec_flow).count(), 2);
            queue.enqueue(blocked).unwrap();
        }
    }
    assert_eq!(received, b"abcdefghijklmnop");
    assert!(!batch.is_empty(), "the weighted queue never filled");

    let done = common::recv_packet(&mut capture.packet_rx).await;
    assert!(matches!(
        lossless_session::decode_control(done.bytes()),
        Some((_, LosslessSessionControl::SourceDone { round_id: 0, .. }))
    ));
    tx.send(common::fec_status_frame(sid, 2, 0, NeedReport::Complete))
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), sender)
            .await
            .unwrap()
            .unwrap(),
        SessionOutcome::Completed
    );
}
