use super::*;
use crate::node::config::LocalConfig;
use nextmini_messages::Protocol;
use tokio::io::AsyncWriteExt;

fn capture(expected: Option<u64>) -> (Capture, mpsc::Receiver<(Bytes, Duration, u64)>) {
    let (tx, rx) = mpsc::channel(1);
    (
        Capture {
            file: None,
            expected,
            tx,
            start: None,
            first: 0,
            data: Vec::new(),
            offset: 0,
        },
        rx,
    )
}

#[test]
fn udp_and_wireguard_without_a_transfer_port_refuse_every_mode() {
    let mut cfg = LocalConfig::default();
    for mode in [
        LosslessRuntimeSessionMode::Plain,
        LosslessRuntimeSessionMode::Fec,
        LosslessRuntimeSessionMode::Cloudcast,
    ] {
        cfg.lossless_runtime_config.session_mode = mode;
        for (protocol, name) in [(Protocol::Udp, "UDP"), (Protocol::WireGuard, "WireGuard")] {
            cfg.protocol = protocol;
            assert!(cfg.check_transfers().unwrap_err().contains(name));
        }
        cfg.transfer_port = 8082;
        cfg.check_transfers().unwrap();
        cfg.transfer_port = 0;
    }
}

#[tokio::test]
async fn an_interrupted_buffer_keeps_the_exact_prefix() {
    let (mut sink, mut data) = capture(None);
    sink.write_all(b"some").await.unwrap();
    sink.write_all(b" data").await.unwrap();
    drop(sink);
    let (buf, _, timed) = data.recv().await.unwrap();
    assert_eq!(buf.as_ref(), b"some data");
    assert_eq!(timed, 5);
}

#[tokio::test]
async fn synthetic_receivers_check_each_byte_and_length_before_acknowledging() {
    let (mut sink, mut received) = capture(Some(5));
    sink.write_all(&[7, 38]).await.unwrap();
    assert!(sink.flush().await.is_err());
    assert!(sink.write_all(&[1, 100, 131]).await.is_err());
    sink.write_all(&[69, 100, 131]).await.unwrap();
    sink.flush().await.unwrap();
    assert!(sink.write_all(&[162]).await.is_err());
    drop(sink);
    assert!(received.recv().await.unwrap().0.is_empty());
}

#[tokio::test]
async fn synthetic_receivers_check_every_run_of_a_large_block() {
    let block: Vec<u8> = (0..1002).map(synthetic_payload_byte).collect();
    let (mut sink, _received) = capture(Some(1001));
    sink.write_all(&block[..301]).await.unwrap();
    for at in [301, 556, 557, 1000] {
        let mut wrong = block[301..1001].to_vec();
        wrong[at - 301] ^= 1;
        assert!(sink.write_all(&wrong).await.is_err());
    }
    assert!(sink.write_all(&block[302..1001]).await.is_err());
    assert!(sink.write_all(&block[301..]).await.is_err());
    sink.write_all(&block[301..1001]).await.unwrap();
    sink.flush().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn timeouts_cancel_and_wait_for_the_partial_buffer() {
    let t = Transfer::start(17, |mut stop| async move {
        stop.recv().await;
        Receipt {
            buffer: Some(Bytes::from_static(b"partial")),
            ..Default::default()
        }
    });
    assert!(t.result().is_none());
    assert!(!t.wait(Some(5)).await.unwrap());
    assert_eq!(t.result().unwrap().buffer.unwrap().as_ref(), b"partial");
    assert!(!t.wait(None).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn stopping_the_node_ends_an_unbounded_wait_even_with_unmatched_flows() {
    for expect in [false, true] {
        let processors = ProcessorHandle::new(LocalConfig {
            node_id: 1,
            n_nodes: 2,
            num_packet_processors: 1,
            ..Default::default()
        });
        if expect {
            processors
                .connector_message_sender()
                .send(ConnectorMessage::ExpectTransfer(3, 128))
                .await
                .unwrap();
        }
        let receiver = receive(&processors, 4, None, None).await.unwrap();
        drop(processors);
        let complete = timeout(Duration::from_secs(1), receiver.wait(None))
            .await
            .unwrap()
            .unwrap();
        assert!(!complete);
        assert!(receiver.result().unwrap().buffer.unwrap().is_empty());
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_large_reservation_returns_only_the_bytes_received() {
    let (mut sink, mut output) = capture(None);
    sink.reserve(8 << 20).unwrap();
    let start = sink.data.as_ptr();
    sink.reserve(8 << 20).unwrap();
    assert_eq!(sink.data.as_ptr(), start);
    assert!(sink.data.is_empty());
    sink.write_all(b"prefix").await.unwrap();
    drop(sink);
    assert_eq!(output.recv().await.unwrap().0.as_ref(), b"prefix");
}

#[tokio::test]
async fn sends_refuse_unsupported_symbol_counts_and_sizes_before_they_start() {
    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};

    for (symbols, block_size, reason) in [
        (0, 4096, "symbol count"),
        (56_404, 1 << 20, "symbol count"),
        (1, 65_536, "symbol size"),
        (32, 0, "invalid data"),
        (32, 16, "geometry"),
    ] {
        let mut cfg = LocalConfig {
            node_id: 1,
            num_packet_processors: 1,
            ..Default::default()
        };
        cfg.lossless_runtime_config.session_mode = LosslessRuntimeSessionMode::Fec;
        cfg.lossless_runtime_config.fec_default_symbols_per_block = symbols;
        let processors = ProcessorHandle::new(cfg);
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                src_node_id: 1,
                dst_node_id: 2,
                next_hops: vec![2],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let request = SenderRequest {
            session_id: 1,
            block_size,
            src_ip: [192, 168, 0, 1].into(),
            dst_ip: [192, 168, 0, 2].into(),
            pacing: None,
            receiver_ids: vec![2],
            total_bytes: 1 << 20,
            source_buffer: Bytes::new(),
        };
        let error = send(&processors, request, None).await.err().unwrap();
        assert!(
            error.contains(reason),
            "{symbols} and {block_size}: {error}"
        );
    }
}

#[tokio::test]
async fn the_session_mode_alone_decides_whether_a_sender_codes() {
    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};
    use tokio::net::TcpListener;

    for (mode, symbols) in [("", 1), ("plain", 1), ("fec", 2), ("cloudcast", 1)] {
        let mut settings = "fec_default_symbols_per_block = 2\n".to_string();
        if !mode.is_empty() {
            settings += &format!("session_mode = '{mode}'");
        }
        let processors = ProcessorHandle::new(LocalConfig {
            node_id: 1,
            num_packet_processors: 1,
            lossless_runtime_config: toml::from_str(&settings).unwrap(),
            ..Default::default()
        });
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                src_node_id: 1,
                dst_node_id: 2,
                next_hops: vec![2],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = peer.local_addr().unwrap().to_string();
        processors.add_node_address(2, String::new(), addr).await;
        let request = SenderRequest {
            session_id: 1,
            block_size: 4096,
            src_ip: [192, 168, 0, 1].into(),
            dst_ip: [192, 168, 0, 2].into(),
            pacing: None,
            receiver_ids: vec![2],
            total_bytes: 1 << 20,
            source_buffer: Bytes::new(),
        };
        let _sender = send(&processors, request, None).await.unwrap();
        let wait = Duration::from_secs(2);
        let (mut stream, _) = timeout(wait, peer.accept()).await.unwrap().unwrap();
        let open = transfer::Opening::read(&mut stream, wait).await.unwrap();
        assert_eq!(open.symbols, symbols, "mode {mode:?}");
    }
}
