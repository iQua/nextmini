use super::*;
use tokio::io::AsyncWriteExt;

fn capture(expected: Option<u64>) -> (Capture, mpsc::Receiver<(Bytes, Duration)>) {
    let (tx, rx) = mpsc::channel(1);
    (
        Capture {
            expected,
            tx,
            start: None,
            data: Vec::new(),
            offset: 0,
        },
        rx,
    )
}

#[test]
fn udp_refuses_every_mode() {
    let mut cfg = LocalConfig {
        protocol: Protocol::Udp,
        ..Default::default()
    };
    for fec in [false, true] {
        cfg.lossless_runtime_config.fec_enabled = fec;
        assert!(check_transport(&cfg).unwrap_err().contains("UDP"));
    }
}

#[tokio::test]
async fn an_interrupted_buffer_keeps_the_exact_prefix() {
    let (mut sink, mut data) = capture(None);
    sink.write_all(b"some").await.unwrap();
    sink.write_all(b" data").await.unwrap();
    drop(sink);
    let (buf, _) = data.recv().await.unwrap();
    assert_eq!(buf.as_ref(), b"some data");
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
