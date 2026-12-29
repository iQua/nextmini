use super::*;
use tokio::io::AsyncWriteExt;

#[test]
fn udp_refuses_every_mode() {
    let mut cfg = LocalConfig {
        protocol: Protocol::Udp,
        ..Default::default()
    };
    for fec in [false, true] {
        cfg.lossless_runtime_config.fec_enabled = fec;
        assert!(plain(&cfg).unwrap_err().contains("UDP"));
    }
}

#[tokio::test]
async fn an_interrupted_buffer_keeps_the_exact_prefix() {
    let (mut sink, data) = Capture::new(None);
    sink.write_all(b"some").await.unwrap();
    sink.write_all(b" data").await.unwrap();
    drop(sink);
    let (buf, _) = data.await.unwrap();
    assert_eq!(buf.as_ref(), b"some data");
}

#[tokio::test]
async fn synthetic_receivers_check_each_byte_and_length_before_acknowledging() {
    let (mut sink, received) = Capture::new(Some(5));
    sink.write_all(&[7, 38]).await.unwrap();
    assert!(sink.flush().await.is_err());
    assert!(sink.write_all(&[1, 100, 131]).await.is_err());
    sink.write_all(&[69, 100, 131]).await.unwrap();
    sink.flush().await.unwrap();
    assert!(sink.write_all(&[162]).await.is_err());
    drop(sink);
    assert!(received.await.unwrap().0.is_empty());
}

#[tokio::test(start_paused = true)]
async fn timeouts_cancel_and_wait_for_the_partial_buffer() {
    let mut t = Transfer::start(17, |mut stop| async move {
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
