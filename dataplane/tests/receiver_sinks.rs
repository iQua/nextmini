mod common;

use std::fs::File;
use std::sync::Arc;
use std::time::Duration;

use nextmini::node::config::LosslessRuntimeSessionMode;
use nextmini::node::session::api::{InboundFrame, LosslessRuntimeHandle, SessionOutcome};
use nextmini::node::session::runtime::{ReceiverProgress, ReceiverRequest};
use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionFecMode, LosslessSessionManifest,
    LosslessSessionMode,
};
use tokio::sync::Mutex;
use tokio::time::timeout;

#[tokio::test]
async fn plain_write_failure_aborts_without_counting_the_block() {
    check_file_failure(LosslessRuntimeSessionMode::Plain, false).await;
}

#[tokio::test]
async fn cloudcast_write_failure_aborts_without_counting_the_block() {
    check_file_failure(LosslessRuntimeSessionMode::Cloudcast, false).await;
}

#[tokio::test]
async fn fec_write_failure_aborts_without_counting_the_block() {
    check_file_failure(LosslessRuntimeSessionMode::Fec, false).await;
}

#[tokio::test]
async fn file_sizing_failure_aborts_before_ready() {
    check_file_failure(LosslessRuntimeSessionMode::Plain, true).await;
}

async fn check_file_failure(mode: LosslessRuntimeSessionMode, fail_sizing: bool) {
    let mut capture = common::packet_capture(2, 3, 1, 16).await;
    let mut config = capture.cfg.lossless_runtime_config.clone();
    config.session_mode = mode;
    config.fec_enabled = mode == LosslessRuntimeSessionMode::Fec;
    config.peer_report_timeout_ms = 1;
    let runtime = LosslessRuntimeHandle::new(capture.processors.clone(), config);
    let path = std::env::temp_dir().join(format!(
        "nextmini-{mode:?}-{fail_sizing}-{}",
        std::process::id()
    ));
    let writable = File::create_new(&path).unwrap();
    let read_only = File::open(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let file = Arc::new(Mutex::new(if fail_sizing {
        read_only.try_clone().unwrap()
    } else {
        writable
    }));
    let progress = Arc::new(ReceiverProgress::default());
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let sid = 123;
    let mut session = runtime
        .start_receiver(ReceiverRequest {
            use_tbp: None,
            session_id: sid,
            route: capture.route(),
            local_node_id: 2,
            sink_buffer: Some(buffer.clone()),
            sink_file: Some(file.clone()),
            progress: Some(progress.clone()),
        })
        .await
        .unwrap();
    let fec = mode == LosslessRuntimeSessionMode::Fec;
    let manifest = LosslessSessionManifest {
        tbp: None,
        block_size: 4,
        total_bytes: 4,
        total_blocks: 1,
        mode: if fec {
            LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(1, vec![0]))
        } else {
            LosslessSessionMode::Plain
        },
    };
    runtime
        .deliver(
            sid,
            InboundFrame {
                bytes: lossless_session::encode_control(
                    sid,
                    &LosslessSessionControl::Manifest { manifest },
                )
                .into(),
                peer_id: Some(3),
            },
        )
        .await;

    if !fail_sizing {
        let ready = common::recv_packet(&mut capture.packet_rx).await;
        assert!(matches!(
            lossless_session::decode_control(ready.bytes()),
            Some((_, LosslessSessionControl::Ready))
        ));
        // Force a real write error after the file was successfully sized.
        *file.lock().await = read_only;
        let bytes = if fec {
            lossless_session::encode_block_symbol(sid, 0, 0, 0, b"data")
        } else {
            lossless_session::encode_block_data(sid, 0, b"data")
        };
        runtime
            .deliver(
                sid,
                InboundFrame {
                    bytes: bytes.into(),
                    peer_id: Some(3),
                },
            )
            .await;
        runtime
            .deliver(sid, common::source_done_frame(sid, 3, 0))
            .await;
    }

    assert_eq!(
        timeout(Duration::from_secs(2), session.wait())
            .await
            .unwrap(),
        SessionOutcome::Aborted
    );
    let cause = session.wait_result().await.unwrap_err();
    let operation = if fail_sizing {
        "size sink file"
    } else {
        "write block 0 to sink file"
    };
    assert!(
        cause.contains("session 123") && cause.contains(operation) && cause.contains("os error"),
        "{cause}"
    );
    if !fail_sizing {
        // Even an accepted buffer write cannot make up for a failed file write.
        assert_eq!(&*buffer.lock().await, b"data");
    }
    assert!(progress.object_complete_at().is_none());
    capture.processors.sync_workers().await;
    assert!(
        capture.packet_rx.try_recv().is_err(),
        "failed sink must not acknowledge success"
    );
}
