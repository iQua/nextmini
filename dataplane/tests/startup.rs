use std::path::Path;
use std::process::{Output, Stdio};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nextmini_messages::ControllerToDataplane;
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::time::timeout;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn namespace_program_rejects_node_options_that_would_be_lost() {
    for flag in ["--num-packet-processors", "--node-id"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_nextmini"));
        command
            .args(["localhost", "--n-nodes", "2", flag, "1", "--", "true"])
            .kill_on_drop(true);
        let output = timeout(Duration::from_secs(5), command.output())
            .await
            .unwrap()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{error}");
        assert!(
            error.contains(flag) && error.contains("set it in the configuration file"),
            "{error}"
        );
    }
}

/// A node that registers with the returned listener, which plays the controller.
async fn node(name: &str, log: Stdio, errors: Stdio) -> (TcpListener, Child) {
    let controller = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    std::fs::write(
        &config,
        format!(
            "controller_addr = \"ws://{}\"\nnode_id = 1\nenable_local_interface = false\n",
            controller.local_addr().unwrap()
        ),
    )
    .unwrap();
    let node = Command::new(env!("CARGO_BIN_EXE_nextmini"))
        .arg("--config-path")
        .arg(config)
        .env("RUST_LOG", "info")
        .stdout(log)
        .stderr(errors)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    (controller, node)
}

/// Sends a node a first message that isn't its start-up reply, and returns how it ended.
async fn refuse_to_start(controller: TcpListener, mut node: Child) -> Output {
    timeout(Duration::from_secs(10), async {
        let (stream, _) = tokio::select! {
            connection = controller.accept() => connection.unwrap(),
            status = node.wait() => panic!("the node ended before it registered: {status:?}"),
        };
        let mut socket = accept_async(stream).await.unwrap();
        socket.next().await.unwrap().unwrap();
        let first = ControllerToDataplane::AddNodeAddress {
            remote_node_id: 2,
            remote_addr: "127.0.0.1:1".into(),
            tunnel: None,
        };
        let first = Message::binary(rmp_serde::to_vec(&first).unwrap());
        socket.send(first).await.unwrap();
        node.wait_with_output().await.unwrap()
    })
    .await
    .expect("the node runs without its start-up reply")
}

#[tokio::test]
async fn node_fails_to_start_when_the_startup_reply_is_not_the_first_message() {
    let (controller, node) = node("startup.toml", Stdio::piped(), Stdio::inherit()).await;
    let output = refuse_to_start(controller, node).await;
    let log = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "{log}");
    assert!(log.contains("AddNodeAddress"), "{log}");
}

/// As after Ctrl+C on `nextmini ... 2>&1 | tee log`.
#[tokio::test]
async fn a_log_that_nobody_reads_does_not_end_the_node() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let errors = writer.try_clone().unwrap();
    let (controller, node) = node("broken-pipe.toml", writer.into(), errors.into()).await;
    let output = refuse_to_start(controller, node).await;
    assert_eq!(output.status.code(), Some(1));
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_stops_a_node_as_ctrl_c_does() {
    let (controller, mut node) = node("sigterm.toml", Stdio::null(), Stdio::inherit()).await;
    let status = timeout(Duration::from_secs(10), async {
        // The node waits for the reply to its registration from here on.
        let _connection = controller.accept().await.unwrap();
        let pid = node.id().unwrap().to_string();
        let kill = Command::new("kill").arg(pid).status().await.unwrap();
        assert!(kill.success());
        node.wait().await.unwrap()
    })
    .await
    .expect("the node runs after SIGTERM");
    assert_eq!(status.code(), Some(0), "{status}");
}
