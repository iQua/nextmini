use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nextmini_messages::ControllerToDataplane;
use tokio::net::TcpListener;
use tokio::process::Command;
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

#[tokio::test]
async fn node_fails_to_start_when_the_startup_reply_is_not_the_first_message() {
    let controller = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Path::new(env!("CARGO_TARGET_TMPDIR")).join("startup.toml");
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
        .env("RUST_LOG", "error")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let output = timeout(Duration::from_secs(10), async {
        let (stream, _) = controller.accept().await.unwrap();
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
    .expect("the node runs without its start-up reply");

    let log = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "{log}");
    assert!(log.contains("AddNodeAddress"), "{log}");
}
