use std::net::Ipv4Addr;

use futures_util::{SinkExt, StreamExt};
use nextmini_messages::{
    ControllerToDataplane as Down, DataplaneToController as Up, NodeSpec, OperatingMode, Protocol,
    SchedulingDiscipline,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, frame::coding::CloseCode};
use tokio_tungstenite::{WebSocketStream, accept_async};

use super::{ControllerInterfaceHandle, LocalConfig};
use crate::node::config::{test_identity, test_signer};
use crate::node::network::hello;

type Socket = WebSocketStream<TcpStream>;

fn config(listener: &TcpListener) -> LocalConfig {
    LocalConfig {
        node_id: 1,
        controller_addr: format!("ws://{}", listener.local_addr().unwrap()),
        num_packet_processors: 1,
        ..LocalConfig::default()
    }
}

async fn accept(listener: &TcpListener) -> Socket {
    accept_keyed(listener).await.0
}

/// Also returns the `node_key` that the node registers with.
async fn accept_keyed(listener: &TcpListener) -> (Socket, String) {
    timeout(Duration::from_secs(5), async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(tcp).await.unwrap();
        let Up::StartUp {
            node_id: Some(1),
            node_key: Some(key),
            reads_refusals: true,
            ..
        } = receive(&mut socket).await
        else {
            panic!("expected StartUp of node 1 with a node_key");
        };
        (socket, key)
    })
    .await
    .expect("node did not register")
}

async fn receive(socket: &mut Socket) -> Up {
    timeout(Duration::from_secs(3), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Binary(data) => return rmp_serde::from_slice(&data).unwrap(),
                Message::Ping(_) => (),
                other => panic!("unexpected frame: {other:?}"),
            }
        }
    })
    .await
    .expect("missing node message")
}

async fn send(socket: &mut Socket, msg: Down) {
    socket
        .send(Message::binary(rmp_serde::to_vec(&msg).unwrap()))
        .await
        .unwrap();
}

fn startup(max_server_port: u16, quic: Option<nextmini_messages::QuicCertificates>) -> Down {
    Down::StartUp {
        node_id: 1,
        net_mask: Ipv4Addr::new(255, 255, 0, 0),
        virtual_base_addr: Ipv4Addr::new(10, 0, 0, 0),
        user_space_base_addr: Ipv4Addr::new(10, 1, 0, 0),
        external_base_addr: Ipv4Addr::new(10, 2, 0, 0),
        max_server_port,
        protocol: if quic.is_some() {
            Protocol::Quic
        } else {
            Protocol::Tcp
        },
        quic,
        scheduler_type: SchedulingDiscipline::Fifo,
        node_spec: NodeSpec {
            node_id: 1,
            operating_mode: OperatingMode::Normal,
            split_tcp: Default::default(),
        },
        transfer_port: None,
        wireguard_encryption: None,
        entry: None,
        entry_port: None,
    }
}

async fn reply(socket: &mut Socket, max_server_port: u16) {
    send(socket, startup(max_server_port, None)).await;
}

#[tokio::test]
async fn an_unparseable_quic_address_leaves_the_controller_connection_alive() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = ControllerInterfaceHandle::new(config(&listener));
    let (node, mut socket) = tokio::join!(node, async {
        let mut socket = accept(&listener).await;
        let chain = test_identity(&test_signer(), 1).chain;
        send(&mut socket, startup(0, Some(chain))).await;
        socket
    });
    let _node = node.unwrap();
    send(
        &mut socket,
        Down::AddNode {
            remote_node_id: 2,
            remote_addr: "bad address".into(),
            tunnel: None,
        },
    )
    .await;
    install(&mut socket).await;
}

#[tokio::test]
async fn a_side_port_that_is_taken_ends_a_node_at_its_start() {
    use nextmini_messages::SplitTcp::{Off, Proxy};
    use {Protocol::Quic, Protocol::Tcp, Protocol::WireGuard};
    let taken = std::net::UdpSocket::bind("0.0.0.0:0").unwrap();
    let taken = taken.local_addr().unwrap().port();
    // macOS lets one program have the port of 127.0.0.1 and another one that of 0.0.0.0.
    let programs = ["127.0.0.1:0", "0.0.0.0:0"].map(|address| {
        loop {
            let program = std::net::TcpListener::bind(address).unwrap();
            let port = program.local_addr().unwrap().port();
            // The node looks at the UDP port first, which can belong to somebody else.
            if std::net::UdpSocket::bind(("0.0.0.0", port)).is_ok() {
                break program;
            }
        }
    });
    let [program, everywhere] = [0, 1].map(|i| programs[i].local_addr().unwrap().port());
    let free = std::net::UdpSocket::bind("0.0.0.0:0").unwrap();
    let link = free.local_addr().unwrap().port();
    drop(free);
    for (case, (links, transfer, max, split, said)) in [
        (WireGuard, taken, 0, Off, "UDP port"),
        (WireGuard, link, 0, Off, "UDP port"),
        (WireGuard, 0, taken, Proxy, "UDP port"),
        (WireGuard, 0, link, Proxy, "UDP port"),
        (WireGuard, 0, program, Proxy, "TCP port"),
        (Quic, 0, taken, Proxy, "UDP port"),
        (Quic, 0, program, Proxy, "TCP port"),
        (Tcp, 0, everywhere, Off, "TCP port"),
    ]
    .into_iter()
    .enumerate()
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = config(&listener);
        cfg.private_network_port = link.to_string();
        cfg.public_network_port = link.to_string();
        let mut reply = startup(max, Some(test_identity(&test_signer(), 1).chain));
        let Down::StartUp {
            protocol,
            transfer_port,
            node_spec,
            ..
        } = &mut reply
        else {
            unreachable!()
        };
        (*protocol, *transfer_port) = (links, Some(transfer));
        node_spec.split_tcp = split;
        let (node, _socket) = tokio::join!(ControllerInterfaceHandle::new(cfg), async {
            let mut socket = accept(&listener).await;
            send(&mut socket, reply).await;
            socket
        });
        let error = node.err();
        let error = error.unwrap_or_else(|| panic!("the node started in case {case}"));
        let name = if transfer == 0 {
            "max_server_port"
        } else {
            "transfer_port"
        };
        assert!(error.contains(name) && error.contains(said), "{error}");
    }
}

#[tokio::test]
async fn reconnect_ignores_reissued_certificates_but_requires_the_same_signer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let signer = test_signer();
    let issue = |issuer: &rcgen::CertifiedIssuer<'_, rcgen::KeyPair>| {
        startup(0, Some(test_identity(issuer, 1).chain))
    };
    let (node, first) = tokio::join!(ControllerInterfaceHandle::new(config(&listener)), async {
        let mut socket = accept(&listener).await;
        send(&mut socket, issue(&signer)).await;
        socket
    });
    let node = node.unwrap().0;
    assert!(!format!("{:?}", node.config).contains("BEGIN"));
    assert!(node.config.quic.is_some());
    drop(first);
    let mut changed = accept(&listener).await;
    let foreign = issue(&test_signer());
    assert_eq!(
        super::connection::changed_setting(&node.config, &foreign),
        "signer"
    );
    send(&mut changed, foreign).await;
    assert!(matches!(
        timeout(Duration::from_secs(2), changed.next())
            .await
            .unwrap(),
        Some(Ok(Message::Close(_)))
    ));
    let mut next = accept(&listener).await;
    send(&mut next, issue(&signer)).await;
    install(&mut next).await;
}

#[tokio::test]
async fn a_node_keeps_its_key_across_reconnects_and_makes_a_new_one_at_the_next_start() {
    let mut starts = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (node, (socket, key)) =
            tokio::join!(ControllerInterfaceHandle::new(config(&listener)), async {
                let (mut socket, key) = accept_keyed(&listener).await;
                reply(&mut socket, 0).await;
                (socket, key)
            });
        let _node = node.unwrap();
        drop(socket);
        let (mut next, again) = accept_keyed(&listener).await;
        assert_eq!(again, key);
        // A neighbor's key does not disturb a link that has no use for it.
        reply(&mut next, 0).await;
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let add = Down::AddNode {
            remote_node_id: 2,
            remote_addr: peer.local_addr().unwrap().to_string(),
            tunnel: Some(nextmini_messages::TunnelPeer {
                node_key: key.clone(),
                virtual_addr: Ipv4Addr::new(10, 0, 0, 2),
                user_space_addr: Ipv4Addr::new(10, 1, 0, 2),
            }),
        };
        send(&mut next, add).await;
        let _link = expect_dial(&peer).await;
        starts.push(key);
    }
    assert_ne!(starts[0], starts[1]);
    let hex = starts[0].strip_prefix("nodekey:").unwrap();
    assert_eq!(hex::decode(hex).unwrap().len(), 32);
    assert_eq!(hex, hex.to_lowercase());
}

async fn start() -> (TcpListener, Socket, ControllerInterfaceHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (node, socket) = tokio::join!(ControllerInterfaceHandle::new(config(&listener)), async {
        let mut socket = accept(&listener).await;
        reply(&mut socket, 0).await;
        socket
    });
    (listener, socket, node.unwrap().0)
}

async fn report_local_ready(socket: &mut Socket) {
    send(socket, Down::InstallRoutes { routes: vec![] }).await;
    send(socket, Down::InstallGroupDirectory { groups: vec![] }).await;
    assert!(matches!(
        receive(socket).await,
        Up::NodeTopologyReady { node_id: 1 }
    ));
}

async fn install(socket: &mut Socket) {
    report_local_ready(socket).await;
    send(socket, Down::TopologyReady).await;
}

#[tokio::test]
async fn clean_close_and_connection_error_both_reconnect_and_report_ready() {
    let (listener, mut socket, _node) = start().await;
    install(&mut socket).await;
    socket.close(None).await.unwrap();
    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    install(&mut next).await;
    drop(next);
    let mut last = accept(&listener).await;
    reply(&mut last, 0).await;
    install(&mut last).await;
}

#[tokio::test]
async fn losing_the_first_reply_retries_startup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (node, _socket) = tokio::join!(ControllerInterfaceHandle::new(config(&listener)), async {
        drop(accept(&listener).await);
        let mut next = accept(&listener).await;
        reply(&mut next, 0).await;
        next
    });
    assert_eq!(node.unwrap().0.config.max_server_port, 0);
}

async fn refuse(socket: &mut Socket) {
    socket
        .close(Some(CloseFrame {
            code: CloseCode::Policy,
            reason: "node ID 1 is already in use".into(),
        }))
        .await
        .unwrap();
}

#[tokio::test]
async fn duplicate_id_at_first_start_is_an_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (node, ()) = tokio::join!(ControllerInterfaceHandle::new(config(&listener)), async {
        refuse(&mut accept(&listener).await).await;
    });
    assert!(node.err().unwrap().contains("already in use"));
}

#[tokio::test]
async fn reconnect_retries_a_busy_id_and_refuses_changed_settings() {
    let (listener, socket, node) = start().await;
    drop(socket);
    refuse(&mut accept(&listener).await).await;
    let mut changed = accept(&listener).await;
    node.send(Up::JoinGroup { group_id: 5 }).await;
    reply(&mut changed, 1234).await;
    let result = timeout(Duration::from_secs(3), changed.next())
        .await
        .unwrap();
    assert!(
        matches!(result, None | Some(Err(_) | Ok(Message::Close(_)))),
        "{result:?}"
    );
    let mut same = accept(&listener).await;
    reply(&mut same, 0).await;
    assert!(matches!(
        receive(&mut same).await,
        Up::JoinGroup { group_id: 5 }
    ));
    assert_eq!(node.config.max_server_port, 0);
}

#[tokio::test]
async fn unconfirmed_flow_reports_replay_in_order_without_metrics_probes_or_group_calls() {
    let (listener, mut socket, node) = start().await;
    let reports = [
        Up::UserFlowStart { flows: vec![] },
        Up::Metrics { metrics: vec![] },
        Up::AppFlowStart { appflows: vec![] },
        Up::CreateGroup {
            label: "only once".into(),
        },
        Up::RouteAssigned {
            assignments: vec![],
        },
        Up::ProbeLinkResult {
            probe_id: 1,
            from_node_id: 1,
            to_node_id: 2,
            bandwidth_mbps: 1.0,
        },
        Up::FlowFinished { flows: vec![] },
    ];
    for report in reports {
        let wire = rmp_serde::to_vec(&report).unwrap();
        node.send(report).await;
        assert_eq!(
            rmp_serde::to_vec(&receive(&mut socket).await).unwrap(),
            wire
        );
    }
    drop(socket);
    let mut next = accept(&listener).await;
    node.send(Up::LeaveGroup { group_id: 8 }).await;
    reply(&mut next, 0).await;
    assert!(matches!(receive(&mut next).await, Up::UserFlowStart { .. }));
    assert!(matches!(receive(&mut next).await, Up::AppFlowStart { .. }));
    assert!(matches!(receive(&mut next).await, Up::RouteAssigned { .. }));
    assert!(matches!(receive(&mut next).await, Up::FlowFinished { .. }));
    assert!(matches!(
        receive(&mut next).await,
        Up::LeaveGroup { group_id: 8 }
    ));
}

#[tokio::test]
async fn disconnected_queue_keeps_the_latest_16384_messages() {
    let (listener, socket, node) = start().await;
    drop(socket);
    let mut next = accept(&listener).await;
    for group_id in 1..=16_386 {
        node.send(Up::JoinGroup { group_id }).await;
    }
    reply(&mut next, 0).await;
    for expected in 3..=16_386 {
        let Up::JoinGroup { group_id } = receive(&mut next).await else {
            panic!("missing queued group call");
        };
        assert_eq!(group_id, expected);
    }
}

#[tokio::test]
async fn a_known_peer_without_a_link_is_dialed_after_reconnecting() {
    let (listener, mut socket, _node) = start().await;
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = peer.local_addr().unwrap().to_string();
    send(
        &mut socket,
        Down::AddNodeAddress {
            remote_node_id: 2,
            remote_addr: addr.clone(),
            tunnel: None,
        },
    )
    .await;
    install(&mut socket).await;
    socket.close(None).await.unwrap();
    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    send(
        &mut next,
        Down::AddNode {
            remote_node_id: 2,
            remote_addr: addr,
            tunnel: None,
        },
    )
    .await;
    install(&mut next).await;
    let dial = timeout(Duration::from_secs(2), peer.accept()).await;
    dial.expect("the peer may have restarted meanwhile")
        .unwrap();
}

#[tokio::test]
async fn a_pong_only_confirms_reports_written_before_its_ping() {
    let (listener, mut socket, node) = start().await;
    node.send(Up::UserFlowStart { flows: vec![] }).await;
    assert!(matches!(
        receive(&mut socket).await,
        Up::UserFlowStart { .. }
    ));

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::time::resume();
    let ping = timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Ping(counter) = ping else {
        panic!("expected ping")
    };
    assert_eq!(counter.len(), 8);
    socket.flush().await.unwrap();
    node.send(Up::FlowFinished { flows: vec![] }).await;
    assert!(matches!(
        receive(&mut socket).await,
        Up::FlowFinished { .. }
    ));
    // Send a duplicate pong after the finish. It still only covers the start.
    socket.send(Message::Pong(counter)).await.unwrap();
    install(&mut socket).await;
    drop(socket);

    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    node.send(Up::JoinGroup { group_id: 8 }).await;
    assert!(matches!(receive(&mut next).await, Up::FlowFinished { .. }));
    assert!(matches!(
        receive(&mut next).await,
        Up::JoinGroup { group_id: 8 }
    ));
}

#[tokio::test]
async fn an_unanswered_startup_times_out_and_retries() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (node, _socket) = tokio::join!(ControllerInterfaceHandle::new(config(&listener)), async {
        let _silent = accept(&listener).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        let mut next = accept(&listener).await;
        reply(&mut next, 0).await;
        next
    });
    assert_eq!(node.unwrap().0.config.max_server_port, 0);
}

#[tokio::test]
async fn a_silent_controller_gets_a_ping_after_ten_seconds_then_is_replaced() {
    let (listener, mut socket, node) = start().await;
    node.send(Up::JoinGroup { group_id: 1 }).await;
    assert!(matches!(receive(&mut socket).await, Up::JoinGroup { .. }));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::time::resume();
    let frame = timeout(Duration::from_secs(1), socket.next())
        .await
        .expect("no 10s ping")
        .unwrap()
        .unwrap();
    assert!(matches!(frame, Message::Ping(_)));
    // Do not read or flush again. The automatic pong must stay in the controller.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::time::resume();
    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    install(&mut next).await;
}

#[tokio::test]
async fn a_changed_startup_setting_is_identified_even_for_an_invalid_new_subnet() {
    let (listener, mut socket, node) = start().await;
    let mut changed = startup(0, None);
    for (port, encryption, through, clients, name) in [
        (1, None, None, None, "transfer_port"),
        (0, Some(false), None, None, "wireguard_encryption"),
        (0, Some(true), Some(1), None, "entry"),
        (0, Some(true), None, Some(9), "entry_port"),
    ] {
        if let Down::StartUp {
            transfer_port,
            wireguard_encryption,
            entry,
            entry_port,
            ..
        } = &mut changed
        {
            (*transfer_port, *wireguard_encryption) = (Some(port), encryption);
            (*entry, *entry_port) = (through, clients);
        }
        assert_eq!(
            super::connection::changed_setting(&node.config, &changed),
            name
        );
    }
    let Down::StartUp { net_mask, .. } = &mut changed else {
        unreachable!()
    };
    *net_mask = Ipv4Addr::BROADCAST;
    assert_eq!(
        super::connection::changed_setting(&node.config, &changed),
        "net_mask"
    );
    socket.close(None).await.unwrap();
    let mut next = accept(&listener).await;
    send(&mut next, changed).await;
    assert!(matches!(
        timeout(Duration::from_secs(2), next.next()).await.unwrap(),
        None | Some(Ok(Message::Close(_)) | Err(_))
    ));
    assert_eq!(node.config.local_netmask, Ipv4Addr::new(255, 255, 0, 0));
}

#[tokio::test]
async fn a_stalled_node_write_still_times_out_and_reconnects() {
    let (listener, socket, node) = start().await;
    // More than a loopback socket can buffer on either supported platform.
    node.send(Up::CreateGroup {
        label: "x".repeat(8 * 1024 * 1024),
    })
    .await;
    let mut byte = [0];
    let seen = timeout(Duration::from_secs(3), socket.get_ref().peek(&mut byte))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seen, 1);
    // Leave the peer open without reading the rest of the write.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    install(&mut next).await;
    drop(socket);
}

#[tokio::test]
async fn reconnect_logs_once_each_time_the_failure_reason_changes() {
    use tokio::sync::mpsc;

    struct LineSender(mpsc::UnboundedSender<String>);
    impl std::io::Write for LineSender {
        fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
            let _ = self.0.send(String::from_utf8_lossy(line).into_owned());
            Ok(line.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let (lines, mut logs) = mpsc::unbounded_channel();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || LineSender(lines.clone()))
        .finish();
    let _log = tracing::subscriber::set_default(subscriber);

    let (listener, socket, _node) = start().await;
    drop(socket);
    for reason in [
        "setting", "setting", "busy", "busy", "invalid", "invalid", "setting",
    ] {
        let mut attempt = accept(&listener).await;
        match reason {
            "setting" => reply(&mut attempt, 1234).await,
            "busy" => refuse(&mut attempt).await,
            _ => attempt.send(Message::binary(vec![0xc1])).await.unwrap(),
        }
        let closed = timeout(Duration::from_secs(2), attempt.next())
            .await
            .unwrap();
        assert!(matches!(
            closed,
            None | Some(Ok(Message::Close(_)) | Err(_))
        ));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::resume();
    }
    let mut last = accept(&listener).await;
    reply(&mut last, 0).await;
    install(&mut last).await;
    let mut log = String::new();
    while let Ok(line) = logs.try_recv() {
        log.push_str(&line);
    }
    assert_eq!(
        log.matches("restart the node to apply it").count(),
        2,
        "{log}"
    );
    assert_eq!(log.matches("max_server_port").count(), 2, "{log}");
    assert_eq!(log.matches("already in use").count(), 1, "{log}");
    assert_eq!(log.matches("cannot parse StartUp").count(), 1, "{log}");
    let reason = rmp_serde::from_slice::<Down>(&[0xc1]).unwrap_err();
    assert!(log.contains(&format!("cannot parse StartUp: {reason}")));
}

async fn expect_dial(peer: &TcpListener) -> TcpStream {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    timeout(Duration::from_secs(2), async {
        let (mut stream, _) = peer.accept().await.unwrap();
        let mut hello = [0; hello::LEN];
        stream.read_exact(&mut hello).await.unwrap();
        assert_eq!(hello::decode(&hello), Some(1));
        stream.write_all(&hello::encode(2)).await.unwrap();
        stream
    })
    .await
    .expect("missing dial")
}

#[tokio::test]
async fn a_peer_address_learned_before_readiness_still_needs_a_dial_after_reconnect() {
    let (listener, mut socket, _node) = start().await;
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote_addr = peer.local_addr().unwrap().to_string();
    send(
        &mut socket,
        Down::AddNodeAddress {
            remote_node_id: 2,
            remote_addr: remote_addr.clone(),
            tunnel: None,
        },
    )
    .await;
    // Both peers can learn an address and report local readiness before either dials.
    report_local_ready(&mut socket).await;
    socket.close(None).await.unwrap();

    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    send(
        &mut next,
        Down::AddNode {
            remote_node_id: 2,
            remote_addr,
            tunnel: None,
        },
    )
    .await;
    let _link = expect_dial(&peer).await;
    install(&mut next).await;
}

#[tokio::test]
async fn a_peer_at_a_new_address_after_reconnect_gets_a_new_link() {
    let (listener, mut socket, _node) = start().await;
    let before = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let after = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let add = |peer: &TcpListener| Down::AddNode {
        remote_node_id: 2,
        remote_addr: peer.local_addr().unwrap().to_string(),
        tunnel: None,
    };
    send(&mut socket, add(&before)).await;
    let _first = expect_dial(&before).await;
    install(&mut socket).await;
    socket.close(None).await.unwrap();

    let mut next = accept(&listener).await;
    reply(&mut next, 0).await;
    send(&mut next, add(&after)).await;
    let _replacement = expect_dial(&after).await;
    install(&mut next).await;
}
