//! One task owns the WebSocket. A slow peer dial in the state task must never hold up pings.

use std::collections::VecDeque;

use futures_util::{SinkExt, StreamExt};
use nextmini_messages::{ControllerToDataplane, DataplaneToController, Protocol, QuicCertificates};
use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, interval_at, sleep, sleep_until, timeout};
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::tungstenite::{Message, protocol::frame::coding::CloseCode};
use tokio_tungstenite::{WebSocketStream, client_async};
use tokio_util::either::Either;
use tracing::{info, warn};
use x25519_dalek::{PublicKey, StaticSecret};

use crate::node::config::{LocalConfig, QuicIdentity};
use crate::node::controller::tls;

type Socket = WebSocketStream<Either<TcpStream, TlsStream<TcpStream>>>;
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(10);
// A socket can buffer minutes of database work ahead of a periodic ping.
const PING_BATCH: usize = 256;
const QUEUE_LIMIT: usize = 16_384;

pub(super) enum Event {
    Connected,
    Message(ControllerToDataplane),
}

/// Made once per start of the node, so that a reconnect registers with the same keys.
#[derive(Default)]
struct PublicKeys {
    tls: Vec<u8>,
    node: String,
}

pub(super) async fn start(
    mut config: LocalConfig,
    outgoing: mpsc::UnboundedReceiver<DataplaneToController>,
) -> Result<
    (
        LocalConfig,
        mpsc::UnboundedReceiver<Event>,
        Option<StaticSecret>,
    ),
    String,
> {
    // The controller selects the link protocol in its reply.
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).map_err(|e| e.to_string())?;
    // Straight from the kernel. Namespace children are forked, and could otherwise repeat the
    // random state of their parent.
    let secret = StaticSecret::random();
    let keys = PublicKeys {
        tls: key.public_key_raw().to_vec(),
        node: format!("nodekey:{}", hex::encode(PublicKey::from(&secret))),
    };
    let (socket, frame) = connect(&config, &keys, None).await?;
    let (original, chain) = startup_reply(&frame)?;
    validate_subnet(&original)?;
    config.update(Ok(frame))?;
    if config.uses_quic() {
        config.quic = Some(
            QuicIdentity {
                key: key.serialize_pem(),
                chain: chain.ok_or("missing QUIC certificate in StartUp")?,
            }
            .into(),
        );
    }
    let (state, events) = mpsc::unbounded_channel();
    let connection = Connection {
        config: config.clone(),
        original,
        keys,
        outgoing,
        state,
        outbox: Outbox::default(),
    };
    tokio::spawn(connection.run(socket));
    // Only the connection task needs the proof for reconnects.
    config.invite = None;
    // Only WireGuard links and Tailscale clients need the secret. Otherwise it ends here.
    let secret = (config.protocol == Protocol::WireGuard || config.is_entry()).then_some(secret);
    Ok((config, events, secret))
}

fn startup_reply(
    frame: &Message,
) -> Result<(ControllerToDataplane, Option<QuicCertificates>), String> {
    let Message::Binary(bytes) = frame else {
        return Err("expected a binary StartUp from the controller".into());
    };
    let mut reply =
        rmp_serde::from_slice(bytes).map_err(|e| format!("cannot parse StartUp: {e}"))?;
    let ControllerToDataplane::StartUp { quic, .. } = &mut reply else {
        return Err(format!(
            "expected StartUp from the controller, got {}",
            super::controller_msg_name(&reply)
        ));
    };
    // Reissuing a certificate changes its signature even for the same public key.
    let chain = quic.as_mut().map(|q| QuicCertificates {
        signer: q.signer.clone(),
        certificate: std::mem::take(&mut q.certificate),
    });
    Ok((reply, chain))
}

fn validate_subnet(reply: &ControllerToDataplane) -> Result<(), String> {
    let ControllerToDataplane::StartUp {
        node_id,
        virtual_base_addr,
        user_space_base_addr,
        net_mask,
        ..
    } = reply
    else {
        return Err("expected StartUp from the controller".into());
    };
    // LocalConfig::update computes both addresses and expects the ID to fit the subnet.
    let offset = u32::try_from(*node_id).map_err(|_| format!("invalid node ID {node_id}"))?;
    for base in [virtual_base_addr, user_space_base_addr] {
        let base = base.to_bits();
        if base
            .checked_add(offset)
            .is_none_or(|ip| (ip ^ base) & net_mask.to_bits() != 0)
        {
            return Err(format!(
                "node ID {node_id} does not fit the controller's net_mask"
            ));
        }
    }
    Ok(())
}

// The full reply is compared for equality. Identify the first difference in
// the log even if the new subnet would make the old node ID invalid.
pub(super) fn changed_setting(config: &LocalConfig, reply: &ControllerToDataplane) -> &'static str {
    use ControllerToDataplane::StartUp;
    match reply {
        StartUp { node_id, .. } if *node_id != config.node_id => "node_id",
        StartUp { net_mask, .. } if *net_mask != config.local_netmask => "net_mask",
        StartUp {
            virtual_base_addr, ..
        } if *virtual_base_addr != config.virtual_base_addr => "virtual_base_addr",
        StartUp {
            user_space_base_addr,
            ..
        } if *user_space_base_addr != config.user_space_base_addr => "user_space_base_addr",
        StartUp {
            external_base_addr, ..
        } if *external_base_addr != config.external_base_addr => "external_base_addr",
        StartUp {
            max_server_port, ..
        } if *max_server_port != config.max_server_port => "max_server_port",
        StartUp {
            wireguard_encryption,
            ..
        } if wireguard_encryption.unwrap_or(true) != config.wireguard_encryption => {
            "wireguard_encryption"
        }
        StartUp { entry, .. } if *entry != config.entry => "entry",
        StartUp { entry_port, .. } if *entry_port != config.entry_port => "entry_port",
        StartUp { transfer_port, .. } if transfer_port.unwrap_or(0) != config.transfer_port => {
            "transfer_port"
        }
        StartUp { protocol, .. } if *protocol != config.protocol => "protocol",
        StartUp { quic, .. }
            if quic.as_ref().map(|q| &q.signer)
                != config.quic.as_ref().map(|q| &q.chain.signer) =>
        {
            "signer"
        }
        StartUp { scheduler_type, .. } if *scheduler_type != config.scheduler_type => {
            "scheduler_type"
        }
        StartUp { node_spec, .. } if node_spec.operating_mode != config.operating_mode => {
            "node_spec.operating_mode"
        }
        _ => "node_spec",
    }
}

async fn open(config: &LocalConfig) -> Result<Socket, String> {
    let url = config.controller_url()?;
    let host = url
        .host_str()
        .ok_or("missing controller host")?
        .trim_matches(['[', ']']);
    let port = url
        .port_or_known_default()
        .ok_or("missing controller port")?;
    let tcp = TcpStream::connect((host, port))
        .await
        .map_err(|e| e.to_string())?;
    let stream = match &config.invite {
        Some(invite) => Either::Right(tls::connect(tcp, host, invite.pin).await?),
        None => Either::Left(tcp),
    };
    client_async(url.as_str(), stream)
        .await
        .map(|(socket, _)| socket)
        .map_err(|e| match config.invite {
            None => format!("{e}. If the controller requires TLS, set invite in the node file"),
            Some(_) => e.to_string(),
        })
}

async fn attempt(config: &LocalConfig, keys: &PublicKeys) -> Result<(Socket, Message), String> {
    let connect_timeout = Duration::from_millis(config.controller_connect_timeout_ms.max(1));
    let mut socket = timeout(connect_timeout, open(config))
        .await
        .map_err(|_| "WebSocket handshake timed out")??;
    let startup = DataplaneToController::StartUp {
        private_network_name: config.private_network_name.clone(),
        private_network_addr: format!(
            "{}:{}",
            config.private_network_addr, config.private_network_port
        ),
        public_network_addr: format!(
            "{}:{}",
            config.public_network_addr, config.public_network_port
        ),
        node_id: Some(config.node_id),
        tls_key: keys.tls.clone(),
        invite: config.invite.as_ref().map(|invite| invite.proof.clone()),
        node_key: Some(keys.node.clone()),
        reads_refusals: true,
        allow_exit: config.allow_exit,
    };
    let bytes = rmp_serde::to_vec(&startup).map_err(|e| e.to_string())?;
    let reply = timeout(FRAME_TIMEOUT, async {
        socket.send(Message::binary(bytes)).await?;
        socket.next().await.transpose()
    })
    .await
    .map_err(|_| "StartUp timed out")?
    .map_err(|e| e.to_string())?
    .ok_or("controller closed before replying to StartUp")?;
    Ok((socket, reply))
}

fn jitter() -> Duration {
    Duration::from_millis(rand::random_range(0..=500))
}

async fn connect(
    config: &LocalConfig,
    keys: &PublicKeys,
    original: Option<&ControllerToDataplane>,
) -> Result<(Socket, Message), String> {
    let node_id = config.node_id;
    let mut previous_reason = None;
    loop {
        let reason = match attempt(config, keys).await {
            Ok((_, Message::Close(Some(frame)))) => {
                if original.is_none() && frame.code == CloseCode::Policy {
                    return Err(frame.reason.to_string());
                }
                format!("controller closed registration: {frame}")
            }
            Ok((_, Message::Close(None))) => "controller closed registration".into(),
            Ok((mut socket, frame)) => {
                let Some(original) = original else {
                    return Ok((socket, frame));
                };
                let reason = match startup_reply(&frame) {
                    Ok((reply, _)) if &reply == original => return Ok((socket, frame)),
                    Ok((reply, _)) => format!(
                        "controller setting {} changed, restart the node to apply it",
                        changed_setting(config, &reply),
                    ),
                    Err(reason) => reason,
                };
                let _ = timeout(FRAME_TIMEOUT, socket.close(None)).await;
                reason
            }
            Err(reason) => reason,
        };
        if previous_reason.as_ref() != Some(&reason) {
            warn!(node_id, %reason, "Cannot register with the controller, retrying");
            previous_reason = Some(reason);
        }
        sleep(Duration::from_secs(2) + jitter()).await;
    }
}

struct Connection {
    config: LocalConfig,
    original: ControllerToDataplane,
    keys: PublicKeys,
    outgoing: mpsc::UnboundedReceiver<DataplaneToController>,
    state: mpsc::UnboundedSender<Event>,
    outbox: Outbox,
}

impl Connection {
    async fn run(mut self, mut socket: Socket) {
        let node_id = self.config.node_id;
        while self.state.send(Event::Connected).is_ok() {
            let Err(reason) = self.session(&mut socket).await else {
                return;
            };
            drop(socket);
            let lost = Instant::now();
            warn!(node_id, %reason, "Lost connection to the controller, reconnecting");
            self.outbox.sent = 0;
            let reconnect = async {
                sleep(jitter()).await;
                connect(&self.config, &self.keys, Some(&self.original)).await
            };
            tokio::pin!(reconnect);
            loop {
                tokio::select! {
                    result = &mut reconnect => {
                        let Ok((next, _)) = result else { return };
                        socket = next;
                        break;
                    }
                    msg = self.outgoing.recv() => {
                        let Some(msg) = msg else { return };
                        self.outbox.push(msg);
                    }
                    _ = self.state.closed() => return,
                }
            }
            // Count even a burst already in the channel when the reply arrived.
            for _ in 0..self.outgoing.len() {
                if let Ok(message) = self.outgoing.try_recv() {
                    self.outbox.push(message);
                }
            }
            info!(
                node_id,
                away_ms = lost.elapsed().as_millis(),
                kept = self.outbox.queue.len(),
                dropped = std::mem::take(&mut self.outbox.dropped),
                "Reconnected to the controller"
            );
        }
    }

    async fn session<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        socket: &mut WebSocketStream<S>,
    ) -> Result<(), String> {
        // Both halves stay in this task. The controller writes its snapshot before reading.
        let (mut writer, mut reader) = socket.split();
        let mut flushing = false;
        let mut interval = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        let mut deadline = Instant::now() + FRAME_TIMEOUT;
        let mut next_ping: u64 = 1;
        let mut batch = 0;
        let mut waiting_for = None;
        loop {
            let send = tokio::select! {
                _ = sleep_until(deadline) => return Err("no frame from the controller for 30s".into()),
                frame = reader.next() => {
                    deadline = Instant::now() + FRAME_TIMEOUT;
                    match frame.transpose().map_err(|e| e.to_string())? {
                        None | Some(Message::Close(_)) => return Err("controller closed the socket".into()),
                        Some(Message::Binary(bytes)) => {
                            let msg = rmp_serde::from_slice(&bytes).map_err(|e| e.to_string())?;
                            if self.state.send(Event::Message(msg)).is_err() {
                                return Ok(());
                            }
                        }
                        Some(Message::Pong(data)) => {
                            if let Some(pong) = self.outbox.confirm(&data, next_ping)
                                && waiting_for.is_some_and(|ping| pong >= ping)
                            {
                                waiting_for = None;
                            }
                        }
                        _ => {}
                    }
                    continue;
                }
                result = writer.flush(), if flushing => {
                    result.map_err(|e| e.to_string())?;
                    flushing = false;
                    continue;
                }
                _ = interval.tick(), if !flushing => {
                    let ping = Message::Ping(next_ping.to_be_bytes().to_vec().into());
                    next_ping += 1;
                    batch = 0;
                    ping
                }
                message = self.outbox.next(&mut self.outgoing, next_ping), if !flushing && waiting_for.is_none() => {
                    let Some(message) = message else { return Ok(()) };
                    batch += 1;
                    if batch == PING_BATCH {
                        waiting_for = Some(next_ping);
                        interval.reset_immediately();
                    }
                    message
                }
                _ = self.state.closed() => return Ok(()),
            };
            // The slot is empty after a flush. Only flush can block on the socket.
            writer.feed(send).await.map_err(|e| e.to_string())?;
            flushing = true;
        }
    }
}

struct Queued {
    frame: Message,
    // Only idempotent reports survive a write. The next ping covers them.
    confirm_at: Option<u64>,
}

#[derive(Default)]
struct Outbox {
    // A prefix of sent but unconfirmed reports, followed by messages still to send.
    queue: VecDeque<Queued>,
    sent: usize,
    dropped: usize,
}

impl Outbox {
    fn push(&mut self, msg: DataplaneToController) {
        let repeat = matches!(
            msg,
            DataplaneToController::UserFlowStart { .. }
                | DataplaneToController::AppFlowStart { .. }
                | DataplaneToController::RouteAssigned { .. }
                | DataplaneToController::FlowFinished { .. }
        );
        let Ok(bytes) = rmp_serde::to_vec(&msg) else {
            self.dropped += 1;
            return;
        };
        if self.queue.len() == QUEUE_LIMIT {
            self.queue.pop_front();
            self.sent = self.sent.saturating_sub(1);
            self.dropped += 1;
        }
        self.queue.push_back(Queued {
            frame: Message::binary(bytes),
            confirm_at: repeat.then_some(0),
        });
    }

    async fn next(
        &mut self,
        outgoing: &mut mpsc::UnboundedReceiver<DataplaneToController>,
        next_ping: u64,
    ) -> Option<Message> {
        while self.sent == self.queue.len() {
            self.push(outgoing.recv().await?);
        }
        let queued = &mut self.queue[self.sent];
        if let Some(confirm_at) = &mut queued.confirm_at {
            *confirm_at = next_ping;
            self.sent += 1;
            Some(queued.frame.clone())
        } else {
            self.queue.remove(self.sent).map(|msg| msg.frame)
        }
    }

    fn confirm(&mut self, data: &[u8], next_ping: u64) -> Option<u64> {
        let pong = u64::from_be_bytes(data.try_into().ok()?);
        if pong >= next_ping {
            return None;
        }
        // The controller processes frames in order. Tungstenite may coalesce pongs.
        while self.sent > 0 && self.queue[0].confirm_at.is_some_and(|ping| ping <= pong) {
            self.queue.pop_front();
            self.sent -= 1;
        }
        Some(pong)
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use tokio_tungstenite::tungstenite::protocol::Role;

    #[tokio::test(start_paused = true)]
    async fn reads_the_initial_snapshot_while_the_outbox_write_is_blocked() {
        replay(32, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn slow_controller_confirms_the_entire_outbox_before_going_silent() {
        // The socket can take the entire backlog before the first periodic ping.
        replay(2 * 1024 * 1024, true).await;
    }

    async fn replay(capacity: usize, slow: bool) {
        let (client, server) = tokio::io::duplex(capacity);
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let (_out, outgoing) = mpsc::unbounded_channel();
        let (state, mut events) = mpsc::unbounded_channel();
        let mut node = Connection {
            config: LocalConfig::default(),
            original: ControllerToDataplane::TopologyReady,
            keys: PublicKeys::default(),
            outgoing,
            state,
            outbox: Outbox::default(),
        };
        let report = |id: usize| DataplaneToController::UserFlowStart {
            flows: vec![nextmini_messages::UserFlowStart {
                controller_id: id as i32,
                flow_id: (id as u128).to_be_bytes(),
                start_time: 1,
            }],
        };
        for id in 0..QUEUE_LIMIT {
            node.outbox.push(report(id));
        }
        let start = Instant::now();
        let mut received = 0;
        let controller = async {
            let initial = ControllerToDataplane::InstallGroupDirectory {
                groups: (1..=256)
                    .map(|group_id| nextmini_messages::GroupDirectoryEntry {
                        group_id,
                        group_ip: (0xef000000 + group_id as u32).into(),
                    })
                    .collect(),
            };
            let snapshot = Message::binary(rmp_serde::to_vec(&initial).unwrap());
            server.send(snapshot).await.unwrap();
            assert!(matches!(events.recv().await, Some(Event::Message(msg)) if msg == initial));
            let mut db = tokio::time::interval(Duration::from_millis(10));
            loop {
                match server.next().await.unwrap().unwrap() {
                    Message::Binary(data) => {
                        assert_eq!(data, rmp_serde::to_vec(&report(received)).unwrap());
                        received += 1;
                        if slow {
                            db.tick().await;
                        }
                    }
                    Message::Ping(_) => {
                        server.flush().await.unwrap();
                        if received == QUEUE_LIMIT {
                            return Instant::now();
                        }
                    }
                    frame => panic!("unexpected frame: {frame:?}"),
                }
            }
        };
        let controller = timeout(Duration::from_secs(240), controller);
        let (result, ack) = tokio::join!(node.session(&mut client), controller);
        let ack = ack.unwrap_or_else(|_| panic!("stuck at {received} reports: {result:?}"));
        assert!(!slow || ack - start > Duration::from_secs(160));
        assert_eq!(Instant::now(), ack + Duration::from_secs(30), "{result:?}");
        assert!(result.is_err());
        assert!(node.outbox.queue.is_empty());
    }
}

#[cfg(test)]
mod invite_tests {
    use super::*;
    use crate::node::config::{Invite, test_signer};
    use sha2::{Digest, Sha256};
    use tokio::net::TcpListener;
    use tokio_rustls::rustls::{
        ServerConfig,
        crypto::aws_lc_rs,
        pki_types::PrivatePkcs8KeyDer,
        sign::{CertifiedKey, SingleCertAndKey},
        version::{TLS12, TLS13},
    };

    type Issuer = rcgen::CertifiedIssuer<'static, KeyPair>;

    async fn exchange(
        scheme: &str,
        trusted: Option<&Issuer>,
        cert: &Issuer,
        key: &Issuer,
        version: &'static tokio_rustls::rustls::SupportedProtocolVersion,
    ) -> Result<(), String> {
        let secret = "ab".repeat(32);
        let invite = trusted.map(|signer| {
            let pin = hex::encode(Sha256::digest(signer.der()));
            Invite::try_from(format!("nminvite-{pin}-{secret}")).unwrap()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = LocalConfig {
            controller_addr: format!("{scheme}://{}", listener.local_addr().unwrap()),
            invite,
            ..LocalConfig::default()
        };
        // A custom resolver lets a real TLS server present a mismatched key pair.
        let key = PrivatePkcs8KeyDer::from(key.key().serialize_der());
        let key = aws_lc_rs::sign::any_supported_type(&key.into()).unwrap();
        let pair = CertifiedKey::new(vec![cert.der().clone()], key);
        let tls = ServerConfig::builder_with_provider(aws_lc_rs::default_provider().into())
            .with_protocol_versions(&[version])
            .unwrap()
            .with_no_client_auth()
            .with_cert_resolver(std::sync::Arc::new(SingleCertAndKey::from(pair)));
        let server = async {
            let tcp = listener.accept().await.unwrap().0;
            let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(tls));
            let Ok(tls) = acceptor.accept(tcp).await else {
                return false;
            };
            let mut ws = tokio_tungstenite::accept_async(tls).await.unwrap();
            let data = ws.next().await.unwrap().unwrap().into_data();
            assert!(matches!(rmp_serde::from_slice(&data),
                    Ok(DataplaneToController::StartUp { invite: Some(proof), .. }) if proof.0 == secret));
            ws.close(None).await.unwrap();
            true
        };
        let keys = PublicKeys::default();
        let (result, sent) = timeout(Duration::from_secs(5), async {
            tokio::join!(attempt(&config, &keys), server)
        })
        .await
        .unwrap();
        assert_eq!(sent, result.is_ok());
        result.map(|_| ())
    }

    #[tokio::test]
    async fn plain_websocket_to_the_tls_port_explains_the_invite() {
        let s = test_signer();
        let error = exchange("ws", None, &s, &s, &TLS13).await.unwrap_err();
        assert!(error.contains("invite") && error.contains("TLS"), "{error}");
    }

    #[tokio::test]
    async fn invited_node_at_a_plain_controller_explains_require_invite() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let part = "ab".repeat(32);
        let config = LocalConfig {
            controller_addr: format!("ws://{}", listener.local_addr().unwrap()),
            invite: Some(Invite::try_from(format!("nminvite-{part}-{part}")).unwrap()),
            ..LocalConfig::default()
        };
        let keys = PublicKeys::default();
        let (result, server) = tokio::join!(attempt(&config, &keys), async {
            tokio_tungstenite::accept_async(listener.accept().await.unwrap().0).await
        });
        assert!(server.is_err());
        let error = result.unwrap_err();
        assert!(error.contains("require_invite = true"), "{error}");
    }

    #[tokio::test]
    async fn wrong_certificate_gets_no_proof() {
        let s = test_signer();
        let other = test_signer();
        let error = exchange("ws", Some(&s), &other, &other, &TLS13)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "the controller's certificate doesn't match the invite"
        );
    }

    #[tokio::test]
    async fn pinned_certificate_with_another_key_gets_no_proof() {
        let s = test_signer();
        let error = exchange("ws", Some(&s), &s, &test_signer(), &TLS13)
            .await
            .unwrap_err();
        assert!(error.contains("BadSignature"), "{error}");
    }

    #[tokio::test]
    async fn tls12_only_server_gets_no_proof() {
        let s = test_signer();
        let error = exchange("wss", Some(&s), &s, &s, &TLS12).await.unwrap_err();
        assert!(error.contains("ProtocolVersion"), "{error}");
    }

    #[tokio::test]
    async fn invite_authenticates_both_schemes_over_tls13() {
        let s = test_signer();
        for scheme in ["ws", "wss", "WS", "WSS"] {
            exchange(scheme, Some(&s), &s, &s, &TLS13).await.unwrap();
        }
    }
}
