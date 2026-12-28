//! One task owns the WebSocket. A slow peer dial in the state task must never hold up pings.

use std::collections::VecDeque;

use futures_util::{SinkExt, StreamExt};
use nextmini_messages::{ControllerToDataplane, DataplaneToController, Protocol, QuicCertificates};
use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, interval_at, sleep, sleep_until, timeout, timeout_at};
use tokio_tungstenite::tungstenite::{Message, protocol::frame::coding::CloseCode};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tracing::{info, warn};

use crate::node::config::{LocalConfig, QuicIdentity};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(10);
const QUEUE_LIMIT: usize = 16_384;

pub(super) enum Event {
    Connected,
    Message(ControllerToDataplane),
}

pub(super) async fn start(
    mut config: LocalConfig,
    outgoing: mpsc::UnboundedReceiver<DataplaneToController>,
) -> Result<(LocalConfig, mpsc::UnboundedReceiver<Event>), String> {
    // The controller selects the link protocol in its reply.
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).map_err(|e| e.to_string())?;
    let tls_key = key.public_key_raw().to_vec();
    let (socket, frame) = connect(&config, &tls_key, None).await?;
    let (original, chain) = startup_reply(&frame)?;
    validate_subnet(&original)?;
    config.update(Ok(frame))?;
    if config.protocol == Protocol::Quic {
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
        tls_key,
        outgoing,
        state,
        outbox: Outbox::default(),
    };
    tokio::spawn(connection.run(socket));
    Ok((config, events))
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

async fn attempt(config: &LocalConfig, tls_key: &[u8]) -> Result<(Socket, Message), String> {
    let connect_timeout = Duration::from_millis(config.controller_connect_timeout_ms.max(1));
    let (mut socket, _) = timeout(connect_timeout, connect_async(&config.controller_addr))
        .await
        .map_err(|_| "WebSocket handshake timed out")?
        .map_err(|e| e.to_string())?;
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
        tls_key: tls_key.to_vec(),
        invite: None,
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
    tls_key: &[u8],
    original: Option<&ControllerToDataplane>,
) -> Result<(Socket, Message), String> {
    let node_id = config.node_id;
    let mut previous_reason = None;
    loop {
        let reason = match attempt(config, tls_key).await {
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
    tls_key: Vec<u8>,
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
                connect(&self.config, &self.tls_key, Some(&self.original)).await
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

    async fn session(&mut self, socket: &mut Socket) -> Result<(), String> {
        let mut interval = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        let mut deadline = Instant::now() + FRAME_TIMEOUT;
        let mut next_ping: u64 = 1;
        loop {
            let send = tokio::select! {
                _ = sleep_until(deadline) => return Err("no frame from the controller for 30s".into()),
                frame = socket.next() => {
                    deadline = Instant::now() + FRAME_TIMEOUT;
                    match frame.transpose().map_err(|e| e.to_string())? {
                        None | Some(Message::Close(_)) => return Err("controller closed the socket".into()),
                        Some(Message::Binary(bytes)) => {
                            let msg = rmp_serde::from_slice(&bytes).map_err(|e| e.to_string())?;
                            if self.state.send(Event::Message(msg)).is_err() {
                                return Ok(());
                            }
                        }
                        Some(Message::Pong(data)) => self.outbox.confirm(&data, next_ping),
                        _ => {}
                    }
                    continue;
                }
                _ = interval.tick() => {
                    let ping = Message::Ping(next_ping.to_be_bytes().to_vec().into());
                    next_ping += 1;
                    ping
                }
                message = self.outbox.next(&mut self.outgoing, next_ping) => {
                    let Some(message) = message else { return Ok(()) };
                    message
                }
                _ = self.state.closed() => return Ok(()),
            };
            timeout_at(deadline, socket.send(send))
                .await
                .map_err(|_| "controller write timed out")?
                .map_err(|e| e.to_string())?;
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

    fn confirm(&mut self, data: &[u8], next_ping: u64) {
        let Ok(counter) = data.try_into() else { return };
        let pong = u64::from_be_bytes(counter);
        if pong >= next_ping {
            return;
        }
        // The controller processes frames in order. Tungstenite may coalesce pongs.
        while self.sent > 0 && self.queue[0].confirm_at.is_some_and(|ping| ping <= pong) {
            self.queue.pop_front();
            self.sent -= 1;
        }
    }
}
