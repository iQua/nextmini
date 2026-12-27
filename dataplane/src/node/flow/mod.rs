#[cfg(test)]
mod tests;

use std::io::{self, ErrorKind};
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::AHashMap;
use nextmini_messages::{Flow, FlowLen};
use nextmini_tcp::{Endpoint, State};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{info, warn};

use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::{FlowId, FlowIdExt};

pub const INVALID_FLOW_ID: u128 = u128::MAX;
/// Reserved for link probes from 127.0.0.1 to 127.0.0.2 with ports zero.
pub const PROBE_FLOW_ID: u128 = 0x7F00_0001_7F00_0002_0000_0000_0000_0000;
pub type UserSpaceSender = mpsc::Sender<Packet>;

const MAX_SERVERS: usize = 256;

pub struct UserSpaceFlows {
    server: Arc<UserSpaceServer>,
    next_client_port: u16,
    clients: AHashMap<u16, UserSpaceSender>,
    _stop_on_drop: DropGuard,
}

impl UserSpaceFlows {
    pub fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: FlowStatsReporterHandle,
    ) -> Self {
        let server = Arc::new(UserSpaceServer {
            config,
            processors,
            reporter,
            stop: CancellationToken::new(),
            senders: Mutex::default(),
        });
        server.processors.connect_server(server.clone());
        Self {
            next_client_port: server.config.user_space_client_port,
            _stop_on_drop: server.stop.clone().drop_guard(),
            clients: AHashMap::new(),
            server,
        }
    }

    pub fn add_flows(&mut self, flows: Vec<Flow>) {
        let cfg = &self.server.config;
        let node_id = cfg.node_id;
        self.clients.retain(|_, sender| !sender.is_closed());
        for flow in flows {
            let port = (0..u16::MAX).find_map(|_| {
                self.next_client_port = self.next_client_port.wrapping_add(1).max(1);
                let p = self.next_client_port;
                (p != cfg.user_space_server_port && !self.clients.contains_key(&p)).then_some(p)
            });
            let Some(port) = port else {
                warn!(node_id, "No free user-space TCP client ports");
                break;
            };
            let peer = flow.dst_node_id;
            let Some((id, tcp)) = connect(cfg, peer, port) else {
                warn!(node_id, peer, "Invalid TCP destination or MTU");
                continue;
            };
            let sender = self.server.spawn(id, tcp, Some(flow));
            self.clients.insert(port, sender);
        }
    }
}

fn connect(cfg: &LocalConfig, dst: usize, port: u16) -> Option<(FlowId, Endpoint)> {
    let base = cfg.user_space_base_addr.to_bits();
    let ip = base.checked_add(u32::try_from(dst).ok()?)?;
    if (ip ^ base) & cfg.local_netmask.to_bits() != 0 {
        return None;
    }
    // The processor indexes inbound packets. Route and weight apply to outbound data.
    let server = cfg.user_space_server_port;
    let id = Packet::flow_id_from_parts(ip.into(), server, cfg.user_space_address, port);
    let (local, peer) = addresses(id);
    let mtu = cfg.mtu.try_into().ok()?;
    Some((id, Endpoint::connect(local, peer, mtu)?))
}

fn addresses(id: FlowId) -> (SocketAddrV4, SocketAddrV4) {
    (
        SocketAddrV4::new(id.dst_ip(), id.dst_port()),
        SocketAddrV4::new(id.src_ip(), id.src_port()),
    )
}

#[derive(Debug)]
pub struct UserSpaceServer {
    config: LocalConfig,
    processors: ProcessorHandle,
    reporter: FlowStatsReporterHandle,
    stop: CancellationToken,
    // Only setup and teardown need to coordinate between processor workers.
    senders: Mutex<AHashMap<FlowId, UserSpaceSender>>,
}

impl UserSpaceServer {
    pub fn add_server(self: &Arc<Self>, packet: &Packet) -> Option<UserSpaceSender> {
        let id = packet.flow_id;
        if id.dst_ip() != self.config.user_space_address {
            return None;
        }
        let mut senders = self.senders.lock().unwrap();
        if let Some(sender) = senders.get(&id) {
            return Some(sender.clone());
        }
        if !packet.is_tcp_syn() || senders.len() >= MAX_SERVERS || self.stop.is_cancelled() {
            return None;
        }
        let (local, peer) = addresses(id);
        let tcp = Endpoint::listen(local, peer, self.config.mtu.try_into().ok()?)?;
        if !tcp.accepts_syn(packet.bytes()) {
            return None;
        }
        let sender = self.spawn(id, tcp, None);
        senders.insert(id, sender.clone());
        if senders.len() == MAX_SERVERS {
            let node_id = self.config.node_id;
            warn!(node_id, limit = MAX_SERVERS, "TCP server limit reached");
        }
        Some(sender)
    }

    fn spawn(self: &Arc<Self>, id: FlowId, tcp: Endpoint, flow: Option<Flow>) -> UserSpaceSender {
        let (sender, mut input) = mpsc::channel(self.config.channel_capacity.max(1));
        self.processors
            .connect_user_space_sender(id, sender.clone());
        if let Some(f) = &flow {
            if let Some(weight) = f.flow_spec.flow_weight {
                self.processors.set_flow_weight(id.reverse(), weight);
            }
            if let Some(route) = f.route_id {
                self.processors.pin_route_for_flow(id.reverse(), route);
            }
        }
        let node = self.clone();
        tokio::spawn(async move {
            let passive = flow.is_none();
            let node_id = node.config.node_id;
            tokio::select! {
                _ = node.stop.cancelled() => {}
                result = node.drive(id, tcp, &mut input, flow) => match result {
                    Ok(bytes) if passive => info!(node_id, flow_id=id, "User-space TCP server received {bytes} bytes"),
                    Err(error) => warn!(node_id, flow_id=id, %error, "User-space TCP flow failed"),
                    _ => {}
                }
            }
            // Order the old disconnect before another worker can register a new incarnation.
            let mut entries = passive.then(|| node.senders.lock().unwrap());
            if let Some(map) = &mut entries {
                map.remove(&id);
            }
            node.processors.disconnect_user_space_sender(id);
            input.close();
        });
        sender
    }

    async fn drive(
        &self,
        id: FlowId,
        mut tcp: Endpoint,
        input: &mut mpsc::Receiver<Packet>,
        mut flow: Option<Flow>,
    ) -> io::Result<u64> {
        let start = Instant::now();
        let mut received = 0;
        let mut source = Source::default();
        loop {
            let now = start.elapsed();
            received += tcp.read(now, |_| {}) as u64;
            let mut pace = Duration::MAX;
            match (tcp.state(), &flow) {
                (State::Established, Some(f)) => {
                    if source.started.is_none()
                        && let Some(controller_id) = f.controller_id
                    {
                        self.reporter.report_user_flow_start(id, controller_id);
                        let node_id = f.src_node_id;
                        info!(
                            node_id,
                            flow_id = id,
                            "Reported start of user-space flow {controller_id}"
                        );
                    }
                    pace = source.write(f, &mut tcp, now)?;
                }
                (State::PeerClosed, Some(_)) => return Err(ErrorKind::UnexpectedEof.into()),
                (State::PeerClosed, None) => tcp.close(now),
                _ => {}
            }
            while let Some(bytes) = tcp.take_packet(now)? {
                let send = self.processors.process_packet(Packet::from_vec(bytes));
                timeout_at(start + tcp.expires_at(), send).await?;
            }
            if tcp.state() == State::Finished
                && let Some(f) = flow.take()
            {
                self.reporter.report_flow_finished(id, f.controller_id);
                let (node_id, peer) = (f.src_node_id, f.dst_node_id);
                info!(
                    node_id,
                    peer,
                    flow_id = id,
                    sent = source.sent,
                    "User-space TCP flow has finished. The client is closing."
                );
            }
            let Some(deadline) = tcp.deadline() else {
                return Ok(received);
            };
            let wake = start + pace.min(deadline);
            tokio::select! {
                packet = input.recv() => {
                    let packet = packet.ok_or(ErrorKind::BrokenPipe)?;
                    tcp.receive(start.elapsed(), packet.bytes());
                }
                _ = sleep_until(wake) => {}
            }
        }
    }
}

#[derive(Default)]
struct Source {
    started: Option<Duration>,
    sent: usize,
}

impl Source {
    fn write(&mut self, flow: &Flow, tcp: &mut Endpoint, now: Duration) -> io::Result<Duration> {
        static DATA: [u8; 65536] = [0xaa; 65536];
        let start = *self.started.get_or_insert(now);
        let (size, end) = match flow.flow_spec.flow_len {
            FlowLen::Bytes(n) => (n, Duration::MAX),
            FlowLen::Duration(secs) => {
                let d = Duration::try_from_secs_f64(secs).map_err(|_| ErrorKind::InvalidInput)?;
                (usize::MAX, start.saturating_add(d))
            }
        };
        let rate = flow.flow_spec.flow_rate;
        if rate == Some(0) {
            return Err(ErrorKind::InvalidInput.into());
        }
        // Grant a millisecond at a time. A full socket needs an ACK, not a timer.
        let credit = rate.map_or(usize::MAX, |r| {
            (((now - start).as_secs_f64() + 0.001) * r as f64).ceil() as usize
        });
        if now < end {
            let count = size.min(credit).saturating_sub(self.sent).min(DATA.len());
            self.sent += tcp.write(&DATA[..count]);
        }
        if now >= end || self.sent == size {
            tcp.close(now);
            return Ok(Duration::MAX);
        }
        if let Some(rate) = rate
            && self.sent == credit
        {
            let next = start + Duration::from_secs_f64(self.sent as f64 / rate as f64);
            return Ok(end.min(next));
        }
        Ok(end)
    }
}
