mod client;
#[cfg(test)]
mod tests;

use std::io::{self, ErrorKind};
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::AHashMap;
use nextmini_messages::Flow;
use nextmini_tcp::{Endpoint, State};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use self::client::Client;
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
    reporter: FlowStatsReporterHandle,
    next_client_port: u16,
    clients: AHashMap<u16, JoinHandle<()>>,
}

impl Drop for UserSpaceFlows {
    fn drop(&mut self) {
        self.server.stop.cancel();
    }
}

impl UserSpaceFlows {
    pub fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: FlowStatsReporterHandle,
    ) -> Self {
        let next_client_port = config.user_space_client_port;
        let server = Arc::new(UserSpaceServer {
            config,
            processors,
            stop: CancellationToken::new(),
            senders: Mutex::default(),
        });
        server.processors.connect_server(server.clone());
        Self {
            server,
            reporter,
            next_client_port,
            clients: AHashMap::new(),
        }
    }

    pub fn add_flows(&mut self, flows: Vec<Flow>) {
        let cfg = &self.server.config;
        self.clients.retain(|_, task| !task.is_finished());
        for flow in flows {
            let port = (0..u16::MAX).find_map(|_| {
                self.next_client_port = self.next_client_port.wrapping_add(1).max(1);
                let p = self.next_client_port;
                (p != cfg.user_space_server_port && !self.clients.contains_key(&p)).then_some(p)
            });
            let Some(port) = port else {
                warn!(node_id = cfg.node_id, "No free user-space TCP client ports");
                break;
            };
            let base = cfg.user_space_base_addr.to_bits();
            let dst = u32::try_from(flow.dst_node_id)
                .ok()
                .and_then(|n| base.checked_add(n));
            let Some(dst) = dst.filter(|ip| (ip ^ base) & cfg.local_netmask.to_bits() == 0) else {
                warn!(
                    node_id = cfg.node_id,
                    peer = flow.dst_node_id,
                    "Invalid TCP destination"
                );
                continue;
            };
            // The processor indexes inbound packets. Route and weight apply to outbound data.
            let id = Packet::flow_id_from_parts(
                dst.into(),
                cfg.user_space_server_port,
                cfg.user_space_address,
                port,
            );
            let (local, peer) = addresses(id);
            let Some(tcp) = Endpoint::connect(local, peer, cfg.mtu.try_into().unwrap_or_default())
            else {
                warn!(
                    node_id = cfg.node_id,
                    flow_id = id,
                    "Invalid TCP endpoint or MTU"
                );
                continue;
            };
            let client = Client::new(flow, self.reporter.clone());
            let (_, task) = self.server.spawn(id, tcp, Some(client));
            self.clients.insert(port, task);
        }
    }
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
        let (sender, _) = self.spawn(id, tcp, None);
        senders.insert(id, sender.clone());
        if senders.len() == MAX_SERVERS {
            warn!(
                node_id = self.config.node_id,
                limit = MAX_SERVERS,
                "User-space TCP server limit reached"
            );
        }
        Some(sender)
    }

    fn spawn(
        self: &Arc<Self>,
        id: FlowId,
        mut tcp: Endpoint,
        client: Option<Client>,
    ) -> (UserSpaceSender, JoinHandle<()>) {
        let (sender, mut input) = mpsc::channel(self.config.channel_capacity.max(1));
        self.processors
            .connect_user_space_sender(id, sender.clone());
        if let Some(client) = &client {
            client.configure(id, &self.processors);
        }
        let node = self.clone();
        let task = tokio::spawn(async move {
            let passive = client.is_none();
            let node_id = node.config.node_id;
            tokio::select! {
                _ = node.stop.cancelled() => {}
                result = node.drive(id, &mut tcp, &mut input, client) => match result {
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
        (sender, task)
    }

    async fn drive(
        &self,
        id: FlowId,
        tcp: &mut Endpoint,
        input: &mut mpsc::Receiver<Packet>,
        mut client: Option<Client>,
    ) -> io::Result<u64> {
        let start = Instant::now();
        let mut received = 0;
        loop {
            let now = start.elapsed();
            received += tcp.read(now, |_| {}) as u64;
            let mut pace = None;
            match (tcp.state(), &mut client) {
                (State::Established, Some(c)) => pace = c.write(id, tcp, now)?,
                (State::PeerClosed, Some(_)) => return Err(ErrorKind::UnexpectedEof.into()),
                (State::PeerClosed, None) => tcp.close(now),
                _ => {}
            }
            while let Some(bytes) = tcp.take_packet(now)? {
                let send = self.processors.process_packet(Packet::from_vec(bytes));
                timeout(Duration::from_secs(30), send).await?;
            }
            if tcp.state() == State::Finished
                && let Some(c) = client.take()
            {
                c.finish(id);
            }
            let Some(deadline) = tcp.deadline() else {
                return Ok(received);
            };
            let wake = start + pace.map_or(deadline, |p| p.min(deadline));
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
