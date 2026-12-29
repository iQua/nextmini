use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashMap;
use tokio::io::AsyncWriteExt;
use tokio::io::Result;
use tokio::io::{BufReader, ReadHalf, WriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::node::config::LocalConfig;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::header::{CONTROL, Header};
use crate::node::network::framing;
use crate::node::network::interface::NetworkStream;
use crate::node::network::listener::{IncomingLinks, serve_tcp, startup_failed};
use crate::node::network::scope::TransportScope;
use crate::node::network::tbp::TbpNodeContext;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;

pub struct TcpServer(Arc<IncomingLinks>);

impl TcpServer {
    pub fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
        tbp: Option<Arc<TbpNodeContext>>,
    ) -> Self {
        Self(IncomingLinks::new(config, processors, reporter, tbp))
    }

    pub async fn start_listening(&mut self, addr: &str) {
        let listener = match TcpListener::bind(addr).await {
            Ok(listener) => listener,
            Err(error) => return startup_failed("TCP", addr, error),
        };

        self.serve(listener).await;
    }

    pub(super) async fn serve(&self, listener: TcpListener) {
        serve_tcp(listener, |stream| {
            self.0.clone().handshake(stream, NetworkStream::Tcp, None)
        })
        .await;
    }
}

pub struct TcpClient {
    pub config: LocalConfig,
}

impl TcpClient {
    pub async fn connect(
        &self,
        remote_node_id: usize,
        remote_addr: &str,
        scope: TransportScope,
    ) -> TcpStream {
        let mut retry_count = 0;
        const MAX_RETRY: usize = 10;
        let mut delay = Duration::from_secs(1);
        let connect_timeout = Duration::from_secs(1);

        loop {
            match timeout(connect_timeout, TcpStream::connect(remote_addr)).await {
                Ok(Ok(mut stream)) => {
                    // disables Nagle's algorithm to reduce extra latency in the outer TCP
                    if let Err(e) = stream.set_nodelay(true) {
                        warn!("Failed to set TCP_NODELAY on client stream: {}", e);
                    }

                    stream
                        .write_all(&scope.encode_handshake(self.config.node_id))
                        .await
                        .expect("Failed to send scoped transport handshake to the node.");

                    info!("Connected to node {} with TCP {:?}.", remote_node_id, scope);
                    return stream;
                }
                Ok(Err(e)) => {
                    warn!(
                        "Failed to connect to node address {} with error: {}, retrying in {} seconds.",
                        remote_addr,
                        e,
                        delay.as_secs()
                    );
                }
                Err(_) => {
                    warn!(
                        "Timed out connecting to node address {} after {:?}; retrying in {} seconds.",
                        remote_addr,
                        connect_timeout,
                        delay.as_secs()
                    );
                }
            }

            tokio::time::sleep(delay).await;
            retry_count += 1;

            if retry_count >= MAX_RETRY {
                error!(
                    "Maximum retry reached for establishing a TCP connection to {}.",
                    remote_addr
                );
            }

            delay = delay.mul_f32(1.5); // Exponential backoff
        }
    }
}

pub struct TcpReader {
    stream: BufReader<ReadHalf<TcpStream>>,
    processors: ProcessorHandle,
    local_node_id: usize,
    reporter: Option<ControllerReporterHandle>,
    scope: TransportScope,
    active_probes: AHashMap<u64, ProbeState>,
}

/// Tracks an in-flight bandwidth probe on the receive side.
struct ProbeState {
    first_arrival: Instant,
    bytes_received: usize,
}

impl TcpReader {
    pub fn new(
        stream: ReadHalf<TcpStream>,
        processors: ProcessorHandle,
        local_node_id: usize,
        reporter: Option<ControllerReporterHandle>,
        scope: TransportScope,
    ) -> Self {
        Self {
            stream: BufReader::with_capacity(32 * 1024, stream),
            processors,
            local_node_id,
            reporter,
            scope,
            active_probes: AHashMap::new(),
        }
    }

    pub async fn run(mut self) {
        let mut records = framing::RecordReader::default();
        loop {
            // A buffered frame can skip both socket reads. Keep charging the
            // cooperative budget for the length and body so the processor can run.
            for _ in 0..2 {
                tokio::task::consume_budget().await;
            }
            match framing::read_record(&mut self.stream, self.scope, &mut records).await {
                Ok(packet) => {
                    if packet.envelope.header.is_some_and(|h| h.kind == CONTROL) {
                        self.handle_probe(packet);
                    } else {
                        self.processors.process_input(packet).await;
                    }
                }
                Err(error) => {
                    if error.kind() == std::io::ErrorKind::UnexpectedEof {
                        debug!(error = %error, "TCP packet reader reached EOF");
                    } else {
                        warn!(error = %error, "TCP packet reader stopped");
                    }
                    break;
                }
            }
        }
    }

    fn handle_probe(&mut self, packet: Packet) {
        // The record reader checked the form, flags and 17-byte metadata.
        let payload = &packet.bytes()[1..];

        let flags = payload[0];
        let probe_id = u64::from_be_bytes(payload[1..9].try_into().unwrap());
        let sender_node_id = u64::from_be_bytes(payload[9..17].try_into().unwrap()) as usize;

        // Do not let incomplete probes grow the table without bound.
        if self.active_probes.len() >= 64
            && !self.active_probes.contains_key(&probe_id)
            && let Some((&oldest, _)) = self
                .active_probes
                .iter()
                .min_by_key(|(_, probe)| probe.first_arrival)
        {
            self.active_probes.remove(&oldest);
        }
        let state = self
            .active_probes
            .entry(probe_id)
            .or_insert_with(|| ProbeState {
                first_arrival: Instant::now(),
                bytes_received: 0,
            });
        state.bytes_received = state.bytes_received.saturating_add(packet.packet_size);

        if flags == 0x01 {
            let elapsed = state.first_arrival.elapsed();
            let bandwidth_mbps = if elapsed.as_nanos() > 0 {
                (state.bytes_received as f64 * 8.0) / elapsed.as_secs_f64() / 1_000_000.0
            } else {
                0.0
            };

            info!(
                "Probe {} from node {}: {} bytes in {:.3} ms = {:.2} Mbps",
                probe_id,
                sender_node_id,
                state.bytes_received,
                elapsed.as_secs_f64() * 1000.0,
                bandwidth_mbps,
            );

            if let Some(reporter) = &self.reporter {
                reporter.send_probe_result(
                    probe_id,
                    sender_node_id,
                    self.local_node_id,
                    bandwidth_mbps,
                );
            }

            self.active_probes.remove(&probe_id);
        }
    }
}

pub struct TcpWriter {
    stream: WriteHalf<TcpStream>,
    last: Option<Header>,
}

impl TcpWriter {
    pub fn new(stream: WriteHalf<TcpStream>) -> Self {
        Self { stream, last: None }
    }

    /// Writes multiple packets to the TCP network stream.
    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> Result<()> {
        framing::write_records(&mut self.stream, &packets, &mut self.last).await
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    async fn assert_reader_stops_after(input: &[u8]) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let addr = listener.local_addr().expect("listener address");
        let client = tokio::spawn(TcpStream::connect(addr));
        let (server, _) = listener.accept().await.expect("accept test connection");
        let mut client = client
            .await
            .expect("client task should finish")
            .expect("connect test client");
        client.write_all(input).await.expect("write test input");
        client.shutdown().await.expect("close test client");

        let (reader, _writer) = tokio::io::split(server);
        let reader = TcpReader::new(
            reader,
            ProcessorHandle::new(Default::default()),
            1,
            None,
            TransportScope::Default,
        );

        timeout(Duration::from_secs(1), reader.run())
            .await
            .expect("reader loop should stop after framing error");
    }

    #[tokio::test]
    async fn delivers_each_complete_frame_without_waiting_for_more_data() {
        use crate::node::processor::ProcessorPacket;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let (reader, _writer) = tokio::io::split(server);
        let (processors, mut output) =
            ProcessorHandle::new_sequential_stub_for_test(Default::default());
        let task = tokio::spawn(
            TcpReader::new(reader, processors, 1, None, TransportScope::Default).run(),
        );

        let packet = |data: &[u8]| {
            let mut packet = Packet::build_ipv4_tcp_packet(
                [10, 0, 0, 1].into(),
                4000,
                [10, 0, 0, 2].into(),
                5000,
                data,
            );
            packet.envelope.header = Some(crate::node::header::TEST_HEADER);
            packet
        };
        let mut frames = Vec::new();
        framing::write_records(
            &mut frames,
            &[packet(b"first"), packet(b"second")],
            &mut None,
        )
        .await
        .unwrap();
        // Hold back the last byte until the first packet arrives. Keep the socket open for both.
        let (partial, last) = frames.split_at(frames.len() - 1);
        for (chunk, expected) in [(partial, b"first".as_slice()), (last, b"second".as_slice())] {
            client.write_all(chunk).await.unwrap();
            let Some(ProcessorPacket::ProcessPacket(packet)) =
                timeout(Duration::from_secs(1), output.recv())
                    .await
                    .unwrap()
            else {
                panic!("missing packet")
            };
            assert_eq!(packet.tcp_payload(), Some(expected));
        }
        client.shutdown().await.unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn tcp_reader_stops_on_oversized_short_and_eof_frames() {
        assert_reader_stops_after(&[0x80, 0, 0, 20]).await;
        assert_reader_stops_after(&u32::MAX.to_be_bytes()).await;

        let mut short_frame = (20u32).to_be_bytes().to_vec();
        short_frame.extend_from_slice(&[0u8; 5]);
        assert_reader_stops_after(&short_frame).await;

        assert_reader_stops_after(&[]).await;
    }
}
