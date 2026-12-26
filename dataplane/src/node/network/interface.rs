use std::io::Error;

use tokio::net::TcpStream;

use s2n_quic::stream::BidirectionalStream;

use nextmini_messages::Protocol;

use ahash::AHashMap;
use tracing::warn;

use crate::node::config::LocalConfig;
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::flow::PROBE_FLOW_ID;
use crate::node::network::edge::{EdgeTransportHandle, spawn_edge_transport};
use crate::node::network::quic::{QuicClient, QuicReader, QuicWriter};
use crate::node::network::scope::TransportScope;
use crate::node::network::tcp::{TcpClient, TcpReader, TcpWriter};
use crate::node::network::udp::{UdpClient, UdpReader, UdpStream, UdpWriter};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::{FlowId, NodeId};

pub enum NetworkStream {
    Tcp(TcpStream),
    Quic(BidirectionalStream),
    Udp(UdpStream),
}

pub enum ProtocolWriter {
    Tcp(TcpWriter),
    /// TBP-enabled TCP `Default`/`Control` socket drained by an edge transport writer.
    Edge(EdgeTransportHandle),
    Quic(QuicWriter),
    Udp(UdpWriter),
}

impl ProtocolWriter {
    /// Writes a vector of packets to the underlying protocol writer.
    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> Result<(), Error> {
        match self {
            ProtocolWriter::Tcp(writer) => writer.write_packets(packets).await,
            ProtocolWriter::Edge(edge) => edge.write_packets(packets).await,
            ProtocolWriter::Quic(writer) => writer.write_packets(packets).await,
            ProtocolWriter::Udp(writer) => writer.write_packets(packets).await,
        }
    }
}

/// The network interface handle, used for sending and receiving packets over the network.
pub struct NetworkInterfaceHandle {
    local_id: NodeId,
    remote_node_id: NodeId,
    reporter: ControllerReporterHandle,
    pub writer: ProtocolWriter,
}

impl NetworkInterfaceHandle {
    /// Creates and runs a new network interface actor from an existing TCP or QUIC stream.
    pub async fn new(
        config: LocalConfig,
        stream: NetworkStream,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
        remote_node_id: NodeId,
        scope: TransportScope,
    ) -> Self {
        // unlike a typical actor that uses a channel for sending messages to the network interface actor,
        // we directly return the protocol's writer (such as TcpWriter or QuicWriter) to the caller,
        // for the sake of improved performance and simplicity.
        let local_id = config.node_id;
        let network_interface =
            NetworkInterface::new(config, processors).with_reporter(reporter.clone());

        let writer = network_interface.init(stream, remote_node_id, scope);

        Self {
            local_id,
            remote_node_id,
            reporter,
            writer,
        }
    }

    /// Creates and runs a new network interface actor as a client.
    ///
    /// Fails when the TCP transport cannot connect within its bounded retries or cannot apply
    /// the required socket configuration.
    pub async fn new_as_client(
        config: LocalConfig,
        remote_node_id: NodeId,
        remote_addr: String,
        scope: TransportScope,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> Result<Self, Error> {
        let local_id = config.node_id;

        let mut network_interface =
            NetworkInterface::new(config, processors).with_reporter(reporter.clone());

        // there is no need to call tokio::spawn here, as the reader task will be
        // spawned in init() itself
        let writer = network_interface
            .init_as_client(remote_node_id, remote_addr, scope)
            .await?;

        Ok(Self {
            local_id,
            remote_node_id,
            reporter,
            writer,
        })
    }

    // Sends packets in batch through the network interface.
    pub async fn send(&mut self, packets: Vec<Packet>) -> Result<(), Error> {
        let mut aggregates: AHashMap<FlowId, usize> = AHashMap::default();

        for packet in packets.iter() {
            if packet.flow_id == PROBE_FLOW_ID {
                continue;
            }
            *aggregates.entry(packet.flow_id).or_default() += packet.packet_size;
        }

        self.writer.write_packets(packets).await?;

        if !aggregates.is_empty() {
            let mut flow_metrics = Vec::with_capacity(aggregates.len());
            for (flow_id, bytes) in aggregates {
                flow_metrics.push(FlowMetric {
                    flow_id,
                    local_node_id: self.local_id,
                    remote_node_id: self.remote_node_id,
                    bytes,
                });
            }

            self.reporter.send(flow_metrics);
        }

        Ok(())
    }
}

/// The network interface actor, used for sending and receiving packets over the network.
pub struct NetworkInterface {
    config: LocalConfig,
    processors: ProcessorHandle,
    reporter: Option<ControllerReporterHandle>,
}

impl NetworkInterface {
    pub fn new(config: LocalConfig, processors: ProcessorHandle) -> Self {
        Self {
            config,
            processors,
            reporter: None,
        }
    }

    pub fn with_reporter(mut self, reporter: ControllerReporterHandle) -> Self {
        self.reporter = Some(reporter);
        self
    }

    pub async fn init_as_client(
        &mut self,
        remote_node_id: NodeId,
        remote_addr: String,
        scope: TransportScope,
    ) -> Result<ProtocolWriter, Error> {
        // connects to the remote node
        let writer = match self.config.protocol {
            Protocol::Tcp => {
                let tcp_client = TcpClient::new(self.config.clone());

                let tcp_stream = tcp_client
                    .connect(remote_node_id, remote_addr.as_str(), scope)
                    .await?;

                self.init(NetworkStream::Tcp(tcp_stream), remote_node_id, scope)
            }
            Protocol::Quic => {
                let quic_client = QuicClient {
                    config: self.config.clone(),
                };

                let quic_stream = quic_client
                    .connect(remote_node_id, remote_addr.as_str(), scope)
                    .await;

                self.init(NetworkStream::Quic(quic_stream), remote_node_id, scope)
            }
            Protocol::Udp => {
                let udp_client = UdpClient {
                    config: self.config.clone(),
                };

                let udp_stream = udp_client
                    .connect(remote_node_id, remote_addr.as_str(), scope)
                    .await;

                self.init(NetworkStream::Udp(udp_stream), remote_node_id, scope)
            }
        };

        Ok(writer)
    }

    pub fn init(
        &self,
        stream: NetworkStream,
        remote_node_id: NodeId,
        scope: TransportScope,
    ) -> ProtocolWriter {
        match stream {
            NetworkStream::Tcp(stream) => {
                let (reader, writer) = stream.into_split();

                let mut tcp_reader = TcpReader::new(
                    reader,
                    self.processors.clone(),
                    self.config.node_id,
                    self.reporter.clone(),
                );

                // with TBP, the shared data and control sockets are drained by edge transports
                let uses_edge = self.config.tbp_enabled()
                    && matches!(scope, TransportScope::Default | TransportScope::Control);
                let protocol_writer = if uses_edge {
                    let edge = spawn_edge_transport(
                        writer,
                        remote_node_id,
                        scope,
                        self.config.lossless_runtime_config.tbp.fifo_cap_symbols,
                        self.processors.transport_registry().clone(),
                    );
                    tcp_reader = tcp_reader.with_edge(edge.clone());
                    match self.processors.transport_registry().tbp() {
                        Some(ctx) => {
                            tcp_reader = tcp_reader.with_tbp(ctx.clone(), scope, remote_node_id);
                        }
                        None => warn!(
                            remote_node_id,
                            ?scope,
                            "TBP enabled without a node TBP context; reader keeps the legacy path"
                        ),
                    }
                    ProtocolWriter::Edge(edge)
                } else {
                    ProtocolWriter::Tcp(TcpWriter::new(writer))
                };

                tokio::spawn(async move {
                    tcp_reader.run().await;
                });

                protocol_writer
            }
            NetworkStream::Quic(stream) => {
                let (receive_stream, send_stream) = stream.split();

                let mut quic_reader =
                    QuicReader::new(receive_stream, self.processors.clone(), scope);
                let quic_writer = QuicWriter::new(send_stream);

                tokio::spawn(async move {
                    quic_reader.run().await;
                });

                ProtocolWriter::Quic(quic_writer)
            }
            NetworkStream::Udp(udp_stream) => {
                let mut udp_reader =
                    UdpReader::new(udp_stream.receiver, self.processors.clone(), scope);
                let udp_writer = UdpWriter::new(udp_stream.socket, udp_stream.remote_addr);

                tokio::spawn(async move {
                    udp_reader.run().await;
                });

                ProtocolWriter::Udp(udp_writer)
            }
        }
    }
}
