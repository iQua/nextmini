use std::io::Error;

use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_util::task::AbortOnDrop;

use s2n_quic::stream::BidirectionalStream;

use nextmini_messages::Protocol;

use ahash::AHashMap;

use crate::node::config::LocalConfig;
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::header::CONTROL;
use crate::node::home;
use crate::node::network::framing::Drops;
use crate::node::network::quic::{QuicClient, QuicReader, QuicWriter};
use crate::node::network::scope::TransportScope;
use crate::node::network::tcp::{TcpClient, TcpReader, TcpWriter};
use crate::node::network::udp::{UdpClient, UdpReader, UdpStream, UdpWriter};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::SchedulerHandle;
use crate::node::{FlowId, NodeId};

/// Only the dialer still needs to read the answering hello.
pub enum LinkPeer {
    Accepted(NodeId),
    Dialed(NodeId),
}

pub enum NetworkStream {
    Tcp(TcpStream),
    Quic(BidirectionalStream),
    Udp(UdpStream),
}

pub enum ProtocolWriter {
    Tcp(TcpWriter),
    Quic(QuicWriter),
    Udp(UdpWriter),
}

impl ProtocolWriter {
    /// Writes a vector of packets to the underlying protocol writer.
    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> Result<(), Error> {
        match self {
            ProtocolWriter::Tcp(writer) => writer.write_packets(packets).await,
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
    writer: ProtocolWriter,
    pub(super) drops: Drops,
    reader: AbortOnDrop,
    reader_task: Option<JoinHandle<()>>,
}

impl NetworkInterfaceHandle {
    /// Creates and runs a new network interface actor from an existing TCP or QUIC stream.
    pub async fn new(
        config: LocalConfig,
        stream: NetworkStream,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
        peer: LinkPeer,
        scope: TransportScope,
    ) -> Self {
        // unlike a typical actor that uses a channel for sending messages to the network interface actor,
        // we directly return the protocol's writer (such as TcpWriter or QuicWriter) to the caller,
        // for the sake of improved performance and simplicity.
        let local_id = config.node_id;
        let network_interface =
            NetworkInterface::new(config, processors).with_reporter(reporter.clone());

        let (remote_node_id, expected) = match peer {
            LinkPeer::Accepted(id) => (id, None),
            LinkPeer::Dialed(id) => (id, Some(id)),
        };
        let (writer, reader) = network_interface.init(stream, expected, scope);

        Self {
            local_id,
            remote_node_id,
            reporter,
            writer,
            drops: Drops::default(),
            reader: AbortOnDrop::new(reader.abort_handle()),
            reader_task: Some(reader),
        }
    }

    /// The dial, socket tasks and both halves of the scheduler share one runtime.
    pub(crate) async fn connect(
        config: LocalConfig,
        peer: NodeId,
        addr: String,
        scope: TransportScope,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> std::io::Result<SchedulerHandle> {
        let homes = processors.homes().cloned();
        home::on_socket(homes.as_ref(), move |socket| async move {
            let Some(socket) = socket else {
                let link =
                    Self::new_as_client(config.clone(), peer, addr, scope, processors, reporter)
                        .await?;
                return Ok(SchedulerHandle::new(config, link));
            };
            let client = QuicClient {
                config: config.clone(),
            };
            let stream = client
                .connect_on(peer, &addr, scope, Some(socket.clone()))
                .await?;
            let stream = NetworkStream::Quic(stream);
            let homes = processors.homes().cloned().unwrap();
            let link = Self::new(
                config.clone(),
                stream,
                processors,
                reporter,
                LinkPeer::Dialed(peer),
                scope,
            )
            .await;
            let scheduler = SchedulerHandle::new(config, link);
            socket.established(&homes);
            Ok(scheduler)
        })
        .await?
    }

    /// Creates and runs a new network interface actor as a client.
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

        let (writer, reader) = network_interface
            .init_as_client(remote_node_id, remote_addr, scope)
            .await?;

        Ok(Self {
            local_id,
            remote_node_id,
            reporter,
            writer,
            drops: Drops::default(),
            reader: AbortOnDrop::new(reader.abort_handle()),
            reader_task: Some(reader),
        })
    }

    /// The scheduler waits for EOF while the writer retains the ability to stop a blocked read.
    pub(crate) fn take_reader_task(&mut self) -> JoinHandle<()> {
        self.reader_task
            .take()
            .expect("link already has a scheduler")
    }

    // Sends packets in batch through the network interface.
    pub async fn send(&mut self, mut packets: Vec<Packet>) -> Result<(), Error> {
        let mut aggregates: AHashMap<FlowId, usize> = AHashMap::default();

        packets.retain(|packet| {
            let Some(header) = packet.envelope.header else {
                self.drops.record("unchosen path", None);
                return false;
            };
            if header.kind == CONTROL {
                if !matches!(self.writer, ProtocolWriter::Tcp(_)) {
                    self.drops.record("probes require TCP", Some(header));
                    return false;
                }
                return true;
            }
            *aggregates.entry(packet.flow_id).or_default() += packet.packet_size;
            true
        });

        if let Err(error) = self.writer.write_packets(packets).await {
            // A failed stream write may have sent part of a frame. UDP errors
            // only affect the current datagram and do not close the socket.
            if !matches!(self.writer, ProtocolWriter::Udp(_)) {
                self.reader.abort();
            }
            return Err(error);
        }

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
    ) -> Result<(ProtocolWriter, JoinHandle<()>), Error> {
        let config = self.config.clone();
        let (peer, addr) = (remote_node_id, remote_addr.as_str());
        let stream = match config.protocol {
            Protocol::Tcp => {
                NetworkStream::Tcp(TcpClient { config }.connect(peer, addr, scope).await)
            }
            Protocol::Quic => {
                NetworkStream::Quic(QuicClient { config }.connect(peer, addr, scope).await?)
            }
            Protocol::Udp => {
                NetworkStream::Udp(UdpClient { config }.connect(peer, addr, scope).await)
            }
        };
        Ok(self.init(stream, Some(peer), scope))
    }

    pub fn init(
        &self,
        stream: NetworkStream,
        expected: Option<NodeId>,
        scope: TransportScope,
    ) -> (ProtocolWriter, JoinHandle<()>) {
        match stream {
            NetworkStream::Tcp(stream) => {
                let (mut reader, writer) = tokio::io::split(stream);
                let processors = self.processors.clone();
                let local = self.config.node_id;
                let reporter = self.reporter.clone();
                let task = tokio::spawn(async move {
                    if let Some(peer) = expected
                        && scope.read_answer(&mut reader, peer).await.is_err()
                    {
                        return;
                    }
                    TcpReader::new(reader, processors, local, reporter, scope)
                        .run()
                        .await;
                });
                (ProtocolWriter::Tcp(TcpWriter::new(writer)), task)
            }
            NetworkStream::Quic(stream) => {
                let (mut reader, writer) = stream.split();
                let processors = self.processors.clone();
                let task = tokio::spawn(async move {
                    if let Some(peer) = expected
                        && scope.read_answer(&mut reader, peer).await.is_err()
                    {
                        return;
                    }
                    QuicReader::new(reader, processors, scope).run().await;
                });
                (ProtocolWriter::Quic(QuicWriter::new(writer)), task)
            }
            NetworkStream::Udp(udp_stream) => {
                let mut udp_reader =
                    UdpReader::new(udp_stream.receiver, self.processors.clone(), scope);
                let udp_writer = UdpWriter::new(udp_stream.socket, udp_stream.remote_addr);

                let task = tokio::spawn(async move {
                    let _receive_task = udp_stream.receive_task;
                    udp_reader.run().await;
                });

                (ProtocolWriter::Udp(udp_writer), task)
            }
        }
    }
}
