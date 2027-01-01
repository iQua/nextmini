use std::net::Ipv4Addr;
use std::sync::Arc;

use tokio::sync::{broadcast, mpsc};
use tracing::{debug, error, info};
use tun_rs::{AsyncDevice, DeviceBuilder};

use crate::node::FlowIdExt;
use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::local::turn::Turner;
use crate::node::network::framing::Drops;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::run::Run;

#[cfg(target_os = "linux")]
use crate::node::local::reader_tso::LocalReader;
#[cfg(target_os = "linux")]
use crate::node::local::writer_tso::LocalWriter;

#[cfg(not(target_os = "linux"))]
use crate::node::local::reader::LocalReader;
#[cfg(not(target_os = "linux"))]
use crate::node::local::writer::LocalWriter;

/// Message types for LocalInterface, which manages the LocalReader and LocalWriter actors.
#[derive(Clone)]
pub enum ShutdownMessage {
    Shutdown, // shuts down LocalInterface gracefully, stopping all LocalReader and LocalWriter actors
}

#[derive(Debug)]
pub enum LocalInterfaceMessage {
    WritePacket(Packet), // the processor sends a packet to the application via the local interface
    /// Only the first reserved slot carries the run.
    WriteRun(Option<Run>),
}

/// Handle for Processors to interact with LocalInterface.
#[derive(Clone, Debug)]
pub struct LocalInterfaceHandle {
    shutdown_sender: broadcast::Sender<ShutdownMessage>,
    write_senders: Vec<mpsc::Sender<LocalInterfaceMessage>>,
    drops: Drops,
}

impl LocalInterfaceHandle {
    const DROP_REASON: &str = "TUN writer channel full or closed";

    #[cfg(test)]
    pub(crate) fn test_writer() -> (Self, mpsc::Receiver<LocalInterfaceMessage>) {
        let (sender, receiver) = mpsc::channel(8);
        (
            Self {
                shutdown_sender: broadcast::channel(1).0,
                write_senders: vec![sender],
                drops: Drops::default(),
            },
            receiver,
        )
    }

    pub fn new(
        config: LocalConfig,
        processor: ProcessorHandle,
        flowstats_reporter: FlowStatsReporterHandle,
        #[cfg_attr(not(target_os = "linux"), allow(unused))] mut turner: Option<Turner>,
    ) -> Self {
        let (shutdown_sender, _) = broadcast::channel(config.channel_capacity);

        if !config.enable_local_interface {
            debug!(
                "Local interface disabled via configuration; skipping TUN interface initialization."
            );
            let _ = processor;
            let _ = flowstats_reporter;
            return Self {
                shutdown_sender,
                write_senders: Vec::new(),
                drops: Drops::default(),
            };
        }

        #[cfg(target_os = "linux")]
        if processor.homes().is_some() {
            let devices = Self::linux_queues(&config);
            let write_senders = super::socket::start(
                devices,
                &config,
                &shutdown_sender,
                processor,
                flowstats_reporter,
                turner,
            )
            .expect("Failed to attach TUN queues to the QUIC node");
            return Self {
                shutdown_sender,
                write_senders,
                drops: Drops::default(),
            };
        }

        // creates local TUN devices. On Linux, this creates multiple queues for parallel processing,
        // each queue corresponding to its own device. On non-Linux platforms, it creates one device only.
        let tun_devices = Self::create_tun_devices(config.clone());

        let mut write_senders = Vec::with_capacity(tun_devices.len());

        for dev in tun_devices.iter() {
            // for each LocalWriter, creates its MPSC channel
            let (write_sender, write_receiver) = mpsc::channel(config.channel_capacity);
            write_senders.push(write_sender);

            let mut reader = LocalReader::new(
                dev.clone(),
                shutdown_sender.subscribe(),
                processor.clone(),
                flowstats_reporter.clone(),
                #[cfg(target_os = "linux")]
                turner.take(),
            );

            tokio::spawn(async move {
                reader.run().await;
            });

            let mut writer = LocalWriter::new(
                &config,
                dev.clone(),
                shutdown_sender.subscribe(),
                write_receiver,
                flowstats_reporter.clone(),
            );

            tokio::spawn(async move {
                writer.run().await;
            });
        }

        Self {
            shutdown_sender,
            write_senders,
            drops: Drops::default(),
        }
    }

    pub fn write_run(&mut self, run: Run) {
        if self.write_senders.is_empty() {
            return;
        }
        let flow_id = run.flow_id;
        let queue = flow_id.hash(self.write_senders.len());
        let dropped = run.try_send(
            &self.write_senders[queue],
            LocalInterfaceMessage::WriteRun,
            LocalInterfaceMessage::WritePacket,
        );
        if dropped > 0 {
            self.drops
                .add(dropped, Self::DROP_REASON, None, Some(flow_id));
        }
    }

    pub fn write_packet(&mut self, packet: Packet) {
        if self.write_senders.is_empty() {
            debug!(
                "Local interface disabled; dropping packet with flow {}.",
                packet.flow_id
            );
            return;
        }

        let flow_id = packet.flow_id;
        let idx = flow_id.hash(self.write_senders.len());
        let sender = &self.write_senders[idx];

        let message = LocalInterfaceMessage::WritePacket(packet);
        if sender.try_send(message).is_err() {
            self.drops.add(1, Self::DROP_REASON, None, Some(flow_id));
        }
    }

    pub async fn shutdown(&self) {
        if let Err(e) = self.shutdown_sender.send(ShutdownMessage::Shutdown) {
            error!("Error shutting down all the actors: {}", e);
        };
    }

    /// Converts a netmask tuple to prefix length. Used in 'LocalInterfaceHandle::create_tun_device()'.
    fn mask_to_prefix(mask: Ipv4Addr) -> u8 {
        let mask_u32 = u32::from_be_bytes(mask.octets());
        mask_u32.count_ones() as u8
    }

    /// Creates local TUN devices for communicating with the application.
    #[cfg(not(target_os = "linux"))]
    pub fn create_tun_devices(config: LocalConfig) -> Vec<Arc<AsyncDevice>> {
        let ipv4_prefix = Self::mask_to_prefix(config.local_netmask);

        let dev = DeviceBuilder::new()
            .ipv4(config.local_address, ipv4_prefix, None)
            .mtu(config.mtu())
            .build_async()
            .expect("Failed to create tun device");

        // creates a single TUN queue on non-Linux platforms without multi-queue support
        info!("Creating one TUN queue on non-Linux platforms without multi-queue support.");
        let queues = vec![Arc::new(dev)];

        queues
    }

    /// Creates local TUN devices for communicating with the application.
    #[cfg(target_os = "linux")]
    pub fn create_tun_devices(config: LocalConfig) -> Vec<Arc<AsyncDevice>> {
        Self::linux_queues(&config)
            .into_iter()
            .map(|dev| Arc::new(AsyncDevice::new(dev).expect("Failed to register TUN queue")))
            .collect()
    }

    #[cfg(target_os = "linux")]
    fn linux_queues(config: &LocalConfig) -> Vec<tun_rs::SyncDevice> {
        let num_queues = config.num_tun_queues;

        let if_name = config.tun_interface_name.clone();
        let ipv4_prefix = Self::mask_to_prefix(config.local_netmask);

        let dev = DeviceBuilder::new()
            .name(&if_name)
            .ipv4(config.local_address, ipv4_prefix, None)
            .mtu(config.mtu())
            .multi_queue(true) // enables multi-queue support
            .offload(true) // enables TSO support
            .build_sync()
            .expect("Failed to create tun device");

        let mut queues = Vec::with_capacity(num_queues);

        // creates multiple TUN queues with error handling
        info!("Creating {num_queues} TUN queues.");
        for _ in 0..num_queues - 1 {
            match dev.try_clone() {
                Ok(cloned_dev) => {
                    queues.push(cloned_dev);
                }
                Err(e) => {
                    // if we are unable to create all the queues, use what we have
                    error!(
                        "Could not create all TUN queues ({}), continuing with {} queues",
                        e,
                        queues.len()
                    );
                    break;
                }
            }
        }

        queues.push(dev);

        queues
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::FlowId;
    use crate::node::FlowIdExt;
    use tokio::time::{Duration, timeout};

    fn flow_id_for_bucket(bucket: usize, capacity: usize) -> FlowId {
        for candidate in 0u128..50_000u128 {
            if FlowIdExt::hash(&candidate, capacity) == bucket {
                return candidate;
            }
        }
        panic!(
            "unable to find flow id for bucket {} within search space",
            bucket
        );
    }

    fn packet_with_flow_id(flow_id: FlowId) -> Packet {
        let mut packet = Packet::from_vec(Vec::new());
        packet.flow_id = flow_id;
        packet
    }

    #[tokio::test(flavor = "current_thread")]
    async fn mask_to_prefix_handles_common_netmasks() {
        assert_eq!(
            LocalInterfaceHandle::mask_to_prefix(Ipv4Addr::new(255, 255, 255, 0)),
            24
        );
        assert_eq!(
            LocalInterfaceHandle::mask_to_prefix(Ipv4Addr::new(255, 255, 0, 0)),
            16
        );
        assert_eq!(
            LocalInterfaceHandle::mask_to_prefix(Ipv4Addr::new(255, 255, 255, 192)),
            26
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_packet_routes_based_on_flow_hash() {
        let (shutdown_sender, _) = broadcast::channel(8);
        let (sender_a, mut receiver_a) = mpsc::channel(4);
        let (sender_b, mut receiver_b) = mpsc::channel(4);

        let mut handle = LocalInterfaceHandle {
            shutdown_sender,
            write_senders: vec![sender_a, sender_b],
            drops: Drops::default(),
        };

        let flow_id_a = flow_id_for_bucket(0, 2);
        let flow_id_b = flow_id_for_bucket(1, 2);

        handle.write_packet(packet_with_flow_id(flow_id_a));
        handle.write_packet(packet_with_flow_id(flow_id_b));

        let msg_a = receiver_a
            .try_recv()
            .expect("flow mapped to bucket 0 should reach first sender");
        let msg_b = receiver_b
            .try_recv()
            .expect("flow mapped to bucket 1 should reach second sender");

        let LocalInterfaceMessage::WritePacket(packet_a) = msg_a else {
            panic!("expected a single packet");
        };
        assert_eq!(packet_a.flow_id, flow_id_a);

        let LocalInterfaceMessage::WritePacket(packet_b) = msg_b else {
            panic!("expected a single packet");
        };
        assert_eq!(packet_b.flow_id, flow_id_b);

        assert!(
            receiver_a.try_recv().is_err() && receiver_b.try_recv().is_err(),
            "each sender should receive only one packet in this scenario"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_broadcasts_signal_to_listeners() {
        let (shutdown_sender, _) = broadcast::channel(4);
        let handle = LocalInterfaceHandle {
            shutdown_sender: shutdown_sender.clone(),
            write_senders: Vec::new(),
            drops: Drops::default(),
        };
        let mut receiver = shutdown_sender.subscribe();

        handle.shutdown().await;

        let msg = timeout(Duration::from_millis(50), receiver.recv())
            .await
            .expect("shutdown signal should be delivered promptly")
            .expect("broadcast channel should remain open");
        assert!(matches!(msg, ShutdownMessage::Shutdown));
    }
}
