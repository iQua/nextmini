//! Hands the payload of local packets to Python receivers, and events of the node to Python code.

use std::net::Ipv4Addr;

use bytes::Bytes;
use tokio::sync::mpsc::{self, error::TrySendError};
use tracing::{error, warn};

use nextmini_messages::{GroupCall, GroupDirectoryEntry, GroupId, GroupRoutingTableEntry};

use crate::node::packet::Packet;
use crate::node::{FlowId, FlowIdExt, NodeId};

/// The events of this node for Python code. All clones share one channel.
#[derive(Clone, Debug)]
pub struct PythonInterfaceHandle {
    sender: flume::Sender<PythonEvent>,
    events: flume::Receiver<PythonEvent>,
}

/// Payload delivery to Python receivers (previously supported Raw packets, now payload-only)
pub type PythonDelivery = PayloadDelivery;

#[derive(Clone, Debug)]
/// Payload-only delivery metadata consumed by Python receivers.
#[allow(dead_code)]
pub struct PayloadDelivery {
    pub flow_id: FlowId,
    pub bytes: Bytes,
    pub src_ip: Ipv4Addr,
    pub dst_ip: Ipv4Addr,
    pub src_port: u16,
    pub dst_port: u16,
    pub message_id: Option<u64>,
    pub total_len: Option<u32>,
    pub fragment_count: Option<u16>,
}

/// Delivers the payload of a packet. Returns the packet if the receiver is full or gone.
pub(crate) async fn deliver(
    receiver: &mpsc::Sender<PythonDelivery>,
    backpressure: bool,
    packet: Packet,
) -> Result<(), Packet> {
    let flow_id = packet.flow_id;
    let permit = if backpressure {
        match receiver.reserve().await {
            Ok(permit) => permit,
            Err(_) => return Err(packet),
        }
    } else {
        match receiver.try_reserve() {
            Ok(permit) => permit,
            Err(TrySendError::Full(_)) => {
                warn!(
                    flow = %flow_id,
                    payload_len = packet.tcp_payload_len(),
                    "PythonInterface: queue full; skipping Python delivery."
                );
                return Err(packet);
            }
            Err(TrySendError::Closed(_)) => return Err(packet),
        }
    };

    let payload_range = packet.tcp_payload_range();
    let bytes = packet.into_bytes();
    let bytes = match payload_range {
        Some(range) => bytes.slice(range),
        None => bytes,
    };
    permit.send(PayloadDelivery {
        flow_id,
        bytes,
        src_ip: flow_id.src_ip(),
        dst_ip: flow_id.dst_ip(),
        src_port: flow_id.src_port(),
        dst_port: flow_id.dst_port(),
        message_id: None,
        total_len: None,
        fragment_count: None,
    });
    Ok(())
}

impl Default for PythonInterfaceHandle {
    fn default() -> Self {
        let (sender, events) = flume::unbounded();
        Self { sender, events }
    }
}

impl PythonInterfaceHandle {
    pub async fn publish_event(&self, event: PythonEvent) {
        if let Err(err) = self.sender.send(event) {
            error!(
                "PythonInterface: failed to publish event to Python: {}",
                err
            );
        }
    }

    #[allow(dead_code)]
    pub async fn next_event(&self) -> Option<PythonEvent> {
        self.events.recv_async().await.ok()
    }
}

#[derive(Clone, Debug)]
/// Events forwarded to Python code so it can mirror multicast group state.
#[allow(dead_code)]
pub enum PythonEvent {
    GroupCreated {
        group_id: GroupId,
        src_node_id: NodeId,
        group_ip: Ipv4Addr,
    },
    GroupRefused {
        call: GroupCall,
        reason: String,
    },
    GroupDirectoryUpdated {
        entries: Vec<GroupDirectoryEntry>,
    },
    GroupRoutesInstalled {
        group_id: GroupId,
        src_node_id: NodeId,
        routes: Vec<GroupRoutingTableEntry>,
    },
    LocalMemberJoined {
        group_id: GroupId,
        node_id: NodeId,
    },
    LocalMemberLeft {
        group_id: GroupId,
        node_id: NodeId,
    },
    TopologyReady,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[tokio::test]
    async fn deliver_success_for_registered_flow() {
        let (sender, mut receiver) = mpsc::channel(4);

        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &[1, 2, 3, 4],
        );

        assert!(deliver(&sender, false, packet.clone()).await.is_ok());

        // Now receives payload (headers stripped)
        let payload = receiver.recv().await.expect("should receive payload");
        assert_eq!(payload.bytes.as_ref(), &[1, 2, 3, 4]);
        assert_eq!(payload.src_ip, Ipv4Addr::new(10, 0, 0, 1));
        assert_eq!(payload.dst_ip, Ipv4Addr::new(10, 0, 0, 2));
        assert_eq!(payload.src_port, 4000);
        assert_eq!(payload.dst_port, 5000);
    }

    #[tokio::test]
    async fn deliver_fails_when_queue_full() {
        let (sender, mut receiver) = mpsc::channel(1);
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &[1, 2, 3, 4],
        );
        assert!(deliver(&sender, false, packet.clone()).await.is_ok());
        assert!(deliver(&sender, false, packet.clone()).await.is_err());
        receiver.recv().await;
    }

    #[tokio::test]
    async fn deliver_returns_the_packet_when_the_receiver_is_gone() {
        let sender = mpsc::channel(4).0;
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &[1, 2, 3, 4],
        );
        assert!(deliver(&sender, false, packet).await.is_err());
    }

    #[tokio::test]
    async fn delivers_tcp_payload_with_metadata() {
        let (sender, mut receiver) = mpsc::channel(4);
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &[1, 2, 3, 4],
        );
        assert!(deliver(&sender, false, packet).await.is_ok());

        let payload = receiver.recv().await.expect("should receive payload");
        assert_eq!(payload.bytes.as_ref(), &[1, 2, 3, 4]);
        assert_eq!(payload.message_id, None);
        assert_eq!(payload.total_len, None);
        assert_eq!(payload.fragment_count, None);
    }

    #[tokio::test]
    async fn backpressure_waits_instead_of_dropping() {
        let (sender, mut receiver) = mpsc::channel(1);
        // First packet should succeed
        let packet1 = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &[1, 2, 3, 4],
        );
        assert!(deliver(&sender, true, packet1).await.is_ok());

        // Second packet should also succeed (waits instead of dropping)
        let packet2 = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &[5, 6, 7, 8],
        );

        // Spawn delivery in background since it will block
        let deliver_task = tokio::spawn(async move { deliver(&sender, true, packet2).await });

        // Give it a moment to start blocking
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        // Receive first packet to make space
        let payload1 = receiver.recv().await.expect("should receive first payload");
        assert_eq!(payload1.bytes.as_ref(), &[1, 2, 3, 4]);

        // Now the second delivery should complete
        assert!(deliver_task.await.unwrap().is_ok());

        // Verify second packet was received
        let payload2 = receiver
            .recv()
            .await
            .expect("should receive second payload");
        assert_eq!(payload2.bytes.as_ref(), &[5, 6, 7, 8]);
    }
}
