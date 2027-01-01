//! Hands the payload of local packets to Python receivers, and events of the node to Python code.

use std::net::Ipv4Addr;

use bytes::Bytes;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::oneshot;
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

type Packets = mpsc::Receiver<PythonDelivery>;

/// The packets of one flow for any number of calls at the same time. Nobody shares the end of
/// the channel: it goes from call to call, in the order of the calls.
/// A channel that all calls read would be simpler, but its lock also stops the processors.
#[derive(Clone, Debug)]
pub struct PythonReceiver {
    line: flume::Sender<Turn>,
    last: flume::Receiver<Turn>,
}

/// What a call leaves to the next one: the packets, or the call that it was waiting for itself.
#[derive(Debug)]
enum Turn {
    Now(Packets),
    After(oneshot::Receiver<Turn>),
}

impl PythonReceiver {
    #[allow(dead_code)]
    pub fn new(packets: Packets) -> Self {
        let (line, last) = flume::bounded(1);
        let _ = line.send(Turn::Now(packets));
        Self { line, last }
    }

    /// A packet that is already there, unless an earlier call waits for it. A receiver that reads
    /// one packet after the other then needs no place in the line, which costs an allocation.
    #[allow(dead_code)]
    pub fn try_recv(&self) -> Option<PythonDelivery> {
        let mut turn = self.last.recv().ok()?;
        while let Turn::After(before) = &mut turn {
            match before.try_recv() {
                Ok(left) => turn = left,
                Err(_) => break,
            }
        }
        let packet = match &mut turn {
            Turn::Now(packets) => packets.try_recv().ok(),
            Turn::After(_) => None,
        };
        let _ = self.line.send(turn);
        packet
    }

    /// The next packet, or `None` when no processor can deliver any more. The place in the line
    /// counts from this call, not from the first poll. Dropping the future leaves the packet for
    /// the next call.
    #[allow(dead_code)]
    pub fn recv(&self) -> impl Future<Output = Option<PythonDelivery>> + use<> {
        let (next, after) = oneshot::channel();
        // The channel always holds the end of the line, except between these two statements and
        // in `try_recv`. Nothing waits there, so a second thread stops only for a moment, as at
        // any lock of a channel.
        let turn = self.last.recv().ok();
        let _ = self.line.send(Turn::After(after));
        let mut place = Place(turn, Some(next));
        async move {
            loop {
                match place.0.as_mut()? {
                    Turn::Now(packets) => return packets.recv().await,
                    Turn::After(before) => {
                        let turn = before.await.ok();
                        place.0 = turn;
                    }
                }
            }
        }
    }
}

/// The place of one call in the line. The next call gets it when this one ends or is cancelled.
struct Place(Option<Turn>, Option<oneshot::Sender<Turn>>);

impl Drop for Place {
    fn drop(&mut self) {
        if let (Some(turn), Some(next)) = (self.0.take(), self.1.take()) {
            let _ = next.send(turn);
        }
    }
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

    /// An event that is already there.
    #[allow(dead_code)]
    pub fn try_next_event(&self) -> Option<PythonEvent> {
        self.events.try_recv().ok()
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_and_cancelled_receives_lose_no_packet() {
        const PACKETS: u16 = 5_000;
        let (sender, packets) = mpsc::channel(4);
        let receiver = PythonReceiver::new(packets);
        let mut readers = tokio::task::JoinSet::new();
        for reader in 0..4 {
            let receiver = receiver.clone();
            readers.spawn(async move {
                let mut seen = Vec::new();
                loop {
                    if reader >= 2
                        && let Some(payload) = receiver.try_recv()
                    {
                        seen.push(payload.src_port);
                        continue;
                    }
                    // Half of the readers give up as soon as they have to wait.
                    let limit = tokio::time::Duration::from_secs(reader % 2 * 1_000);
                    match tokio::time::timeout(limit, receiver.recv()).await {
                        Ok(Some(payload)) => seen.push(payload.src_port),
                        Ok(None) => return seen,
                        Err(_) => tokio::task::yield_now().await,
                    }
                }
            });
        }
        let all = async {
            for port in 0..PACKETS {
                let ip = Ipv4Addr::LOCALHOST;
                let packet = Packet::build_ipv4_tcp_packet(ip, port, ip, 5000, b"x");
                assert!(deliver(&sender, true, packet).await.is_ok());
            }
            drop(sender);
            readers.join_all().await.concat()
        };
        let limit = tokio::time::Duration::from_secs(20);
        let all = tokio::time::timeout(limit, all).await;
        let mut seen = all.expect("every reader sleeps although a packet waits");
        seen.sort_unstable();
        assert!(seen.into_iter().eq(0..PACKETS));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_waiting_receive_gets_its_turn() {
        for round in 0..2_000 {
            let receiver = PythonReceiver::new(mpsc::channel(1).1);
            let mut readers = tokio::task::JoinSet::new();
            for _ in 0..4 {
                let receiver = receiver.clone();
                readers.spawn(async move {
                    for _ in 0..4 {
                        assert!(receiver.recv().await.is_none());
                    }
                });
            }
            let limit = tokio::time::Duration::from_secs(20);
            let all = tokio::time::timeout(limit, readers.join_all()).await;
            assert!(
                all.is_ok(),
                "a call sleeps in round {round} although it is its turn"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn waiting_calls_get_the_packets_in_the_order_of_the_calls() {
        const MOMENT: tokio::time::Duration = tokio::time::Duration::from_millis(1);
        let (sender, packets) = mpsc::channel(16);
        let receiver = PythonReceiver::new(packets);
        let mut calls = Vec::new();
        for _ in 0..10 {
            let receiver = receiver.clone();
            calls.push(tokio::spawn(async move {
                receiver.recv().await.unwrap().src_port
            }));
            tokio::time::sleep(MOMENT).await;
        }
        // One call gives up while it has the turn, one while it waits for it.
        for cancelled in [5, 0] {
            calls.remove(cancelled).abort();
        }
        for port in 0..8 {
            let ip = Ipv4Addr::LOCALHOST;
            let packet = Packet::build_ipv4_tcp_packet(ip, port, ip, 5000, b"x");
            assert!(deliver(&sender, true, packet).await.is_ok());
            tokio::time::sleep(MOMENT).await;
        }
        let mut got = Vec::new();
        for call in calls {
            got.push(call.await.unwrap());
        }
        assert_eq!(got, (0..8).collect::<Vec<u16>>());
    }

    #[tokio::test]
    async fn a_call_keeps_its_place_even_if_a_later_one_runs_first() {
        let (sender, packets) = mpsc::channel(4);
        let receiver = PythonReceiver::new(packets);
        let (first, second) = (receiver.recv(), receiver.recv());
        for port in [1, 2] {
            let ip = Ipv4Addr::LOCALHOST;
            let packet = Packet::build_ipv4_tcp_packet(ip, port, ip, 5000, b"x");
            assert!(deliver(&sender, true, packet).await.is_ok());
        }
        let (second, first) = tokio::join!(second, first);
        assert_eq!([first, second].map(|p| p.unwrap().src_port), [1, 2]);
    }

    #[tokio::test]
    async fn a_call_that_need_not_wait_never_overtakes_one_that_does() {
        let (sender, packets) = mpsc::channel(4);
        let receiver = PythonReceiver::new(packets);
        assert!(receiver.try_recv().is_none());
        let first = receiver.recv();
        for port in [1, 2] {
            let ip = Ipv4Addr::LOCALHOST;
            let packet = Packet::build_ipv4_tcp_packet(ip, port, ip, 5000, b"x");
            assert!(deliver(&sender, true, packet).await.is_ok());
        }
        assert!(receiver.try_recv().is_none());
        assert_eq!(first.await.unwrap().src_port, 1);
        assert_eq!(receiver.try_recv().unwrap().src_port, 2);
        assert!(receiver.try_recv().is_none());
        drop(sender);
        assert!(receiver.recv().await.is_none());
    }

    #[tokio::test]
    async fn the_processors_notice_when_the_last_receiver_goes() {
        let (sender, packets) = mpsc::channel(4);
        let receiver = PythonReceiver::new(packets);
        let other = receiver.clone();
        let mut waiting = Box::pin(other.recv());
        let limit = tokio::time::Duration::ZERO;
        assert!(tokio::time::timeout(limit, &mut waiting).await.is_err());
        drop(receiver);
        assert!(!sender.is_closed());
        drop(waiting);
        assert!(!sender.is_closed());
        drop(other);
        assert!(sender.is_closed());
    }
}
