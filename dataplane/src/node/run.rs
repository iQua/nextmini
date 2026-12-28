use bytes::{Buf, Bytes};
use tokio::sync::mpsc;

use crate::node::FlowId;
use crate::node::header::Header;
use crate::node::network::scope::TransportScope;
use crate::node::packet::{Envelope, Packet};

// Reduce channel traffic for long runs while bounding the packets a full channel can hold.
const PACKETS_PER_SLOT: usize = 8;

/// Consecutive packets with one path. A processor can route the whole run with one lookup.
#[derive(Debug)]
pub struct Run {
    pub flow_id: FlowId,
    pub(crate) envelope: Envelope,
    packets: Packets,
}

#[derive(Debug)]
enum Packets {
    #[cfg(any(target_os = "linux", test))]
    Loose(std::vec::IntoIter<Packet>),
    /// The QUIC reader checked each length. Leave the packets together until a writer
    /// or scheduler actually needs the individual packets.
    Framed { data: Bytes, count: usize },
}

impl Run {
    /// Splits packets into runs.
    #[cfg(any(target_os = "linux", test))]
    pub fn split(mut packets: Vec<Packet>) -> impl Iterator<Item = Self> {
        std::iter::from_fn(move || {
            let first = packets.first()?;
            let (flow_id, envelope) = (first.flow_id, first.envelope);
            let run = packets
                .iter()
                .take_while(|packet| packet.flow_id == flow_id && packet.envelope == envelope);
            let rest = packets.split_off(run.count());
            let packets = Packets::Loose(std::mem::replace(&mut packets, rest).into_iter());
            Some(Self {
                flow_id,
                envelope,
                packets,
            })
        })
    }

    pub(crate) fn framed(header: Header, scope: TransportScope, data: Bytes, count: usize) -> Self {
        let mut first = data.as_ref();
        let len = first.get_u32() as usize;
        let (flow_id, envelope) = Packet::link_metadata(header, scope, &first[Header::LEN..len]);
        let packets = Packets::Framed { data, count };
        Self {
            flow_id,
            envelope,
            packets,
        }
    }

    /// At a TUN exit, check the inner addresses before handing off the whole run.
    pub(crate) fn addresses_match(&self) -> bool {
        match &self.packets {
            #[cfg(any(target_os = "linux", test))]
            Packets::Loose(_) => true, // Grouped by locally computed flow ID.
            Packets::Framed { data, .. } => {
                let mut bytes = data.as_ref();
                while !bytes.is_empty() {
                    let len = bytes.get_u32() as usize;
                    if !Packet::addresses_match(&bytes[Header::LEN..len], self.flow_id) {
                        return false;
                    }
                    bytes.advance(len);
                }
                true
            }
        }
    }

    pub fn count(&self) -> usize {
        match &self.packets {
            #[cfg(any(target_os = "linux", test))]
            Packets::Loose(packets) => packets.len(),
            Packets::Framed { count, .. } => *count,
        }
    }

    /// Sending the data first keeps all reserved slots charged until the receiver takes the run.
    /// If the run does not fit, send its prefix as ordinary packets and return the drop count.
    pub fn try_send<M>(
        self,
        channel: &mpsc::Sender<M>,
        message: fn(Option<Self>) -> M,
        single: fn(Packet) -> M,
    ) -> usize {
        let count = self.count();
        let slots = count.div_ceil(PACKETS_PER_SLOT);
        if let Ok(places) = channel.try_reserve_many(slots) {
            let mut run = Some(self);
            places.for_each(|place| place.send(message(run.take())));
            return 0;
        }
        if slots == 1 || channel.capacity() == 0 {
            return count;
        }
        for (sent, packet) in self.into_packets().enumerate() {
            if channel.try_send(single(packet)).is_err() {
                return count - sent;
            }
        }
        0
    }

    pub fn into_packets(self) -> impl Iterator<Item = Packet> {
        let mut packets = self.packets;
        std::iter::from_fn(move || match &mut packets {
            #[cfg(any(target_os = "linux", test))]
            Packets::Loose(packets) => {
                let mut packet = packets.next()?;
                packet.flow_id = self.flow_id;
                packet.envelope = self.envelope;
                Some(packet)
            }
            Packets::Framed { data, .. } => {
                if data.is_empty() {
                    return None;
                }
                let len = data.get_u32() as usize;
                data.advance(Header::LEN);
                Some(Packet::of_flow(
                    self.flow_id,
                    self.envelope,
                    data.split_to(len - Header::LEN),
                ))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_reserve_one_channel_slot_per_eight_packets_rounded_up() {
        use crate::node::scheduler::sched::SchedulerReaderMessage::{InboundPacket, InboundRun};

        let (sender, mut receiver) = mpsc::channel(4);
        let send = |ids: &[u8]| {
            let packets = ids.iter().map(|id| Packet::from_vec(vec![*id])).collect();
            let run = Run::split(packets).next().unwrap();
            run.try_send(&sender, InboundRun, InboundPacket)
        };
        let mut take = |limit| {
            let mut batches = Vec::new();
            for _ in 0..limit {
                match receiver.try_recv() {
                    Ok(InboundRun(Some(run))) => {
                        batches.push(run.into_packets().map(|p| p.bytes()[0]).collect())
                    }
                    Ok(InboundPacket(packet)) => batches.push(vec![packet.bytes()[0]]),
                    Ok(InboundRun(None)) => {}
                    Err(_) => break,
                }
            }
            batches
        };

        assert_eq!(send(&[1; 8]), 0);
        assert_eq!(sender.capacity(), 3);
        assert_eq!(send(&[2; 9]), 0);
        assert_eq!(sender.capacity(), 1);
        assert_eq!(send(&[3; 9]), 8);
        assert_eq!(send(&[4; 7]), 7);
        assert_eq!(take(2), [vec![1; 8], vec![2; 9]]);
        assert_eq!(sender.capacity(), 2);
        assert_eq!(take(4), [vec![3]]);
        assert_eq!(send(&[5; 33]), 29);
        assert_eq!(take(4), [vec![5], vec![5], vec![5], vec![5]]);
        drop(receiver);
        assert_eq!(send(&[1, 2, 3]), 3);
    }
}
