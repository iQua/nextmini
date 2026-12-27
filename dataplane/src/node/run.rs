use bytes::{Buf, Bytes};
use tokio::sync::mpsc;

use crate::node::packet::{Packet, PacketPath};

/// Consecutive packets with one path. A processor can route the whole run with one lookup.
#[derive(Debug)]
pub struct Run {
    pub path: PacketPath,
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
            let path = packets.first()?.path();
            let run = packets.iter().take_while(|packet| packet.path() == path);
            let rest = packets.split_off(run.count());
            let packets = Packets::Loose(std::mem::replace(&mut packets, rest).into_iter());
            Some(Self { path, packets })
        })
    }

    pub(crate) fn framed(path: PacketPath, data: Bytes, count: usize) -> Self {
        let packets = Packets::Framed { data, count };
        Self { path, packets }
    }

    pub fn count(&self) -> usize {
        match &self.packets {
            #[cfg(any(target_os = "linux", test))]
            Packets::Loose(packets) => packets.len(),
            Packets::Framed { count, .. } => *count,
        }
    }

    /// Each packet reserves one channel slot. Only the first message carries data.
    /// Sending it first keeps the full charge until the receiver takes the run.
    /// If the run does not fit, send its prefix as ordinary packets and return the drop count.
    pub fn try_send<M>(
        self,
        channel: &mpsc::Sender<M>,
        message: fn(Option<Self>) -> M,
        single: fn(Packet) -> M,
    ) -> usize {
        let count = self.count();
        if let Ok(places) = channel.try_reserve_many(count) {
            let mut run = Some(self);
            places.for_each(|place| place.send(message(run.take())));
            return 0;
        }
        if count == 1 || channel.capacity() == 0 {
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
            Packets::Loose(packets) => packets.next(),
            Packets::Framed { data, .. } => {
                if data.is_empty() {
                    return None;
                }
                let len = data.get_u32() as usize;
                Some(Packet::of_flow(self.path.flow_id, data.split_to(len)))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_takes_a_place_in_a_channel_for_each_packet() {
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

        assert_eq!(send(&[1, 2, 3]), 0);
        assert_eq!(sender.capacity(), 1);
        assert_eq!(send(&[4, 5, 6]), 2);
        assert_eq!(send(&[7, 8]), 2);
        assert_eq!(take(2), [vec![1, 2, 3]]);
        assert_eq!(sender.capacity(), 2);
        assert_eq!(take(4), [vec![4]]);
        assert_eq!(send(&[1, 2, 3, 4, 5]), 1);
        assert_eq!(take(4), [vec![1], vec![2], vec![3], vec![4]]);
        drop(receiver);
        assert_eq!(send(&[1, 2, 3]), 3);
    }
}
