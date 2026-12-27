use bytes::{Buf, Bytes};
use tokio::sync::mpsc;

use crate::node::packet::{Packet, PacketPath};

/// Packets that arrived together and take one path, in their order. They cross a channel as one
/// message, because a message for each packet costs atomic operations and often a wake-up.
#[derive(Debug)]
pub struct Run {
    pub path: PacketPath,
    packets: Packets,
}

#[derive(Debug)]
enum Packets {
    Loose(Vec<Packet>),
    /// As a stream brought them, each behind its length of four bytes. The thread that writes them
    /// takes them apart, not the one that received them.
    Framed {
        data: Bytes,
        count: usize,
    },
}

impl Run {
    /// Splits packets into runs.
    #[cfg(any(target_os = "linux", test))]
    pub fn split(mut packets: Vec<Packet>) -> impl Iterator<Item = Self> {
        std::iter::from_fn(move || {
            let path = packets.first()?.path();
            let run = packets.iter().take_while(|packet| packet.path() == path);
            let rest = packets.split_off(run.count());
            let packets = Packets::Loose(std::mem::replace(&mut packets, rest));
            Some(Self { path, packets })
        })
    }

    pub fn framed(path: PacketPath, data: Bytes, count: usize) -> Self {
        let packets = Packets::Framed { data, count };
        Self { path, packets }
    }

    pub fn count(&self) -> usize {
        match &self.packets {
            Packets::Loose(packets) => packets.len(),
            Packets::Framed { count, .. } => *count,
        }
    }

    /// Sends the run as one message without waiting for room. It takes a place for each packet, and
    /// empty messages hold the other places, so a channel never holds more packets than places.
    /// Returns how many packets found none.
    pub fn try_send<M>(self, channel: &mpsc::Sender<M>, message: fn(Option<Self>) -> M) -> usize {
        let count = self.count();
        if let Ok(places) = channel.try_reserve_many(count) {
            let mut run = Some(self);
            places.for_each(|place| place.send(message(run.take())));
            return 0;
        }
        if count == 1 {
            return 1;
        }
        let path = self.path;
        let single = |packet| Self {
            path,
            packets: Packets::Loose(vec![packet]),
        };
        let packets = self.into_packets().into_iter().map(single);
        packets.map(|run| run.try_send(channel, message)).sum()
    }

    pub fn into_packets(self) -> Vec<Packet> {
        let (mut data, count) = match self.packets {
            Packets::Loose(packets) => return packets,
            Packets::Framed { data, count } => (data, count),
        };
        let mut packets = Vec::with_capacity(count);
        while !data.is_empty() {
            let len = data.get_u32() as usize;
            packets.push(Packet::of_flow(self.path.flow_id, data.split_to(len)));
        }
        packets
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_takes_a_place_in_a_channel_for_each_packet() {
        let run = |ids: &[u8]| {
            let packets = ids.iter().map(|id| Packet::from_vec(vec![*id])).collect();
            Run::split(packets).next().unwrap()
        };
        let (sender, mut receiver) = mpsc::channel(4);
        let mut take = |limit| {
            let mut messages: Vec<Option<Run>> = Vec::new();
            while messages.len() < limit
                && let Ok(message) = receiver.try_recv()
            {
                messages.push(message);
            }
            let ids = |run: Run| run.into_packets().iter().map(|p| p.bytes()[0]).collect();
            messages
                .into_iter()
                .flatten()
                .map(ids)
                .collect::<Vec<Vec<_>>>()
        };

        assert_eq!(run(&[1, 2, 3]).try_send(&sender, |run| run), 0);
        assert_eq!(sender.capacity(), 1);
        // Only the first packet finds a place.
        assert_eq!(run(&[4, 5, 6]).try_send(&sender, |run| run), 2);
        assert_eq!(take(2), [vec![1, 2, 3]]);
        assert_eq!(sender.capacity(), 2);
        assert_eq!(take(4), [vec![4]]);
        // A run longer than the channel goes packet by packet.
        assert_eq!(run(&[1, 2, 3, 4, 5]).try_send(&sender, |run| run), 1);
        assert_eq!(take(4), [vec![1], vec![2], vec![3], vec![4]]);
    }
}
