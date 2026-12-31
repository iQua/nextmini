//! The packets that wait for one link. The task that sends them owns the queue.
use std::collections::VecDeque;

use ahash::AHashMap;
use nextmini_messages::SchedulingDiscipline;
use tracing::warn;

use super::drop::{CapacityUnit, DropStrategy, Red};
use crate::node::network::framing::Drops;
use crate::node::{FlowId, config::LocalConfig, packet::Packet};

/// The default capacity of a WireGuard link with a rate. The rate limits it, so more packets only
/// wait longer.
const PACED_CAPACITY: usize = 1000;
/// Leave room for short bursts beside a busy flow, with a fixed bound across all flows.
const SMALL_FLOW_PACKETS: usize = 8;
const EXTRA_FIFO_SLOTS: usize = 256;

#[derive(Default)]
pub(super) struct Queue {
    pub(super) capacity: usize,
    paced_capacity: usize,
    /// Each weighted flow of a TCP or QUIC link has the whole capacity. Those of a WireGuard link
    /// share it.
    capacity_per_flow: bool,
    pub(super) len: usize,
    pub(super) red: Option<Red>,
    fifo: VecDeque<Packet>,
    counts: AHashMap<FlowId, usize>,
    weighted: bool,
    flows: AHashMap<FlowId, VecDeque<Packet>>,
    weights: AHashMap<FlowId, usize>,
    round: VecDeque<FlowId>,
    credit: usize,
}

impl Queue {
    /// The queue of a TCP or QUIC link.
    pub(super) fn for_stream(config: &LocalConfig) -> Self {
        Self {
            capacity_per_flow: true,
            ..Self::new(config)
        }
    }

    pub(super) fn new(config: &LocalConfig) -> Self {
        // Even an otherwise unlimited scheduler must bound an unreachable peer.
        let capacity = match config.queue_capacity() {
            0 => config.channel_capacity.max(1),
            n => n,
        };
        Self {
            capacity,
            paced_capacity: config.queue_capacity.map_or(PACED_CAPACITY, |_| capacity),
            red: matches!(config.scheduler_drop_strategy, DropStrategy::Red)
                .then(|| Self::red(capacity)),
            weighted: matches!(config.scheduler_type, SchedulingDiscipline::Wrr),
            ..Default::default()
        }
    }

    fn red(capacity: usize) -> Red {
        Red::new(capacity, CapacityUnit::Packets, 0.7, 0.9, 0.8)
    }

    /// Returns how many waiting packets no longer fit.
    pub(super) fn pace(&mut self) -> usize {
        if self.capacity == self.paced_capacity {
            return 0;
        }
        let waiting: Vec<_> = std::iter::from_fn(|| self.pop()).collect();
        self.capacity = self.paced_capacity;
        self.red = self.red.take().map(|_| Self::red(self.capacity));
        let kept = waiting.into_iter().map(|packet| self.push(packet));
        kept.filter(|kept| !kept).count()
    }

    pub(super) fn weight(&mut self, id: FlowId, weight: usize) {
        if !self.weighted {
            warn!(flow_id = id, "A FIFO queue ignores flow weights");
        } else if weight > 1 {
            self.weights.insert(id, weight);
        } else {
            self.weights.remove(&id);
        }
    }

    pub(super) fn push_all(
        &mut self,
        packets: impl Iterator<Item = Packet>,
        drops: &mut Drops,
        reason: &str,
    ) {
        for packet in packets {
            let flow_id = packet.flow_id;
            if !self.push(packet) {
                drops.add(1, reason, None, Some(flow_id));
            }
        }
    }

    /// Applies the drop rule, and returns whether it kept the packet.
    pub(super) fn push(&mut self, packet: Packet) -> bool {
        let id = packet.flow_id;
        let len = if self.weighted && self.capacity_per_flow {
            self.flows.get(&id).map_or(0, VecDeque::len)
        } else {
            self.len
        };
        let reserve = !self.weighted && self.red.is_none();
        if let Some(red) = &mut self.red
            && (len < self.capacity || self.capacity_per_flow)
        {
            if red.should_drop(packet.packet_size, 0, len) {
                return false;
            }
        } else if len >= self.capacity {
            let extra = len - self.capacity;
            let admit = if self.weighted {
                // Share admission space equally. Weights govern service order.
                let share = (self.capacity / self.flows.len().max(1)).max(8);
                !self.capacity_per_flow
                    && extra < self.capacity
                    && self.flows.get(&id).is_none_or(|q| q.len() < share)
            } else {
                reserve
                    && extra < EXTRA_FIFO_SLOTS
                    && self.counts.get(&id).is_none_or(|&n| n < SMALL_FLOW_PACKETS)
            };
            if !admit {
                return false;
            }
        }
        if reserve {
            *self.counts.entry(id).or_default() += 1;
        }
        self.add(packet);
        true
    }

    /// Queues a packet for which the caller has made sure that there is room.
    pub(super) fn add(&mut self, packet: Packet) {
        if self.weighted {
            let id = packet.flow_id;
            let flow = self.flows.entry(id).or_default();
            if flow.is_empty() {
                self.round.push_back(id);
            }
            flow.push_back(packet);
        } else {
            self.fifo.push_back(packet);
        }
        self.len += 1;
    }

    pub(super) fn pop(&mut self) -> Option<Packet> {
        self.len = self.len.checked_sub(1)?;
        if !self.weighted {
            let packet = self.fifo.pop_front()?;
            if let Some(n) = self.counts.get_mut(&packet.flow_id) {
                *n -= 1;
                if *n == 0 {
                    self.counts.remove(&packet.flow_id);
                }
            }
            return Some(packet);
        }
        let id = *self.round.front()?;
        if self.credit == 0 {
            self.credit = self.weights.get(&id).copied().unwrap_or(1);
        }
        let flow = self.flows.get_mut(&id)?;
        let packet = flow.pop_front();
        self.credit -= 1;
        if flow.is_empty() {
            self.round.pop_front();
            self.flows.remove(&id);
            self.credit = 0;
        } else if self.credit == 0 {
            self.round.rotate_left(1);
        }
        packet
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nextmini_messages::Protocol;

    fn packet(flow: FlowId) -> Packet {
        let mut packet = Packet::from_vec(vec![0; 64]);
        packet.flow_id = flow;
        packet
    }

    #[test]
    fn fifo_reserves_eight_slots_per_quiet_flow_with_a_shared_ceiling() {
        let config = LocalConfig {
            queue_capacity: Some(8),
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        for flow in 0..33 {
            for _ in 0..8 {
                assert!(queue.push(packet(flow)));
            }
            assert!(!queue.push(packet(flow)));
        }
        assert!(!queue.push(packet(33)));
        assert_eq!(queue.pop().unwrap().flow_id, 0);
        assert!(queue.push(packet(0)));
        for flow in 0..33 {
            for _ in usize::from(flow == 0)..8 {
                assert_eq!(queue.pop().unwrap().flow_id, flow);
            }
        }
        assert_eq!(queue.pop().unwrap().flow_id, 0);
        assert!(queue.pop().is_none());
        assert!(queue.counts.is_empty());
    }

    #[test]
    fn default_queue_takes_the_bursts_of_several_senders() {
        let config = LocalConfig {
            protocol: Protocol::WireGuard,
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        let taken = (0..5000).take_while(|_| queue.push(packet(1))).count();
        assert_eq!(taken, 4000);
    }

    #[test]
    fn weighted_rounds_survive_batch_boundaries_and_reclaim_empty_flows() {
        let config = LocalConfig {
            scheduler_type: SchedulingDiscipline::Wrr,
            queue_capacity: Some(9),
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        queue.weight(1, 2);
        queue.weight(2, 0);
        for flow in [1, 1, 1, 1, 1, 1, 2, 2, 2] {
            assert!(queue.push(packet(flow)));
        }
        for _ in 0..8 {
            assert!(queue.push(packet(3)));
        }
        assert!(!queue.push(packet(3)));
        assert!(queue.push(packet(4)));
        assert!(!queue.push(packet(5)));
        for expected in [1, 1, 2, 3, 4, 1, 1, 2, 3, 1, 1, 2, 3, 3, 3, 3, 3, 3] {
            assert_eq!(queue.pop().unwrap().flow_id, expected);
        }
        assert!(queue.flows.is_empty());
        assert!(queue.round.is_empty());
    }

    #[test]
    fn a_full_weighted_queue_preserves_four_to_one_service_under_overload() {
        let mut queue = Queue {
            capacity: 24,
            weighted: true,
            ..Default::default()
        };
        queue.weight(2, 4);
        for (flow, share) in [(1, 24), (2, 12)] {
            for _ in 0..share {
                assert!(queue.push(packet(flow)));
            }
            assert!(!queue.push(packet(flow)));
        }
        for expected in [1, 2, 2, 2, 2].repeat(100) {
            assert_eq!(queue.pop().unwrap().flow_id, expected);
            queue.push(packet(1));
            queue.push(packet(2));
        }
    }

    #[test]
    fn red_keeps_its_own_limit_without_a_fifo_reserve() {
        let config = LocalConfig {
            queue_capacity: Some(10),
            scheduler_drop_strategy: DropStrategy::Red,
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        assert!(queue.red.is_some());
        // The average follows the queue length, so the tenth packet is dropped early.
        let mut red = Red::new(10, CapacityUnit::Packets, 0.9, 0.9, 1.0);
        red.weight_factor = 0;
        queue.red = Some(red);
        for _ in 0..9 {
            assert!(queue.push(packet(1)));
        }
        assert!(!queue.push(packet(2)));
        assert!(queue.pop().is_some());
        assert!(queue.push(packet(2)));
    }

    #[test]
    fn pacing_shortens_the_default_red_queue_too() {
        let mut queue = Queue::new(&LocalConfig {
            protocol: Protocol::WireGuard,
            scheduler_drop_strategy: DropStrategy::Red,
            ..Default::default()
        });
        assert_eq!(queue.pace(), 0);
        // Without the averaging, every arrival is dropped from 90 % of the capacity on.
        queue.red.as_mut().unwrap().weight_factor = 0;
        for _ in 0..4000 {
            queue.push(packet(1));
        }
        assert!((700..=900).contains(&queue.len), "{}", queue.len);
    }
}
