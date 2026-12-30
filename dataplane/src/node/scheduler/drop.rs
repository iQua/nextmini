//! Implements packet drop strategies for the scheduler.

use clap::ValueEnum;
use rand::distr::Distribution;
use rand::distr::Uniform;
use rand::rngs::SmallRng;
use serde::Deserialize;

#[allow(unused)]
/// Capacity unit for the packet drop strategy.
pub enum CapacityUnit {
    Bytes, // pending future implementation
    Packets,
}

/// The packet drop strategy.
#[derive(Clone, Copy, Debug, Deserialize, ValueEnum, Default)]
pub enum DropStrategy {
    #[default]
    TailDrop,
    Red,
}

/// Defines the interface for all packet drop strategies.
pub trait PacketDrop {
    fn should_drop(&mut self, packet_size: usize, byte_size: usize, queue_length: usize) -> bool;
}

/// TailDrop is a packet drop strategy that drops packets when the buffer is full.
pub struct TailDrop {
    capacity: usize, // 0 for unlimited
    capacity_unit: CapacityUnit,
}

impl TailDrop {
    pub fn new(capacity: usize, capacity_unit: CapacityUnit) -> TailDrop {
        TailDrop {
            capacity,
            capacity_unit,
        }
    }
}

impl PacketDrop for TailDrop {
    fn should_drop(&mut self, packet_size: usize, byte_size: usize, queue_length: usize) -> bool {
        match self.capacity_unit {
            CapacityUnit::Bytes => self.capacity > 0 && byte_size + packet_size > self.capacity,
            CapacityUnit::Packets => self.capacity > 0 && queue_length + 1 > self.capacity,
        }
    }
}

/// Random Early Detection (Floyd and Jacobson, 1993) starts dropping before the queue is full.
///
/// Each arrival updates a moving average of the queue length, so a short burst passes and a
/// lasting queue does not. The drop probability is zero while the average is below the lower
/// threshold, rises linearly to `max_probability` at the upper one and is one from there on.
/// Lengths are in packets or bytes, as `capacity` is.
///
/// Two parts of the paper are left out. Drops are not spread out by counting the packets since
/// the last one. The average does not decay while the queue is idle.
///
/// A queue that is itself below the lower threshold never drops early. The average can be high
/// for another reason: it is old, or it comes from a busy flow that shares the dropper.
pub struct Red {
    capacity: usize, // 0 for unlimited
    capacity_unit: CapacityUnit,
    min_threshold: f64, // fraction of the capacity
    max_threshold: f64, // fraction of the capacity
    max_probability: f64,
    /// Each arrival moves the average by 1/2^weight_factor of its distance to the queue length.
    pub(super) weight_factor: u32,
    average: f64,
    rng: SmallRng,
}

impl Red {
    pub fn new(
        capacity: usize,
        capacity_unit: CapacityUnit,
        min_threshold: f64,
        max_threshold: f64,
        max_probability: f64,
    ) -> Red {
        let rng: SmallRng = rand::make_rng();

        Red {
            capacity,
            capacity_unit,
            min_threshold,
            max_threshold,
            max_probability,
            weight_factor: 9,
            average: 0.0,
            rng,
        }
    }

    fn early_drop_probability(&self) -> f64 {
        let min = self.min_threshold * self.capacity as f64;
        let max = self.max_threshold * self.capacity as f64;
        if self.average < min {
            0.0
        } else if self.average < max {
            (self.average - min) / (max - min) * self.max_probability
        } else {
            1.0
        }
    }
}

impl PacketDrop for Red {
    fn should_drop(&mut self, packet_size: usize, byte_size: usize, queue_length: usize) -> bool {
        if self.capacity == 0 {
            return false; // unlimited
        }

        let (queued, arriving) = match self.capacity_unit {
            CapacityUnit::Bytes => (byte_size, packet_size),
            CapacityUnit::Packets => (queue_length, 1),
        };
        let weight = f64::from(1u32 << self.weight_factor).recip();
        self.average += (queued as f64 - self.average) * weight;

        if queued + arriving > self.capacity {
            return true;
        }
        if (queued as f64) < self.min_threshold * self.capacity as f64 {
            return false;
        }
        let probability = self.early_drop_probability();
        probability >= 1.0
            || (probability > 0.0
                && Uniform::new(0.0, 1.0).unwrap().sample(&mut self.rng) < probability)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_drop_allows_when_capacity_unlimited() {
        let mut dropper = TailDrop::new(0, CapacityUnit::Packets);

        assert!(!dropper.should_drop(128, 0, 0));
        assert!(!dropper.should_drop(128, 0, 10));
    }

    #[test]
    fn tail_drop_rejects_when_packet_capacity_exceeded() {
        let mut dropper = TailDrop::new(2, CapacityUnit::Packets);

        assert!(dropper.should_drop(128, 0, 2));
        assert!(!dropper.should_drop(128, 0, 1));
    }

    #[test]
    fn tail_drop_rejects_when_byte_capacity_exceeded() {
        let mut dropper = TailDrop::new(256, CapacityUnit::Bytes);

        assert!(dropper.should_drop(200, 100, 1));
        assert!(!dropper.should_drop(100, 100, 1));
    }

    #[test]
    fn red_keeps_packets_of_a_short_queue_while_the_average_is_high() {
        // Weighted round-robin passes the lengths of all its queues to one dropper.
        let mut dropper = Red::new(100, CapacityUnit::Packets, 0.7, 0.9, 0.8);
        for _ in 0..4000 {
            dropper.should_drop(128, 0, 95);
        }
        assert!(dropper.should_drop(128, 0, 95));

        for queue_length in 0..70 {
            assert!(
                !dropper.should_drop(128, 0, queue_length),
                "dropped at {queue_length}"
            );
        }
        assert!(
            dropper.average > 70.0,
            "the average of the busy queue lasts"
        );
    }

    #[test]
    fn red_accepts_when_capacity_unlimited() {
        let mut dropper = Red::new(0, CapacityUnit::Packets, 0.5, 0.75, 0.2);

        assert!(!dropper.should_drop(128, 0, 100));
    }

    #[test]
    fn red_drops_when_queue_overflows_capacity() {
        let mut dropper = Red::new(3, CapacityUnit::Packets, 0.5, 0.75, 0.2);

        assert!(dropper.should_drop(128, 0, 3));
    }

    #[test]
    fn red_does_not_drop_below_min_threshold() {
        let mut dropper = Red::new(10, CapacityUnit::Packets, 0.5, 0.75, 0.2);

        // queue length remains below min threshold (0.5 * capacity = 5)
        for queue_length in 0..5 {
            assert!(
                !dropper.should_drop(128, 0, queue_length),
                "Packets below minimum threshold should not be dropped (queue length {queue_length})"
            );
        }
    }

    /// Offers packets to a queue that holds `length` of them, and counts the drops.
    fn drops(red: &mut Red, length: usize, arrivals: usize) -> usize {
        (0..arrivals)
            .filter(|_| red.should_drop(128, 0, length))
            .count()
    }

    #[test]
    fn red_drops_early_while_the_queue_stays_between_the_thresholds() {
        let mut red = Red::new(100, CapacityUnit::Packets, 0.2, 0.8, 0.5);
        drops(&mut red, 50, 5_000);

        // Halfway between the thresholds, so half of the largest probability.
        let dropped = drops(&mut red, 50, 4_000);
        assert!((500..1_500).contains(&dropped), "{dropped} of 4000");
    }

    #[test]
    fn red_lets_a_short_burst_into_a_queue_that_has_been_short() {
        let mut red = Red::new(100, CapacityUnit::Packets, 0.7, 0.9, 0.8);

        assert_eq!(drops(&mut red, 95, 5), 0);
    }

    #[test]
    fn red_drops_everything_once_the_average_passes_the_upper_threshold() {
        let mut red = Red::new(100, CapacityUnit::Packets, 0.2, 0.8, 0.5);
        drops(&mut red, 90, 5_000);

        assert_eq!(drops(&mut red, 90, 100), 100);
        // The average is still high, but there is nothing to relieve in an empty queue.
        assert_eq!(drops(&mut red, 0, 1), 0);
    }

    #[test]
    fn red_averages_a_byte_queue_in_bytes() {
        let mut red = Red::new(10_000, CapacityUnit::Bytes, 0.2, 0.8, 0.5);
        for _ in 0..5_000 {
            red.should_drop(100, 5_000, 1);
        }

        let dropped = (0..4_000)
            .filter(|_| red.should_drop(100, 5_000, 1))
            .count();
        assert!((500..1_500).contains(&dropped), "{dropped} of 4000");
    }
}
