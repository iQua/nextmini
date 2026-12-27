use std::sync::{Arc, OnceLock};

use netstack3_base::{FragmentedPayload, Payload};

use super::base::BufferSizes;
use super::buffer::{Buffer, BufferLimits, IntoBuffers, ReceiveBuffer, SendBuffer};
use super::state::BufferProvider;

// Netstack3 drops the receive buffer on FIN, possibly in the same segment
// as the last write. Transfer the unread tail once, without locking on reads.
pub(super) type Tail = Arc<OnceLock<Ring>>;

#[derive(Debug, Default)]
pub(super) struct Ring {
    bytes: Vec<u8>,
    head: usize,
    pub len: usize,
    capacity: usize,
    tail: Option<Tail>,
    outstanding: bool,
}

impl Drop for Ring {
    fn drop(&mut self) {
        if let Some(tail) = self.tail.take()
            && self.len > 0
        {
            let _ = tail.set(std::mem::take(self));
        }
    }
}

impl Ring {
    fn slices(&self, offset: usize) -> [&[u8]; 2] {
        let start = (self.head + offset) % self.capacity;
        let n = self.len - offset;
        let first = n.min(self.capacity - start);
        [&self.bytes[start..start + first], &self.bytes[..n - first]]
    }

    pub fn read(&mut self, mut consume: impl FnMut(&[u8])) -> usize {
        let n = self.len;
        if n > 0 {
            for slice in self.slices(0) {
                if !slice.is_empty() {
                    consume(slice);
                }
            }
            self.mark_read(n);
        }
        n
    }
}

impl Buffer for Ring {
    fn limits(&self) -> BufferLimits {
        BufferLimits {
            capacity: self.capacity,
            len: self.len,
        }
    }
    fn target_capacity(&self) -> usize {
        self.capacity
    }
    fn request_capacity(&mut self, _: usize) {}
}

impl ReceiveBuffer for Ring {
    fn write_at<P: Payload>(&mut self, offset: usize, data: &P) -> usize {
        let n = data
            .len()
            .min((self.capacity - self.len).saturating_sub(offset));
        if n == 0 {
            return 0;
        }
        let start = (self.head + self.len + offset) % self.capacity;
        let first = n.min(self.capacity - start);
        if start + first > self.bytes.len() {
            self.bytes.resize((start + first).next_power_of_two(), 0);
        }
        data.partial_copy(0, &mut self.bytes[start..start + first]);
        if first < n {
            data.partial_copy(first, &mut self.bytes[..n - first]);
        }
        n
    }

    fn make_readable(&mut self, n: usize, outstanding: bool) {
        self.outstanding = outstanding;
        self.len += n;
    }
}

impl SendBuffer for Ring {
    type Payload<'a> = FragmentedPayload<'a, 2>;

    fn mark_read(&mut self, n: usize) {
        self.len -= n;
        // Reuse the initialized prefix on drain unless later segments still occupy it.
        self.head = if self.len == 0 && !self.outstanding {
            0
        } else {
            (self.head + n) % self.capacity
        };
    }

    fn peek_with<'a, F, R>(&'a mut self, offset: usize, f: F) -> R
    where
        F: FnOnce(Self::Payload<'a>) -> R,
    {
        f(FragmentedPayload::new(self.slices(offset)))
    }
}

#[derive(Debug, Default)]
pub(super) struct Buffers(pub Tail);

impl IntoBuffers<Ring, Ring> for Buffers {
    fn into_buffers(self, sizes: BufferSizes) -> (Ring, Ring) {
        let mut receive = Ring::default();
        receive.capacity = sizes.receive;
        receive.tail = Some(self.0);
        let mut send = Ring::default();
        send.capacity = sizes.send;
        (receive, send)
    }
}

impl BufferProvider<Ring, Ring> for Buffers {
    type ActiveOpen = Buffers;
    type PassiveOpen = Tail;
    fn new_passive_open_buffers(sizes: BufferSizes) -> (Ring, Ring, Tail) {
        let buffers = Self::default();
        let tail = buffers.0.clone();
        let (r, s) = buffers.into_buffers(sizes);
        (r, s, tail)
    }
}
