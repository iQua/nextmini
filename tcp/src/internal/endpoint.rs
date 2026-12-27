use std::io::{self, ErrorKind};
use std::net::SocketAddrV4;
use std::sync::Arc;
use std::time::Duration;

use netstack3_base::{
    InspectableValue, Inspector, Instant, Mss, SeqNum, Timestamp, sync::ResourceTokenValue,
};
use netstack3_trace::TraceResourceId;

use super::base::{BufferSizes, ConnectionError, SocketOptions};
use super::buffer::ReceiveBuffer;
use super::counters::{TcpCountersRefs, TcpCountersWithSocketInner};
use super::ring::{Buffers, Ring, Tail};
use super::state::{CloseReason, Closed, DataAcked, Initial, State as Tcp, StateMachineDebugId};
use super::wire::{Address, Wire};

const SIZES: BufferSizes = BufferSizes {
    send: 1 << 20,
    receive: 2 << 20,
};
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Clone, Copy)]
struct Time(Duration);

impl InspectableValue for Time {
    fn record<I: Inspector>(&self, name: &str, i: &mut I) {
        i.record_uint(name, self.0.as_nanos() as u64);
    }
}

impl Instant for Time {
    fn checked_duration_since(&self, earlier: Self) -> Option<Duration> {
        self.0.checked_sub(earlier.0)
    }
    fn checked_add(&self, d: Duration) -> Option<Self> {
        self.0.checked_add(d).map(Self)
    }
    fn checked_sub(&self, d: Duration) -> Option<Self> {
        self.0.checked_sub(d).map(Self)
    }
    fn saturating_add(&self, d: Duration) -> Self {
        Self(self.0.saturating_add(d))
    }
}

#[derive(Debug, Default)]
struct Id(ResourceTokenValue);

impl StateMachineDebugId for Id {
    fn trace_id(&self) -> TraceResourceId<'_> {
        TraceResourceId::new(self.0.token())
    }
}

#[derive(Default)]
struct Counters(TcpCountersWithSocketInner, TcpCountersWithSocketInner);

impl Counters {
    fn refs(&self) -> TcpCountersRefs<'_> {
        TcpCountersRefs {
            stack_wide: &self.0,
            per_socket: &self.1,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Connecting,
    Established,
    PeerClosed,
    Closing,
    Finished,
    Failed,
}

/// Times are elapsed since creation. Drain `take_packet` after each event,
/// then wait for input or `deadline`. A finished endpoint can still ACK a
/// retransmitted FIN while it is in TIME-WAIT.
pub struct Endpoint {
    wire: Wire,
    tcp: Tcp<Time, Ring, Ring, Buffers>,
    options: SocketOptions,
    id: Id,
    counters: Counters,
    tail: Tail,
    pending: Option<Vec<u8>>,
    final_ack: Option<netstack3_base::Segment<()>>,
    expires: Duration,
}

impl Endpoint {
    pub fn connect(local: SocketAddrV4, peer: SocketAddrV4, mtu: u16) -> Option<Self> {
        Self::new(local, peer, mtu, true)
    }

    pub fn listen(local: SocketAddrV4, peer: SocketAddrV4, mtu: u16) -> Option<Self> {
        Self::new(local, peer, mtu, false)
    }

    fn new(local: SocketAddrV4, peer: SocketAddrV4, mtu: u16, active: bool) -> Option<Self> {
        let wire = Wire(Address::new(local)?, Address::new(peer)?, mtu);
        let mss = Mss::new(mtu.checked_sub(40)?)?;
        let options = SocketOptions::default();
        let seq = SeqNum::new(rand::random());
        let stamp = Timestamp::new(rand::random());
        let tail = Tail::default();
        let (tcp, pending) = if active {
            let (connection, syn) = Closed::<Initial>::connect(
                seq,
                stamp,
                Time(Duration::ZERO),
                Buffers(tail.clone()),
                SIZES,
                mss,
                Mss::DEFAULT_IPV4,
                &options,
            );
            (
                Tcp::SynSent(connection),
                Some(wire.encode(syn.into_empty::<&[u8]>())?),
            )
        } else {
            let listener = Closed::<Initial>::listen(
                seq,
                stamp,
                SIZES,
                mss,
                Mss::DEFAULT_IPV4,
                options.user_timeout,
            );
            (Tcp::Listen(listener), None)
        };
        Some(Self {
            wire,
            tcp,
            options,
            id: Id::default(),
            counters: Counters::default(),
            tail,
            pending,
            final_ack: None,
            expires: TIMEOUT,
        })
    }

    pub fn state(&self) -> State {
        match &self.tcp {
            Tcp::Listen(_) | Tcp::SynSent(_) | Tcp::SynRcvd(_) => State::Connecting,
            Tcp::Established(_) => State::Established,
            Tcp::CloseWait(_) => State::PeerClosed,
            Tcp::Closed(Closed { reason: Some(_) }) => State::Failed,
            Tcp::TimeWait(_) | Tcp::Closed(_) => State::Finished,
            _ => State::Closing,
        }
    }

    /// Check the first packet before reserving a server slot.
    pub fn accepts_syn(&self, bytes: &[u8]) -> bool {
        self.wire.decode(bytes, |segment| {
            segment.header().control == Some(netstack3_base::Control::SYN)
                && segment.header().ack.is_none()
        }) == Some(true)
    }

    pub fn receive(&mut self, now: Duration, bytes: &[u8]) -> bool {
        let previous = std::mem::discriminant(&self.tcp);
        let mut duplicate_fin = false;
        let Some((mut reply, tail, acked, _)) = self.wire.decode(bytes, |segment| {
            let h = segment.header();
            duplicate_fin = h.control == Some(netstack3_base::Control::FIN)
                && self.final_ack.as_ref().is_some_and(|ack| {
                    h.ack == Some(ack.header().seq)
                        && ack.header().ack == Some(h.seq + segment.len())
                });
            self.tcp.on_segment::<_, Buffers>(
                &self.id,
                &self.counters.refs(),
                segment,
                Time(now),
                &self.options,
                false,
            )
        }) else {
            return false;
        };
        if let Some(tail) = tail {
            self.tail = tail;
        }
        if acked == DataAcked::Yes || previous != std::mem::discriminant(&self.tcp) {
            self.expires = now + TIMEOUT;
        }
        // Netstack3 trims an already consumed FIN to empty text. Replay its
        // original ACK only for that FIN, after full packet validation.
        if matches!(self.tcp, Tcp::TimeWait(_)) {
            if previous != std::mem::discriminant(&self.tcp) {
                self.final_ack = reply.clone();
            } else if duplicate_fin && reply.is_none() {
                reply = self.final_ack.clone();
            }
        }
        if let Some(reply) = reply {
            self.pending = self.wire.encode(reply.into_empty::<&[u8]>());
        }
        true
    }

    pub fn take_packet(&mut self, now: Duration) -> io::Result<Option<Vec<u8>>> {
        if now >= self.expires && self.state() != State::Finished {
            return Err(ErrorKind::TimedOut.into());
        }
        if let Some(packet) = self.pending.take() {
            return Ok(Some(packet));
        }
        if let Ok(seg) =
            self.tcp
                .poll_send(&self.id, &self.counters.refs(), Time(now), &self.options)
        {
            return self
                .wire
                .encode(seg)
                .map(Some)
                .ok_or_else(|| ErrorKind::InvalidData.into());
        }
        match self.tcp {
            Tcp::Closed(Closed {
                reason: Some(error),
            }) => Err(match error {
                ConnectionError::TimedOut => ErrorKind::TimedOut,
                ConnectionError::ConnectionRefused => ErrorKind::ConnectionRefused,
                _ => ErrorKind::ConnectionReset,
            }
            .into()),
            _ => Ok(None),
        }
    }

    pub fn deadline(&self) -> Option<Duration> {
        let next = self.tcp.poll_send_at().map(|t| t.0);
        if matches!(self.tcp, Tcp::TimeWait(_) | Tcp::Closed(_)) {
            next
        } else {
            Some(self.expires.min(next.unwrap_or(self.expires)))
        }
    }

    pub fn write(&mut self, data: &[u8]) -> usize {
        if !matches!(self.tcp, Tcp::Established(_) | Tcp::CloseWait(_)) {
            return 0;
        }
        let Some(buf) = self.tcp.buffers_mut().into_send_buffer() else {
            return 0;
        };
        let n = buf.write_at(0, &data);
        buf.make_readable(n, false);
        n
    }

    pub fn queued(&mut self) -> usize {
        self.tcp
            .buffers_mut()
            .into_send_buffer()
            .map_or(0, |b| b.len)
    }

    /// Drain contiguous, in-order data without copying it to a second buffer.
    pub fn read(&mut self, now: Duration, consume: impl FnMut(&[u8])) -> usize {
        let n = if let Some(buf) = self.tcp.buffers_mut().into_receive_buffer() {
            buf.read(consume)
        } else {
            Arc::get_mut(&mut self.tail)
                .and_then(|t| t.take())
                .map_or(0, |mut buf| buf.read(consume))
        };
        if n != 0 {
            self.expires = now + TIMEOUT;
            if let Some(ack) = self.tcp.poll_receive_data_dequeued(Time(now)) {
                self.pending = self.wire.encode(ack.into_empty::<&[u8]>());
            }
        }
        n
    }

    pub fn close(&mut self, now: Duration) {
        if matches!(self.tcp, Tcp::Established(_) | Tcp::CloseWait(_)) {
            let _ = self.tcp.close(
                &self.counters.refs(),
                CloseReason::Close { now: Time(now) },
                &self.options,
            );
        }
    }
}
