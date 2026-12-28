// Socket setup and clock adapted from s2n-quic-platform 0.94.0's Tokio provider.
// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
// See LICENSE-s2n-quic for the license text.

//! s2n-quic's default provider does not expose the Linux UDP segmentation limit.
//! Use its socket tasks and event loop with a larger number of datagrams per send.
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use s2n_quic::provider::io::Provider;
use s2n_quic_core::endpoint::Endpoint;
use s2n_quic_core::inet::SocketAddress;
use s2n_quic_core::io::event_loop::EventLoop;
use s2n_quic_core::path::{MaxMtu, mtu};
use s2n_quic_core::task::cooldown::Cooldown;
use s2n_quic_core::time::{self, Timestamp};
use s2n_quic_platform::features::{Gso, gso::MaxSegments};
use s2n_quic_platform::message::default::{Handle, Message};
use s2n_quic_platform::socket::{io as queues, ring, stats, task};
use s2n_quic_platform::syscall;
use tokio::io::unix::AsyncFd;
use tokio::time::{Instant, Sleep, sleep_until};

use crate::node::home::Home;

pub(super) struct Io(pub std::net::UdpSocket, pub Option<Home>);

// At 1,472 bytes each, 44 datagrams fit in a UDP payload of 65,507 bytes.
const DATAGRAMS_PER_SEND: usize = 44;

fn tx_queue(max_mtu: MaxMtu) -> (queues::tx::Tx<Message>, ring::Consumer<Message>, Gso) {
    // Keep the platform fallback when built without segmentation support.
    let gso = Gso::from(MaxSegments::try_from(DATAGRAMS_PER_SEND).unwrap_or_default());
    let payload = (u32::from(u16::from(max_mtu)) * gso.max_segments() as u32).min(u16::MAX.into());
    // Preserve the library's 128 KiB send ring and power-of-two sizing.
    let slots = (128 * 1024 / payload).next_power_of_two();
    let (free, waiting) = ring::pair(slots, payload);
    let tx = queues::tx::Tx::new(vec![free], gso.clone(), max_mtu);
    (tx, waiting, gso)
}

impl Provider for Io {
    type PathHandle = Handle;
    type Error = io::Error;

    fn start<E: Endpoint<PathHandle = Handle>>(self, mut endpoint: E) -> io::Result<SocketAddress> {
        self.0.set_nonblocking(true)?;
        let address: SocketAddress = self.0.local_addr()?.into();
        let socket: socket2::Socket = self.0.into();
        let mut mtu = mtu::Config::default();
        let max_rx = mtu.max_mtu();
        if !syscall::configure_mtu_disc(&socket) {
            mtu = mtu::Config::MIN;
        }
        let gro = syscall::configure_gro(&socket);
        syscall::configure_pktinfo(&socket);
        syscall::configure_tos(&socket);

        let (stats_sender, stats) = stats::channel();
        let payload = if gro {
            u32::from(u16::MAX)
        } else {
            u16::from(max_rx).into()
        };
        let (filled, received) = ring::pair::<Message>(128, payload);
        // SAFETY: each owned socket keeps the same descriptor until the I/O task drops it.
        let register = |socket: socket2::Socket| unsafe { AsyncFd::register(socket) };
        let receiver = register(socket.try_clone()?)?;
        let sender = register(socket)?;
        tokio::spawn(task::Receiver::new(
            filled,
            receiver,
            None,
            Cooldown::default(),
            stats_sender.clone(),
        ));
        let rx = queues::rx::Rx::new(
            vec![received],
            MaxMtu::try_from(payload as u16).unwrap(),
            address.into(),
        );

        let (tx, waiting, gso) = tx_queue(mtu.max_mtu());
        // The endpoint owns the producer until its last connection drains.
        // Keep the runtime alive until the socket task flushes that ring.
        tokio::spawn(async move {
            let _socket = self.1;
            task::Sender::new(waiting, sender, gso, Cooldown::default(), stats_sender).await;
        });

        endpoint.set_mtu_config(mtu);
        let clock = Clock(Instant::now());
        tokio::spawn(
            EventLoop {
                endpoint,
                clock,
                rx,
                tx,
                cooldown: Cooldown::default(),
                stats,
            }
            .start(address),
        );
        Ok(address)
    }
}

#[derive(Clone, Debug)]
struct Clock(Instant);

impl time::Clock for Clock {
    fn get_time(&self) -> Timestamp {
        // SAFETY: all times come from this one instant.
        unsafe { Timestamp::from_duration(self.0.elapsed()) }
    }
}

impl time::ClockWithTimer for Clock {
    type Timer = Timer;

    fn timer(&self) -> Timer {
        let target = self.0 + Duration::from_secs(1);
        Timer {
            start: self.0,
            target: Some(target),
            sleep: Box::pin(sleep_until(target)),
        }
    }
}

struct Timer {
    start: Instant,
    target: Option<Instant>,
    sleep: Pin<Box<Sleep>>,
}

impl time::clock::Timer for Timer {
    fn poll_ready(&mut self, cx: &mut Context) -> Poll<()> {
        if self.target.is_none() {
            return Poll::Pending;
        }
        ready!(self.sleep.as_mut().poll(cx));
        self.target = None;
        Poll::Ready(())
    }

    fn update(&mut self, timestamp: Timestamp) {
        // SAFETY: all times come from the same instant. Whole milliseconds keep the timer calm.
        let delay = Duration::from_millis(unsafe { timestamp.as_duration() }.as_millis() as u64);
        let target = self.start + delay;
        if self.target != Some(target) {
            self.sleep.as_mut().reset(target);
            self.target = Some(target);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use s2n_quic_core::io::tx::{Queue as _, Tx as _};
    use s2n_quic_core::path::Handle as _;
    use s2n_quic_platform::message::Message as _;

    #[test]
    fn linux_splits_the_45th_datagram_into_a_second_send() {
        let (mut tx, mut waiting, _) = tx_queue(mtu::Config::default().max_mtu());
        let path = Handle::from_remote_address(Default::default());
        tx.queue(|queue| {
            for _ in 0..45 {
                queue.push((path, [0u8; 1200])).unwrap();
            }
        });
        assert_eq!(waiting.acquire(u32::MAX), 2);
        assert_eq!(waiting.data()[0].payload_len(), 44 * 1200);
        assert_eq!(waiting.data()[1].payload_len(), 1200);
    }
}
