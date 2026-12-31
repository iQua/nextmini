use std::io::{self, ErrorKind};
use std::net::{SocketAddr, UdpSocket};
#[cfg(unix)]
use std::os::fd::AsRawFd;

use bytes::BytesMut;
use gotatun_packet::Packet;
#[cfg(target_os = "linux")]
use tokio::io::{Interest, unix::AsyncFd};
use tracing::warn;

use crate::node::network::raise_receive_buffer;

type Datagram = (SocketAddr, Packet);
const SLOTS: usize = 8;
const MAX: usize = u16::MAX as usize;
/// The most segments in one message. A receiver refuses more.
const SEGMENTS: usize = 64;
/// Datagrams per system call. Two full messages of 1,312-byte segments fit.
const BATCH: usize = 2 * SEGMENTS;

pub(super) struct Socket {
    #[cfg(target_os = "linux")]
    io: AsyncFd<UdpSocket>,
    #[cfg(not(target_os = "linux"))]
    io: tokio::net::UdpSocket,
}

impl Socket {
    pub fn new(udp: UdpSocket) -> io::Result<Self> {
        Self::with_buffer_size(udp, 7 << 20)
    }

    pub(super) fn with_buffer_size(udp: UdpSocket, size: usize) -> io::Result<Self> {
        udp.set_nonblocking(true)?;
        raise_receive_buffer(&udp, size)?;
        let sock = socket2::SockRef::from(&udp);
        if let Err(error) = sock.set_send_buffer_size(size) {
            warn!(size, %error, "Failed to set WireGuard send buffer size");
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            #[cfg(target_os = "linux")]
            let (v4, v6, flag) = (
                libc::IP_MTU_DISCOVER,
                libc::IPV6_MTU_DISCOVER,
                libc::IP_PMTUDISC_DO,
            );
            #[cfg(target_os = "macos")]
            let (v4, v6, flag) = (libc::IP_DONTFRAG, libc::IPV6_DONTFRAG, 1i32);
            let (level, opt) = match udp.local_addr()? {
                SocketAddr::V4(_) => (libc::IPPROTO_IP, v4),
                SocketAddr::V6(_) => (libc::IPPROTO_IPV6, v6),
            };
            // SAFETY: both options take one native integer.
            if unsafe { libc::setsockopt(udp.as_raw_fd(), level, opt, (&raw const flag).cast(), 4) }
                < 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        #[cfg(target_os = "linux")]
        let io = {
            s2n_quic_platform::syscall::configure_gro(&sock);
            // SAFETY: the owned socket keeps its descriptor until deregistration.
            unsafe { AsyncFd::register(udp)? }
        };
        #[cfg(not(target_os = "linux"))]
        let io = tokio::net::UdpSocket::from_std(udp)?;
        Ok(Self { io })
    }

    // The owner can select reads and writes together and reuse buffers across sockets.
    pub async fn receive(
        &self,
        buffers: &mut [BytesMut; SLOTS],
        mut deliver: impl FnMut(SocketAddr, Packet),
    ) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        self.io.readable().await?.retain_ready();
        #[cfg(not(target_os = "linux"))]
        self.io.readable().await?;
        // One recheck after a full batch, then give writes and timers a turn.
        for _ in 0..2 {
            #[cfg(target_os = "linux")]
            let result = self.io.try_io(Interest::READABLE, |s| {
                linux::recv(s, buffers, &mut deliver)
            });
            #[cfg(not(target_os = "linux"))]
            let result = buffers.iter_mut().try_fold(0, |n, b| {
                b.reserve(MAX);
                let (_, addr) = self.io.try_recv_buf_from(b)?;
                deliver(addr, take(b, usize::MAX, false));
                Ok::<_, io::Error>(n + 1)
            });
            match result {
                Ok(SLOTS) => continue,
                Ok(_) => break,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub async fn writable(&self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        self.io.writable().await?.retain_ready();
        #[cfg(not(target_os = "linux"))]
        self.io.writable().await?;
        Ok(())
    }

    pub async fn send(
        &self,
        batch: &[Datagram],
        done: impl FnMut(io::Result<()>),
    ) -> io::Result<usize> {
        self.writable().await?;
        #[cfg(target_os = "linux")]
        let send = |p: &[Datagram]| self.io.try_io(Interest::WRITABLE, |s| linux::send(s, p));
        #[cfg(not(target_os = "linux"))]
        let send = |p: &[Datagram]| self.io.try_send_to(&p[0].1, p[0].0).map(|_| 1);
        Ok(flush(&batch[..batch.len().min(BATCH)], send, done))
    }
}

/// A slice keeps the whole buffer alive, so a queue of small datagrams needs copies.
fn take(buffer: &mut BytesMut, size: usize, share: bool) -> Packet {
    let size = size.min(buffer.len());
    if share {
        return Packet::from_bytes(buffer.split_to(size));
    }
    let packet = Packet::copy_from(&buffer[..size]);
    bytes::Buf::advance(buffer, size);
    packet
}

/// Return only the consumed prefix. The caller retains blocked work on its own link.
pub(super) fn flush(
    batch: &[Datagram],
    mut send: impl FnMut(&[Datagram]) -> io::Result<usize>,
    mut done: impl FnMut(io::Result<()>),
) -> usize {
    let mut used = 0;
    let mut single = false;
    while used < batch.len() {
        let end = if single { used + 1 } else { batch.len() };
        match send(&batch[used..end]) {
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => break,
            Err(_) if end > used + 1 => {
                single = true;
                continue;
            }
            Err(error) => {
                done(Err(error));
                used += 1;
            }
            Ok(0) => {
                done(Err(ErrorKind::WriteZero.into()));
                used += 1;
            }
            Ok(n) => {
                (0..n).for_each(|_| done(Ok(())));
                used += n;
            }
        }
        single = false;
    }
    used
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use libc::{MSG_DONTWAIT, iovec, mmsghdr, recvmmsg, sendmmsg, sockaddr_in6};
    use nix::errno::Errno;
    use s2n_quic_platform::message::{Message, cmsg, msg::Ext};
    use std::ptr::null_mut;

    struct Headers {
        messages: [mmsghdr; SLOTS],
        names: [sockaddr_in6; SLOTS],
        control: [cmsg::Storage<{ cmsg::MAX_LEN }>; SLOTS],
        vectors: [iovec; BATCH],
    }

    impl Headers {
        fn new() -> Self {
            // SAFETY: only integers, raw pointers and aligned byte arrays. Rebuild
            // each call since the kernel overwrites address and control lengths.
            unsafe { std::mem::zeroed() }
        }

        fn prepare(&mut self) {
            for (i, m) in self.messages.iter_mut().enumerate() {
                m.msg_hdr.msg_name = (&raw mut self.names[i]).cast();
                m.msg_hdr.msg_control = (&raw mut self.control[i]).cast();
            }
        }
    }

    pub(super) fn recv(
        s: &UdpSocket,
        buffers: &mut [BytesMut; SLOTS],
        deliver: &mut impl FnMut(SocketAddr, Packet),
    ) -> io::Result<usize> {
        let mut batch = Headers::new();
        batch.prepare();
        for (i, buf) in buffers.iter_mut().enumerate() {
            buf.reserve(MAX);
            batch.vectors[i] = iovec {
                iov_base: buf.as_mut_ptr().cast(),
                iov_len: MAX,
            };
            let h = &mut batch.messages[i].msg_hdr;
            h.msg_iov = &raw mut batch.vectors[i];
            h.msg_iovlen = 1;
            h.msg_namelen = size_of::<sockaddr_in6>() as _;
            h.msg_controllen = cmsg::MAX_LEN as _;
        }
        let ptr = batch.messages.as_mut_ptr();
        // SAFETY: all slots point to distinct, live buffers with MAX writable bytes.
        let n = Errno::result(unsafe {
            recvmmsg(
                s.as_raw_fd(),
                ptr,
                SLOTS as _,
                MSG_DONTWAIT as _,
                null_mut(),
            )
        })? as usize;
        for (m, buf) in batch.messages[..n].iter().zip(buffers) {
            if m.msg_hdr.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
                continue;
            }
            let Some((h, aux)) = m.msg_hdr.header() else {
                continue;
            };
            let len = m.msg_len as usize;
            let unit = match aux.segment_size {
                0 => len,
                size => size as usize,
            };
            if unit == 0 || unit > len || len > unit * SEGMENTS {
                continue;
            }
            // SAFETY: truncation was rejected, so exactly len bytes are initialized.
            unsafe { buf.set_len(len) }
            let share = len > MAX / 8;
            while !buf.is_empty() {
                deliver(h.path.remote_address.0.into(), take(buf, unit, share));
            }
        }
        Ok(n)
    }

    pub(super) fn send(s: &UdpSocket, packets: &[Datagram]) -> io::Result<usize> {
        let mut h = Headers::new();
        h.prepare();
        for (v, (_, p)) in h.vectors.iter_mut().zip(packets) {
            v.iov_base = p.as_ptr().cast_mut().cast();
            v.iov_len = p.len();
        }
        // Borrow the vectors once so later slots cannot invalidate earlier pointers.
        let vectors = h.vectors[..packets.len()].as_mut_ptr();
        let mut counts = [0; SLOTS];
        let (mut pos, mut slots) = (0, 0);
        while pos < packets.len() && slots < SLOTS {
            let (to, first) = &packets[pos];
            let size = first.len();
            let count = if size > 0 && mmsghdr::SUPPORTS_GSO {
                packets[pos..]
                    .iter()
                    .take(SEGMENTS.min(65507 / size))
                    .take_while(|(a, p)| a == to && p.len() == size)
                    .count()
                    .max(1)
            } else {
                1
            };
            let msg = &mut h.messages[slots].msg_hdr;
            msg.msg_iov = vectors.wrapping_add(pos);
            msg.msg_iovlen = count as _;
            msg.set_remote_address(&(*to).into());
            if count > 1 {
                msg.set_segment_size(size);
            }
            counts[slots] = count;
            slots += 1;
            pos += count;
        }
        let ptr = h.messages.as_mut_ptr();
        // SAFETY: the kernel reads only live packet slices and writes the sent lengths.
        let n =
            Errno::result(unsafe { sendmmsg(s.as_raw_fd(), ptr, slots as _, MSG_DONTWAIT as _) })?
                as usize;
        Ok(counts[..n].iter().sum())
    }
}
