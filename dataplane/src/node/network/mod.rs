//! QUIC verifies the peer certificate and binds the hello to its node ID.
//! TCP and UDP trust the ID supplied by the peer. Keep their ports private.
//! With TCP links, the max port also accepts unauthenticated SOCKS5 requests.
//! With split TCP, every node listens on that port over UDP for a separate QUIC
//! connection between neighbors. Only nodes set to `proxy` serve SOCKS5 over TCP
//! on loopback. The dialer opens one bidirectional stream per flow and the last
//! node returns the result of its TCP connect before the proxy replies.
//!
//! For ordinary links, TCP retries the initial dial indefinitely, QUIC tries ten
//! times, and UDP sends one handshake datagram. Closing an established link stops its
//! scheduler without redialing. A link that a newer one replaces stops sending
//! but receives until the peer closes it. Max mode requires TCP. Each of its flows
//! has a connection of its own, which closes with the flow.
use std::{io, net::UdpSocket};

use tracing::warn;

pub(crate) mod flow_stream;
pub(crate) mod framing;
pub mod hello;
pub mod interface;
mod listener;
#[cfg(target_os = "linux")]
mod own_io;
pub mod quic;
pub(crate) mod socks5;
pub mod tcp;
pub mod tcp_max;
pub mod udp;

#[cfg(test)]
mod tests;
pub(crate) mod wireguard;

/// Leaves a larger buffer alone. A refusal is only logged, because the link works without it.
fn raise_receive_buffer(socket: &UdpSocket, minimum: usize) -> io::Result<()> {
    let options = socket2::SockRef::from(socket);
    if options.recv_buffer_size()? >= minimum {
        return Ok(());
    }

    // A node that may configure the network can exceed the limit for ordinary processes.
    #[cfg(target_os = "linux")]
    let forced = {
        use nix::sys::socket::{setsockopt, sockopt};
        setsockopt(socket, sockopt::RcvBufForce, &minimum).is_ok()
    };
    #[cfg(not(target_os = "linux"))]
    let forced = false;

    let addr = socket.local_addr()?;
    if !forced && let Err(error) = options.set_recv_buffer_size(minimum) {
        warn!(%addr, %error, "Could not set the receive buffer");
    }

    // Linux caps a request without an error, so only the size in use tells.
    let granted = options.recv_buffer_size()?;
    if granted < minimum {
        warn!(
            %addr,
            granted,
            requested = minimum,
            "The host limits the receive buffer. Bursts may be lost and sent again"
        );
    }
    Ok(())
}
