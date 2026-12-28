//! Link ports belong on a trusted network. QUIC encrypts a stream, but the
//! scoped handshake trusts the node ID supplied by the peer on every transport.
//! The max port also accepts unauthenticated SOCKS requests. A node opens it only
//! if the experiment uses max mode or the proxy.
//!
//! TCP retries the initial dial indefinitely, QUIC tries ten times, and UDP
//! sends one handshake datagram. Closing an established link stops its
//! scheduler without redialing. A link that a newer one replaces stops sending
//! but receives until the peer closes it. Max mode requires TCP. Each of its flows
//! has a connection of its own, which closes with the flow.

pub(crate) mod flow_stream;
pub(crate) mod framing;
pub mod interface;
mod listener;
#[cfg(target_os = "linux")]
mod own_io;
pub mod quic;
pub mod scope;
mod socks5;
pub mod tcp;
pub mod tcp_max;
pub mod udp;

#[cfg(test)]
mod tests;
