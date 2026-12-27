//! Link ports belong on a trusted network. QUIC encrypts a stream, but the
//! scoped handshake trusts the node ID supplied by the peer on every transport.
//! TCP max also accepts unauthenticated SOCKS requests.
//!
//! TCP retries the initial dial indefinitely, QUIC tries ten times, and UDP
//! sends one handshake datagram. Closing an established link stops its
//! scheduler without redialing. A link that a newer one replaces stops sending
//! but receives until the peer closes it. Max mode requires TCP and retains flow
//! entries after disconnects. A stalled max-mode dial can delay other flows.

pub(crate) mod framing;
pub mod interface;
mod listener;
pub mod quic;
pub mod scope;
pub mod tcp;
pub mod tcp_max;
pub mod udp;

#[cfg(test)]
mod tests;
