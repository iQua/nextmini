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
#[cfg(test)]
pub(crate) mod wireguard;
