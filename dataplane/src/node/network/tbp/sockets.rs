//! Socket options of tree backpressure connections.

use std::io;
use std::net::SocketAddr;

use socket2::SockRef;
use tokio::net::TcpStream;
#[cfg(target_os = "linux")]
use tracing::info;
use tracing::{debug, warn};

use crate::node::NodeId;
use crate::node::config::TcpEdgeTuningConfig;
use crate::node::network::scope::TransportScope;

/// `IP_TOS` of control sockets: DSCP CS6 (`48 << 2`), matched by `dsfield 0xc0 0xfc` filters.
const CONTROL_SOCKET_TOS: u32 = 0xC0;

/// Applies the options of one side of a connection, before it carries its first frame.
pub(super) fn configure(
    stream: &TcpStream,
    scope: TransportScope,
    tuning: &TcpEdgeTuningConfig,
    remote_node_id: NodeId,
) -> io::Result<()> {
    if scope == TransportScope::TbpControl {
        return configure_control(stream, remote_node_id);
    }
    stream.set_nodelay(true)?;
    configure_data(stream, tuning, remote_node_id)
}

/// Sets `TCP_NODELAY` and `IP_TOS = 0xC0` (DSCP CS6) on a `Control` socket.
fn configure_control(stream: &TcpStream, remote_node_id: NodeId) -> io::Result<()> {
    stream.set_nodelay(true)?;

    match stream.local_addr()? {
        SocketAddr::V4(_) => SockRef::from(stream).set_tos_v4(CONTROL_SOCKET_TOS)?,
        SocketAddr::V6(_) => {
            warn!(
                remote_node_id,
                "Control socket uses IPv6; IP_TOS (DSCP CS6) marking is skipped."
            );
            return Ok(());
        }
    }

    debug!(
        remote_node_id,
        tos = CONTROL_SOCKET_TOS,
        "Configured control TCP socket (TCP_NODELAY, DSCP CS6)."
    );
    Ok(())
}

/// Applies `TcpEdgeTuningConfig` to a data socket (Linux).
///
/// Sets `TCP_CONGESTION` and verifies it by reading it back; a mismatch is a hard error when
/// `require_congestion_control` is set and a warning otherwise. Then applies `TCP_NOTSENT_LOWAT`
/// and the optional `SO_SNDBUF` ceiling.
#[cfg(target_os = "linux")]
fn configure_data(
    stream: &TcpStream,
    tuning: &TcpEdgeTuningConfig,
    remote_node_id: NodeId,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let fd = stream.as_raw_fd();
    let peer = format!("data TCP socket to node {remote_node_id}");

    if let Some(actual) = linux_sockopt::apply_congestion_control(fd, tuning, &peer)? {
        info!(
            remote_node_id,
            congestion_control = %actual,
            "Verified data TCP congestion control."
        );
    }

    if tuning.notsent_lowat_bytes > 0 {
        let lowat = libc::c_int::try_from(tuning.notsent_lowat_bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "tcp_edge_tuning.notsent_lowat_bytes exceeds i32::MAX",
            )
        })?;
        linux_sockopt::set_int(fd, libc::IPPROTO_TCP, libc::TCP_NOTSENT_LOWAT, lowat)?;
    }

    if let Some(sndbuf_bytes) = tuning.sndbuf_bytes {
        let sndbuf = libc::c_int::try_from(sndbuf_bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "tcp_edge_tuning.sndbuf_bytes exceeds i32::MAX",
            )
        })?;
        linux_sockopt::set_int(fd, libc::SOL_SOCKET, libc::SO_SNDBUF, sndbuf)?;
        // the kernel doubles the request and clamps it to net.core.wmem_max
        let effective = linux_sockopt::get_int(fd, libc::SOL_SOCKET, libc::SO_SNDBUF)?;
        info!(
            remote_node_id,
            requested_sndbuf_bytes = sndbuf_bytes,
            effective_sndbuf_bytes = effective,
            "Applied data TCP send buffer ceiling."
        );
    }

    debug!(
        remote_node_id,
        notsent_lowat_bytes = tuning.notsent_lowat_bytes,
        "Configured data TCP socket."
    );
    Ok(())
}

/// Startup fail-fast check: when TBP requires a congestion control, verifies once on a probe
/// socket that it can be set and read back (Linux only), so a missing `tcp_bbr` module stops
/// the node at startup instead of on the first data connection.
#[cfg(target_os = "linux")]
pub fn verify_required_congestion_control(tuning: &TcpEdgeTuningConfig) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    if !tuning.require_congestion_control || tuning.requested_congestion_control().is_none() {
        return Ok(());
    }

    let probe = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    if let Some(actual) =
        linux_sockopt::apply_congestion_control(probe.as_raw_fd(), tuning, "startup probe socket")?
    {
        info!(congestion_control = %actual, "Required TCP congestion control is available.");
    }
    Ok(())
}

/// The required congestion control can only be verified on Linux.
#[cfg(not(target_os = "linux"))]
pub fn verify_required_congestion_control(_tuning: &TcpEdgeTuningConfig) -> io::Result<()> {
    Ok(())
}

/// TCP edge tuning relies on Linux-only socket options; other platforms keep their defaults.
#[cfg(not(target_os = "linux"))]
fn configure_data(
    _stream: &TcpStream,
    _tuning: &TcpEdgeTuningConfig,
    _remote_node_id: NodeId,
) -> io::Result<()> {
    static WARN_ONCE: std::sync::Once = std::sync::Once::new();
    WARN_ONCE.call_once(|| {
        warn!(
            "TCP edge tuning (TCP_CONGESTION, TCP_NOTSENT_LOWAT, SO_SNDBUF) is only applied on \
             Linux; data sockets keep the platform defaults."
        );
    });
    Ok(())
}

#[cfg(target_os = "linux")]
mod linux_sockopt {
    use std::io;
    use std::os::fd::RawFd;

    use tracing::warn;

    use crate::node::config::TcpEdgeTuningConfig;

    /// Kernel `TCP_CA_NAME_MAX`, including the trailing NUL.
    const TCP_CA_NAME_MAX: usize = 16;

    pub(super) fn set_tcp_congestion(fd: RawFd, name: &str) -> io::Result<()> {
        // SAFETY: `fd` is an open socket borrowed from a live `TcpStream`, and `name` stays valid
        // for the duration of the call; the kernel copies at most `optlen` bytes.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_CONGESTION,
                name.as_ptr().cast::<libc::c_void>(),
                name.len() as libc::socklen_t,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn tcp_congestion(fd: RawFd) -> io::Result<String> {
        let mut buf = [0u8; TCP_CA_NAME_MAX];
        let mut len = buf.len() as libc::socklen_t;
        // SAFETY: `buf` is writable for `len` bytes and `len` points to a valid `socklen_t`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_CONGESTION,
                buf.as_mut_ptr().cast::<libc::c_void>(),
                &mut len,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let name = &buf[..(len as usize).min(buf.len())];
        let end = name.iter().position(|&b| b == 0).unwrap_or(name.len());
        Ok(String::from_utf8_lossy(&name[..end]).into_owned())
    }

    /// Sets the requested congestion control and verifies it by reading it back. Returns the
    /// verified name, or `None` when no congestion control is requested. A mismatch is an error
    /// when `require_congestion_control` is set and a warning otherwise.
    pub(super) fn apply_congestion_control(
        fd: RawFd,
        tuning: &TcpEdgeTuningConfig,
        context: &str,
    ) -> io::Result<Option<String>> {
        let Some(requested) = tuning.requested_congestion_control() else {
            return Ok(None);
        };

        let set_result = set_tcp_congestion(fd, requested);
        let verified = tcp_congestion(fd);
        if let Ok(actual) = &verified
            && actual == requested
        {
            return Ok(Some(actual.clone()));
        }

        let actual = match &verified {
            Ok(actual) => actual.clone(),
            Err(e) => format!("<unreadable: {e}>"),
        };
        let set_detail = match &set_result {
            Ok(()) => "setsockopt succeeded".to_string(),
            Err(e) => format!("setsockopt failed: {e}"),
        };
        if tuning.require_congestion_control {
            return Err(io::Error::other(format!(
                "{context} uses TCP congestion control {actual:?} instead of the required \
                 {requested:?} ({set_detail}); load it (e.g. `modprobe tcp_{requested}`), allow \
                 it in net.ipv4.tcp_allowed_congestion_control, or set \
                 tcp_edge_tuning.require_congestion_control = false"
            )));
        }
        warn!(
            context,
            requested,
            actual = %actual,
            detail = %set_detail,
            "TCP congestion control mismatch; continuing because require_congestion_control is \
             false."
        );
        Ok(None)
    }

    pub(super) fn get_int(fd: RawFd, level: libc::c_int, name: libc::c_int) -> io::Result<i32> {
        let mut value: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `value` is writable for `len` bytes and `len` points to a valid `socklen_t`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                level,
                name,
                (&mut value as *mut libc::c_int).cast::<libc::c_void>(),
                &mut len,
            )
        };
        if rc == 0 {
            Ok(value)
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn set_int(
        fd: RawFd,
        level: libc::c_int,
        name: libc::c_int,
        value: libc::c_int,
    ) -> io::Result<()> {
        // SAFETY: `value` is a live `c_int` and `optlen` matches its size.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                level,
                name,
                (&value as *const libc::c_int).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}
