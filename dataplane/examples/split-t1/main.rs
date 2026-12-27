//! Fixed-route split TCP experiment. See docs/content/docs/devel/testbed.md.

use std::io::{self, Error, ErrorKind};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::Path;
use std::time::Duration;

use clap::{Parser, Subcommand};
use nextmini::node::network::quic::socket_io;
use nextmini::node::network::tcp_max::TcpMaxServer;
use nextmini::node::{FlowId, FlowIdExt};
use s2n_quic::provider::{congestion_controller::Bbr, limits::Limits};
use s2n_quic::stream::{BidirectionalStream, ReceiveStream, SendStream};
use s2n_quic::{Client, Connection, Server, client::Connect};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{info, warn};

#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const HANDSHAKE: Duration = Duration::from_secs(5);
const MAX_FLOWS: usize = 64;
const WINDOW: u32 = 1024 * 1024;
const BUFFER: usize = 64 * 1024;
const VERSION: u8 = 7;

#[derive(Parser)]
struct Trial {
    /// The one server IP reachable through this chain.
    #[arg(long)]
    target: Ipv4Addr,
    #[command(subcommand)]
    role: Role,
}

#[derive(Subcommand)]
enum Role {
    /// The application's local SOCKS5 listener.
    Entry {
        next: SocketAddrV4,
        /// Obtain the destination from the Linux testbed's NAT rule.
        #[cfg_attr(target_os = "linux", arg(long))]
        #[cfg_attr(not(target_os = "linux"), arg(skip))]
        redirect: bool,
    },
    /// Only the last hop dials the server.
    Hop {
        bind: SocketAddrV4,
        peer: Ipv4Addr,
        next: Option<SocketAddrV4>,
    },
}

fn limits() -> Result<Limits> {
    Ok(Limits::default()
        .with_max_send_buffer_size(WINDOW)?
        .with_bidirectional_local_data_window(WINDOW.into())?
        .with_bidirectional_remote_data_window(WINDOW.into())?
        .with_data_window(16 * u64::from(WINDOW))?
        .with_max_open_remote_bidirectional_streams(MAX_FLOWS as u64)?
        .with_max_open_remote_unidirectional_streams(0)?
        .with_max_keep_alive_period(Duration::from_secs(1))?
        .with_max_idle_timeout(Duration::from_secs(5))?)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_ansi(false).init();
    let Trial { target, role } = Trial::parse();
    match role {
        Role::Entry { next, redirect } => {
            let link = connect(next).await?;
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            info!("Listening on {}", listener.local_addr()?);
            let mut flows = JoinSet::new();
            loop {
                let (tcp, peer) = listener.accept().await?;
                // A rejected connection must reset even if its task never starts.
                if let Err(error) = configure(&tcp) {
                    warn!(%peer, %error, "Cannot configure split socket");
                    continue;
                }
                spawn(&mut flows, peer, entry(tcp, target, link.clone(), redirect));
            }
        }
        Role::Hop { bind, peer, next } => {
            let link = match next {
                Some(addr) => Some(connect(addr).await?),
                None => None,
            };
            let mut server = Server::builder()
                .with_tls((Path::new("server_cert.pem"), Path::new("server_key.pem")))?
                .with_io(socket_io(bind.into())?)?
                .with_congestion_controller(Bbr::default())?
                .with_limits(limits()?)?
                .start()?;
            info!("Listening on {}", server.local_addr()?);
            let mut connections = JoinSet::new();
            while let Some(conn) = server.accept().await {
                if conn.remote_addr().is_ok_and(|addr| addr.ip() == peer) {
                    spawn(&mut connections, peer, accept(conn, target, link.clone()));
                } else {
                    conn.close(1u8.into());
                }
            }
            Err("QUIC listener stopped".into())
        }
    }
}

fn spawn(
    tasks: &mut JoinSet<()>,
    peer: impl std::fmt::Display + Send + 'static,
    run: impl Future<Output = io::Result<()>> + Send + 'static,
) {
    while let Some(result) = tasks.try_join_next() {
        if let Err(error) = result {
            warn!(%peer, %error, "Task failed");
        }
    }
    if tasks.len() < MAX_FLOWS {
        tasks.spawn(async move {
            if let Err(error) = run.await {
                warn!(%peer, %error, "Split connection failed");
            }
        });
    }
}

/// This task owns the outgoing connection. Each caller gets a stream, never the link.
type Link = mpsc::Sender<oneshot::Sender<Pipe>>;

async fn connect(addr: SocketAddrV4) -> Result<Link> {
    let client = Client::builder()
        .with_tls(Path::new("server_cert.pem"))?
        .with_io(socket_io(([0, 0, 0, 0], 0).into())?)?
        .with_congestion_controller(Bbr::default())?
        .with_limits(limits()?)?
        .start()?;
    let mut connection = client
        .connect(Connect::new(SocketAddr::V4(addr)).with_server_name("Nextmini"))
        .await?;
    connection.keep_alive(true)?;
    let (sender, mut requests) = mpsc::channel::<oneshot::Sender<Pipe>>(MAX_FLOWS);
    tokio::spawn(async move {
        let (mut out, mut incoming) = connection.split();
        tokio::select! {
            _ = incoming.accept() => {}
            _ = async {
                while let Some(reply) = requests.recv().await {
                    let Ok(stream) = out.open_bidirectional_stream().await else { break };
                    let _ = reply.send(Pipe::new(stream));
                }
            } => {}
        }
        warn!(%addr, "Outgoing link closed");
    });
    Ok(sender)
}

/// Dropping a QUIC sender normally sends FIN, even when the task was cancelled.
struct Pipe {
    read: ReceiveStream,
    write: SendStream,
    complete: bool,
}

impl Pipe {
    fn new(stream: BidirectionalStream) -> Self {
        let (read, write) = stream.split();
        Self {
            read,
            write,
            complete: false,
        }
    }

    async fn open(next: &Link, id: FlowId) -> io::Result<(Self, u8)> {
        let (reply, stream) = oneshot::channel();
        next.send(reply)
            .await
            .map_err(|_| ErrorKind::NotConnected)?;
        let mut pipe = stream.await.map_err(|_| ErrorKind::ConnectionReset)?;
        let mut request = [VERSION; 17];
        request[1..].copy_from_slice(&id.to_be_bytes());
        pipe.write.write_all(&request).await?;
        let code = pipe.read.read_u8().await?;
        if code != 0 {
            pipe.write.shutdown().await?;
            pipe.complete = true;
        }
        Ok((pipe, code))
    }

    async fn reply(&mut self, code: u8) -> io::Result<()> {
        self.write.write_u8(code).await?;
        if code != 0 {
            self.write.shutdown().await?;
            self.complete = true;
        }
        Ok(())
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        if !self.complete {
            let _ = self.write.reset(1u8.into());
            let _ = self.read.stop_sending(1u8.into());
        }
    }
}

fn destination(id: FlowId, target: Ipv4Addr) -> io::Result<SocketAddrV4> {
    if id.dst_ip() != target || id.dst_port() == 0 || id as u32 != 0 {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(SocketAddrV4::new(target, id.dst_port()))
}

/// Only clear abortive close once both directions finished or SOCKS reported a refusal.
fn configure(tcp: &TcpStream) -> io::Result<()> {
    let socket = SockRef::from(tcp);
    socket.set_linger(Some(Duration::ZERO))?;
    socket.set_recv_buffer_size(256 * 1024)?;
    socket.set_send_buffer_size(256 * 1024)?;
    tcp.set_nodelay(true)
}

async fn request(tcp: &mut TcpStream, redirect: bool) -> io::Result<FlowId> {
    if !redirect {
        if tcp.read_u8().await? != 5 {
            return Err(ErrorKind::InvalidData.into());
        }
        return TcpMaxServer::read_socks5_request(tcp).await;
    }
    #[cfg(target_os = "linux")]
    {
        use nextmini::node::packet::Packet;
        let SocketAddr::V4(peer) = tcp.peer_addr()? else {
            return Err(ErrorKind::Unsupported.into());
        };
        let dst = SockRef::from(&*tcp)
            .original_dst_v4()?
            .as_socket_ipv4()
            .ok_or(ErrorKind::InvalidData)?;
        Ok(Packet::flow_id_from_parts(
            *peer.ip(),
            peer.port(),
            *dst.ip(),
            dst.port(),
        ))
    }
    #[cfg(not(target_os = "linux"))]
    Err(ErrorKind::Unsupported.into())
}

async fn entry(mut tcp: TcpStream, target: Ipv4Addr, next: Link, redirect: bool) -> io::Result<()> {
    let handshake = async {
        let id = request(&mut tcp, redirect).await?;
        let (pipe, code) = if destination(id, target).is_ok() {
            let (pipe, code) = Pipe::open(&next, id).await?;
            (Some(pipe), code)
        } else {
            (None, 2)
        };
        if !redirect {
            TcpMaxServer::reply_socks5(&mut tcp, code).await?;
        } else if code != 0 {
            // The application's connect() has already returned. Only a reset is visible now.
            return Err(ErrorKind::ConnectionRefused.into());
        }
        Ok::<_, Error>((id, pipe.filter(|_| code == 0)))
    };
    if let (id, Some(mut pipe)) = timeout(HANDSHAKE, handshake).await?? {
        let (mut read, mut write) = tcp.split();
        tokio::select! {
            result = bridge(id, &mut read, &mut write, &mut pipe.read, &mut pipe.write) => result?,
            _ = next.closed() => return Err(ErrorKind::ConnectionReset.into()),
        }
        pipe.complete = true;
    }
    SockRef::from(&tcp).set_linger(None)
}

async fn accept(mut conn: Connection, target: Ipv4Addr, next: Option<Link>) -> io::Result<()> {
    conn.keep_alive(true)?;
    let mut streams = JoinSet::new();
    while let Some(stream) = conn.accept_bidirectional_stream().await? {
        spawn(
            &mut streams,
            conn.id(),
            hop(Pipe::new(stream), target, next.clone()),
        );
    }
    Ok(())
}

async fn hop(mut incoming: Pipe, target: Ipv4Addr, next: Option<Link>) -> io::Result<()> {
    let id = timeout(HANDSHAKE, async {
        if incoming.read.read_u8().await? != VERSION {
            return Err(ErrorKind::InvalidData.into());
        }
        incoming.read.read_u128().await
    })
    .await??;
    let addr = destination(id, target)?;
    if let Some(next) = next {
        let (mut outgoing, code) = timeout(HANDSHAKE, Pipe::open(&next, id)).await??;
        incoming.reply(code).await?;
        if code == 0 {
            tokio::select! {
                result = bridge(id, &mut incoming.read, &mut incoming.write, &mut outgoing.read, &mut outgoing.write) => result?,
                _ = next.closed() => return Err(ErrorKind::ConnectionReset.into()),
            }
            outgoing.complete = true;
        }
    } else {
        let mut tcp = match timeout(HANDSHAKE, TcpStream::connect(addr)).await {
            Ok(Ok(tcp)) => tcp,
            Ok(Err(e)) if e.kind() == ErrorKind::ConnectionRefused => {
                return incoming.reply(5).await;
            }
            _ => return incoming.reply(1).await,
        };
        configure(&tcp)?;
        incoming.reply(0).await?;
        let (mut read, mut write) = tcp.split();
        bridge(
            id,
            &mut incoming.read,
            &mut incoming.write,
            &mut read,
            &mut write,
        )
        .await?;
        SockRef::from(&tcp).set_linger(None)?;
    }
    incoming.complete = true;
    Ok(())
}

#[derive(Default)]
struct Counts {
    read: u64,
    written: u64,
}

async fn pump(
    from: &mut (impl AsyncRead + Unpin),
    to: &mut (impl AsyncWrite + Unpin),
    counts: &mut Counts,
) -> io::Result<()> {
    let mut buf = vec![0; BUFFER];
    loop {
        tokio::task::consume_budget().await;
        let n = from.read(&mut buf).await?;
        if n == 0 {
            return to.shutdown().await;
        }
        counts.read += n as u64;
        let mut remaining = &buf[..n];
        while !remaining.is_empty() {
            let sent = to.write(remaining).await?;
            if sent == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            counts.written += sent as u64;
            remaining = &remaining[sent..];
        }
    }
}

/// One task owns both directions. A FIN ends only its pump, an error cancels both.
async fn bridge(
    flow_id: FlowId,
    a_read: &mut (impl AsyncRead + Unpin),
    a_write: &mut (impl AsyncWrite + Unpin),
    b_read: &mut (impl AsyncRead + Unpin),
    b_write: &mut (impl AsyncWrite + Unpin),
) -> io::Result<()> {
    let mut up = Counts::default();
    let mut down = Counts::default();
    let result = tokio::try_join!(
        pump(a_read, b_write, &mut up),
        pump(b_read, a_write, &mut down)
    );
    info!(%flow_id, read = up.read, written = up.written, reply = down.written, ok = result.is_ok(), "Split flow ended");
    result.map(|_| ())
}
