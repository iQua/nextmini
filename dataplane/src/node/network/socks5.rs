//! The SOCKS5 proxy accepts unauthenticated IPv4 CONNECT requests.

use std::io::{self, Error, ErrorKind};
use std::net::{Ipv4Addr, SocketAddr};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::node::FlowId;
use crate::node::packet::Packet;

/// The caller decides when to send the CONNECT reply.
pub(super) async fn request(stream: &mut TcpStream) -> io::Result<FlowId> {
    if stream.read_u8().await? != 5 {
        return Err(Error::new(ErrorKind::InvalidData, "Not a SOCKS5 request"));
    }
    let count = stream.read_u8().await? as usize;
    let mut methods = [0; 255];
    stream.read_exact(&mut methods[..count]).await?;
    if !methods[..count].contains(&0) {
        stream.write_all(&[5, 255]).await?;
        return Err(Error::new(
            ErrorKind::NotFound,
            "No supported authentication method",
        ));
    }
    stream.write_all(&[5, 0]).await?;

    let mut header = [0; 4];
    stream.read_exact(&mut header).await?;
    let [version, command, _, address_type] = header;
    if version != 5 {
        stream.write_all(&[5, 255]).await?;
        return Err(Error::new(ErrorKind::NotFound, "Not a SOCKS5 request"));
    }
    if command != 1 {
        reply(stream, 7).await?;
        return Err(Error::new(ErrorKind::NotFound, "Unsupported request type"));
    }
    if address_type != 1 {
        stream.write_all(&[5, 255]).await?;
        return Err(Error::new(ErrorKind::NotFound, "Unsupported address type"));
    }

    let ip = Ipv4Addr::from(stream.read_u32().await?);
    let port = stream.read_u16().await?;
    let SocketAddr::V4(peer) = stream.peer_addr()? else {
        return Err(Error::new(ErrorKind::Unsupported, "IPv6 not supported"));
    };
    Ok(Packet::flow_id_from_parts(
        *peer.ip(),
        peer.port(),
        ip,
        port,
    ))
}

pub(crate) async fn reply(stream: &mut TcpStream, code: u8) -> io::Result<()> {
    stream.write_all(&[5, code, 0, 1, 0, 0, 0, 0, 0, 0]).await
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::{reply, request};
    use crate::node::packet::Packet;

    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        (client, listener.accept().await.unwrap().0)
    }

    #[tokio::test]
    async fn only_the_callers_reply_follows_the_method_selection() {
        for code in [0, 1, 2, 4, 5] {
            let (mut client, mut proxy) = pair().await;
            let port = client.local_addr().unwrap().port();
            client
                .write_all(&[5, 2, 2, 0, 5, 1, 0, 1, 10, 0, 0, 2, 1, 187, 42])
                .await
                .unwrap();
            let id = request(&mut proxy).await.unwrap();
            assert_eq!(
                id,
                Packet::flow_id_from_parts(Ipv4Addr::LOCALHOST, port, [10, 0, 0, 2].into(), 443)
            );
            assert_eq!(proxy.read_u8().await.unwrap(), 42);
            reply(&mut proxy, code).await.unwrap();
            proxy.shutdown().await.unwrap();
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, [5, 0, 5, code, 0, 1, 0, 0, 0, 0, 0, 0]);
        }
    }

    #[tokio::test]
    async fn unsupported_requests_keep_the_max_servers_error_replies() {
        let cases: &[(&[u8], &[u8])] = &[
            (&[4], &[]),
            (&[5, 1, 2], &[5, 255]),
            (&[5, 1, 0, 4, 1, 0, 1], &[5, 0, 5, 255]),
            (
                &[5, 1, 0, 5, 2, 0, 1],
                &[5, 0, 5, 7, 0, 1, 0, 0, 0, 0, 0, 0],
            ),
            (&[5, 1, 0, 5, 1, 0, 3], &[5, 0, 5, 255]),
            (&[5, 1, 0, 5, 1, 0, 4], &[5, 0, 5, 255]),
        ];
        for &(input, expected) in cases {
            let (mut client, mut proxy) = pair().await;
            client.write_all(input).await.unwrap();
            client.shutdown().await.unwrap();
            assert!(request(&mut proxy).await.is_err());
            proxy.shutdown().await.unwrap();
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, expected);
        }
    }
}
