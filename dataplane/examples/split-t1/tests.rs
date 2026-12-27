use std::net::{Ipv4Addr, SocketAddrV4};

use futures_util::FutureExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

use super::*;

#[tokio::test]
async fn a_blocked_writer_stops_the_reader_after_one_buffer() {
    let (mut source, mut input) = duplex(2 * BUFFER);
    let (mut output, mut sink) = duplex(BUFFER / 2);
    source.write_all(&vec![7; 2 * BUFFER]).await.unwrap();
    let mut counts = Counts::default();
    let mut transfer = std::pin::pin!(pump(&mut input, &mut output, &mut counts));
    assert!((&mut transfer).now_or_never().is_none());
    assert_eq!(source.write(&vec![9; 2 * BUFFER]).await.unwrap(), BUFFER);
    source.shutdown().await.unwrap();
    let mut received = Vec::new();
    let (result, drain) = tokio::join!(transfer, sink.read_to_end(&mut received));
    result.unwrap();
    assert_eq!(drain.unwrap(), 3 * BUFFER);
    assert_eq!(received[..2 * BUFFER], vec![7; 2 * BUFFER]);
    assert_eq!(received[2 * BUFFER..], vec![9; BUFFER]);
}

#[tokio::test]
async fn fin_in_one_direction_still_allows_a_response_in_the_other() {
    let (mut app_send, mut a_read) = duplex(16);
    let (mut app_receive, mut a_write) = duplex(16);
    let (mut server_send, mut b_read) = duplex(16);
    let (mut server_receive, mut b_write) = duplex(16);
    let forward = bridge(1, &mut a_read, &mut a_write, &mut b_read, &mut b_write);
    let exchange = async {
        app_send.write_all(b"request").await.unwrap();
        app_send.shutdown().await.unwrap();
        let mut request = Vec::new();
        server_receive.read_to_end(&mut request).await.unwrap();
        assert_eq!(request, b"request");
        server_send.write_all(b"reply").await.unwrap();
        server_send.shutdown().await.unwrap();
        let mut reply = Vec::new();
        app_receive.read_to_end(&mut reply).await.unwrap();
        assert_eq!(reply, b"reply");
    };
    let (result, ()) = tokio::join!(forward, exchange);
    result.unwrap();
}

#[test]
fn only_the_configured_virtual_destination_is_dialed() {
    let allowed = Ipv4Addr::new(10, 0, 0, 2);
    let request = |ip, port| ((u32::from(ip) as u128) << 64) | ((port as u128) << 32);
    let valid = request(allowed, 12345);
    assert_eq!(
        destination(valid, allowed).unwrap(),
        SocketAddrV4::new(allowed, 12345)
    );
    assert!(destination(request(Ipv4Addr::LOCALHOST, 12345), allowed).is_err());
    assert!(destination(request(allowed, 0), allowed).is_err());
    assert!(destination(valid | 1, allowed).is_err());
}
