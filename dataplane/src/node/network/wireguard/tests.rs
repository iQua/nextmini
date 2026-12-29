use super::*;
use mock_instant::thread_local::MockClock;
use tokio::time::timeout;

const LOCAL: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 2);
const REMOTE: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);

fn addr(socket: usize) -> Endpoint {
    (socket, (Ipv4Addr::LOCALHOST, 0).into())
}

fn pair() -> (Peers, Peers) {
    let mut a = Peers::new(StaticSecret::random(), vec![LOCAL], 1280, 100);
    let mut b = Peers::new(StaticSecret::random(), vec![REMOTE], 1280, 100);
    a.install(1, b.public, Some(addr(0)), vec![REMOTE]);
    b.install(1, a.public, Some(addr(0)), vec![LOCAL]);
    (a, b)
}

fn take(result: Option<(NodeId, TunnResult)>) -> Packet {
    let (_, TunnResult::WriteToNetwork(packet)) = result.unwrap() else {
        panic!()
    };
    packet.into()
}

fn tick(peers: &mut Peers) -> Vec<Packet> {
    let mut out = vec![];
    peers.start_turn();
    peers.tick(|_, p| out.push(p));
    out
}

#[test]
fn only_confirmed_sessions_send_and_only_fresh_direct_packets_roam() {
    let (mut a, mut b) = pair();
    let first = tick(&mut a).pop().unwrap();
    let reply = take(b.receive(addr(1), None, first));
    assert_eq!(b.peers[&1].endpoint(), Some(addr(0)));
    let mut ip = [0u8; 21];
    ip[0] = 0x45;
    ip[3] = 21;
    ip[12..16].copy_from_slice(&REMOTE.octets());
    ip[16..20].copy_from_slice(&LOCAL.octets());
    let packet = Packet::copy_from(&ip[..]);
    let packet = b.seal(1, packet).unwrap_err();
    a.start_turn();
    let confirm = take(a.receive(addr(1), None, reply));
    assert_eq!(a.peers[&1].endpoint(), Some(addr(1)));
    assert_eq!(confirm.len(), 32);
    b.receive(addr(2), None, confirm);
    assert_eq!(b.peers[&1].endpoint(), Some(addr(2)));
    for byte in [0, 3, 12, 16] {
        let mut bad = packet.clone();
        bad[byte] ^= 128;
        let wire = b.seal(1, bad).unwrap();
        assert!(a.receive(addr(1), None, wire).is_none());
    }
    let data = b.seal(1, packet).unwrap();
    assert_eq!(data.len(), 64);
    assert!(a.receive(addr(2), Some(2), data.clone()).is_none());
    let (_, TunnResult::WriteToTunnel(plain)) = a.receive(addr(2), Some(1), data.clone()).unwrap()
    else {
        panic!()
    };
    assert_eq!(&plain[..], ip);
    assert!(a.receive(addr(2), None, data).is_none());
    assert_eq!(a.peers[&1].endpoint(), Some(addr(1)));
}

#[test]
fn replacing_a_key_invalidates_pending_responses_at_the_same_address() {
    let (mut a, mut b) = pair();
    let init = tick(&mut a).pop().unwrap();
    let reply = take(b.receive(addr(0), None, init));
    let key = PublicKey::from(&StaticSecret::random());
    a.install(1, key, Some(addr(0)), vec![REMOTE]);
    a.start_turn();
    assert!(a.receive(addr(0), None, reply).is_none());
    assert_eq!(a.local_budget, 1);
    assert!(a.peers[&1].tunnel.is_none());
}

#[test]
fn malformed_and_unknown_handshakes_cannot_trigger_cookies() {
    let (mut a, mut b) = pair();
    b.limiter = Arc::new(RateLimiter::new(&b.public, 0));
    let init = tick(&mut a).pop().unwrap();
    for i in [1, 116] {
        let mut bad = init.clone();
        bad.buf_mut()[i] ^= 1;
        assert!(b.receive(addr(1), None, bad).is_none());
    }
    assert!(b.receive(addr(1), Some(2), init.clone()).is_none());
    let mut stranger = Peers::new(StaticSecret::random(), vec![], 1280, 100);
    stranger.install(1, b.public, Some(addr(0)), vec![]);
    let unknown = tick(&mut stranger).pop().unwrap();
    assert!(b.receive(addr(1), None, unknown).is_none());
    assert!(b.receive(addr(1), None, init.clone()).is_none());
    b.start_turn();
    assert_eq!(take(b.receive(addr(1), None, init.clone()))[0], 3);
    assert!(b.receive(addr(1), None, init).is_none());
    assert_eq!(b.peers[&1].endpoint(), Some(addr(0)));
}

#[tokio::test(start_paused = true)]
async fn idle_peers_retry_after_expiry_in_bounded_turns() {
    let (mut a, _) = pair();
    for id in 2..=3 {
        let key = PublicKey::from(&StaticSecret::random());
        a.install(id, key, Some(addr(0)), vec![]);
    }
    for (seconds, count) in [(0, 1), (6, 1), (84, 0), (29, 0), (1, 1)] {
        let d = Duration::from_secs(seconds);
        MockClock::advance(d);
        tokio::time::advance(d).await;
        for _ in 0..3 {
            assert_eq!(tick(&mut a).len(), count);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn forged_requests_cannot_block_local_handshakes_or_expiry() {
    let (mut a, mut b) = pair();
    a.install(2, PublicKey::from(&StaticSecret::random()), None, vec![]);
    let mut forged = Packet::copy_from(&[0; 148][..]);
    forged[0] = 1;
    let tag = a
        .mac
        .clone()
        .chain_update(&forged[..116])
        .finalize()
        .into_bytes();
    forged[116..132].copy_from_slice(&tag);
    let flood = |a: &mut Peers| {
        a.start_turn();
        for _ in 0..2 {
            assert!(a.receive(addr(1), None, forged.clone()).is_none());
        }
    };
    let mut sent = vec![];
    flood(&mut a);
    assert!(a.tick(|_, p| sent.push(p)) > Instant::now());
    let reply = take(b.receive(addr(0), None, sent.pop().unwrap()));
    flood(&mut a);
    let confirm = take(a.receive(addr(0), None, reply));
    b.receive(addr(0), None, confirm).unwrap();
    assert!(a.peers[&1].confirmed);
    MockClock::advance(Duration::from_secs(181));
    flood(&mut a);
    assert!(a.tick(|_, p| sent.push(p)) > Instant::now());
    assert!(!a.peers[&1].confirmed);
    assert_eq!(sent[0][0], 1);
}

#[tokio::test(start_paused = true)]
async fn forged_replies_cannot_block_local_handshakes_or_expiry() {
    let (mut a, mut b) = connected();
    let offline = PublicKey::from(&StaticSecret::random());
    a.install(2, offline, Some(addr(2)), vec![]);
    let mut reply = None;
    let mut expired = false;
    for _ in 0..210 {
        let d = Duration::from_secs(1);
        MockClock::advance(d);
        tokio::time::advance(d).await;
        a.start_turn();
        let mut pending = a.indices.iter().filter(|(_, v)| **v == (2, true));
        if let Some(reply) = reply.take() {
            let confirm = take(a.receive(addr(1), None, reply));
            b.receive(addr(1), None, confirm).unwrap();
        } else if let Some((index, _)) = pending.next() {
            let mut forged = Packet::copy_from(&[0; 92][..]);
            forged[0] = 2;
            forged[8..12].copy_from_slice(&index.to_le_bytes());
            let tag = a.mac.clone().chain_update(&forged[..60]).finalize();
            forged[60..76].copy_from_slice(&tag.into_bytes());
            assert!(a.receive(addr(2), None, forged).is_none());
        }
        let mut sent = vec![];
        let next = a.tick(|id, p| sent.push((id, p)));
        assert!(next > Instant::now() || !sent.is_empty(), "spinning");
        expired |= a.peers[&2].retry.is_some();
        // b stays silent, so its session expires and a asks for a new one.
        if let Some((_, init)) = sent.into_iter().find(|(id, p)| *id == 1 && p[0] == 1) {
            assert!(!a.peers[&1].confirmed);
            b.start_turn();
            reply = Some(take(b.receive(addr(1), None, init)));
        }
    }
    assert!(expired && a.peers[&1].confirmed);
}

fn batch(to: SocketAddr, n: u8) -> Vec<(SocketAddr, Packet)> {
    (0..n)
        .map(|i| (to, Packet::copy_from(&[i; 40][..])))
        .collect()
}

#[test]
fn partial_send_retries_only_the_suffix_and_isolates_a_bad_datagram() {
    use std::io::ErrorKind::*;
    let batch = batch(addr(0).1, 5);
    let mut attempts = vec![];
    let mut sent = vec![];
    let send = |pending: &[(SocketAddr, Packet)]| {
        let id = pending[0].1[0];
        attempts.push((id, pending.len()));
        match id {
            0 => Ok(2),
            2 => Err(InvalidInput.into()),
            3 => Ok(1),
            _ => Err(WouldBlock.into()),
        }
    };
    let n = socket::flush(&batch, send, |ok| sent.push(ok));
    assert_eq!(n, 4);
    assert_eq!(attempts, [(0, 5), (2, 3), (2, 1), (3, 2), (4, 1)]);
    assert_eq!(sent, [true, true, false, true]);
}

#[tokio::test]
async fn a_refused_buffer_size_does_not_prevent_socket_setup() {
    let udp = std::net::UdpSocket::bind(addr(0).1).unwrap();
    socket::Socket::with_buffer_size(udp, 0).unwrap();
}

#[tokio::test]
async fn loopback_splits_gro_and_rechecks_a_full_batch_once() -> std::io::Result<()> {
    use socket::Socket;
    let raw = std::net::UdpSocket::bind(addr(0).1).unwrap();
    let to = raw.local_addr().unwrap();
    let socket = Socket::new(raw)?;
    let mut buffers = Default::default();
    let mut batch = batch(to, 20);
    batch[9].1.truncate(35); // Three sendmmsg slots, with GSO on either side.
    let run = async {
        for packets in [1, 20] {
            let mut seen = vec![];
            for group in batch.chunks(packets) {
                let sent = socket.send(group, |ok| assert!(ok)).await.unwrap();
                assert_eq!(sent, group.len());
            }
            socket.receive(&mut buffers, |_, p| seen.push(p[0])).await?;
            if packets == 1 {
                assert_eq!(seen.len(), 16);
            } else if std::env::var_os("WG_KERNEL_REQUIRED").is_some() {
                // Twenty datagrams only fit in two eight-slot calls when GRO worked.
                assert_eq!(seen.len(), 20);
            }
            while seen.len() < 20 {
                socket.receive(&mut buffers, |_, p| seen.push(p[0])).await?;
            }
            assert_eq!(seen, (0..20).collect::<Vec<_>>());
        }
        Ok(())
    };
    timeout(Duration::from_secs(5), run).await?
}

#[tokio::test]
#[cfg_attr(
    not(target_os = "linux"),
    ignore = "requires a privileged Linux container"
)]
async fn kernel_wireguard() -> std::io::Result<()> {
    use data_encoding::BASE64;
    use tokio::net::UdpSocket;

    async fn shell(script: &str) -> String {
        let out = tokio::process::Command::new("sh")
            .args(["-ec", script])
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(out.status.success(), "kernel setup failed ({})", out.status);
        String::from_utf8(out.stdout).unwrap()
    }

    #[cfg(target_os = "linux")]
    let ready = std::path::Path::new("/.dockerenv").exists()
        && nix::sched::unshare(nix::sched::CloneFlags::CLONE_NEWNET).is_ok();
    #[cfg(not(target_os = "linux"))]
    let ready = false;
    if !ready {
        eprintln!("Skipping WireGuard interop: requires root in a privileged Linux container");
        assert!(std::env::var_os("WG_KERNEL_REQUIRED").is_none());
        return Ok(());
    }
    let run = async {
        shell("ip link set lo up").await;
        let wire = UdpSocket::bind(addr(0).1).await?;
        let me = wire.local_addr().unwrap();
        let mut peers = Peers::new(StaticSecret::random(), vec![LOCAL], 1280, 100);
        let key = BASE64.encode(peers.public.as_bytes());
        let mut buf = [0; 1500];
        for restart in [false, true] {
            let config = shell(&format!("ip link add wg0 type wireguard
                wg genkey | wg set wg0 private-key /dev/stdin listen-port 0 peer {key} allowed-ips {LOCAL}/32 endpoint {me}
                ip addr add {REMOTE}/24 dev wg0
                ip link set wg0 up
                wg show wg0 public-key
                wg show wg0 listen-port")).await;
            let (public, port) = config.trim().split_once('\n').unwrap();
            let decoded = BASE64.decode(public.as_bytes()).unwrap();
            let bytes: [u8; 32] = decoded.try_into().unwrap();
            let dst = SocketAddr::from((Ipv4Addr::LOCALHOST, port.parse().unwrap()));
            peers.install(1, bytes.into(), Some((0, dst)), vec![REMOTE]);
            assert!(!peers.peers[&1].confirmed);
            let udp = UdpSocket::bind((REMOTE, 0)).await?;
            let target = (LOCAL, udp.local_addr().unwrap().port());
            let mut controls = vec![];
            let rounds = if restart { 1 } else { 3 };
            for phase in 0..rounds {
                if phase == 1 {
                    shell("wg set wg0 listen-port 0").await;
                }
                if phase == 2 {
                    MockClock::advance(Duration::from_secs(1));
                    assert!(tick(&mut peers).is_empty());
                    let init = peers.initiate(1).unwrap();
                    let remote = peers.peers[&1].endpoint().unwrap().1;
                    wire.send_to(&init, remote).await?;
                    let (n, from) = wire.recv_from(&mut buf).await?;
                    assert_eq!(buf[0], 2);
                    peers.start_turn();
                    let confirm =
                        take(peers.receive((0, from), None, Packet::copy_from(&buf[..n])));
                    assert_eq!(confirm.len(), 32);
                    wire.send_to(&confirm, from).await?;
                }
                udp.send_to(&[phase], target).await?;
                if restart && phase == 0 {
                    wire.readable().await?;
                    let init = tick(&mut peers).pop().unwrap();
                    wire.send_to(&init, dst).await?;
                }
                loop {
                    let (n, from) = wire.recv_from(&mut buf).await?;
                    let packet = Packet::copy_from(&buf[..n]);
                    if !restart && packet[0] == 1 && controls.is_empty() {
                        for _ in 0..100 {
                            peers.limiter.verify_packet(from, packet.clone()).unwrap();
                        }
                    }
                    peers.start_turn();
                    match peers.receive((0, from), None, packet) {
                        Some((_, TunnResult::WriteToNetwork(p))) => {
                            let reply = Packet::from(p);
                            controls.push(reply[0]);
                            wire.send_to(&reply, from).await?;
                        }
                        Some((_, TunnResult::WriteToTunnel(mut ip))) if !ip.is_empty() => {
                            assert_eq!(ip[28..], [phase]);
                            // Both UDP ports match. Swapping IPs preserves both checksums.
                            ip[12..20].rotate_left(4);
                            let echo = peers.seal(1, ip).unwrap();
                            wire.send_to(&echo, from).await?;
                            break;
                        }
                        _ => {}
                    }
                }
                assert_eq!(udp.recv(&mut buf).await?, 1);
                assert_eq!(buf[0], phase);
                if phase == 1 {
                    assert_ne!(peers.peers[&1].endpoint().unwrap().1, dst);
                }
            }
            assert_eq!(controls, if restart { [2, 4] } else { [3, 2] });
            shell("ip link del wg0").await;
        }
        Ok(())
    };
    timeout(Duration::from_secs(25), run).await?
}

fn confirmation(a: &mut Peers, b: &mut Peers, init: Packet) -> Packet {
    b.start_turn();
    let reply = take(b.receive(addr(1), None, init));
    a.start_turn();
    take(a.receive(addr(1), None, reply))
}

fn connected() -> (Peers, Peers) {
    let (mut a, mut b) = pair();
    let init = tick(&mut a).pop().unwrap();
    let confirm = confirmation(&mut a, &mut b, init);
    b.receive(addr(1), None, confirm).unwrap();
    (a, b)
}

#[test]
fn only_an_unchanged_hint_preserves_the_learned_endpoint() {
    let (mut a, mut b) = connected();
    a.install(1, b.public, Some(addr(0)), vec![REMOTE]);
    assert_eq!(a.peers[&1].endpoint(), Some(addr(1)));
    a.install(1, b.public, Some(addr(2)), vec![REMOTE]);
    assert_eq!(a.peers[&1].endpoint(), Some(addr(2)));
    b.install(1, a.public, None, vec![LOCAL]);
    assert_eq!(b.peers[&1].endpoint(), None);
}

#[test]
fn failed_rekey_falls_back_to_the_direct_hint() {
    let (mut a, _) = connected();
    a.start_turn();
    a.initiate(1).unwrap();
    MockClock::advance(Duration::from_secs(90));
    assert!(tick(&mut a).is_empty());
    assert_eq!(a.peers[&1].endpoint(), Some(addr(0)));
}

#[tokio::test(start_paused = true)]
async fn an_expired_relay_stays_idle_until_needed() {
    let (mut a, b) = pair();
    a.install(1, b.public, None, vec![REMOTE]);
    a.initiate(1).unwrap();
    MockClock::advance(Duration::from_secs(90));
    assert!(tick(&mut a).is_empty());
    assert!(a.peers[&1].tunnel.is_none());
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(tick(&mut a).is_empty());
}

#[test]
fn losing_a_crossed_response_keeps_the_confirmed_sender() {
    let (mut a, mut b) = pair();
    let delayed = tick(&mut a).pop().unwrap();
    let init = tick(&mut b).pop().unwrap();
    let confirm = confirmation(&mut b, &mut a, init);
    a.receive(addr(1), None, confirm).unwrap();
    let _lost = take(b.receive(addr(1), None, delayed));
    for _ in 0..6 {
        MockClock::advance(Duration::from_secs(25));
        b.receive(addr(1), None, tick(&mut a).pop().unwrap())
            .unwrap();
        let data = b.seal(1, Packet::default()).unwrap();
        a.receive(addr(1), None, data).unwrap();
    }
}

#[test]
fn a_timer_rekey_keeps_sending_until_confirmation_and_expires_in_time() {
    let (mut a, mut b) = connected();
    MockClock::advance(Duration::from_secs(25));
    assert_eq!(tick(&mut a)[0].len(), 32);
    a.seal(1, Packet::copy_from(&[1][..])).unwrap();
    a.receive(addr(1), None, tick(&mut b).pop().unwrap())
        .unwrap();
    MockClock::advance(Duration::from_secs(95));
    let init = tick(&mut a).pop().unwrap();
    let reply = take(b.receive(addr(1), None, init));
    let old = b.seal(1, Packet::default()).unwrap();
    a.receive(addr(1), None, old).unwrap();
    a.start_turn();
    let confirm = take(a.receive(addr(1), None, reply));
    b.receive(addr(1), None, confirm).unwrap();
    assert!(b.seal(1, Packet::default()).is_ok());
    MockClock::advance(Duration::from_secs(181));
    assert_eq!(tick(&mut b)[0][0], 1);
    assert!(!b.peers[&1].confirmed);
    assert!(b.seal(1, Packet::default()).is_err());
}

#[test]
fn old_data_cannot_confirm_the_replacement_when_the_ring_wraps() {
    let (mut a, mut b) = connected();
    let mut held = vec![];
    for n in 1..=8 {
        MockClock::advance(Duration::from_secs(1));
        a.start_turn();
        let init = a.initiate(1).unwrap();
        held.push(confirmation(&mut a, &mut b, init));
        assert_eq!(b.seal(1, Packet::default()).is_ok(), n < 8);
    }
    b.receive(addr(1), None, held.remove(0)).unwrap();
    assert!(b.seal(1, Packet::default()).is_err());
    b.receive(addr(1), None, held.pop().unwrap()).unwrap();
    assert!(b.seal(1, Packet::default()).is_ok());
}

#[tokio::test]
async fn oversize_in_the_middle_drops_only_one_datagram() -> std::io::Result<()> {
    let raw = std::net::UdpSocket::bind(addr(0).1)?;
    let to = raw.local_addr()?;
    let socket = socket::Socket::new(raw)?;
    let mut buffers = Default::default();
    let mut out = batch(to, 3);
    out[1].1.buf_mut().resize(65536, 1);
    let mut sent = vec![];
    assert_eq!(socket.send(&out, |ok| sent.push(ok)).await?, 3);
    assert_eq!(sent, [true, false, true]);
    let mut seen = vec![];
    timeout(Duration::from_secs(2), async {
        while seen.len() < 2 {
            socket
                .receive(&mut buffers, |_, p| seen.push(p[0]))
                .await
                .unwrap();
        }
    })
    .await?;
    assert_eq!(seen, [0, 2]);
    Ok(())
}
