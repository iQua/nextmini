use super::*;
use mock_instant::thread_local::MockClock;
use nextmini_messages::NodeAccess;
use tokio::time::timeout;

const LOCAL: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 2);
const REMOTE: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);

fn addr(socket: usize) -> Endpoint {
    (socket, (Ipv4Addr::LOCALHOST, 0).into())
}

impl Peers {
    /// Starts a handshake before `tick` would.
    fn initiate(&mut self, id: NodeId) -> Option<Packet> {
        if self.local_budget == 0 || self.peers.get(&id)?.retry.is_some() {
            return None;
        }
        let packet = self.tunnel(id).format_handshake_initiation(false)?;
        self.local_budget -= 1;
        self.indices.insert(packet.sender_idx.get(), (id, true));
        Some(packet.into())
    }
}

fn pair() -> (Peers, Peers) {
    let mut a = Peers::new(StaticSecret::random(), vec![LOCAL], 1280, 100);
    let mut b = Peers::new(StaticSecret::random(), vec![REMOTE], 1280, 100);
    a.install(1, b.public, Some(addr(0)), vec![REMOTE]);
    b.install(1, a.public, Some(addr(0)), vec![LOCAL]);
    (a, b)
}

fn take(result: Option<(NodeId, TunnResult, Envelope)>) -> Packet {
    let (_, TunnResult::WriteToNetwork(packet), _) = result.unwrap() else {
        panic!()
    };
    packet.into()
}

fn tick(peers: &mut Peers) -> Vec<Packet> {
    let mut out = vec![];
    peers.start_turn();
    peers.tick(|_, p, _| out.push(p));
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
    let confirm = answer(&mut a, reply);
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
    let (_, TunnResult::WriteToTunnel(plain), _) =
        a.receive(addr(2), Some(1), data.clone()).unwrap()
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

async fn advance(ms: u64) {
    MockClock::advance(Duration::from_millis(ms));
    tokio::time::advance(Duration::from_millis(ms)).await;
}

#[tokio::test(start_paused = true)]
async fn idle_peers_retry_after_expiry_in_bounded_turns() {
    let (mut a, _) = pair();
    for id in 2..=3 {
        let key = PublicKey::from(&StaticSecret::random());
        a.install(id, key, Some(addr(0)), vec![]);
    }
    for (seconds, count) in [(0, 1), (6, 1), (84, 0), (29, 0), (1, 1)] {
        advance(seconds * 1000).await;
        for _ in 0..3 {
            assert_eq!(tick(&mut a).len(), count);
        }
    }
}

/// Everybody knows the public key, so mac1 is right.
fn forged<const N: usize>(to: &Peers, kind: u8, index: u32) -> Packet {
    let mut packet = [0; N];
    packet[0] = kind;
    packet[8..12].copy_from_slice(&index.to_le_bytes());
    let tag = to.mac.clone().chain_update(&packet[..N - 32]).finalize();
    packet[N - 32..N - 16].copy_from_slice(&tag.into_bytes());
    Packet::copy_from(&packet[..])
}

#[tokio::test(start_paused = true)]
async fn forged_requests_cannot_block_local_handshakes_or_expiry() {
    let (mut a, mut b) = pair();
    a.install(2, PublicKey::from(&StaticSecret::random()), None, vec![]);
    let forged = forged::<148>(&a, 1, 0);
    let flood = |a: &mut Peers| {
        a.start_turn();
        for _ in 0..2 {
            assert!(a.receive(addr(1), None, forged.clone()).is_none());
        }
    };
    let mut sent = vec![];
    flood(&mut a);
    assert!(a.tick(|_, p, _| sent.push(p)) > Instant::now());
    let reply = take(b.receive(addr(0), None, sent.pop().unwrap()));
    flood(&mut a);
    let confirm = take(a.receive(addr(0), None, reply));
    b.receive(addr(0), None, confirm).unwrap();
    assert!(a.peers[&1].confirmed);
    MockClock::advance(Duration::from_secs(181));
    flood(&mut a);
    assert!(a.tick(|_, p, _| sent.push(p)) > Instant::now());
    assert!(!a.peers[&1].confirmed);
    assert_eq!(sent[0][0], 1);
}

#[tokio::test(start_paused = true)]
async fn forged_replies_cannot_block_local_handshakes_or_expiry() {
    let (mut a, mut b) = connected();
    let offline = PublicKey::from(&StaticSecret::random());
    a.install(2, offline, Some(addr(2)), vec![]);
    let mut reply = None;
    for _ in 0..220 {
        advance(1000).await;
        a.start_turn();
        let mut pending = a.indices.iter().filter(|(_, v)| **v == (2, true));
        if let Some(reply) = reply.take() {
            let confirm = take(a.receive(addr(1), None, reply));
            b.receive(addr(1), None, confirm).unwrap();
        } else if let Some((index, _)) = pending.next() {
            let forged = forged::<92>(&a, 2, *index);
            assert!(a.receive(addr(2), None, forged).is_none());
        }
        let mut sent = vec![];
        let next = a.tick(|id, p, _| sent.push((id, p)));
        assert!(next > Instant::now() || !sent.is_empty(), "spinning");
        // b stays silent, so a asks for a new session before the old one ends.
        if let Some((_, init)) = sent.into_iter().find(|(id, p)| *id == 1 && p[0] == 1) {
            assert!(a.peers[&1].confirmed);
            reply = Some(answer(&mut b, init));
        }
    }
    assert!(a.peers[&2].retry.is_some() && a.peers[&1].confirmed);
}

#[test]
fn neighbours_that_start_together_all_connect_in_one_turn() {
    let mut hub = Peers::new(StaticSecret::random(), vec![LOCAL], 1280, 100);
    let mut others = vec![];
    for id in 0..15 {
        let mut peer = Peers::new(StaticSecret::random(), vec![REMOTE], 1280, 100);
        peer.install(99, hub.public, Some(addr(99)), vec![LOCAL]);
        hub.install(id, peer.public, Some(addr(id)), vec![REMOTE]);
        others.push(peer);
    }
    let mut answers = vec![];
    for _ in 0..15 {
        hub.start_turn();
        hub.tick(|id, p, _| answers.push((id, answer(&mut others[id], p))));
    }
    hub.start_turn();
    for (id, reply) in answers {
        take(hub.receive(addr(id), None, reply));
    }
    assert!(hub.peers.values().all(|p| p.confirmed));
}

#[test]
fn crossed_requests_with_lost_answers_leave_the_link_down_for_seconds_only() {
    let (mut a, mut b) = pair();
    let (x, y) = (tick(&mut a).pop().unwrap(), tick(&mut b).pop().unwrap());
    let _lost = (answer(&mut b, x), answer(&mut a, y));
    let mut requests = 0;
    // Afterwards the link is idle, so nobody has a reason to ask again.
    for step in 0..640 {
        MockClock::advance(Duration::from_millis(250));
        // Both ends renew at the same moment, before either sees the other's request.
        let mut wire = [tick(&mut b), tick(&mut a)];
        while wire.iter().any(|w| !w.is_empty()) {
            for to in [0, 1] {
                for packet in std::mem::take(&mut wire[to]) {
                    requests += usize::from(packet[0] == 1);
                    let peers = if to == 0 { &mut a } else { &mut b };
                    peers.start_turn();
                    if let Some((_, TunnResult::WriteToNetwork(reply), _)) =
                        peers.receive(addr(1), None, packet)
                    {
                        wire[1 - to].push(reply.into());
                    }
                }
            }
        }
        assert!(step < 40 || a.peers[&1].confirmed && b.peers[&1].confirmed);
    }
    assert_eq!(requests, 2);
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
    let n = socket::flush(&batch, send, |r| sent.push(r.is_ok()));
    assert_eq!(n, 4);
    assert_eq!(attempts, [(0, 5), (2, 3), (2, 1), (3, 2), (4, 1)]);
    assert_eq!(sent, [true, true, false, true]);
    assert_eq!(socket::flush(&batch, |_| Ok(0), |r| assert!(r.is_err())), 5);
}

#[tokio::test]
async fn a_refused_buffer_size_does_not_prevent_socket_setup() {
    let udp = std::net::UdpSocket::bind(addr(0).1).unwrap();
    socket::Socket::with_buffer_size(udp, 1 << 30).unwrap();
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
    // macOS delivers loopback datagrams on a thread of its own, so they can still be on their way
    // when `send` returns. One that is sent after them, to another socket, arrives after them.
    let after = tokio::net::UdpSocket::bind(addr(0).1).await?;
    let marker = [(after.local_addr()?, Packet::copy_from(&[0][..]))];
    let run = async {
        for packets in [1, 20] {
            let mut seen = vec![];
            for group in batch.chunks(packets) {
                let sent = socket.send(group, |r| r.unwrap()).await.unwrap();
                assert_eq!(sent, group.len());
            }
            socket.send(&marker, |r| r.unwrap()).await?;
            after.recv_from(&mut [0]).await?;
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
async fn a_full_batch_of_small_datagrams_arrives_whole() -> std::io::Result<()> {
    let raw = std::net::UdpSocket::bind(addr(0).1)?;
    let to = raw.local_addr()?;
    let socket = socket::Socket::new(raw)?;
    let batch = batch(to, 128);
    let run = async {
        assert_eq!(socket.send(&batch, |r| r.unwrap()).await?, 128);
        let (mut buffers, mut seen) = (Default::default(), vec![]);
        while seen.len() < 128 {
            socket.receive(&mut buffers, |_, p| seen.push(p[0])).await?;
        }
        assert_eq!(seen, (0..128).collect::<Vec<_>>());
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
                    wire.peek_from(&mut buf).await?; // readable() can still hold from before.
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
                        Some((_, TunnResult::WriteToNetwork(p), _)) => {
                            let reply = Packet::from(p);
                            controls.push(reply[0]);
                            wire.send_to(&reply, from).await?;
                        }
                        Some((_, TunnResult::WriteToTunnel(mut ip), _)) if !ip.is_empty() => {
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

fn answer(peers: &mut Peers, packet: Packet) -> Packet {
    peers.start_turn();
    take(peers.receive(addr(1), None, packet))
}

fn confirmation(a: &mut Peers, b: &mut Peers, init: Packet) -> Packet {
    let reply = answer(b, init);
    answer(a, reply)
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
    let confirm = answer(&mut a, reply);
    b.receive(addr(1), None, confirm).unwrap();
    assert!(b.seal(1, Packet::default()).is_ok());
    MockClock::advance(Duration::from_secs(181));
    assert_eq!(tick(&mut b)[0][0], 1);
    assert!(!b.peers[&1].confirmed);
    assert!(b.seal(1, Packet::default()).is_err());
}

fn request(a: &mut Peers) -> Packet {
    MockClock::advance(Duration::from_secs(6));
    a.start_turn();
    a.initiate(1).or_else(|| tick(a).pop()).unwrap()
}

#[test]
fn a_delayed_reply_confirms_an_older_session() {
    let (mut a, mut b) = pair();
    let delayed = answer(&mut b, request(&mut a));
    let _lost = answer(&mut b, request(&mut a));
    let confirm = answer(&mut a, delayed);
    b.receive(addr(1), None, confirm).unwrap();
    let data = b.seal(1, Packet::default()).unwrap();
    a.receive(addr(1), None, data).unwrap();
}

#[test]
fn after_four_unconfirmed_answers_only_the_newest_session_confirms() {
    let (mut a, mut b) = pair();
    let init = tick(&mut b).pop().unwrap();
    let reply = answer(&mut b, tick(&mut a).pop().unwrap());
    let confirm = confirmation(&mut b, &mut a, init);
    a.receive(addr(1), None, confirm).unwrap();
    // Both sessions have one time stamp, so the library goes back to the older one.
    let confirm = answer(&mut a, reply);
    b.receive(addr(1), None, confirm).unwrap();
    let mut held = vec![];
    for n in 1..=8 {
        if n == 6 {
            // An expiry keeps the slots. The seventh answer takes the one b sends from.
            request(&mut b);
            MockClock::advance(Duration::from_secs(90));
        }
        let init = request(&mut a);
        tick(&mut b);
        held.push(confirmation(&mut a, &mut b, init));
        let data = b.seal(1, Packet::default());
        assert_eq!(data.is_ok(), n <= 4);
        data.map(|p| a.receive(addr(1), None, p).unwrap()).ok();
    }
    b.receive(addr(1), None, held.remove(5)).unwrap();
    assert!(b.seal(1, Packet::default()).is_err());
    b.receive(addr(1), None, held.pop().unwrap()).unwrap();
    assert!(b.seal(1, Packet::default()).is_ok());
}

#[test]
fn recorded_requests_stay_refused_after_lost_answers_or_an_expiry() {
    for expiry in [false, true] {
        let (mut a, mut b) = connected();
        let recorded: Vec<_> = (0..5).map(|_| request(&mut a)).collect();
        for init in &recorded {
            let _lost = answer(&mut b, init.clone());
        }
        if expiry {
            request(&mut b);
            MockClock::advance(Duration::from_secs(90));
            tick(&mut b);
            assert!(b.peers[&1].retry.is_some());
        }
        for old in recorded {
            b.start_turn();
            assert!(b.receive(addr(1), None, old).is_none());
        }
    }
}

#[test]
fn only_a_fresh_request_ends_the_pause_after_an_expiry() {
    let (mut a, mut b) = connected();
    let recorded = request(&mut a);
    confirmation(&mut a, &mut b, recorded.clone());
    request(&mut b);
    MockClock::advance(Duration::from_secs(90));
    assert!(tick(&mut b).is_empty());
    b.start_turn();
    assert!(b.receive(addr(1), None, recorded).is_none());
    assert!(b.peers[&1].retry.is_some());
    let first = request(&mut a);
    let late = confirmation(&mut a, &mut b, first);
    assert!(tick(&mut b).is_empty());
    let second = request(&mut a);
    let confirm = confirmation(&mut a, &mut b, second.clone());
    b.receive(addr(1), None, confirm).unwrap();
    b.receive(addr(1), None, late).unwrap();
    // The library's clock ran in between, so late data cannot bring back the first session.
    let data = b.seal(1, Packet::default()).unwrap();
    assert_eq!(data[4..8], second[4..8]);
}

/// (a) The other side can open data at once. It must have stored the session at some time, and
/// may refuse only if it has lost all its sessions at once since, or this one after 180 seconds
/// or to eight newer ones, which fill the library's ring.
/// (b) Opening data allows sending, unless more than four answers in a row are unconfirmed.
async fn random_exchange(seed: u64) {
    use rand::{RngExt, SeedableRng};
    println!("seed {seed}");
    let word = |p: &Packet, at: usize| u32::from_le_bytes(*p[at..].first_chunk().unwrap());
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    let (mut a, b) = pair();
    let hint = (!seed.is_multiple_of(4)).then_some(addr(0));
    a.install(1, b.public, hint, vec![REMOTE]);
    let (mut sides, mut wire, mut loss) = ([a, b], [vec![], vec![]], [0.0; 2]);
    // Every session a side ever stored, by its own index: its number and the last tick before it,
    // where the library starts its age. None once the side has lost all its sessions at once.
    let mut stored = [(); 2].map(|_| AHashMap::<u32, (usize, Option<Instant>)>::new());
    let mut ticked = [Instant::now(); 2];
    let expired = |t: Instant| t.elapsed() > Duration::from_secs(180);
    for step in 0..60 {
        if step % 30 == 0 {
            loss = loss.map(|_| [0.0, 0.3, 1.0][rng.random_range(0..3)]);
        }
        let ms = [0, 0, 1000, 5400, 5400, 5400][rng.random_range(0..6)];
        advance(if rng.random_bool(0.03) { 200_000 } else { ms }).await;
        let me = rng.random_range(0..2);
        let (side, len, mut out) = (&mut sides[me], wire[me].len(), vec![]);
        side.start_turn();
        out.extend(rng.random_bool(0.2).then(|| side.initiate(1)).flatten());
        if rng.random_bool(0.8) {
            let next = side.tick(|_, p, _| out.push(p));
            // Deferred work and a peer waiting to retry leave the library's clock alone.
            if next > Instant::now() && side.peers[&1].retry.is_none() {
                ticked[me] = Instant::now();
            }
            if !stored[me].keys().any(|&i| side.table.in_use(i)) {
                stored[me].values_mut().for_each(|(_, t)| *t = None);
            }
        }
        out.extend(side.seal(1, Packet::default()));
        let mut queue: Vec<_> = out.into_iter().map(|p| (1 - me, p, false)).collect();
        if len > 0 && rng.random_bool(0.9) {
            let delay = rng.random_range(0..len) * rng.random_range(0..2);
            let packet = wire[me].swap_remove(len - 1 - delay);
            queue.extend((!rng.random_bool(loss[me])).then_some((me, packet, true)));
        }
        while let Some((to, packet, delayed)) = queue.pop() {
            let since = (packet[0] == 4).then(|| stored[to][&word(&packet, 4)]);
            if !delayed && (since.is_none() || rng.random()) {
                wire[to].push(packet);
                continue;
            }
            let (side, mut own) = (&mut sides[to], word(&packet, 8));
            side.start_turn();
            let source = side.peers[&1].hint.is_none().then_some(1);
            match side.receive(addr(1), source, packet) {
                Some((_, TunnResult::WriteToNetwork(answer), _)) => {
                    let answer = Packet::from(answer);
                    if answer[0] == 2 {
                        own = word(&answer, 4);
                    }
                    let number = stored[to].len();
                    stored[to].insert(own, (number, Some(ticked[to])));
                    queue.push((1 - to, answer, false));
                }
                Some(_) => {
                    let data = side.seal(1, Packet::default()).ok();
                    assert!(data.is_some() || side.peers[&1].unconfirmed_answers > 4);
                    queue.extend(data.map(|p| (1 - to, p, false)));
                }
                None if delayed => {}
                None => {
                    let (number, since) = since.unwrap();
                    let displaced = stored[to].len() > number + 8;
                    assert!(displaced || since.is_none_or(expired));
                }
            }
        }
    }
}

#[test]
fn random_loss_delay_and_reordering_never_strand_a_sender() {
    let run = |first: u64| {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_time().start_paused(true).build().unwrap();
        let seeds = (first..200).step_by(4);
        seeds.for_each(|seed| runtime.block_on(random_exchange(seed)));
    };
    std::thread::scope(|s| (0..4).for_each(|n| drop(s.spawn(move || run(n)))));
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
    assert_eq!(socket.send(&out, |r| sent.push(r.is_ok())).await?, 3);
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

const CLIENT: NodeId = 40_000;

fn on_network(peers: &mut Peers, node_id: NodeId) {
    peers.config = LocalConfig {
        node_id,
        entry: Some(1),
        virtual_base_addr: Ipv4Addr::new(10, 0, 0, 0),
        local_netmask: Ipv4Addr::new(255, 255, 0, 0),
        ..Default::default()
    };
}

fn client(peers: &Peers, disco_key: &str, endpoint: Option<Endpoint>) -> TailnetClient {
    TailnetClient {
        number: CLIENT,
        node_key: format!("nodekey:{}", hex::encode(peers.public.as_bytes())),
        disco_key: Some(disco_key.into()),
        endpoint: endpoint.map(|(_, address)| address.to_string()),
    }
}

/// Node 1 as the entry of its network, and a stock client that knows it by its address.
fn entry() -> (Peers, Peers) {
    let mut entry = Peers::new(StaticSecret::random(), vec![REMOTE], 1280, 100);
    on_network(&mut entry, 1);
    let mut stock = Peers::new(StaticSecret::random(), vec![number(CLIENT)], 1280, 100);
    let nodes = [REMOTE, LOCAL, number(CLIENT + 1)];
    stock.install(1, entry.public, Some(addr(0)), nodes.to_vec());
    entry.set_clients(vec![client(&stock, "a", Some(addr(0)))], None);
    (entry, stock)
}

fn number(id: NodeId) -> Ipv4Addr {
    Ipv4Addr::from_bits(Ipv4Addr::new(10, 0, 0, 0).to_bits() + id as u32)
}

fn plain(from: Ipv4Addr, to: Ipv4Addr) -> Packet {
    let packet = IpPacket::build_ipv4_tcp_packet(from, 1, to, 2, b"x");
    Packet::copy_from(packet.bytes())
}

fn arrives(to: &mut Peers, message: Packet) -> bool {
    to.start_turn();
    matches!(to.receive(addr(1), None, message), Some((_, TunnResult::WriteToTunnel(ip), _)) if !ip.is_empty())
}

#[test]
fn a_client_sends_only_as_itself_and_only_to_nodes() {
    let (mut entry, mut stock) = entry();
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    let own = number(CLIENT);
    for (from, to, allowed) in [
        (own, REMOTE, true),
        (own, LOCAL, true),
        (own, number(32_767), true),
        (LOCAL, REMOTE, false),
        (number(CLIENT + 1), LOCAL, false),
        (own, number(0), false),
        (own, number(32_768), false),
        (own, number(CLIENT + 1), false),
        (own, [192, 168, 0, 1].into(), false),
        (own, [10, 1, 0, 1].into(), false),
        (own, [224, 0, 0, 1].into(), false),
    ] {
        let message = stock.seal(1, plain(from, to)).unwrap();
        assert_eq!(arrives(&mut entry, message), allowed, "{from} to {to}");
    }
    // Only nodes may hand over messages for others.
    assert!(entry.neighbours.is_empty());
    let message = entry.seal(CLIENT, plain(LOCAL, own)).unwrap();
    assert!(arrives(&mut stock, message));
}

fn internet_exit(node: Option<usize>) -> ExitRoutes {
    ExitRoutes {
        choices: node
            .map(|id| (nextmini_messages::Destination::INTERNET, Some(id)))
            .into_iter()
            .collect(),
        connected: node.into_iter().collect(),
        ..Default::default()
    }
}

#[test]
fn the_entry_takes_only_proper_questions_from_clients_with_exit_access() {
    let (mut entry, mut stock) = entry();
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    let resolver = Ipv4Addr::new(203, 0, 113, 53);
    entry.exits = internet_exit(Some(4));
    entry.exits.connected.push(5);
    entry.exits.dns = Some(nextmini_messages::ExitDns {
        resolver,
        names: vec![("example.org".into(), Some(5))],
    });
    let mut question = |to: Ipv4Addr, count| {
        let mut ip = [0; 57];
        ip[..10].copy_from_slice(&[0x45, 0, 0, 57, 0, 0, 0, 0, 64, 17]);
        ip[12..16].copy_from_slice(&number(CLIENT).octets());
        ip[16..20].copy_from_slice(&to.octets());
        ip[20..28].copy_from_slice(&[12, 34, 0, 53, 0, 37, 0, 0]);
        ip[33] = count;
        ip[40..].copy_from_slice(b"\x07example\x03org\0\0\x01\0\x01");
        stock.seal(1, Packet::copy_from(&ip[..])).unwrap()
    };
    // A node's own DNS service and a directly addressed resolver stay ordinary traffic.
    for (to, envelope) in [(LOCAL, Envelope::Local), (resolver, Envelope::Exit(4))] {
        let (_, TunnResult::WriteToTunnel(ip), via) =
            entry.receive(addr(1), None, question(to, 1)).unwrap()
        else {
            panic!()
        };
        assert_eq!(via, envelope);
        assert_eq!(filter::address(&ip, 16), to);
    }
    for (internet, count) in [(None, 1), (Some(vec![]), 2), (Some(vec![]), 1)] {
        let allowed = internet.is_some() && count == 1;
        let grant = Access {
            internet,
            ..Default::default()
        };
        entry.peers.get_mut(&CLIENT).unwrap().rules = Some(filter::Rules::new(Arc::new(grant)));
        let (_, result, via) = entry
            .receive(addr(1), None, question(REMOTE, count))
            .unwrap();
        if allowed {
            assert_eq!(via, Envelope::Exit(5));
            let TunnResult::WriteToTunnel(ip) = result else {
                panic!()
            };
            assert_eq!(filter::address(&ip, 16), resolver);
        } else {
            assert!(matches!(result, TunnResult::Done));
        }
    }
    assert_eq!(entry.denied.count, 2);
}

#[test]
fn an_exit_accepts_only_the_private_destinations_it_receives_from_the_controller() {
    let mut here = Peers::new(StaticSecret::random(), vec![number(4)], 1280, 100);
    on_network(&mut here, 4);
    here.install(
        1,
        PublicKey::from(&StaticSecret::random()),
        Some(addr(0)),
        vec![number(1)],
    );
    let packet =
        |here: &Peers, ip| here.permits(1, &here.peers[&1], number(CLIENT), Ipv4Addr::from(ip));
    let site = [10, 20, 1, 6];
    here.config.allow_exit = true;
    assert!(packet(&here, site).is_none());
    here.exits.private = vec!["10.20.1.4/30".parse().unwrap()];
    assert_eq!(packet(&here, site), Some(Envelope::Exit(4)));
    assert!(packet(&here, [10, 20, 1, 3]).is_none());
    here.exits.private.clear();
    assert!(packet(&here, site).is_none());
}

#[test]
fn a_client_reaches_public_addresses_as_itself_only_with_an_exit() {
    let (mut entry, mut stock) = entry();
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    let own = number(CLIENT);
    let server = Ipv4Addr::new(203, 0, 113, 17);
    for (exit, allow_exit) in [
        (None, false),
        (Some(5), false),
        (Some(1), false),
        (Some(1), true),
        (None, true),
    ] {
        entry.exits = internet_exit(exit);
        entry.config.allow_exit = allow_exit;
        for (from, to, allowed) in [
            (
                own,
                server,
                exit == Some(5) || exit == Some(1) && allow_exit,
            ),
            (own, [169, 254, 169, 254].into(), false),
            (own, [172, 16, 0, 1].into(), false),
            (number(CLIENT + 1), server, false),
            (LOCAL, server, false),
        ] {
            // Each case opens a new connection even when it reuses the same ports.
            let mut syn = plain(from, to);
            syn.buf_mut()[33] = 2;
            let message = stock.seal(1, syn).unwrap();
            assert_eq!(arrives(&mut entry, message), allowed, "{from} to {to}");
        }
    }
}

#[test]
fn only_the_entry_and_its_selected_exit_exchange_internet_packets() {
    let client = number(CLIENT);
    let server = [203, 0, 113, 5].into();
    let local = [192, 168, 0, 7].into();
    for (node, other, allow, forward, reply) in [
        (1, 5, false, false, true),
        (1, 4, false, false, false),
        (5, 1, true, true, false),
        (5, 1, false, false, false),
        (5, 4, true, false, false),
    ] {
        let mut here = Peers::new(StaticSecret::random(), vec![number(node)], 1280, 100);
        let mut there = Peers::new(StaticSecret::random(), vec![number(other)], 1280, 100);
        on_network(&mut here, node);
        here.config.allow_exit = allow;
        here.exits = internet_exit((node == 1).then_some(5));
        here.install(other, there.public, Some(addr(0)), vec![number(other)]);
        there.install(node, here.public, Some(addr(0)), vec![number(node)]);
        let init = tick(&mut there).pop().unwrap();
        let confirm = confirmation(&mut there, &mut here, init);
        here.receive(addr(1), None, confirm).unwrap();
        for (from, to, allowed) in [
            (client, server, forward),
            (server, client, reply),
            (server, number(node), false),
            (number(other), server, false),
            (local, client, false),
            (client, local, false),
        ] {
            let message = there.seal(node, plain(from, to)).unwrap();
            assert_eq!(
                arrives(&mut here, message),
                allowed,
                "{from} to {to} at {node} from {other}"
            );
        }
    }
}

#[test]
fn only_the_entry_carries_packets_from_and_to_clients() {
    for (node, other, allowed) in [
        (1, 2, [false, true]),
        (2, 1, [true, false]),
        (2, 3, [false; 2]),
    ] {
        let mut here = Peers::new(StaticSecret::random(), vec![number(node)], 1280, 100);
        let mut there = Peers::new(StaticSecret::random(), vec![number(other)], 1280, 100);
        on_network(&mut here, node);
        here.install(other, there.public, Some(addr(0)), vec![number(other)]);
        there.install(node, here.public, Some(addr(0)), vec![number(node)]);
        let init = tick(&mut there).pop().unwrap();
        let confirm = confirmation(&mut there, &mut here, init);
        here.receive(addr(1), None, confirm).unwrap();
        let ways = [
            (number(CLIENT), number(node)),
            (number(other), number(CLIENT)),
        ];
        for ((from, to), allowed) in ways.into_iter().zip(allowed) {
            let message = there.seal(node, plain(from, to)).unwrap();
            assert_eq!(
                arrives(&mut here, message),
                allowed,
                "{from} to {to} at {node}"
            );
        }
    }
}

#[test]
fn a_client_without_an_address_can_connect_and_a_missing_one_loses_its_session() {
    let (mut entry, mut stock) = entry();
    entry.set_clients(vec![client(&stock, "a", None)], None);
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    // An unchanged list and a new report of the client's address leave the session alone.
    entry.set_clients(vec![client(&stock, "a", Some(addr(0)))], None);
    let own = number(CLIENT);
    let message = stock.seal(1, plain(own, REMOTE)).unwrap();
    assert!(arrives(&mut entry, message));
    entry.set_clients(vec![], None);
    let message = stock.seal(1, plain(own, REMOTE)).unwrap();
    assert!(!arrives(&mut entry, message));
    MockClock::advance(Duration::from_secs(6));
    stock.start_turn();
    let init = stock.initiate(1).unwrap();
    assert!(entry.receive(addr(1), None, init).is_none());
    assert!(entry.peers.is_empty() && entry.indices.is_empty());
}

#[test]
fn new_rules_replace_the_old_ones_and_leave_sessions_and_unchanged_clients_alone() {
    let (mut entry, mut stock) = entry();
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    assert!(entry.peers[&CLIENT].rules.is_none());
    let base = Ipv4Addr::new(10, 0, 0, 0);
    let to_node = |port| {
        let mut ip = plain(number(CLIENT), number(3));
        ip.buf_mut()[9] = 17;
        ip.buf_mut()[22..24].copy_from_slice(&u16::to_be_bytes(port));
        ip
    };
    let mut question = plain(number(3), number(CLIENT));
    question.buf_mut()[9] = 17; // from port 1 to port 2
    let mut answer = to_node(1);
    answer.buf_mut()[20..22].copy_from_slice(&2_u16.to_be_bytes());
    let access = |client, port| {
        let services = vec![(17, port, port)];
        let node = NodeAccess {
            first: 3,
            last: 3,
            services,
        };
        Access {
            clients: vec![client],
            private: vec![],
            internet: None,
            nodes: vec![node],
        }
    };
    let mut set = |access| {
        // Every list also brings news of the client itself.
        entry.set_clients(vec![client(&stock, "a", None)], Some(access));
        let message = stock.seal(1, plain(number(CLIENT), REMOTE)).unwrap();
        assert!(arrives(&mut entry, message));
        let rules = entry
            .peers
            .get_mut(&CLIENT)
            .unwrap()
            .rules
            .as_mut()
            .unwrap();
        let passes = [&to_node(7), &to_node(8), &answer].map(|ip| rules.client_sends(base, ip));
        (passes, rules.node_sends(base, &question))
    };
    assert_eq!(set(vec![access(CLIENT, 7)]), ([true, false, false], true));
    let others = vec![access(CLIENT + 1, 8), access(CLIENT, 7)];
    assert_eq!(set(others), ([true, false, true], true));
    assert_eq!(set(vec![access(CLIENT, 8)]), ([false, true, false], true));
    assert_eq!(set(vec![access(CLIENT + 1, 8)]), ([false; 3], false));
    entry.set_clients(vec![client(&stock, "a", None)], None);
    assert!(entry.peers[&CLIENT].rules.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_restarted_client_has_time_to_learn_the_entry_before_its_first_handshake() {
    let (mut entry, mut stock) = entry();
    assert!(tick(&mut entry).is_empty());
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    assert!(tick(&mut entry).is_empty());
    // The restarted client has the same key and no session.
    let mut again = Peers::new(stock.secret.clone(), vec![number(CLIENT)], 1280, 100);
    again.install(1, entry.public, Some(addr(0)), vec![REMOTE]);
    // It reports its new disco key before it knows its addresses.
    entry.set_clients(vec![client(&again, "b", None)], None);
    advance(100).await;
    assert!(tick(&mut entry).is_empty());
    entry.set_clients(vec![client(&again, "b", Some(addr(0)))], None);
    assert!(tick(&mut entry).is_empty());
    advance(900).await;
    let init = tick(&mut entry).pop().expect("no handshake");
    assert!(entry.peers[&CLIENT].confirmed);
    let confirm = confirmation(&mut entry, &mut again, init);
    again.receive(addr(1), None, confirm).unwrap();
    let message = entry.seal(CLIENT, plain(REMOTE, number(CLIENT))).unwrap();
    assert!(arrives(&mut again, message));
    assert!(tick(&mut entry).is_empty());
    // One that stays away is forgotten until somebody sends to it.
    MockClock::advance(Duration::from_secs(1000));
    for _ in 0..3 {
        tick(&mut entry);
    }
    assert!(entry.peers[&CLIENT].tunnel.is_none());
    assert!(tick(&mut entry).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_controller_restart_restores_a_download_with_or_without_an_exit() {
    let site = Ipv4Addr::new(203, 0, 113, 10);
    for (exit, server) in [(Some(3), site), (None, LOCAL)] {
        let (mut entry, mut stock) = entry();
        entry.exits = internet_exit(exit);
        entry.renew_clients();
        assert!(tick(&mut entry).is_empty());
        let init = tick(&mut stock).pop().unwrap();
        let confirm = confirmation(&mut stock, &mut entry, init);
        entry.receive(addr(1), None, confirm).unwrap();

        // Ordinary client updates leave this session alone. When the controller
        // restarts, the app can lose the peer and add it back with the same key.
        entry.set_clients(vec![client(&stock, "a", Some(addr(0)))], None);
        assert!(tick(&mut entry).is_empty());
        let mut again = Peers::new(stock.secret.clone(), vec![number(CLIENT)], 1280, 100);
        again.install(1, entry.public, Some(addr(0)), vec![server]);
        entry.renew_clients();
        assert_eq!(entry.exits, internet_exit(exit));
        assert!(tick(&mut entry).is_empty());
        advance(1000).await;
        let init = tick(&mut entry).pop().expect("no new handshake");
        let confirm = confirmation(&mut entry, &mut again, init);
        again.receive(addr(1), None, confirm).unwrap();
        let message = entry.seal(CLIENT, plain(server, number(CLIENT))).unwrap();
        assert!(arrives(&mut again, message));
        assert!(tick(&mut entry).is_empty());
        entry.exits = ExitRoutes::default();
        assert!(!arrives(
            &mut entry,
            again.seal(1, plain(number(CLIENT), site)).unwrap()
        ));
    }
}

#[test]
fn a_client_that_reports_a_new_address_is_followed_unless_a_nat_hides_it() {
    let at = |port| (0, SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
    for (learned, kept) in [(at(1), false), (at(9), true)] {
        let (mut entry, stock) = entry();
        entry.set_clients(vec![client(&stock, "a", Some(at(1)))], None);
        entry.learn(CLIENT, Some(learned));
        entry.set_clients(vec![client(&stock, "a", Some(at(2)))], None);
        let expected = if kept { learned } else { at(2) };
        assert_eq!(entry.peers[&CLIENT].endpoint(), Some(expected));
    }
}

#[test]
fn a_client_cannot_take_the_key_or_the_number_of_a_node() {
    let (mut entry, stock) = entry();
    let node = Peers::new(StaticSecret::random(), vec![LOCAL], 1280, 100);
    entry.install(2, node.public, Some(addr(0)), vec![LOCAL]);
    let mut low = client(&stock, "a", None);
    low.number = 3;
    entry.set_clients(vec![client(&node, "a", None), low], None);
    assert_eq!(entry.peers.keys().collect::<Vec<_>>(), [&2]);
    assert!(!entry.peers[&2].client);
}

#[test]
fn without_encryption_only_clients_have_sessions_and_a_handshake_moves_no_node() {
    let (mut entry, mut stock) = entry();
    let mut node = Peers::new(StaticSecret::random(), vec![LOCAL], 1280, 100);
    node.install(1, entry.public, Some(addr(0)), vec![REMOTE]);
    entry.install(2, node.public, Some(addr(2)), vec![LOCAL]);
    entry.open(2);
    assert!(tick(&mut entry).is_empty());
    let init = tick(&mut node).pop().unwrap();
    entry.start_turn();
    assert!(entry.receive(addr(1), None, init).is_none());
    assert_eq!(entry.neighbours[&addr(2)], 2);
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    let message = entry.seal(CLIENT, plain(LOCAL, number(CLIENT))).unwrap();
    assert!(arrives(&mut stock, message));
}

/// The port of the way to the client, which is `RELAY` for the relay.
fn way(entry: &Peers) -> usize {
    entry.way(CLIENT).unwrap().0
}

#[tokio::test(start_paused = true)]
async fn a_client_is_reached_where_it_was_heard_last_and_over_the_relay_after_silence() {
    let pass = async |time| {
        tokio::time::advance(time).await;
        MockClock::advance(time);
    };
    let second = Duration::from_secs(1);
    let (mut entry, mut stock) = entry();
    assert_eq!(way(&entry), 0);
    entry.relay = true;
    assert_eq!(way(&entry), RELAY);
    assert_eq!(entry.copy_way(CLIENT), Some(addr(0)));

    let over_relay = (RELAY, addr(0).1);
    let init = tick(&mut stock).pop().unwrap();
    entry.start_turn();
    let reply = take(entry.receive(over_relay, None, init));
    let confirm = answer(&mut stock, reply);
    entry.receive(over_relay, None, confirm).unwrap();
    assert!(entry.peers[&CLIENT].confirmed);
    assert_eq!((way(&entry), entry.copy_way(CLIENT)), (RELAY, None));

    let [nowhere, moved] = [None, Some(addr(2))].map(|at| vec![client(&stock, "a", at)]);
    let mut send = |entry: &mut Peers, from| {
        let ip = plain(number(CLIENT), REMOTE);
        let message = stock.seal(1, ip).unwrap();
        entry.start_turn();
        entry.receive(from, None, message).unwrap();
    };
    // A client that only receives sends a keepalive every 10 s.
    for _ in 0..3 {
        send(&mut entry, addr(1));
        assert_eq!(way(&entry), 1);
        for _ in 0..10 {
            tick(&mut entry);
            pass(second).await;
        }
        assert_eq!(way(&entry), 1);
    }
    pass(SILENCE).await;
    tick(&mut entry);
    assert_eq!(way(&entry), RELAY);
    assert_eq!(entry.copy_way(CLIENT), Some(addr(1)));
    entry.relay = false;
    assert_eq!(way(&entry), 1);

    entry.relay = true;
    send(&mut entry, addr(1));
    tick(&mut entry);
    assert_eq!(way(&entry), 1);
    send(&mut entry, over_relay);
    assert_eq!((way(&entry), entry.copy_way(CLIENT)), (RELAY, None));
    entry.relay = false;
    assert_eq!(way(&entry), 1);
    entry.relay = true;
    // The client has left the address that it reported.
    send(&mut entry, addr(0));
    entry.set_clients(nowhere, None);
    assert_eq!(way(&entry), RELAY);
    // Nobody knows yet whether the relay still finds it in its new network.
    send(&mut entry, over_relay);
    entry.set_clients(moved, None);
    assert_eq!(entry.copy_way(CLIENT), Some((0, addr(2).1)));
}

#[test]
fn a_node_is_neither_heard_nor_reached_over_the_relay() {
    let (mut a, mut b) = pair();
    b.relay = true;
    let init = tick(&mut a).pop().unwrap();
    b.start_turn();
    let over_relay = (RELAY, addr(0).1);
    assert!(b.receive(over_relay, None, init).is_none());
    assert_eq!(b.way(1), Some(addr(0)));
    assert!(b.peers[&1].tunnel.is_none());
}

#[tokio::test]
async fn a_website_syn_waits_for_its_exit_and_only_the_matching_socket_gets_the_reply() {
    use crate::node::FlowIdExt;
    let (mut entry, mut stock) = entry();
    let init = tick(&mut stock).pop().unwrap();
    let confirm = confirmation(&mut stock, &mut entry, init);
    entry.receive(addr(1), None, confirm).unwrap();
    let own = number(CLIENT);
    let server = [203, 0, 113, 17].into();
    entry.exits = internet_exit(Some(5));
    entry.config.split_tcp = nextmini_messages::SplitTcp::All;
    entry.config.local_address = REMOTE;
    let (send, mut requests) = tokio::sync::mpsc::channel(2);
    entry.connections.listen(12345, send);
    let mut send = |to, flags| {
        let mut packet = plain(own, to);
        packet.buf_mut()[33] = flags;
        stock.seal(1, packet).unwrap()
    };
    let syn = send(server, 2);
    assert!(matches!(
        entry.receive(addr(1), None, syn),
        Some((_, TunnResult::Done, _))
    ));
    let mut request = requests.try_recv().unwrap();
    assert_eq!(
        (request.id.src_ip(), request.id.dst_ip(), request.exit),
        (own, server, 5)
    );
    let opening = entry
        .connections
        .answer(request.id, request.order, 0, REMOTE, None)
        .unwrap();
    let peer = opening.flow_id;
    assert_eq!(
        (peer.src_ip(), peer.dst_ip(), peer.dst_port()),
        (own, REMOTE, 12345)
    );
    assert_eq!(peer.src_port(), request.port);
    assert_eq!(checksum(0, &opening.bytes()[..20]), [0; 2]);
    assert_eq!(checksum(6 + 21, &opening.bytes()[12..]), [0; 2]);

    let signal = |flags| {
        let mut bytes = IpPacket::build_ipv4_tcp_packet(REMOTE, 12345, own, request.port, b"")
            .bytes()
            .to_vec();
        bytes[33] = flags;
        IpPacket::from_vec(bytes)
    };
    // A REJECT rule answers before Linux ever sees the SYN.
    assert!(entry.connections.restore(signal(0x14)).is_none());
    assert!(entry.connections.restore(signal(0x12)).is_some());
    // A later reset is real.
    assert_eq!(
        entry.connections.restore(signal(4)).unwrap().tcp_flags(),
        Some(4)
    );

    // The opening isn't affected by the next choice, and another exit can't send an answer.
    entry.exits.choices[0].1 = Some(4);
    entry.exits.connected.push(4);
    entry.exits.connected.sort_unstable();
    entry.connections.update(&entry.exits);
    let reply = IpPacket::build_ipv4_tcp_packet(REMOTE, 12345, own, request.port, b"answer");
    let wrong =
        IpPacket::build_ipv4_tcp_packet(REMOTE, 12345, number(CLIENT + 1), request.port, b"wrong");
    assert!(entry.connections.restore(wrong).is_none());
    let reply = entry.connections.restore(reply).unwrap();
    assert_eq!(reply.flow_id, request.id.reverse());
    assert_eq!(reply.tcp_payload(), Some(&b"answer"[..]));
    assert_eq!(checksum(0, &reply.bytes()[..20]), [0; 2]);
    assert_eq!(checksum(6 + 26, &reply.bytes()[12..]), [0; 2]);
    let segment = filter::exit_packet(None, reply.bytes(), true).unwrap();
    for source in [4, 5] {
        assert_eq!(
            entry
                .connections
                .route(&entry.exits, reply.bytes(), segment, Some(source)),
            None
        );
    }
    let (_, TunnResult::WriteToTunnel(again), _) =
        entry.receive(addr(1), None, send(server, 2)).unwrap()
    else {
        panic!()
    };
    assert_eq!(&again[20..22], &request.port.to_be_bytes());
    let (_, TunnResult::WriteToTunnel(data), _) =
        entry.receive(addr(1), None, send(server, 16)).unwrap()
    else {
        panic!()
    };
    assert_eq!(&data[16..20], &REMOTE.octets());
    assert_eq!(&data[20..22], &request.port.to_be_bytes());
    assert_eq!(&data[22..24], &12345u16.to_be_bytes());
    // Even an exact match for a pending socket cannot be reached directly from the laptop.
    let stranger = IpPacket::build_ipv4_tcp_packet(own, request.port, REMOTE, 12345, b"x");
    let spoof = stock.seal(1, Packet::copy_from(stranger.bytes())).unwrap();
    let reply = take(entry.receive(addr(1), None, spoof));
    let (_, TunnResult::WriteToTunnel(reply), _) = stock.receive(addr(1), None, reply).unwrap()
    else {
        panic!()
    };
    assert_eq!(reply[33], 4);
    assert!(requests.try_recv().is_err());
    assert!(matches!(
        request.cancel.as_mut().unwrap().try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    entry.connections.update(&internet_exit(Some(4)));
    assert!(matches!(
        request.cancel.as_mut().unwrap().try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    ));
}

#[test]
fn a_late_split_answer_cannot_take_over_a_reused_client_connection() {
    let mut flows = exits::Connections::default();
    let (send, mut requests) = tokio::sync::mpsc::channel(2);
    flows.listen(12345, send);
    let mut start = |sequence, exit| {
        let mut syn = plain(number(CLIENT), [203, 0, 113, 17].into());
        syn.buf_mut()[33] = 2;
        syn.buf_mut()[27] = sequence;
        let segment = filter::exit_packet(None, &syn, false).unwrap();
        let node = flows
            .route(&internet_exit(Some(exit)), &syn, segment, None)
            .unwrap();
        assert_eq!(node, exit);
        assert!(flows.split(&mut syn, REMOTE, node, segment).is_none());
        requests.try_recv().unwrap()
    };
    let mut old = start(1, 5);
    let new = start(2, 4);
    assert_ne!(old.port, new.port);
    assert!(matches!(
        old.cancel.as_mut().unwrap().try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    ));
    assert!(flows.answer(old.id, old.order, 0, REMOTE, None).is_none());
    let packet = flows.answer(new.id, new.order, 0, REMOTE, None).unwrap();
    assert_eq!(&packet.bytes()[20..22], &new.port.to_be_bytes());
    flows.forget(number(CLIENT));
    let reply = IpPacket::build_ipv4_tcp_packet(REMOTE, 12345, number(CLIENT), new.port, b"old");
    assert!(flows.restore(reply).is_none());
}

#[test]
fn a_revoked_grant_stops_a_held_syn_even_when_the_stream_fails() {
    use crate::node::network::flow_stream::FAILED;
    let rules = filter::Rules::new(Arc::new(Access::default()));
    let mut flows = exits::Connections::default();
    let (send, mut requests) = tokio::sync::mpsc::channel(2);
    flows.listen(12345, send);
    for code in [0, FAILED] {
        let mut syn = plain(number(CLIENT), [203, 0, 113, 17].into());
        syn.buf_mut()[33] = 2;
        let segment = filter::exit_packet(None, &syn, false).unwrap();
        let exit = flows
            .route(&internet_exit(Some(5)), &syn, segment, None)
            .unwrap();
        assert!(flows.split(&mut syn, REMOTE, exit, segment).is_none());
        let open = requests.try_recv().unwrap();
        assert!(
            flows
                .answer(open.id, open.order, code, REMOTE, Some(&rules))
                .is_none()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_repeated_syn_takes_the_pinned_tunnel_and_expires_only_that_service_after_a_minute() {
    use crate::node::FlowIdExt;
    use crate::node::network::flow_stream::{BUSY, DENIED, FAILED, REFUSED};
    use tokio::time::advance;
    let own = number(CLIENT);
    let server = [203, 0, 113, 7].into();
    let mut flows = exits::Connections::default();
    let (send, mut requests) = tokio::sync::mpsc::channel(8);
    flows.listen(12345, send);
    let mut syn = plain(own, server);
    syn.buf_mut()[33] = 2;
    let start = |flows: &mut exits::Connections, mut ip: Packet, exit| {
        let segment = filter::exit_packet(None, &ip, false).unwrap();
        let node = flows
            .route(&internet_exit(Some(exit)), &ip, segment, None)
            .unwrap();
        let given = flows.split(&mut ip, REMOTE, node, segment).is_some();
        (node, given)
    };
    assert_eq!(
        start(&mut flows, Packet::copy_from(&syn[..]), 4),
        (4, false)
    );
    let first = requests.try_recv().unwrap();
    assert!(
        flows
            .answer(first.id, first.order, 0, REMOTE, None)
            .is_some()
    );

    // Linux never answered. A changed list must not move this SYN to a different exit.
    assert_eq!(start(&mut flows, Packet::copy_from(&syn[..]), 5), (4, true));
    assert!(requests.try_recv().is_err());
    advance(Duration::from_secs(59)).await;
    syn.buf_mut()[21] += 1;
    assert_eq!(start(&mut flows, Packet::copy_from(&syn[..]), 5), (5, true));
    let mut other = Packet::copy_from(&syn[..]);
    other.buf_mut()[23] += 1;
    assert_eq!(start(&mut flows, other, 5), (5, false));
    let _ = requests.try_recv().unwrap();
    advance(Duration::from_secs(1)).await;

    for code in [BUSY, DENIED, REFUSED, FAILED] {
        syn.buf_mut()[21] += 1;
        assert_eq!(
            start(&mut flows, Packet::copy_from(&syn[..]), 5),
            (5, false)
        );
        let open = requests.try_recv().unwrap();
        let released = flows
            .answer(open.id, open.order, code, REMOTE, None)
            .unwrap();
        if matches!(code, REFUSED | DENIED) {
            assert_eq!(released.flow_id, open.id.reverse());
            assert_eq!(released.tcp_flags(), Some(0x14));
        } else {
            assert_eq!(released.envelope, Envelope::Exit(5));
            assert_eq!(released.bytes(), &syn[..]);
        }
        assert!(flows.answer(open.id, open.order, 0, REMOTE, None).is_none());
    }
    syn.buf_mut()[21] += 1;
    assert_eq!(start(&mut flows, syn, 5), (5, true));
    assert!(requests.try_recv().is_err());
}
