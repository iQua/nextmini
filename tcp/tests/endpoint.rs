use std::io::ErrorKind;
use std::time::Duration;

use nextmini_tcp::{Endpoint, State};

const ZERO: Duration = Duration::ZERO;
const MTU: u16 = 1400;

fn pair() -> (Endpoint, Endpoint) {
    let a = "192.168.0.1:45535".parse().unwrap();
    let b = "192.168.0.2:8888".parse().unwrap();
    (
        Endpoint::connect(a, b, MTU).unwrap(),
        Endpoint::listen(b, a, MTU).unwrap(),
    )
}

fn packets(from: &mut Endpoint, now: Duration) -> Vec<Vec<u8>> {
    std::iter::from_fn(|| from.take_packet(now).unwrap()).collect()
}

fn deliver(from: &mut Endpoint, to: &mut Endpoint, now: Duration) {
    for p in packets(from, now) {
        assert!(to.receive(now, &p));
    }
}

fn connected() -> (Endpoint, Endpoint) {
    let (mut a, mut b) = pair();
    deliver(&mut a, &mut b, ZERO);
    deliver(&mut b, &mut a, ZERO);
    deliver(&mut a, &mut b, ZERO);
    assert_eq!(a.state(), State::Established);
    assert_eq!(b.state(), State::Established);
    (a, b)
}

fn data(p: &[u8]) -> bool {
    p.len() > 20 + usize::from(p[32] >> 4) * 4
}

fn sequence(p: &[u8]) -> u32 {
    u32::from_be_bytes(p[24..28].try_into().unwrap())
}

// Keep the receive window occupied between bursts. Only the second test
// deliberately loses a fast retransmission, forcing the sender to use its RTO.
fn recovery(bursts: &[usize], limit: u64, mut drop: impl FnMut(usize, u64, u32) -> bool) {
    let (mut a, mut b) = pair();
    let mut ms = 0;
    let mut total = 0;
    let mut reverse: Vec<Vec<u8>> = Vec::new();
    for (i, len) in std::iter::once(128 * 1024)
        .chain(bursts.iter().copied())
        .enumerate()
    {
        total += len;
        let mut sent = false;
        loop {
            let now = Duration::from_millis(ms);
            let mut forward = Vec::new();
            for ack in reverse.drain(..) {
                assert!(a.receive(now, &ack));
                forward.extend(packets(&mut a, now));
            }
            forward.extend(packets(&mut a, now));
            if !sent && a.state() == State::Established {
                assert_eq!(a.write(&vec![0xaa; len]), len);
                sent = true;
            }
            for p in forward {
                if i == 0 || !data(&p) || !drop(i, ms, sequence(&p)) {
                    assert!(b.receive(now, &p));
                    reverse.extend(packets(&mut b, now));
                }
            }
            reverse.extend(packets(&mut b, now));
            ms += 1;
            assert!(ms <= limit, "burst {i} exceeded {limit} ms");
            if sent && a.queued() == 0 {
                break;
            }
        }
        eprintln!("burst {i} cumulative time {ms} ms");
    }
    assert_eq!(b.read(Duration::from_millis(ms), |_| {}), total);
}

#[test]
fn two_losses_in_one_window_recover_before_timeout() {
    let mut dropped = Vec::new();
    recovery(&[16 * 1024], 100, |_, ms, seq| {
        if dropped.len() == 2 {
            return false;
        }
        dropped.push((ms, seq));
        true
    });
    assert_eq!(dropped.len(), 2);
    assert_eq!(dropped[0].0, dropped[1].0);
    assert_ne!(dropped[0].1, dropped[1].1);
}

#[test]
fn lost_retransmission_recovers_after_repeated_fast_retransmits() {
    // Repeat at the advertised MSS and with the timestamp option deducted,
    // so a short tail cannot supply an extra RTT sample.
    for mss in [1360, 1348] {
        let mut lost = Vec::new();
        let mut fast = 0;
        recovery(&[12 * mss; 3], 2000, |burst, ms, seq| {
            if lost.len() < burst {
                lost.push(seq);
                return true;
            }
            if seq == lost[burst - 1] && fast < burst {
                assert!(ms < 1000);
                fast += 1;
                return burst == 3;
            }
            false
        });
        assert_eq!(fast, 3);
    }
}

#[test]
fn lossy_link_delivers_every_byte_in_order_including_the_final_fin() {
    let pattern: Vec<_> = (0..8192).map(|i| (i % 251) as u8).collect();
    for size in [1024, 500_000, 5_000_000, 50_000_000] {
        let (mut a, mut b) = connected();
        let (mut written, mut read, mut n) = (0, 0, 0);
        let mut lost_ack = false;
        let mut now = ZERO;
        for _ in 0..100_000 {
            while written < size {
                let offset = written % pattern.len();
                let end = pattern.len().min(offset + size - written);
                let count = a.write(&pattern[offset..end]);
                if count == 0 {
                    break;
                }
                written += count;
            }
            if written == size {
                a.close(now);
            }
            for p in packets(&mut a, now) {
                if data(&p) {
                    n += 1;
                    if n % 997 == 1 {
                        continue;
                    }
                }
                assert!(b.receive(now, &p));
                b.read(now, |bytes| {
                    for &byte in bytes {
                        assert_eq!(byte, pattern[read % pattern.len()]);
                        read += 1;
                    }
                });
                if b.state() == State::PeerClosed {
                    assert_eq!(read, size);
                    b.close(now);
                }
                for reply in packets(&mut b, now) {
                    if !lost_ack {
                        lost_ack = true;
                        continue;
                    }
                    assert!(a.receive(now, &reply));
                }
            }
            deliver(&mut b, &mut a, now);
            if a.state() == State::Finished && b.state() == State::Finished {
                break;
            }
            now += Duration::from_millis(1);
        }
        assert!(lost_ack && n >= 2);
        assert_eq!(read, size);
        assert_eq!(a.state(), State::Finished);
        assert_eq!(b.state(), State::Finished);
    }
}

#[test]
fn graceful_close_from_either_side_and_port_reuse() {
    for reverse in [false, true] {
        let (mut a, mut b) = connected();
        if reverse {
            std::mem::swap(&mut a, &mut b);
        }
        assert_eq!(a.write(b"end"), 3);
        a.close(ZERO);
        deliver(&mut a, &mut b, ZERO);
        assert_ne!(a.state(), State::Finished);
        assert_eq!(b.state(), State::PeerClosed);
        let mut payload = vec![];
        b.read(ZERO, |bytes| payload.extend_from_slice(bytes));
        assert_eq!(payload, b"end");
        assert_eq!(b.read(ZERO, |_| {}), 0);
        b.close(ZERO);
        deliver(&mut b, &mut a, ZERO);
        deliver(&mut a, &mut b, ZERO);
        assert_eq!(a.state(), State::Finished);
        assert_eq!(b.state(), State::Finished);
    }
}

fn times_out(mut endpoint: Endpoint) {
    let mut now = ZERO;
    for _ in 0..100 {
        match endpoint.take_packet(now) {
            Ok(Some(_)) => continue,
            Ok(None) => {
                let next = endpoint.deadline().unwrap();
                assert!(
                    next > now && next <= Duration::from_secs(100),
                    "{now:?} -> {next:?}"
                );
                now = next;
            }
            Err(e) => {
                assert_eq!(e.kind(), ErrorKind::TimedOut);
                return;
            }
        }
    }
    panic!("no timeout");
}

#[test]
fn unanswered_syn_and_half_open_server_expire() {
    let (mut a, mut b) = pair();
    deliver(&mut a, &mut b, ZERO);
    times_out(a);
    times_out(b);
    times_out(pair().1);
}

#[test]
fn vanished_peer_expires_with_or_without_outstanding_data() {
    let (mut a, mut b) = connected();
    a.write(&[0xaa; 10]);
    times_out(a);
    assert_eq!(b.deadline(), Some(Duration::from_secs(100)));
    assert!(b.take_packet(Duration::from_secs(99)).is_ok());
    assert_eq!(
        b.take_packet(Duration::from_secs(100)).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
}

#[test]
fn endpoints_choose_new_sequences_and_timestamp_offsets() {
    let syn = || pair().0.take_packet(ZERO).unwrap().unwrap();
    let (a, b) = (syn(), syn());
    assert_ne!(sequence(&a), sequence(&b));
    let timestamp = |p: &[u8]| {
        let offset = 40 + p[40..].windows(2).position(|w| w == [8, 10]).unwrap();
        u32::from_be_bytes(p[offset + 2..offset + 6].try_into().unwrap())
    };
    assert_ne!(timestamp(&a), timestamp(&b));
}

fn checksum(chunks: &[&[u8]]) -> [u8; 2] {
    let mut sum: u32 = chunks
        .iter()
        .flat_map(|slice| slice.chunks(2))
        .map(|w| u32::from(u16::from_be_bytes([w[0], w.get(1).copied().unwrap_or(0)])))
        .sum();
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    (!(sum as u16)).to_be_bytes()
}

// Preserve checksums when testing deeper parser failures.
fn repair(p: &mut [u8]) {
    p[10..12].fill(0);
    let ip = checksum(&[&p[..20]]);
    p[10..12].copy_from_slice(&ip);
    p[36..38].fill(0);
    let len = ((p.len() - 20) as u16).to_be_bytes();
    let tcp = checksum(&[&p[12..20], &[0, 6], &len, &p[20..]]);
    p[36..38].copy_from_slice(&tcp);
}

#[test]
fn reset_is_an_error_instead_of_a_completed_transfer() {
    let (mut a, mut b) = connected();
    b.write(b"x");
    let mut p = b.take_packet(ZERO).unwrap().unwrap();
    p.truncate(40);
    p[2..4].copy_from_slice(&40u16.to_be_bytes());
    p[32] = 0x50;
    p[33] = 0x14;
    repair(&mut p);
    assert!(a.receive(ZERO, &p));
    assert_eq!(
        a.take_packet(ZERO).unwrap_err().kind(),
        ErrorKind::ConnectionReset
    );
}

#[test]
fn rejects_malformed_packets_and_preserves_listener() {
    let (mut a, mut b) = pair();
    let syn = a.take_packet(ZERO).unwrap().unwrap();
    for end in 0..syn.len() {
        assert!(!b.receive(ZERO, &syn[..end]));
    }
    for (idx, val) in [
        (0, 0x65),
        (0, 0x44),
        (0, 0x4f),
        (9, 17),
        (6, 0x20),
        (7, 1),
        (32, 0x40),
        (32, 0xf0),
        (33, 0x03),
        (41, 255),
    ] {
        let mut bad = syn.clone();
        bad[idx] = val;
        repair(&mut bad);
        assert!(!b.receive(ZERO, &bad), "byte {idx} set to {val}");
    }
    for idx in [10, 36] {
        let mut bad = syn.clone();
        bad[idx] ^= 1;
        assert!(!b.receive(ZERO, &bad));
    }
    let mut wrong = syn.clone();
    wrong[20] ^= 1;
    repair(&mut wrong);
    assert!(!b.receive(ZERO, &wrong));
    assert!(packets(&mut b, ZERO).is_empty());
    assert!(b.receive(ZERO, &syn));
    assert_eq!(packets(&mut b, ZERO).len(), 1);
}

#[test]
fn retransmits_lost_final_ack_during_time_wait() {
    let (mut a, mut b) = connected();
    a.close(ZERO);
    deliver(&mut a, &mut b, ZERO);
    b.close(ZERO);
    deliver(&mut b, &mut a, ZERO);
    let original = packets(&mut a, ZERO);
    assert_eq!(original.len(), 1);
    assert_eq!(a.state(), State::Finished);
    let retry = b.deadline().unwrap();
    let fin = b.take_packet(retry).unwrap().unwrap();
    let mut corrupt = fin.clone();
    corrupt[36] ^= 1;
    assert!(!a.receive(retry, &corrupt));
    assert!(packets(&mut a, retry).is_empty());
    assert!(a.receive(retry, &fin));
    let replay = packets(&mut a, retry);
    assert_eq!(replay, original);
    assert!(b.receive(retry, &replay[0]));
    assert_eq!(b.state(), State::Finished);
}

#[test]
fn full_receive_window_reopens_without_losing_queued_data() {
    let (mut a, mut b) = connected();
    const MIB: usize = 1 << 20;
    let bytes = vec![0x5a; 3 * MIB];
    let mut written = a.write(&bytes);
    assert_eq!(written, MIB);
    assert_eq!(a.write(&[0]), 0);
    let mut now = ZERO;
    let mut closed_window = false;
    for _ in 0..5000 {
        if let Some(packet) = a.take_packet(now).unwrap() {
            assert!(b.receive(now, &packet));
        }
        for ack in packets(&mut b, now) {
            closed_window |= ack[34..36] == [0, 0];
            assert!(a.receive(now, &ack));
        }
        written += a.write(&bytes[written..]);
        if closed_window {
            break;
        }
        now += Duration::from_millis(1);
    }
    assert!(closed_window);
    assert_eq!(a.queued(), MIB);
    let check = |data: &[u8]| assert!(data.iter().all(|&b| b == 0x5a));
    let read = b.read(now, check);
    // Scaling the advertised receive window rounds down to units of 64 bytes.
    assert!((2 * MIB - 63..=2 * MIB).contains(&read), "read {read}");
    assert_eq!(read + a.queued(), written);
    for _ in 0..2000 {
        deliver(&mut b, &mut a, now);
        written += a.write(&bytes[written..]);
        if written == bytes.len() {
            a.close(now);
        }
        deliver(&mut a, &mut b, now);
        if b.state() == State::PeerClosed {
            break;
        }
        now += Duration::from_millis(1);
    }
    assert_eq!(b.state(), State::PeerClosed);
    assert_eq!(read + b.read(now, check), 3 * MIB);
}
