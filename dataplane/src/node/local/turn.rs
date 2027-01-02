//! Split TCP without a proxy. The TUN reader hands the packets of a connection straight back to
//! Linux, which then ends the connection at a socket of this node. Both directions leave through
//! TUN: a packet from `own:a` to `peer:b` comes back as one from `peer:c` to `own:d`.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::node::FlowIdExt;
use crate::node::config::LocalConfig;
use crate::node::packet::Packet;

/// The virtio header in front of each packet of a TUN interface with offloads.
const VNET: usize = 10;
const NEEDS_CSUM: u8 = 1;
const MAX_CONNECTIONS: usize = 4096;
const RETRY_AFTER: Duration = Duration::from_secs(60);

/// The TUN reader and the entry each remember failures for their own clients.
#[derive(Default)]
pub(crate) struct Failures(HashMap<(Ipv4Addr, u16), Instant>);

impl Failures {
    pub fn contains(&self, server: (Ipv4Addr, u16)) -> bool {
        self.0
            .get(&server)
            .is_some_and(|until| Instant::now() < *until)
    }

    pub fn remember(&mut self, server: (Ipv4Addr, u16)) {
        let now = Instant::now();
        self.0.retain(|_, until| now < *until);
        if self.0.len() < MAX_CONNECTIONS {
            self.0.insert(server, now + RETRY_AFTER);
        }
    }
}

const FIN: u8 = 1;
const SYN: u8 = 2;
const RST: u8 = 4;
const ACK: u8 = 16;

/// A packet's own port, its peer, and the peer's port.
pub(crate) type Key = (u16, Ipv4Addr, u16);

/// One direction of a connection. It lasts as long as the two sockets that it joins, and both are on
/// this node: Linux announces the end of each with a reset or a FIN.
#[derive(Default)]
struct Entry {
    id: u64,
    /// The source and target port after the turn.
    ports: (u16, u16),
    /// The SYN, while the split path is being opened.
    held: Option<Vec<u8>>,
    /// The socket of this node has answered, or got an answer.
    open: bool,
    /// The acknowledgment that this direction's FIN still needs.
    fin: Option<u32>,
    /// A FIN has passed in one of the directions.
    closing: bool,
    /// This direction's FIN has arrived.
    done: bool,
}

pub(crate) enum Command {
    /// The node's listener is open at this port.
    Listen(u16),
    /// The split path works: hand over the held SYN.
    Turn(Key, u64),
    /// Lets a socket of this node reach a local server with the address of the distant client.
    Dial(Key, u16, oneshot::Sender<Turned>),
    End {
        key: Key,
        id: u64,
        failed: bool,
    },
}

/// One connection in the reader's table. Dropping it, after the socket, ends the connection there:
/// a SYN that is still held then goes into the tunnel.
pub(crate) struct Turned {
    pub(crate) key: Key,
    id: u64,
    /// Further connections to this server take the tunnel for a while.
    pub(crate) failed: bool,
    commands: mpsc::UnboundedSender<Command>,
}

impl Turned {
    pub(crate) fn turn(&self) {
        let _ = self.commands.send(Command::Turn(self.key, self.id));
    }
}

impl Drop for Turned {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::End {
            key: self.key,
            id: self.id,
            failed: self.failed,
        });
    }
}

/// The side of the tasks that open the split paths.
pub(crate) struct Turns {
    pub(crate) asks: mpsc::Receiver<Turned>,
    /// Each connection sends at most three commands, so the table bounds this queue.
    pub(crate) commands: mpsc::UnboundedSender<Command>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Tunnel,
    /// The frame must be written back.
    Turned,
    /// The reader keeps the SYN until the split path has answered.
    Kept,
}

/// The reader's table. Only the reader touches it.
pub struct Turner {
    config: LocalConfig,
    listener: Option<u16>,
    table: HashMap<Key, Entry>,
    failed: Failures,
    next_id: u64,
    asks: mpsc::Sender<Turned>,
    tasks: mpsc::UnboundedSender<Command>,
    commands: mpsc::UnboundedReceiver<Command>,
}

/// The entry of the other direction.
fn partner((_, peer, _): Key, ports: (u16, u16)) -> Key {
    (ports.1, peer, ports.0)
}

fn be16(bytes: &[u8], at: usize) -> u16 {
    u16::from_be_bytes([bytes[at], bytes[at + 1]])
}

fn be32(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap())
}

impl Turner {
    /// The split stream already reports this connection under the website's address.
    pub(super) fn website_reply(&self, packet: &Packet) -> bool {
        self.listener == Some(packet.flow_id.src_port())
            && self.config.is_entry()
            && self.config.client(packet.flow_id.dst_ip()).is_some()
            && packet.tcp_flags().is_some()
    }

    pub(crate) fn new(config: &LocalConfig) -> (Self, Turns) {
        let (asks, asked) = mpsc::channel(1024);
        let (tasks, commands) = mpsc::unbounded_channel();
        let turns = Turns {
            asks: asked,
            commands: tasks.clone(),
        };
        let turner = Self {
            config: config.clone(),
            listener: None,
            table: HashMap::new(),
            failed: Failures::default(),
            next_id: 0,
            asks,
            tasks,
            commands,
        };
        (turner, turns)
    }

    /// Waits for a task. Returns a SYN that was held, and where it goes now.
    pub(super) async fn answer(turner: &mut Option<Self>) -> Option<(Verdict, Vec<u8>)> {
        match turner {
            Some(turner) => {
                let command = turner.commands.recv().await?;
                turner.obey(command)
            }
            None => std::future::pending().await,
        }
    }

    /// Decides about one frame from the TUN interface, and turns it in place.
    pub(super) fn check(&mut self, frame: &mut [u8]) -> Verdict {
        let Some(tcp) = self.own_tcp(frame) else {
            return Verdict::Tunnel;
        };
        let peer = Ipv4Addr::from_bits(be32(frame, VNET + 16));
        let key = (be16(frame, tcp), peer, be16(frame, tcp + 2));
        let flags = frame[tcp + 13];
        let Some(entry) = self.table.get(&key) else {
            return match flags & (SYN | ACK) {
                SYN => self.hold(key, frame),
                _ => Verdict::Tunnel,
            };
        };
        if entry.held.is_some() {
            return Verdict::Kept;
        }
        let ports = entry.ports;
        // The node's listener never refuses, so this is a firewall. The tunnel may still work.
        if flags & RST != 0 && !entry.open && Some(key.0) == self.listener {
            return Verdict::Kept;
        }
        if entry.closing || flags & (SYN | FIN | RST) != 0 {
            self.follow(key, ports, frame, tcp);
        }
        turn(frame, tcp, ports);
        Verdict::Turned
    }

    /// Where the TCP header starts, if this is a whole TCP packet from the node's own address.
    fn own_tcp(&self, frame: &[u8]) -> Option<usize> {
        let ip = frame.get(VNET..).filter(|ip| ip.len() >= 40)?;
        let fragment = be16(ip, 6) & 0x3fff != 0;
        let header = usize::from(ip[0] & 15) * 4;
        (ip[0] >> 4 == 4
            && ip[9] == 6
            && !fragment
            && ip[12..16] == self.config.local_address.octets()
            && (20..=ip.len() - 20).contains(&header))
        .then_some(VNET + header)
    }

    fn hold(&mut self, key: Key, frame: &[u8]) -> Verdict {
        let (source, peer, target) = key;
        let difference = peer.to_bits() ^ self.config.local_address.to_bits();
        let outside = difference & self.config.local_netmask.to_bits() != 0;
        // The entry node passes its packets on. It has no socket of this client.
        let client = self.config.client(peer).is_some();
        if outside || client || self.failed.contains((peer, target)) {
            return Verdict::Tunnel;
        }
        let ports = self.listener.map(|listener| (source, listener));
        let Some(turned) = ports.and_then(|ports| self.insert(key, ports)) else {
            return Verdict::Tunnel;
        };
        self.table.get_mut(&key).unwrap().held = Some(frame.to_vec());
        if self.asks.try_send(turned).is_err() {
            self.remove(key);
            return Verdict::Tunnel;
        }
        Verdict::Kept
    }

    /// Makes the entries of both directions, unless one is in use, both are the same, or the table is
    /// full. Linux can give a dial the very port that the client asked for.
    fn insert(&mut self, key: Key, ports: (u16, u16)) -> Option<Turned> {
        let back = partner(key, ports);
        let used = [key, back].iter().any(|key| self.table.contains_key(key));
        if used || key == back || self.table.len() >= 2 * MAX_CONNECTIONS {
            return None;
        }
        self.next_id += 1;
        for (key, ports) in [(key, ports), (back, (key.2, key.0))] {
            let id = self.next_id;
            let entry = Entry {
                id,
                ports,
                ..Default::default()
            };
            self.table.insert(key, entry);
        }
        Some(Turned {
            key,
            id: self.next_id,
            failed: false,
            commands: self.tasks.clone(),
        })
    }

    fn remove(&mut self, key: Key) {
        if let Some(entry) = self.table.remove(&key) {
            self.table.remove(&partner(key, entry.ports));
        }
    }

    /// The table forgets a connection with its reset, or when both ends have got the other's FIN.
    fn follow(&mut self, key: Key, ports: (u16, u16), frame: &[u8], tcp: usize) {
        let flags = frame[tcp + 13];
        let back = partner(key, ports);
        let [Some(this), Some(other)] = self.table.get_disjoint_mut([&key, &back]) else {
            return;
        };
        if flags & RST != 0 {
            // A refusal also has ACK. A bare reset before the handshake only ends an old connection
            // that answered the SYN, and the socket goes on connecting.
            if this.open || flags & ACK != 0 {
                self.remove(key);
            }
            return;
        }
        if flags & (SYN | ACK) == SYN | ACK {
            (this.open, other.open) = (true, true);
        }
        if flags & FIN != 0 {
            let header = u32::from(frame[tcp + 12] >> 4) * 4;
            let payload = ((frame.len() - tcp) as u32).saturating_sub(header);
            this.fin = Some(be32(frame, tcp + 4).wrapping_add(payload + 1));
            (this.closing, other.closing) = (true, true);
        }
        other.done |= flags & ACK != 0 && other.fin == Some(be32(frame, tcp + 8));
        if this.done && other.done {
            self.remove(key);
        }
    }

    fn obey(&mut self, command: Command) -> Option<(Verdict, Vec<u8>)> {
        match command {
            Command::Listen(port) => self.listener = Some(port),
            Command::Turn(key, id) => {
                let entry = self.table.get_mut(&key).filter(|entry| entry.id == id)?;
                let mut frame = entry.held.take()?;
                let ports = entry.ports;
                let tcp = self.own_tcp(&frame)?;
                turn(&mut frame, tcp, ports);
                return Some((Verdict::Turned, frame));
            }
            Command::Dial(key, server, reply) => {
                if let Some(turned) = self.insert(key, (key.2, server)) {
                    let _ = reply.send(turned);
                }
            }
            Command::End { key, id, failed } => {
                if failed {
                    self.failed.remember((key.1, key.2));
                }
                let entry = self.table.get_mut(&key).filter(|entry| entry.id == id)?;
                let held = entry.held.take();
                // The last packets of an open connection still have to pass.
                if !entry.open {
                    self.remove(key);
                }
                return held.map(|frame| (Verdict::Tunnel, frame));
            }
        }
        None
    }
}

/// Swaps the addresses and sets new ports. The sum over the addresses stays the same, and only a
/// complete checksum covers the ports. Linux completes the partial ones later.
fn turn(frame: &mut [u8], tcp: usize, ports: (u16, u16)) {
    if frame[0] & NEEDS_CSUM == 0 {
        let mut sum = u32::from(!be16(frame, tcp + 16));
        for (at, new) in [(tcp, ports.0), (tcp + 2, ports.1)] {
            sum += u32::from(!be16(frame, at)) + u32::from(new);
        }
        while sum > 0xffff {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        frame[tcp + 16..tcp + 18].copy_from_slice(&(!(sum as u16)).to_be_bytes());
    }
    frame[tcp..tcp + 2].copy_from_slice(&ports.0.to_be_bytes());
    frame[tcp + 2..tcp + 4].copy_from_slice(&ports.1.to_be_bytes());
    let (source, target) = frame[VNET + 12..VNET + 20].split_at_mut(4);
    source.swap_with_slice(target);
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);
    const PEER: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 4);
    const LISTENER: u16 = 7000;

    fn turner() -> (Turner, Turns) {
        let (mut turner, turns) = Turner::new(&LocalConfig {
            local_address: OWN,
            local_netmask: [255, 255, 0, 0].into(),
            ..Default::default()
        });
        turner.obey(Command::Listen(LISTENER));
        (turner, turns)
    }

    /// Adds up 16-bit words like the Internet checksum. A packet with a right one gives 0xffff.
    fn sum(bytes: &[u8]) -> u16 {
        let words = bytes.chunks(2);
        let mut sum: u32 = words
            .map(|w| u32::from(w[0]) << 8 | u32::from(*w.get(1).unwrap_or(&0)))
            .sum();
        while sum > 0xffff {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        sum as u16
    }

    fn pseudo_header(ip: &[u8]) -> Vec<u8> {
        let length = (ip.len() as u16 - 20).to_be_bytes();
        [&ip[12..20], &[0, 6], &length].concat()
    }

    fn checksum_is_right(frame: &[u8]) -> bool {
        let ip = &frame[VNET..];
        sum(&[&pseudo_header(ip), &ip[20..]].concat()) == 0xffff && sum(&ip[..20]) == 0xffff
    }

    struct Segment {
        from: (Ipv4Addr, u16),
        to: (Ipv4Addr, u16),
        flags: u8,
        seq: u32,
        ack: u32,
        payload: usize,
    }

    impl Segment {
        /// As Linux writes it into the TUN interface with a complete checksum.
        fn frame(&self) -> Vec<u8> {
            let mut frame = vec![0; VNET + 40];
            frame.extend((0..self.payload).map(|i| i as u8));
            let ip = &mut frame[VNET..];
            ip[0] = 0x45;
            let length = (ip.len() as u16).to_be_bytes();
            ip[2..4].copy_from_slice(&length);
            ip[8] = 64;
            ip[9] = 6;
            ip[12..16].copy_from_slice(&self.from.0.octets());
            ip[16..20].copy_from_slice(&self.to.0.octets());
            let header = !sum(&ip[..20]);
            ip[10..12].copy_from_slice(&header.to_be_bytes());
            ip[20..22].copy_from_slice(&self.from.1.to_be_bytes());
            ip[22..24].copy_from_slice(&self.to.1.to_be_bytes());
            ip[24..28].copy_from_slice(&self.seq.to_be_bytes());
            ip[28..32].copy_from_slice(&self.ack.to_be_bytes());
            ip[32] = 5 << 4;
            ip[33] = self.flags;
            let tcp = !sum(&[&pseudo_header(ip), &ip[20..]].concat());
            ip[36..38].copy_from_slice(&tcp.to_be_bytes());
            assert!(checksum_is_right(&frame));
            frame
        }
    }

    fn segment(own: u16, peer: u16, flags: u8, seq: u32, ack: u32, payload: usize) -> Vec<u8> {
        let (from, to) = ((OWN, own), (PEER, peer));
        Segment {
            from,
            to,
            flags,
            seq,
            ack,
            payload,
        }
        .frame()
    }

    fn syn(own: u16, peer: u16) -> Vec<u8> {
        segment(own, peer, SYN, 100, 0, 0)
    }

    fn ends(frame: &[u8]) -> [(Ipv4Addr, u16); 2] {
        let address = |at| Ipv4Addr::from_bits(be32(frame, VNET + at));
        let port = |at| be16(frame, VNET + at);
        [(address(12), port(20)), (address(16), port(22))]
    }

    /// The next message of a task, as the reader handles it.
    fn next(turner: &mut Turner) -> Option<(Verdict, Vec<u8>)> {
        let command = turner.commands.try_recv().expect("no message from a task");
        turner.obey(command)
    }

    /// A connection from port 5000 to port 80 of the peer, after the handshake.
    fn open(turner: &mut Turner, turns: &mut Turns) -> Turned {
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        let turned = turns.asks.try_recv().unwrap();
        turned.turn();
        assert_eq!(next(turner).unwrap().0, Verdict::Turned);
        pass(turner, LISTENER, 5000, SYN | ACK, 900, 101, 0);
        pass(turner, 5000, 80, ACK, 101, 901, 0);
        turned
    }

    fn pass(turner: &mut Turner, own: u16, peer: u16, flags: u8, seq: u32, ack: u32, size: usize) {
        let mut frame = segment(own, peer, flags, seq, ack, size);
        assert_eq!(turner.check(&mut frame), Verdict::Turned);
        assert!(checksum_is_right(&frame));
    }

    #[test]
    fn turns_both_directions_between_the_program_and_the_listener() {
        let (mut turner, mut turns) = turner();
        let _turned = open(&mut turner, &mut turns);
        for payload in [0, 1, 1340, 65_000] {
            let mut up = segment(5000, 80, ACK, 101, 901, payload);
            assert_eq!(turner.check(&mut up), Verdict::Turned);
            assert_eq!(ends(&up), [(PEER, 5000), (OWN, LISTENER)]);
            let mut down = segment(LISTENER, 5000, ACK, 901, 101, payload);
            assert_eq!(turner.check(&mut down), Verdict::Turned);
            assert_eq!(ends(&down), [(PEER, 80), (OWN, 5000)]);
            assert!(checksum_is_right(&up) && checksum_is_right(&down));
        }
    }

    #[test]
    fn leaves_a_partial_checksum_to_linux() {
        let (mut turner, mut turns) = turner();
        let _turned = open(&mut turner, &mut turns);
        // Linux has summed the pseudo header only. It adds the ports when it completes the rest.
        let mut frame = segment(5000, 80, ACK, 101, 901, 60_000);
        frame[0] = NEEDS_CSUM;
        let partial = sum(&pseudo_header(&frame[VNET..])).to_be_bytes();
        frame[VNET + 36..VNET + 38].copy_from_slice(&partial);
        assert_eq!(turner.check(&mut frame), Verdict::Turned);
        assert_eq!(frame[VNET + 36..VNET + 38], partial);
        let complete = !sum(&frame[VNET + 20..]);
        frame[VNET + 36..VNET + 38].copy_from_slice(&complete.to_be_bytes());
        assert!(checksum_is_right(&frame));
    }

    #[test]
    fn holds_a_syn_drops_its_repeats_and_turns_it_once_the_path_works() {
        let (mut turner, mut turns) = turner();
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        let turned = turns.asks.try_recv().unwrap();
        assert_eq!(turned.key, (5000, PEER, 80));
        assert!(turns.asks.try_recv().is_err(), "a repeat asked again");
        turned.turn();
        let (verdict, frame) = next(&mut turner).unwrap();
        assert_eq!(verdict, Verdict::Turned);
        assert_eq!(ends(&frame), [(PEER, 5000), (OWN, LISTENER)]);
        assert!(checksum_is_right(&frame));
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Turned);
    }

    #[test]
    fn a_path_that_does_not_open_sends_the_held_syn_into_the_tunnel() {
        for failed in [false, true] {
            let (mut turner, mut turns) = turner();
            assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
            turns.asks.try_recv().unwrap().failed = failed;
            let released = next(&mut turner).unwrap();
            assert_eq!(released, (Verdict::Tunnel, syn(5000, 80)));
            assert!(turner.table.is_empty());
            // A refusal says nothing about the path. Another server isn't affected either.
            let again = if failed {
                Verdict::Tunnel
            } else {
                Verdict::Kept
            };
            assert_eq!(turner.check(&mut syn(5001, 80)), again);
            assert_eq!(turner.check(&mut syn(5002, 443)), Verdict::Kept);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_server_is_tried_again_after_a_minute() {
        let (mut turner, _turns) = turner();
        turner.failed.remember((PEER, 80));
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Tunnel);
        tokio::time::advance(RETRY_AFTER).await;
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
    }

    #[test]
    fn a_turn_that_linux_never_answered_is_forgotten_at_once() {
        let (mut turner, mut turns) = turner();
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        let mut turned = turns.asks.try_recv().unwrap();
        turned.turn();
        assert!(next(&mut turner).is_some());
        turned.failed = true;
        drop(turned);
        assert!(next(&mut turner).is_none());
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Tunnel);
        assert!(turner.table.is_empty());
    }

    #[test]
    fn a_reset_passes_and_ends_the_entry() {
        for own in [5000, LISTENER] {
            let (mut turner, mut turns) = turner();
            let _turned = open(&mut turner, &mut turns);
            let peer = if own == 5000 { 80 } else { 5000 };
            pass(&mut turner, own, peer, RST | ACK, 101, 901, 0);
            assert!(turner.table.is_empty());
        }
    }

    #[test]
    fn a_connection_ends_when_both_sides_have_confirmed_the_other_ones_end() {
        let (mut turner, mut turns) = turner();
        let turned = open(&mut turner, &mut turns);
        pass(&mut turner, 5000, 80, FIN | ACK, 101, 901, 10);
        pass(&mut turner, LISTENER, 5000, ACK, 901, 112, 0);
        // Half closed: the answer can take as long as it wants.
        pass(&mut turner, LISTENER, 5000, ACK, 901, 112, 1000);
        pass(&mut turner, LISTENER, 5000, FIN | ACK, 1901, 112, 99);
        // The node's socket is gone, but the program hasn't read everything yet.
        drop(turned);
        assert!(next(&mut turner).is_none());
        pass(&mut turner, 5000, 80, ACK, 112, 1901, 0);
        assert_eq!(turner.table.len(), 2);
        pass(&mut turner, 5000, 80, ACK, 112, 2001, 0);
        assert!(turner.table.is_empty());
    }

    #[test]
    fn the_late_end_of_an_old_task_leaves_a_new_connection_from_the_same_port_alone() {
        let (mut turner, mut turns) = turner();
        let old = open(&mut turner, &mut turns);
        pass(&mut turner, 5000, 80, RST, 101, 0, 0);
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        drop(old);
        assert!(next(&mut turner).is_none());
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        turns.asks.try_recv().unwrap().turn();
        assert_eq!(next(&mut turner).unwrap().0, Verdict::Turned);
    }

    #[test]
    fn only_tcp_from_this_node_to_nextminis_network_leaves_the_tunnel() {
        let (mut turner, _turns) = turner();
        let outside = Segment {
            to: ([10, 1, 0, 4].into(), 80),
            ..first(OWN)
        };
        let routed = first([10, 0, 0, 9].into());
        let mut udp = syn(5000, 80);
        udp[VNET + 9] = 17;
        let mut fragment = syn(5000, 80);
        fragment[VNET + 6] = 0x20;
        let mut options = syn(5000, 80);
        options[VNET] = 0x4f;
        let short = syn(5000, 80)[..VNET + 39].to_vec();
        for mut frame in [
            outside.frame(),
            routed.frame(),
            udp,
            fragment,
            options,
            short,
            segment(5000, 80, ACK, 101, 901, 10),
            segment(5000, 80, RST, 101, 901, 0),
            Vec::new(),
        ] {
            let before = frame.clone();
            assert_eq!(turner.check(&mut frame), Verdict::Tunnel);
            assert_eq!(frame, before);
        }
    }

    fn first(from: Ipv4Addr) -> Segment {
        Segment {
            from: (from, 5000),
            to: (PEER, 80),
            flags: SYN,
            seq: 100,
            ack: 0,
            payload: 0,
        }
    }

    #[test]
    fn a_source_port_in_use_with_another_target_port_takes_the_tunnel() {
        let (mut turner, mut turns) = turner();
        let _turned = open(&mut turner, &mut turns);
        assert_eq!(turner.check(&mut syn(5000, 443)), Verdict::Tunnel);
        pass(&mut turner, 5000, 80, ACK, 101, 901, 0);
    }

    #[test]
    fn without_a_listener_everything_takes_the_tunnel() {
        let (mut turner, turns) = turner();
        turner.listener = None;
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Tunnel);
        turner.listener = Some(LISTENER);
        drop(turns);
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Tunnel);
        assert!(turner.table.is_empty());
    }

    #[test]
    fn a_full_table_uses_the_tunnel_until_a_connection_ends() {
        let (mut turner, mut turns) = turner();
        let _turned = open(&mut turner, &mut turns);
        let mut held = Vec::new();
        for port in 1..MAX_CONNECTIONS as u16 {
            held.push(turner.insert((port, PEER, 81), (port, LISTENER)).unwrap());
        }
        assert_eq!(turner.check(&mut syn(6000, 80)), Verdict::Tunnel);
        pass(&mut turner, 5000, 80, RST, 101, 0, 0);
        assert_eq!(turner.check(&mut syn(6000, 80)), Verdict::Kept);
        assert_eq!(turner.table.len(), 2 * MAX_CONNECTIONS);
    }

    fn dial(turner: &mut Turner, turns: &Turns, own: u16) -> oneshot::Receiver<Turned> {
        let (reply, answer) = oneshot::channel();
        let command = Command::Dial((own, PEER, 5000), 80, reply);
        turns.commands.send(command).unwrap();
        assert!(next(turner).is_none());
        answer
    }

    #[test]
    fn a_registered_dial_shows_a_local_server_the_address_of_the_client() {
        // A socket at port 6000 connects to the client's address, and reaches port 80 here.
        let (mut turner, turns) = turner();
        let turned = dial(&mut turner, &turns, 6000).try_recv().unwrap();
        let mut syn = syn(6000, 5000);
        assert_eq!(turner.check(&mut syn), Verdict::Turned);
        assert_eq!(ends(&syn), [(PEER, 5000), (OWN, 80)]);
        let mut server = segment(80, 5000, SYN | ACK, 900, 101, 0);
        assert_eq!(turner.check(&mut server), Verdict::Turned);
        assert_eq!(ends(&server), [(PEER, 5000), (OWN, 6000)]);
        // A second stream can't claim the same client and server.
        assert!(dial(&mut turner, &turns, 6001).try_recv().is_err());
        drop(turned);
    }

    #[test]
    fn a_dial_that_was_given_up_leaves_the_answer_of_the_server_to_the_tunnel() {
        let (mut turner, turns) = turner();
        let turned = dial(&mut turner, &turns, 6000).try_recv().unwrap();
        pass(&mut turner, 6000, 5000, SYN, 100, 0, 0);
        drop(turned);
        assert!(next(&mut turner).is_none());
        let mut server = segment(80, 5000, SYN | ACK, 900, 101, 0);
        assert_eq!(turner.check(&mut server), Verdict::Tunnel);
        // The task can also end before the reader has answered.
        let (reply, answer) = oneshot::channel();
        drop(answer);
        let command = Command::Dial((6000, PEER, 5000), 80, reply);
        turns.commands.send(command).unwrap();
        assert!(next(&mut turner).is_none() && next(&mut turner).is_none());
        assert!(turner.table.is_empty());
    }

    #[test]
    fn a_dial_from_the_very_port_that_the_client_asked_for_is_refused() {
        // Both directions would have the same key.
        let (mut turner, turns) = turner();
        let (reply, mut answer) = oneshot::channel();
        let command = Command::Dial((40001, PEER, 5000), 40001, reply);
        turns.commands.send(command).unwrap();
        assert!(next(&mut turner).is_none());
        assert!(answer.try_recv().is_err());
        assert_eq!(turner.check(&mut syn(40001, 5000)), Verdict::Kept);
        assert_eq!(turner.table.len(), 2);
    }

    #[test]
    fn a_socket_that_still_connects_keeps_its_entry_when_it_resets_an_old_connection() {
        // At the first node, the listener's old connection answers the program's SYN.
        let (mut turner, mut turns) = turner();
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        let turned = turns.asks.try_recv().unwrap();
        turned.turn();
        assert!(next(&mut turner).is_some());
        pass(&mut turner, LISTENER, 5000, ACK, 7, 8, 0);
        pass(&mut turner, 5000, 80, RST, 8, 0, 0);
        pass(&mut turner, 5000, 80, SYN, 100, 0, 0);
        // At the last node, it is the server's old connection, and the node's own dial.
        let _dial = dial(&mut turner, &turns, 6000).try_recv().unwrap();
        pass(&mut turner, 6000, 5000, SYN, 100, 0, 0);
        pass(&mut turner, 80, 5000, ACK, 7, 8, 0);
        pass(&mut turner, 6000, 5000, RST, 8, 0, 0);
        pass(&mut turner, 6000, 5000, SYN, 100, 0, 0);
        assert!(turns.asks.try_recv().is_err(), "asked for another path");
        // A refusal by the server still ends it.
        pass(&mut turner, 80, 5000, RST | ACK, 0, 101, 0);
        assert_eq!(turner.table.len(), 2);
    }

    #[test]
    fn a_firewall_that_resets_the_turned_syn_is_not_taken_for_the_server() {
        let (mut turner, mut turns) = turner();
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        let mut turned = turns.asks.try_recv().unwrap();
        turned.turn();
        assert!(next(&mut turner).is_some());
        for _ in 0..2 {
            let mut reset = segment(LISTENER, 5000, RST | ACK, 0, 101, 0);
            assert_eq!(turner.check(&mut reset), Verdict::Kept);
            pass(&mut turner, 5000, 80, SYN, 100, 0, 0);
        }
        turned.failed = true;
        drop(turned);
        assert!(next(&mut turner).is_none());
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Tunnel);
    }

    #[test]
    fn a_connection_to_a_tailscale_client_takes_the_tunnel_at_once() {
        let (mut turner, _turns) = turner();
        let client = || {
            let to = ([10, 0, 128, 1].into(), 80);
            Segment { to, ..first(OWN) }.frame()
        };
        turner.config.entry = Some(2);
        assert_eq!(turner.check(&mut client()), Verdict::Tunnel);
        assert_eq!(turner.check(&mut syn(5000, 80)), Verdict::Kept);
        // Without an entry node, this is the address of a node.
        turner.config.entry = None;
        assert_eq!(turner.check(&mut client()), Verdict::Kept);
    }
}
