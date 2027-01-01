//! STUN, with which the entry learns the address that the router in front of it shows to others.
//! It must ask over the socket of the clients, because a router gives each socket its own port.
use std::net::{Ipv4Addr, SocketAddr};

use tokio::time::{Duration, Instant};

const COOKIE: [u8; 4] = [0x21, 0x12, 0xa4, 0x42];
const HEADER: usize = 20;
const XOR_MAPPED_ADDRESS: [u8; 2] = [0, 0x20];
/// Any packet keeps a router's port open for 30 s or more.
const FRESH: Duration = Duration::from_secs(25);
const PAUSE: Duration = Duration::from_secs(1);

/// The disco key of a client, and the key that the relay named as the sender of its call. The
/// answer goes there, because another client can report the same disco key.
pub(crate) type Caller = ([u8; 32], [u8; 32]);

/// The second byte of a WireGuard message is 0.
pub(crate) fn is_answer(message: &[u8]) -> bool {
    message.starts_with(&[1, 1])
}

/// What the entry knows of its outer address, and the clients that want to hear of it.
#[derive(Default)]
pub(crate) struct Outer {
    server: Option<SocketAddr>,
    /// When the last question went out, and its number until the answer comes.
    asked: Option<(Instant, Option<[u8; 12]>)>,
    address: Option<(SocketAddr, Instant)>,
    waiting: Vec<Caller>,
}

impl Outer {
    /// Without a server, nothing is ever asked.
    pub fn new(server: Option<SocketAddr>) -> Self {
        Self {
            // The entry's sockets are for IPv4.
            server: server.filter(SocketAddr::is_ipv4),
            ..Self::default()
        }
    }

    pub fn address(&self) -> Option<SocketAddr> {
        let (address, since) = self.address?;
        (since.elapsed() < FRESH).then_some(address)
    }

    /// Remembers the client for the answer. Returns the question if it is time for one.
    pub fn ask(&mut self, client: Caller) -> Option<(SocketAddr, Vec<u8>)> {
        let server = self.server?;
        let recent = self.asked.is_some_and(|(at, _)| at.elapsed() < PAUSE);
        if !recent {
            // They call again if they still need it.
            self.waiting.clear();
        }
        if !self.waiting.contains(&client) {
            self.waiting.push(client);
        }
        if recent {
            return None;
        }
        let number = rand::random();
        self.asked = Some((Instant::now(), Some(number)));
        Some((server, request(number)))
    }

    /// Takes the address from the answer to the last question, and returns who waits for it.
    pub fn learn(
        &mut self,
        from: SocketAddr,
        message: &[u8],
    ) -> Result<(SocketAddr, Vec<Caller>), &'static str> {
        let asked = self.asked.filter(|_| self.server == Some(from));
        let Some((at, Some(number))) = asked else {
            return Err("unexpected STUN answer");
        };
        let address = parse(message, number).ok_or("invalid STUN answer")?;
        self.asked = Some((at, None));
        self.address = Some((address, at));
        Ok((address, std::mem::take(&mut self.waiting)))
    }
}

/// `derper` answers only if the request names Tailscale's software and ends with a checksum.
fn request(number: [u8; 12]) -> Vec<u8> {
    let length = [0, 20];
    let software = b"\x80\x22\x00\x08tailnode";
    let mut request = [&[0, 1], &length[..], &COOKIE, &number, software].concat();
    let checksum = crc32(&request) ^ 0x5354_554e;
    request.extend_from_slice(&[0x80, 0x28, 0, 4]);
    request.extend_from_slice(&checksum.to_be_bytes());
    request
}

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 * (crc & 1))
        })
    })
}

fn parse(message: &[u8], number: [u8; 12]) -> Option<SocketAddr> {
    let (header, mut attributes) = message.split_first_chunk::<HEADER>()?;
    if !is_answer(header) || header[4..8] != COOKIE || header[8..] != number {
        return None;
    }
    loop {
        let (&[a, b, high, low], rest) = attributes.split_first_chunk()?;
        let len = usize::from(u16::from_be_bytes([high, low]));
        let value = rest.get(..len)?;
        if [a, b] == XOR_MAPPED_ADDRESS {
            let &[_, 1, p, q, ref ip @ ..] = value else {
                return None;
            };
            let ip = u32::from_be_bytes(ip.try_into().ok()?) ^ u32::from_be_bytes(COOKIE);
            let port = u16::from_be_bytes([p ^ COOKIE[0], q ^ COOKIE[1]]);
            return Some((Ipv4Addr::from(ip), port).into());
        }
        attributes = rest.get(len.next_multiple_of(4)..)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NUMBER: [u8; 12] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
    // What derper 1.104.7 answered, and its answer to 127.0.0.1:46095.
    const REQUEST: &str = "000100142112a442000102030405060708090a0b802200087461696c6e6f6465\
        802800048aabad90";
    const ANSWER: &str = "0101000c2112a442000102030405060708090a0b002000080001951d5e12a443";

    fn answer(number: [u8; 12]) -> Vec<u8> {
        let mut answer = hex::decode(ANSWER).unwrap();
        answer[8..20].copy_from_slice(&number);
        answer
    }

    #[test]
    fn derper_understands_the_request_and_its_answer_names_the_address() {
        assert_eq!(hex::encode(request(NUMBER)), REQUEST);
        let real = answer(NUMBER);
        assert!(is_answer(&real) && !is_answer(&[1, 0, 0, 0]));
        let address = "127.0.0.1:46095".parse().ok();
        assert_eq!(parse(&real, NUMBER), address);
        // Another attribute, whose value is padded, may come first.
        let (header, attribute) = real.split_at(HEADER);
        let longer = [header, &[0x80, 0x22, 0, 1, b'x', 0, 0, 0], attribute].concat();
        assert_eq!(parse(&longer, NUMBER), address);
    }

    #[test]
    fn damaged_answers_name_no_address() {
        let real = answer(NUMBER);
        for len in 0..real.len() {
            assert_eq!(parse(&real[..len], NUMBER), None, "{len} bytes");
        }
        // Type, cookie, number, length and family.
        for byte in [0, 4, 8, 19, 22, 23, 25] {
            let mut damaged = real.clone();
            damaged[byte] ^= 2;
            assert_eq!(parse(&damaged, NUMBER), None, "byte {byte}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_last_question_counts_and_all_who_wait_hear_the_answer() {
        let server = "192.0.2.9:3478".parse().unwrap();
        let mut outer = Outer::new(Some(server));
        let caller = |n| ([n; 32], [n + 10; 32]);
        let number = |question: Vec<u8>| question[8..20].try_into().unwrap();
        let (to, first) = outer.ask(caller(1)).unwrap();
        assert_eq!(to, server);
        // At most one question in a second.
        tokio::time::advance(PAUSE - Duration::from_millis(1)).await;
        assert!(outer.ask(caller(2)).is_none() && outer.ask(caller(1)).is_none());
        tokio::time::advance(Duration::from_millis(1)).await;
        let (_, second) = outer.ask(caller(3)).unwrap();
        assert!(outer.ask(caller(4)).is_none());

        let (late, right) = (answer(number(first)), answer(number(second)));
        let other = "192.0.2.8:3478".parse().unwrap();
        assert!(outer.learn(server, &late).is_err() && outer.learn(other, &right).is_err());
        assert_eq!(outer.address(), None);
        let address = "127.0.0.1:46095".parse().unwrap();
        let learned = outer.learn(server, &right);
        assert_eq!(learned, Ok((address, vec![caller(3), caller(4)])));
        assert_eq!(outer.address(), Some(address));
        assert!(
            outer.learn(server, &right).is_err(),
            "the same answer again"
        );
        tokio::time::advance(FRESH).await;
        assert_eq!(outer.address(), None);
    }

    #[test]
    fn without_an_ipv4_relay_nothing_is_asked() {
        for server in [None, "[2001:db8::1]:3478".parse().ok()] {
            assert!(Outer::new(server).ask(([1; 32], [2; 32])).is_none());
        }
    }
}
