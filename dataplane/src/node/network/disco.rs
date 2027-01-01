//! Disco, the messages with which a Tailscale client looks for a direct way to this node. The
//! client tries every address it knows and uses the one that answers.
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};

use ahash::AHashMap;
use crypto_box::{PublicKey, SalsaBox, SecretKey, aead::Aead};

const MAGIC: [u8; 6] = *b"TS\xf0\x9f\x92\xac";
const NONCE: usize = 24;
const PING: u8 = 1;
const PONG: u8 = 2;

pub(crate) fn is_disco(message: &[u8]) -> bool {
    message.starts_with(&MAGIC)
}

/// The nonce and the box around these bytes.
pub(crate) fn seal(key: &SalsaBox, plain: &[u8]) -> Vec<u8> {
    let nonce: [u8; NONCE] = rand::random();
    let sealed = key.encrypt(&nonce.into(), plain);
    // It fails only for messages of many gigabytes.
    [&nonce[..], &sealed.expect("too long")].concat()
}

pub(crate) fn open(key: &SalsaBox, sealed: &[u8]) -> Option<Vec<u8>> {
    let (nonce, text) = sealed.split_first_chunk::<NONCE>()?;
    key.decrypt(&(*nonce).into(), text).ok()
}

/// Answers the clients. The node key serves as the disco key too.
pub(crate) struct Disco {
    secret: SecretKey,
    public: PublicKey,
    /// The disco key of each client with the key that both sides share. Computing it is the
    /// expensive part, so a stranger's message costs only a lookup.
    clients: AHashMap<[u8; 32], SalsaBox>,
}

impl Disco {
    pub fn new(secret: [u8; 32]) -> Self {
        let secret = SecretKey::from(secret);
        Self {
            public: secret.public_key(),
            secret,
            clients: AHashMap::new(),
        }
    }

    pub fn set_clients(&mut self, keys: HashSet<[u8; 32]>) {
        self.clients.retain(|key, _| keys.contains(key));
        for key in keys {
            let shared = || SalsaBox::new(&PublicKey::from(key), &self.secret);
            self.clients.entry(key).or_insert_with(shared);
        }
    }

    /// The answer to a ping that came from this address. All other types need none.
    pub fn answer(
        &self,
        from: SocketAddr,
        message: &[u8],
    ) -> Result<Option<Vec<u8>>, &'static str> {
        let body = message.get(MAGIC.len()..).unwrap_or_default();
        let (sender, sealed) = body.split_first_chunk().ok_or("short disco message")?;
        let key = self.clients.get(sender);
        let key = key.ok_or("disco message from an unknown machine")?;
        let plain = open(key, sealed).ok_or("disco message with a wrong key")?;
        // Type, version, and the number that the answer repeats.
        let Some(([PING, _], number)) = plain.get(..14).and_then(<[u8]>::split_first_chunk) else {
            return Ok(None);
        };
        let ip = match from.ip() {
            IpAddr::V4(ip) => ip.to_ipv6_mapped(),
            IpAddr::V6(ip) => ip,
        };
        let port = from.port().to_be_bytes();
        let pong = [&[PONG, 0], number, &ip.octets(), &port].concat();
        let own = &self.public.as_bytes()[..];
        Ok(Some([&MAGIC, own, &seal(key, &pong)].concat()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // What Tailscale 1.104.7 sent to an entry node with the key [7; 32].
    const CLIENT: &str = "a47148c687fbac2edeea3fb0d2f1838c27da293f9c09b8a671553dd23226a611";
    const REAL_PING: &str = "9e1acc408d04c5ca5e663d3243f28abdabf390ef8993be2edddaa6d61dd3dbe8c1ce\
        3e5e07a70f95ac2a268cb00039c3e6f9b4386212ad74f2cbabaa3e0daf2abc7c5778e7435825358cf338f24e\
        7b61ae529fd467c5";
    const REAL_CALL_ME_MAYBE: &str = "e6b8d78d7eb32bcb6ac4f9f5722ec4dcc283036cedf85f3878fd8dcd1f\
        63533312309f410f73fac977b2e04877d47539aa2bd8c27a06baf14c7798c4";

    fn real(body: &str) -> Vec<u8> {
        let body = hex::decode([CLIENT, body].concat()).unwrap();
        [&MAGIC[..], &body].concat()
    }

    fn entry() -> Disco {
        let mut disco = Disco::new([7; 32]);
        let key = hex::decode(CLIENT).unwrap().try_into().unwrap();
        disco.set_clients([key].into());
        disco
    }

    #[test]
    fn answers_a_real_ping_with_its_number_and_the_address_it_came_from() {
        let disco = entry();
        let from = "192.0.2.1:46095".parse().unwrap();
        let ping = real(REAL_PING);
        let pong = disco.answer(from, &ping).unwrap().unwrap();
        assert!(is_disco(&ping) && is_disco(&pong) && pong.len() <= ping.len());
        assert_eq!(
            pong[6..38],
            *SecretKey::from([7; 32]).public_key().as_bytes()
        );

        let key = disco.clients.values().next().unwrap();
        let number = &open(key, &ping[38..]).unwrap()[2..14];
        let plain = open(key, &pong[38..]).unwrap();
        assert_eq!((&plain[..2], &plain[2..14]), (&[2, 0][..], number));
        assert_eq!(plain[14..24], [0; 10]);
        assert_eq!(plain[24..], [255, 255, 192, 0, 2, 1, 180, 15]);
    }

    #[test]
    fn other_types_strangers_and_damaged_messages_get_no_answer() {
        let mut disco = entry();
        let from = "192.0.2.1:46095".parse().unwrap();
        assert_eq!(disco.answer(from, &real(REAL_CALL_ME_MAYBE)), Ok(None));
        let key = disco.clients.values().next().unwrap();
        let header = &real("")[..];
        for plain in [&[][..], &[PING], &[PING, 0, 1], &[99, 0, 1, 2]] {
            let message = [header, &seal(key, plain)].concat();
            assert_eq!(disco.answer(from, &message), Ok(None));
        }
        let ping = real(REAL_PING);
        for len in 0..ping.len() {
            assert!(disco.answer(from, &ping[..len]).is_err(), "{len} bytes");
        }
        let mut damaged = ping.clone();
        damaged[123] ^= 1;
        assert!(disco.answer(from, &damaged).is_err());
        disco.set_clients(HashSet::new());
        let stranger = Err("disco message from an unknown machine");
        assert_eq!(disco.answer(from, &ping), stranger);
    }
}
