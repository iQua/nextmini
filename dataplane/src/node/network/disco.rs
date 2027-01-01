//! Disco, the messages with which a Tailscale client looks for a direct way to this node. The
//! client tries every address it knows and uses the one that answers.
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use ahash::AHashMap;
use crypto_box::{PublicKey, SalsaBox, SecretKey, aead::Aead};
use network_interface::{NetworkInterface, NetworkInterfaceConfig};
use tokio::time::{Duration, Instant};

use crate::node::config::LocalConfig;

const MAGIC: [u8; 6] = *b"TS\xf0\x9f\x92\xac";
const NONCE: usize = 24;
const PING: u8 = 1;
const PONG: u8 = 2;
const CALL_ME_MAYBE: u8 = 3;
/// A call names more only if the client has very many interfaces. The outer address comes first.
const MAX_CALL: usize = 2048;
/// A client can make the entry send pings to addresses of its choice. So each call gets only so
/// many, and each client only one round in this time. An honest one calls every 5 s.
const MAX_PINGS: usize = 8;
const ROUND: Duration = Duration::from_secs(4);
/// How long the list of this machine's addresses counts.
const INTERFACES: Duration = Duration::from_secs(30);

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

#[derive(Debug, PartialEq)]
pub(crate) enum Answer {
    Pong(Vec<u8>),
    /// The client with this disco key has no direct way, and can be tried at these addresses.
    Call([u8; 32], Vec<SocketAddr>),
}

struct Client {
    node_key: [u8; 32],
    shared: SalsaBox,
    called: Option<Instant>,
}

/// Answers the clients. The node key serves as the disco key too.
pub(crate) struct Disco {
    secret: SecretKey,
    public: PublicKey,
    /// The disco key of each client with the key that both sides share. Computing it is the
    /// expensive part, so a stranger's message costs only a lookup.
    clients: AHashMap<[u8; 32], Client>,
    /// Base and mask of this Nextmini network's addresses, which are never pinged.
    networks: [(Ipv4Addr, Ipv4Addr); 2],
    /// Nor are the addresses of this machine.
    own: Option<(Instant, Vec<IpAddr>)>,
}

impl Disco {
    pub fn new(secret: [u8; 32], config: &LocalConfig) -> Self {
        let bases = [config.virtual_base_addr, config.user_space_base_addr];
        let secret = SecretKey::from(secret);
        Self {
            public: secret.public_key(),
            secret,
            clients: AHashMap::new(),
            networks: bases.map(|base| (base, config.local_netmask)),
            own: None,
        }
    }

    /// From the disco key of each client to its node key.
    pub fn set_clients(&mut self, keys: HashMap<[u8; 32], [u8; 32]>) {
        self.clients.retain(|key, _| keys.contains_key(key));
        for (key, node_key) in keys {
            let client = self.clients.entry(key).or_insert_with(|| Client {
                node_key,
                shared: SalsaBox::new(&PublicKey::from(key), &self.secret),
                called: None,
            });
            client.node_key = node_key;
        }
    }

    /// What a message from this address needs, or from the relay if there is none. Only the relay
    /// brings calls, so nobody else can repeat an old one.
    pub fn answer(
        &mut self,
        from: Option<SocketAddr>,
        message: &[u8],
    ) -> Result<Option<Answer>, &'static str> {
        if from.is_none() && message.len() > MAX_CALL {
            return Err("disco message is too long");
        }
        let body = message.get(MAGIC.len()..).unwrap_or_default();
        let (sender, sealed) = body.split_first_chunk().ok_or("short disco message")?;
        let client = self.clients.get_mut(sender);
        let client = client.ok_or("disco message from an unknown machine")?;
        let plain = open(&client.shared, sealed).ok_or("disco message with a wrong key")?;
        match (&plain[..], from) {
            ([PING, _, rest @ ..], _) if rest.len() >= 12 => {
                let from = from.unwrap_or((Ipv4Addr::UNSPECIFIED, 0).into());
                let ip = match from.ip() {
                    IpAddr::V4(ip) => ip.to_ipv6_mapped(),
                    IpAddr::V6(ip) => ip,
                };
                // The answer repeats the number of the ping.
                let parts = [&rest[..12], &ip.octets(), &from.port().to_be_bytes()];
                let pong = self.seal(sender, PONG, &parts.concat());
                Ok(pong.map(Answer::Pong))
            }
            ([CALL_ME_MAYBE, 0, addresses @ ..], None) => {
                let now = Instant::now();
                if client.called.is_some_and(|t| now - t < ROUND) {
                    return Ok(None);
                }
                client.called = Some(now);
                self.refresh_own(now);
                let addresses = addresses.as_chunks::<18>().0.iter().filter_map(|bytes| {
                    let (ip, port) = bytes.split_first_chunk::<16>()?;
                    let ip = Ipv6Addr::from(*ip).to_ipv4_mapped()?;
                    let port = u16::from_be_bytes(port.try_into().ok()?);
                    (port != 0 && self.may_ping(ip)).then_some((ip, port).into())
                });
                let addresses = addresses.take(MAX_PINGS).collect();
                Ok(Some(Answer::Call(*sender, addresses)))
            }
            _ => Ok(None),
        }
    }

    fn refresh_own(&mut self, now: Instant) {
        if self
            .own
            .as_ref()
            .is_some_and(|(t, _)| now - *t < INTERFACES)
        {
            return;
        }
        let interfaces = NetworkInterface::show().unwrap_or_default();
        let addresses = interfaces.iter().flat_map(|i| &i.addr).map(|a| a.ip());
        self.own = Some((now, addresses.collect()));
    }

    /// Private addresses count, because the client can be in the same house.
    fn may_ping(&self, ip: Ipv4Addr) -> bool {
        let own = self.own.iter().flat_map(|(_, own)| own);
        !(ip.is_unspecified()
            || ip.is_loopback()
            || ip.is_link_local()
            || ip.is_multicast()
            || ip.is_broadcast()
            || self
                .networks
                .iter()
                .any(|(base, mask)| ip & mask == base & mask)
            || own.into_iter().any(|own| *own == ip))
    }

    /// A ping opens the router in front of this node, and shows its outer address.
    pub fn ping(&self, client: &[u8; 32]) -> Option<Vec<u8>> {
        let number: [u8; 12] = rand::random();
        self.seal(
            client,
            PING,
            &[&number[..], self.public.as_bytes()].concat(),
        )
    }

    /// Asks the client for pings to this address. The result goes to its node key at the relay.
    pub fn call(&self, client: &[u8; 32], address: SocketAddr) -> Option<([u8; 32], Vec<u8>)> {
        let IpAddr::V4(ip) = address.ip() else {
            return None;
        };
        let port = address.port().to_be_bytes();
        let body = [&ip.to_ipv6_mapped().octets()[..], &port].concat();
        let message = self.seal(client, CALL_ME_MAYBE, &body)?;
        Some((self.clients[client].node_key, message))
    }

    fn seal(&self, client: &[u8; 32], kind: u8, body: &[u8]) -> Option<Vec<u8>> {
        let sealed = seal(
            &self.clients.get(client)?.shared,
            &[&[kind, 0], body].concat(),
        );
        Some([&MAGIC, &self.public.as_bytes()[..], &sealed].concat())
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

    fn client() -> [u8; 32] {
        hex::decode(CLIENT).unwrap().try_into().unwrap()
    }

    fn entry() -> Disco {
        let config = LocalConfig {
            virtual_base_addr: [100, 96, 0, 0].into(),
            user_space_base_addr: [10, 10, 0, 0].into(),
            local_netmask: [255, 255, 0, 0].into(),
            ..LocalConfig::default()
        };
        let mut disco = Disco::new([7; 32], &config);
        disco.set_clients([(client(), [5; 32])].into());
        disco
    }

    fn key(disco: &Disco) -> &SalsaBox {
        &disco.clients[&client()].shared
    }

    fn pong(answer: Result<Option<Answer>, &str>) -> Vec<u8> {
        match answer {
            Ok(Some(Answer::Pong(pong))) => pong,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn answers_a_real_ping_with_its_number_and_the_address_it_came_from() {
        let mut disco = entry();
        let from = "192.0.2.1:46095".parse().ok();
        let ping = real(REAL_PING);
        let pong = pong(disco.answer(from, &ping));
        assert!(is_disco(&ping) && is_disco(&pong) && pong.len() <= ping.len());
        assert_eq!(pong[6..38], *disco.public.as_bytes());

        let number = &open(key(&disco), &ping[38..]).unwrap()[2..14];
        let plain = open(key(&disco), &pong[38..]).unwrap();
        assert_eq!((&plain[..2], &plain[2..14]), (&[2, 0][..], number));
        assert_eq!(plain[14..24], [0; 10]);
        assert_eq!(plain[24..], [255, 255, 192, 0, 2, 1, 180, 15]);
    }

    #[test]
    fn strangers_and_damaged_or_unknown_messages_get_no_answer() {
        let mut disco = entry();
        let from = "192.0.2.1:46095".parse().ok();
        for plain in [&[][..], &[PING], &[PING, 0, 1], &[99, 0, 1, 2]] {
            let message = [&real("")[..], &seal(key(&disco), plain)].concat();
            assert_eq!(disco.answer(from, &message), Ok(None));
        }
        let ping = real(REAL_PING);
        for len in 0..ping.len() {
            assert!(disco.answer(from, &ping[..len]).is_err(), "{len} bytes");
        }
        let mut damaged = ping.clone();
        damaged[123] ^= 1;
        assert!(disco.answer(from, &damaged).is_err());
        disco.set_clients(HashMap::new());
        let stranger = Err("disco message from an unknown machine");
        assert_eq!(disco.answer(from, &ping), stranger);
    }

    fn call(disco: &Disco, addresses: &[&str]) -> Vec<u8> {
        let mut plain = vec![CALL_ME_MAYBE, 0];
        for address in addresses {
            let address: SocketAddr = address.parse().unwrap();
            let ip = match address.ip() {
                IpAddr::V4(ip) => ip.to_ipv6_mapped(),
                IpAddr::V6(ip) => ip,
            };
            plain.extend_from_slice(&ip.octets());
            plain.extend_from_slice(&address.port().to_be_bytes());
        }
        [&real("")[..], &seal(key(disco), &plain)].concat()
    }

    #[tokio::test(start_paused = true)]
    async fn a_real_call_counts_over_the_relay_once_in_four_seconds() {
        let mut disco = entry();
        let message = real(REAL_CALL_ME_MAYBE);
        let udp = "192.0.2.1:46095".parse().ok();
        assert_eq!(disco.answer(udp, &message), Ok(None));
        let called = Ok(Some(Answer::Call(client(), vec![udp.unwrap()])));
        assert_eq!(disco.answer(None, &message), called);
        tokio::time::advance(ROUND - Duration::from_millis(1)).await;
        assert_eq!(disco.answer(None, &message), Ok(None));
        // A new list of clients does not reset the limit.
        disco.set_clients([(client(), [6; 32])].into());
        assert_eq!(disco.answer(None, &message), Ok(None));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(disco.answer(None, &message), called);
        let address = udp.unwrap();
        assert_eq!(disco.call(&client(), address).unwrap().0, [6; 32]);
    }

    #[test]
    fn a_call_gets_at_most_eight_pings_and_none_to_this_network_or_machine() {
        let refused = [
            "0.0.0.0:1",
            "127.0.0.1:1",
            "169.254.0.1:1",
            "224.0.0.1:1",
            "255.255.255.255:1",
            "192.0.2.1:0",
            "[2001:db8::1]:1",
            "100.96.0.2:1",
            "100.96.128.1:1",
            "10.10.0.1:1",
            "198.51.100.7:1",
        ];
        let allowed = [1, 2, 3, 4, 5, 6, 7, 8, 9].map(|n| format!("192.168.1.{n}:{n}"));
        let allowed: Vec<_> = allowed.iter().map(String::as_str).collect();
        let mut disco = entry();
        disco.own = Some((Instant::now(), vec![[198, 51, 100, 7].into()]));
        let message = call(&disco, &[&refused[..], &allowed].concat());
        let eight = allowed[..8].iter().map(|a| a.parse().unwrap()).collect();
        let called = Ok(Some(Answer::Call(client(), eight)));
        assert_eq!(disco.answer(None, &message), called);
    }

    #[test]
    fn the_addresses_of_this_machine_are_read_again_after_a_while() {
        let mut disco = entry();
        disco.answer(None, &real(REAL_CALL_ME_MAYBE)).unwrap();
        let loopback = IpAddr::from([127, 0, 0, 1]);
        assert!(disco.own.as_ref().unwrap().1.contains(&loopback));
        for (age, kept) in [(29, true), (30, false)] {
            let now = Instant::now();
            disco.own = Some((now, vec![]));
            disco.refresh_own(now + Duration::from_secs(age));
            assert_eq!(disco.own.as_ref().unwrap().1.is_empty(), kept);
        }
    }

    #[test]
    fn a_call_of_more_than_two_kibibytes_is_refused_unopened() {
        let mut disco = entry();
        let fits = vec!["192.0.2.1:1"; (MAX_CALL - 6 - 32 - 24 - 16 - 2) / 18];
        let longer = [&fits[..], &["192.0.2.1:1"]].concat();
        let message = call(&disco, &longer);
        assert!(message.len() > MAX_CALL);
        let refused = Err("disco message is too long");
        assert_eq!(disco.answer(None, &message), refused);
        let message = call(&disco, &fits);
        assert!(matches!(
            disco.answer(None, &message),
            Ok(Some(Answer::Call(_, a))) if a.len() == MAX_PINGS
        ));
    }

    #[test]
    fn own_pings_and_calls_have_the_form_that_clients_send() {
        let mut disco = entry();
        let ping = disco.ping(&client()).unwrap();
        assert_eq!(ping.len(), real(REAL_PING).len());
        let plain = open(key(&disco), &ping[38..]).unwrap();
        assert_eq!(
            (&plain[..2], &plain[14..]),
            (&[1, 0][..], &disco.public.as_bytes()[..])
        );
        let address = "192.0.2.1:46095".parse().unwrap();
        let (node_key, message) = disco.call(&client(), address).unwrap();
        assert_eq!(node_key, [5; 32]);
        let real = real(REAL_CALL_ME_MAYBE);
        let plain = |message: &[u8]| open(key(&disco), &message[38..]).unwrap();
        assert_eq!(plain(&message), plain(&real));
        disco.set_clients(HashMap::new());
        assert!(disco.ping(&client()).is_none() && disco.call(&client(), address).is_none());
    }
}
