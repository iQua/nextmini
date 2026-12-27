use blake2::digest::zeroize::Zeroizing;
use blake2::{Blake2s256, Digest};
use chacha20poly1305::{AeadInOut, ChaCha20Poly1305, KeyInit, Nonce};
use hkdf::SimpleHkdf;
use x25519_dalek::PublicKey;

use super::keys::{MachineKey, ServerKey};
use super::record::Records;
use HandshakeError::Invalid;

pub struct Handshake {
    pub version: u16,
    pub machine: MachineKey,
    pub response: [u8; 51],
    pub records: Records,
}

#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    #[error("unsupported Tailscale version {0}, need capability 148 or newer")]
    UnsupportedVersion(u16),
    #[error("invalid Noise initiation")]
    Invalid,
    #[error("non-contributory Noise key")]
    LowOrder,
    #[error("failed to generate the server ephemeral key")]
    Random,
}

/// The version is sent in cleartext and authenticated as decimal text in the prologue.
pub fn handshake(server: &ServerKey, input: &[u8]) -> Result<Handshake, HandshakeError> {
    let [hi, lo, 1, 0, 96, payload @ ..] = input else {
        return Err(Invalid);
    };
    let init = payload.try_into().map_err(|_| Invalid)?;
    let version = u16::from_be_bytes([*hi, *lo]);
    if version < 148 {
        return Err(HandshakeError::UnsupportedVersion(version));
    }
    let prologue = format!("Tailscale Control Protocol v{version}");
    let ephemeral = ServerKey::generate().map_err(|_| HandshakeError::Random)?;
    let (machine, response, records) = respond(server, init, prologue.as_bytes(), ephemeral)?;
    Ok(Handshake {
        version,
        machine,
        response,
        records,
    })
}

fn respond(
    server: &ServerKey,
    init: &[u8; 96],
    prologue: &[u8],
    ephemeral: ServerKey,
) -> Result<(MachineKey, [u8; 51], Records), HandshakeError> {
    let mut s = State::new(prologue, server.public());

    // IK initiation: e, es, s, ss, empty payload.
    let peer = MachineKey(init[..32].try_into().map_err(|_| Invalid)?);
    s.mix_hash(&peer.0);
    let es = s.dh(server, peer)?;
    let machine = MachineKey(s.open(es, &init[32..80])?);
    let ss = s.dh(server, machine)?;
    s.open::<0>(ss, &init[80..])?;

    // IK response: e, ee, se, empty payload.
    let mut response = [0; 51];
    response[..3].copy_from_slice(&[2, 0, 48]);
    response[3..35].copy_from_slice(&ephemeral.public().0);
    s.mix_hash(&response[3..35]);
    s.dh(&ephemeral, peer)?;
    let se = s.dh(&ephemeral, machine)?;
    let tag = se
        .encrypt_inout_detached(&Nonce::default(), &s.hash, (&mut [][..]).into())
        .map_err(|_| Invalid)?;
    response[35..].copy_from_slice(&tag);
    let [read, write] = &*s.derive(&[])?;
    Ok((machine, response, Records::new(read, write)))
}

struct State {
    hash: [u8; 32],
    chain: Zeroizing<[u8; 32]>,
}

impl State {
    fn new(prologue: &[u8], server: MachineKey) -> Self {
        let hash = Blake2s256::digest(b"Noise_IK_25519_ChaChaPoly_BLAKE2s").into();
        let mut state = Self {
            hash,
            chain: hash.into(),
        };
        state.mix_hash(prologue);
        state.mix_hash(&server.0);
        state
    }

    fn mix_hash(&mut self, data: &[u8]) {
        self.hash = Blake2s256::new()
            .chain_update(self.hash)
            .chain_update(data)
            .finalize()
            .into();
    }

    fn derive(&self, input: &[u8]) -> Result<Zeroizing<[[u8; 32]; 2]>, HandshakeError> {
        let mut keys = Zeroizing::new([[0; 32]; 2]);
        SimpleHkdf::<Blake2s256>::new(Some(self.chain.as_ref()), input)
            .expand(&[], keys.as_flattened_mut())
            .map_err(|_| Invalid)?;
        Ok(keys)
    }

    fn dh(
        &mut self,
        secret: &ServerKey,
        peer: MachineKey,
    ) -> Result<ChaCha20Poly1305, HandshakeError> {
        let shared = secret.0.diffie_hellman(&PublicKey::from(peer.0));
        if !shared.was_contributory() {
            return Err(HandshakeError::LowOrder);
        }
        let [chain, key] = &*self.derive(shared.as_bytes())?;
        self.chain.copy_from_slice(chain);
        Ok(ChaCha20Poly1305::new(key.into()))
    }

    fn open<const N: usize>(
        &mut self,
        cipher: ChaCha20Poly1305,
        wire: &[u8],
    ) -> Result<[u8; N], HandshakeError> {
        let (text, tag) = wire.split_last_chunk::<16>().ok_or(Invalid)?;
        let mut plain: [u8; N] = text.try_into().map_err(|_| Invalid)?;
        cipher
            .decrypt_inout_detached(
                &Nonce::default(),
                &self.hash,
                plain.as_mut_slice().into(),
                tag.into(),
            )
            .map_err(|_| Invalid)?;
        self.mix_hash(wire);
        Ok(plain)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use chacha20poly1305::aead::{Aead, Payload};
    use x25519_dalek::StaticSecret;

    fn key(start: u8) -> ServerKey {
        ServerKey(StaticSecret::from(std::array::from_fn(|i| start + i as u8)))
    }

    fn hex<const N: usize>(text: &str) -> [u8; N] {
        assert_eq!(text.len(), 2 * N);
        std::array::from_fn(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
    }

    #[test]
    fn chaining_and_derived_keys_are_wiped_on_drop() {
        fn wipes<T: blake2::digest::zeroize::ZeroizeOnDrop>(_: &T) {}
        let state = State::new(b"test", key(0).public());
        wipes(&state.chain);
        wipes(&state.derive(&[]).unwrap());
    }

    #[test]
    fn matches_tailscale_rs_ik_vector() {
        // Vector from tailscale/tailscale-rs b677521, ts_noise/src/ik.rs:174-188.
        // Copyright (c) 2026 Tailscale Inc & contributors. BSD-3-Clause.
        // ts_control_noise/src/messages.rs:35-48 adds the outer control header.
        let init = hex(concat!(
            "358072d6365880d1aeea329adf9121383851ed21a28e3b75e965d0d2cd166254",
            "ad5b8febedeb97415be53612205e6bfab385e34cb127dd8854c4f9afb10f9b0e",
            "49075a6f14f9d5bc61412f096ae4950589aef8286944be93ca02ab76a5483b51"
        ));
        let expected = hex::<48>(concat!(
            "675dd574ed7789310b3d2e7681f3790b466c773b1521fecf36577958371ea52f",
            "5ef5508032efff8066fc858410f411e8"
        ));
        let (machine, response, _) = respond(&key(64), &init, b"TEST HANDSHAKE", key(96)).unwrap();
        assert_eq!(machine, key(0).public());
        assert_eq!(response[..3], [2, 0, 48]);
        assert_eq!(response[3..], expected);
    }

    fn initiate(version: u16, machine: MachineKey) -> ([u8; 101], State) {
        initiate_for(version, machine, 0, key(64).public())
    }

    fn initiate_for(
        version: u16,
        machine: MachineKey,
        n: u8,
        server: MachineKey,
    ) -> ([u8; 101], State) {
        let mut s = State::new(
            format!("Tailscale Control Protocol v{version}").as_bytes(),
            server,
        );
        let mut init = [0; 101];
        init[..2].copy_from_slice(&version.to_be_bytes());
        init[2..5].copy_from_slice(&[1, 0, 96]);
        init[5..37].copy_from_slice(&key(32).public().0);
        s.mix_hash(&init[5..37]);
        for (secret, msg, range) in [
            (key(32), machine.0.as_slice(), 37..85),
            (key(n), &[][..], 85..101),
        ] {
            let cipher = s.dh(&secret, server).unwrap();
            let payload = Payload { msg, aad: &s.hash };
            let encrypted = cipher.encrypt(&Nonce::default(), payload).unwrap();
            init[range].copy_from_slice(&encrypted);
            s.mix_hash(&encrypted);
        }
        (init, s)
    }

    #[test]
    fn client_verifies_the_response_and_exchanges_records_both_ways() {
        for version in [148, 152, u16::MAX] {
            let (init, client) = initiate(version, key(0).public());
            let mut server = handshake(&key(64), &init).unwrap();
            assert_eq!(server.version, version);
            assert_eq!(server.machine, key(0).public());
            assert_eq!(server.response[..3], [2, 0, 48]);
            let mut records = finish(client, 0, &server.response);
            exchange(&mut records, &mut server.records, b"request");
            exchange(&mut server.records, &mut records, b"response");
        }
    }

    #[cfg(feature = "postgres-tests")]
    pub(in crate::tailnet) fn client_handshake(
        server: MachineKey,
        n: u8,
    ) -> ([u8; 101], impl FnOnce(&[u8; 51]) -> Records) {
        let (init, client) = initiate_for(148, key(n).public(), n, server);
        (init, move |response| finish(client, n, response))
    }

    fn finish(mut client: State, n: u8, response: &[u8; 51]) -> Records {
        let ephemeral = MachineKey(response[3..35].try_into().unwrap());
        client.mix_hash(&ephemeral.0);
        client.dh(&key(32), ephemeral).unwrap();
        let cipher = client.dh(&key(n), ephemeral).unwrap();
        let payload = Payload {
            msg: &response[35..],
            aad: &client.hash,
        };
        assert!(
            cipher
                .decrypt(&Nonce::default(), payload)
                .unwrap()
                .is_empty()
        );
        let [write, read] = &*client.derive(&[]).unwrap();
        Records::new(read, write)
    }

    fn exchange(sender: &mut Records, receiver: &mut Records, data: &[u8]) {
        let mut wire = vec![];
        let mut plain = vec![];
        sender.encode(data, &mut wire).unwrap();
        assert_eq!(receiver.decode(&mut wire, &mut plain).unwrap(), wire.len());
        assert_eq!(plain, data);
    }

    #[test]
    fn rejects_every_wrong_initiation_length_and_single_bit_change() {
        let server = key(64);
        let (init, _) = initiate(148, key(0).public());
        let mut padded = [0; 200];
        padded[..101].copy_from_slice(&init);
        for len in 0..=200 {
            if len != 101 {
                assert!(handshake(&server, &padded[..len]).is_err(), "{len}");
            }
        }
        for bit in 0..init.len() * 8 {
            let mut corrupt = init;
            corrupt[bit / 8] ^= 1 << (bit % 8);
            assert!(handshake(&server, &corrupt).is_err(), "{bit}");
        }
    }

    #[test]
    fn refuses_low_order_ephemeral_and_machine_keys() {
        let mut low = MachineKey::default();
        for first in [0, 1] {
            low.0[0] = first;
            let (mut init, _) = initiate(148, low);
            assert!(matches!(
                handshake(&key(64), &init),
                Err(HandshakeError::LowOrder)
            ));
            init[5..37].copy_from_slice(&low.0);
            assert!(matches!(
                handshake(&key(64), &init),
                Err(HandshakeError::LowOrder)
            ));
        }
    }

    #[test]
    fn reports_an_unsupported_version_separately() {
        let (init, _) = initiate(147, key(0).public());
        assert!(matches!(
            handshake(&key(64), &init),
            Err(HandshakeError::UnsupportedVersion(147))
        ));
    }
}
