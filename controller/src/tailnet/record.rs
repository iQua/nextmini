use chacha20poly1305::{AeadInOut, ChaCha20Poly1305, KeyInit, Nonce};

const HEADER: usize = 3;
const TAG: usize = 16;
const MAX_BODY: usize = 4096 - HEADER;
pub(super) const MAX_PLAIN: usize = MAX_BODY - TAG;
const RECORD: u8 = 4;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    #[error("invalid Noise record")]
    Invalid,
    #[error("Noise record counter exhausted")]
    Exhausted,
}

/// Keep each record key with its counter so a session cannot restart a nonce.
pub struct Records {
    read: ChaCha20Poly1305,
    write: ChaCha20Poly1305,
    read_counter: u64,
    write_counter: u64,
}

fn next_nonce(counter: &mut u64) -> Result<Nonce, RecordError> {
    let mut nonce = Nonce::default();
    nonce[4..].copy_from_slice(&counter.to_be_bytes());
    *counter = counter.checked_add(1).ok_or(RecordError::Exhausted)?;
    Ok(nonce)
}

impl Records {
    pub(super) fn new(read: &[u8; 32], write: &[u8; 32]) -> Self {
        Self {
            read: ChaCha20Poly1305::new(read.into()),
            write: ChaCha20Poly1305::new(write.into()),
            read_counter: 0,
            write_counter: 0,
        }
    }

    /// The wire limit includes both the header and the authentication tag.
    pub fn encode(&mut self, mut plain: &[u8], wire: &mut Vec<u8>) -> Result<(), RecordError> {
        loop {
            let (chunk, rest) = plain.split_at(plain.len().min(MAX_PLAIN));
            let nonce = next_nonce(&mut self.write_counter)?;
            let len = chunk.len() + TAG;
            wire.reserve(HEADER + len);
            wire.push(RECORD);
            wire.extend_from_slice(&(len as u16).to_be_bytes());
            let start = wire.len();
            wire.extend_from_slice(chunk);
            let tag = self
                .write
                .encrypt_inout_detached(&nonce, &[], (&mut wire[start..]).into())
                .map_err(|_| RecordError::Invalid)?;
            wire.extend_from_slice(&tag);
            if rest.is_empty() {
                return Ok(());
            }
            plain = rest;
        }
    }

    /// Append authenticated plaintext and return the number of input bytes consumed.
    /// Retain any unfinished suffix for the next read. At EOF that suffix is an error.
    pub fn decode(&mut self, wire: &mut [u8], out: &mut Vec<u8>) -> Result<usize, RecordError> {
        let mut used = 0;
        while let [kind, hi, lo, rest @ ..] = &mut wire[used..] {
            let len = u16::from_be_bytes([*hi, *lo]) as usize;
            if *kind != RECORD || !(TAG..=MAX_BODY).contains(&len) {
                return Err(RecordError::Invalid);
            }
            let Some(body) = rest.get_mut(..len) else {
                break;
            };
            let (data, tag) = body
                .split_last_chunk_mut::<TAG>()
                .ok_or(RecordError::Invalid)?;
            let nonce = next_nonce(&mut self.read_counter)?;
            if self
                .read
                .decrypt_inout_detached(&nonce, &[], (&mut *data).into(), (&*tag).into())
                .is_err()
            {
                // After a failed authentication the stream cannot resynchronize.
                self.read_counter = u64::MAX;
                return Err(RecordError::Invalid);
            }
            out.extend_from_slice(data);
            used += HEADER + len;
        }
        Ok(used)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chacha20poly1305::aead::Aead;

    fn pair() -> (Records, Records) {
        (
            Records::new(&[1; 32], &[2; 32]),
            Records::new(&[2; 32], &[1; 32]),
        )
    }

    #[test]
    fn consumes_only_complete_records_including_empty_and_maximum() {
        let (mut tx, mut rx) = pair();
        let mut wire = vec![];
        tx.encode(b"", &mut wire).unwrap();
        tx.encode(&[7; 4078], &mut wire).unwrap();
        assert_eq!(wire.len(), 19 + 4096 + 20);
        assert_eq!(&wire[..3], &[4, 0, 16]);
        assert_eq!(&wire[19..22], &[4, 0x0f, 0xfd]);
        let mut out = vec![];
        for end in 0..19 {
            assert_eq!(rx.decode(&mut wire[..end], &mut out).unwrap(), 0);
        }
        let used = rx.decode(&mut wire[..19 + 4096 + 19], &mut out).unwrap();
        assert_eq!(used, 19 + 4096);
        assert_eq!(out, [7; 4077]);
        assert_eq!(rx.decode(&mut wire[used..], &mut out).unwrap(), 20);
        assert_eq!(out, [7; 4078]);
    }

    #[test]
    fn refuses_invalid_body_lengths_from_the_header_alone() {
        for len in (0..16u16).chain(4094..=u16::MAX) {
            let [hi, lo] = len.to_be_bytes();
            assert!(pair().1.decode(&mut [4, hi, lo], &mut vec![]).is_err());
        }
    }

    #[test]
    fn rejects_every_single_bit_change_without_releasing_plaintext() {
        let mut wire = vec![];
        pair().0.encode(b"control", &mut wire).unwrap();
        for bit in 0..wire.len() * 8 {
            // Supply enough bytes even if a changed header asks for a longer record.
            let mut corrupt = [0; 4096];
            corrupt[..wire.len()].copy_from_slice(&wire);
            corrupt[bit / 8] ^= 1 << (bit % 8);
            let mut out = vec![];
            assert!(pair().1.decode(&mut corrupt, &mut out).is_err(), "{bit}");
            assert!(out.is_empty());
        }
    }

    #[test]
    fn second_nonce_is_big_endian_and_cannot_be_read_as_the_first() {
        let (mut tx, mut rx) = pair();
        let mut first = vec![];
        let mut second = vec![];
        tx.encode(b"same", &mut first).unwrap();
        tx.encode(b"same", &mut second).unwrap();
        let cipher = ChaCha20Poly1305::new(&[2; 32].into());
        let nonce = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let expected = cipher.encrypt(&nonce.into(), b"same".as_slice()).unwrap();
        assert_eq!(second[3..], expected);
        assert!(rx.decode(&mut second, &mut vec![]).is_err());
        assert!(rx.decode(&mut first, &mut vec![]).is_err());
    }

    #[test]
    fn both_directions_stop_before_the_nonce_wraps() {
        let (mut tx, mut rx) = pair();
        tx.write_counter = u64::MAX - 1;
        rx.read_counter = u64::MAX - 1;
        let mut wire = vec![];
        tx.encode(b"last", &mut wire).unwrap();
        let mut replay = wire.clone();
        rx.decode(&mut wire, &mut vec![]).unwrap();
        for _ in 0..2 {
            assert_eq!(tx.encode(b"next", &mut vec![]), Err(RecordError::Exhausted));
            assert_eq!(
                rx.decode(&mut replay, &mut vec![]),
                Err(RecordError::Exhausted)
            );
        }
    }
}
