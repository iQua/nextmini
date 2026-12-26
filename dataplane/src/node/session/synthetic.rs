//! Deterministic synthetic payload generator shared by senders and receivers.
//!
//! Senders started without a source buffer emit this pattern; TBP receivers started with
//! `verify_synthetic` check every decoded block against it byte for byte.

/// Return the synthetic payload byte at absolute object `offset`.
pub(crate) fn synthetic_payload_byte(offset: u64) -> u8 {
    (offset as u8).wrapping_mul(31).wrapping_add(7)
}

/// Fill `out` with the synthetic payload starting at absolute object `offset`.
///
/// Bytes at or beyond `total_bytes` are left untouched.
pub(crate) fn fill_synthetic_payload(offset: u64, total_bytes: u64, out: &mut [u8]) {
    if offset >= total_bytes {
        return;
    }
    let copy_len = usize::try_from((total_bytes - offset).min(out.len() as u64)).unwrap_or(0);
    for (idx, byte) in out[..copy_len].iter_mut().enumerate() {
        *byte = synthetic_payload_byte(offset + idx as u64);
    }
}

/// Return the index of the first byte of `block` that differs from the synthetic payload at
/// `offset`, or `None` when the block matches exactly.
pub(crate) fn first_synthetic_mismatch(offset: u64, block: &[u8]) -> Option<usize> {
    block
        .iter()
        .enumerate()
        .find(|(idx, byte)| **byte != synthetic_payload_byte(offset + *idx as u64))
        .map(|(idx, _)| idx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fill_stops_at_object_end_and_matches_byte_function() {
        let mut out = [0u8; 8];
        fill_synthetic_payload(10, 14, &mut out);
        for (idx, byte) in out.iter().enumerate().take(4) {
            assert_eq!(*byte, synthetic_payload_byte(10 + idx as u64));
        }
        assert_eq!(&out[4..], &[0, 0, 0, 0]);
        assert_eq!(first_synthetic_mismatch(10, &out[..4]), None);
        let mut corrupted = out;
        corrupted[2] ^= 0xFF;
        assert_eq!(first_synthetic_mismatch(10, &corrupted[..4]), Some(2));
    }
}
