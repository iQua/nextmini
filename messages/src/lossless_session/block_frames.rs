use super::{
    LOSSLESS_SESSION_MAGIC, LOSSLESS_SESSION_VERSION, LosslessSessionBlockData,
    LosslessSessionBlockSymbol, LosslessSessionHeader, LosslessSessionKind,
};

/// Return the encoded size of a `BlockData` frame carrying `payload_len` payload bytes.
pub fn block_data_frame_len(payload_len: usize) -> usize {
    LosslessSessionHeader::LEN + 8 + payload_len
}

/// Encode a `BlockData` frame into a fresh `Vec<u8>`.
pub fn encode_block_data(session_id: u64, block_id: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(block_data_frame_len(payload.len()));
    encode_block_data_into(&mut out, session_id, block_id, payload);
    out
}

/// Append a `BlockData` frame to `out` without zero-filling the payload region.
pub fn encode_block_data_into(out: &mut Vec<u8>, session_id: u64, block_id: u64, payload: &[u8]) {
    let body_len = 8 + payload.len() as u32;
    let mut header = [0u8; LosslessSessionHeader::LEN];
    LosslessSessionHeader {
        magic: LOSSLESS_SESSION_MAGIC,
        version: LOSSLESS_SESSION_VERSION,
        kind: LosslessSessionKind::BlockData,
        ctrl_kind: 0,
        session_id,
        body_len,
    }
    .encode_into(&mut header);
    out.reserve(block_data_frame_len(payload.len()));
    out.extend_from_slice(&header);
    out.extend_from_slice(&block_id.to_be_bytes());
    out.extend_from_slice(payload);
}

/// Fixed `BlockSymbol` body prefix: `[block_id u64][symbol_id u32][tree_id u16][generation u16]`.
pub const BLOCK_SYMBOL_FIXED_BODY_LEN: usize = 8 + 4 + 2 + 2;
const BLOCK_SYMBOL_TREE_ID_OFFSET: usize = LosslessSessionHeader::LEN + 8 + 4;
const BLOCK_SYMBOL_GENERATION_OFFSET: usize = BLOCK_SYMBOL_TREE_ID_OFFSET + 2;

/// Return the framed packet size for one BlockSymbol payload.
pub fn block_symbol_packet_len(payload_len: usize, transport_overhead: usize) -> Option<usize> {
    transport_overhead
        .checked_add(LosslessSessionHeader::LEN)?
        .checked_add(BLOCK_SYMBOL_FIXED_BODY_LEN)?
        .checked_add(payload_len)
}

/// Encode a `BlockSymbol` frame (generation 0) into a fresh `Vec<u8>`.
pub fn encode_block_symbol(
    session_id: u64,
    block_id: u64,
    symbol_id: u32,
    tree_id: u16,
    payload: &[u8],
) -> Vec<u8> {
    encode_block_symbol_with_generation(session_id, block_id, symbol_id, tree_id, 0, payload)
}

/// Encode a `BlockSymbol` frame carrying an explicit tree `generation`.
pub fn encode_block_symbol_with_generation(
    session_id: u64,
    block_id: u64,
    symbol_id: u32,
    tree_id: u16,
    generation: u16,
    payload: &[u8],
) -> Vec<u8> {
    let mut out = Vec::new();
    encode_block_symbol_into(
        &mut out, session_id, block_id, symbol_id, tree_id, generation, payload,
    );
    out
}

/// Encode a `BlockSymbol` frame into the provided reusable buffer.
pub fn encode_block_symbol_into<'a>(
    buf: &'a mut Vec<u8>,
    session_id: u64,
    block_id: u64,
    symbol_id: u32,
    tree_id: u16,
    generation: u16,
    payload: &[u8],
) -> &'a [u8] {
    let body_len = BLOCK_SYMBOL_FIXED_BODY_LEN + payload.len();
    let frame_len = LosslessSessionHeader::LEN + body_len;
    buf.resize(frame_len, 0);
    LosslessSessionHeader {
        magic: LOSSLESS_SESSION_MAGIC,
        version: LOSSLESS_SESSION_VERSION,
        kind: LosslessSessionKind::BlockSymbol,
        ctrl_kind: 0,
        session_id,
        body_len: body_len as u32,
    }
    .encode_into(&mut buf[..LosslessSessionHeader::LEN]);

    let mut pos = LosslessSessionHeader::LEN;
    buf[pos..pos + 8].copy_from_slice(&block_id.to_be_bytes());
    pos += 8;
    buf[pos..pos + 4].copy_from_slice(&symbol_id.to_be_bytes());
    pos += 4;
    buf[pos..pos + 2].copy_from_slice(&tree_id.to_be_bytes());
    pos += 2;
    buf[pos..pos + 2].copy_from_slice(&generation.to_be_bytes());
    pos += 2;
    buf[pos..pos + payload.len()].copy_from_slice(payload);
    &buf[..frame_len]
}

fn patch_block_symbol_u16(buf: &mut [u8], offset: usize, value: u16) -> Option<()> {
    let (hdr, off) = LosslessSessionHeader::decode_from(buf)?;
    if hdr.kind != LosslessSessionKind::BlockSymbol || hdr.ctrl_kind != 0 {
        return None;
    }
    if hdr.body_len < BLOCK_SYMBOL_FIXED_BODY_LEN as u32 || buf.len() < off + hdr.body_len as usize
    {
        return None;
    }
    let pos = off + (offset - LosslessSessionHeader::LEN);
    buf[pos..pos + 2].copy_from_slice(&value.to_be_bytes());
    Some(())
}

/// Update the tree id in an already-encoded `BlockSymbol` frame (allocation-free).
pub fn set_block_symbol_tree_id(buf: &mut [u8], tree_id: u16) -> Option<()> {
    patch_block_symbol_u16(buf, BLOCK_SYMBOL_TREE_ID_OFFSET, tree_id)
}

/// Update the generation in an already-encoded `BlockSymbol` frame (allocation-free).
pub fn set_block_symbol_generation(buf: &mut [u8], generation: u16) -> Option<()> {
    patch_block_symbol_u16(buf, BLOCK_SYMBOL_GENERATION_OFFSET, generation)
}

/// Try to decode a `BlockData` frame; returns (header, block metadata, payload slice).
pub fn decode_block_data(
    buf: &[u8],
) -> Option<(LosslessSessionHeader, LosslessSessionBlockData, &[u8])> {
    let (hdr, off) = LosslessSessionHeader::decode_from(buf)?;
    if hdr.kind != LosslessSessionKind::BlockData || hdr.ctrl_kind != 0 {
        return None;
    }
    if hdr.body_len < 8 {
        return None;
    }
    let payload_end = off + hdr.body_len as usize;
    if buf.len() != payload_end {
        return None;
    }
    let mut pos = off;
    let block_id = u64::from_be_bytes(buf[pos..pos + 8].try_into().ok()?);
    pos += 8;
    Some((
        hdr,
        LosslessSessionBlockData { block_id },
        &buf[pos..payload_end],
    ))
}

/// Try to decode a `BlockSymbol` frame; returns (header, block metadata, payload slice).
pub fn decode_block_symbol(
    buf: &[u8],
) -> Option<(LosslessSessionHeader, LosslessSessionBlockSymbol, &[u8])> {
    let (hdr, off) = LosslessSessionHeader::decode_from(buf)?;
    if hdr.kind != LosslessSessionKind::BlockSymbol || hdr.ctrl_kind != 0 {
        return None;
    }
    if hdr.body_len < BLOCK_SYMBOL_FIXED_BODY_LEN as u32 {
        return None;
    }
    let payload_end = off + hdr.body_len as usize;
    if buf.len() != payload_end {
        return None;
    }

    let mut pos = off;
    let block_id = u64::from_be_bytes(buf[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let symbol_id = u32::from_be_bytes(buf[pos..pos + 4].try_into().ok()?);
    pos += 4;
    let tree_id = u16::from_be_bytes(buf[pos..pos + 2].try_into().ok()?);
    pos += 2;
    let generation = u16::from_be_bytes(buf[pos..pos + 2].try_into().ok()?);
    pos += 2;

    Some((
        hdr,
        LosslessSessionBlockSymbol {
            block_id,
            symbol_id,
            tree_id,
            generation,
        },
        &buf[pos..payload_end],
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_block_data() {
        let payload = b"plain block";
        let buf = encode_block_data(42, 7, payload);
        let (hdr, data, body) = decode_block_data(&buf).expect("decode block data");
        assert_eq!(hdr.magic, LOSSLESS_SESSION_MAGIC);
        assert_eq!(hdr.version, LOSSLESS_SESSION_VERSION);
        assert_eq!(hdr.kind, LosslessSessionKind::BlockData);
        assert_eq!(hdr.session_id, 42);
        assert_eq!(data.block_id, 7);
        assert_eq!(body, payload);
    }

    #[test]
    fn block_data_into_appends_frame_identical_to_zero_filled_encoding() {
        for payload_len in [0usize, 1, 8500, 65451] {
            let payload: Vec<u8> = (0..payload_len).map(|i| (i % 251) as u8).collect();

            // Reference: the original allocate-zeroed-then-copy encoding.
            let mut expected = vec![0u8; block_data_frame_len(payload_len)];
            LosslessSessionHeader {
                magic: LOSSLESS_SESSION_MAGIC,
                version: LOSSLESS_SESSION_VERSION,
                kind: LosslessSessionKind::BlockData,
                ctrl_kind: 0,
                session_id: 42,
                body_len: 8 + payload_len as u32,
            }
            .encode_into(&mut expected[..LosslessSessionHeader::LEN]);
            expected[LosslessSessionHeader::LEN..LosslessSessionHeader::LEN + 8]
                .copy_from_slice(&7u64.to_be_bytes());
            expected[LosslessSessionHeader::LEN + 8..].copy_from_slice(&payload);

            let mut appended = vec![0xEE, 0xEF];
            encode_block_data_into(&mut appended, 42, 7, &payload);
            assert_eq!(&appended[..2], &[0xEE, 0xEF]);
            assert_eq!(&appended[2..], &expected[..]);
            assert_eq!(encode_block_data(42, 7, &payload), expected);
        }
    }

    #[test]
    fn block_data_body_len_tracks_payload_without_inner_length_field() {
        let payload = b"plain block";
        let buf = encode_block_data(42, 7, payload);
        let (hdr, data, body) = decode_block_data(&buf).expect("decode block data");
        assert_eq!(hdr.body_len as usize, 8 + payload.len());
        assert_eq!(buf.len(), LosslessSessionHeader::LEN + 8 + payload.len());
        assert_eq!(data.block_id, 7);
        assert_eq!(body, payload);
    }

    #[test]
    fn roundtrip_block_symbol() {
        let payload = b"fec symbol";
        let mut buf = Vec::new();
        encode_block_symbol_into(&mut buf, 42, 9, 3, 5, 0, payload);
        let (hdr, data, body) = decode_block_symbol(&buf).expect("decode block symbol");
        assert_eq!(hdr.session_id, 42);
        assert_eq!(hdr.kind, LosslessSessionKind::BlockSymbol);
        assert_eq!(data.block_id, 9);
        assert_eq!(data.symbol_id, 3);
        assert_eq!(data.tree_id, 5);
        assert_eq!(body, payload);
        assert!(
            decode_block_data(&buf).is_none(),
            "wrong decoder must reject block symbol"
        );
    }

    #[test]
    fn block_symbol_body_len_tracks_payload_without_inner_length_field() {
        let payload = b"fec symbol";
        let mut buf = Vec::new();
        encode_block_symbol_into(&mut buf, 42, 9, 3, 5, 0, payload);
        let (hdr, data, body) = decode_block_symbol(&buf).expect("decode block symbol");
        assert_eq!(hdr.body_len as usize, 8 + 4 + 2 + 2 + payload.len());
        assert_eq!(
            buf.len(),
            LosslessSessionHeader::LEN + 8 + 4 + 2 + 2 + payload.len()
        );
        assert_eq!(data.block_id, 9);
        assert_eq!(data.symbol_id, 3);
        assert_eq!(data.tree_id, 5);
        assert_eq!(body, payload);
    }

    #[test]
    fn encode_block_symbol_into_supports_tree_id_patch() {
        let mut frame = Vec::new();
        let encoded = encode_block_symbol_into(&mut frame, 42, 7, 3, 5, 0, b"payload");
        let (_, symbol, body) = decode_block_symbol(encoded).expect("decode symbol");
        assert_eq!(symbol.block_id, 7);
        assert_eq!(symbol.symbol_id, 3);
        assert_eq!(symbol.tree_id, 5);
        assert_eq!(body, b"payload");

        set_block_symbol_tree_id(&mut frame, 9).expect("patch tree id");
        let (_, patched, patched_body) = decode_block_symbol(&frame).expect("decode patched");
        assert_eq!(patched.tree_id, 9);
        assert_eq!(patched_body, b"payload");
    }

    #[test]
    fn decode_block_frames_reject_malformed_body_len_without_inner_length_field() {
        let mut block_data = encode_block_data(21, 4, b"payload");
        block_data[16..20].copy_from_slice(&7u32.to_be_bytes());
        assert!(
            decode_block_data(&block_data).is_none(),
            "shorter block-data body_len must be rejected"
        );

        let mut block_data = encode_block_data(21, 4, b"payload");
        block_data[16..20].copy_from_slice(&32u32.to_be_bytes());
        assert!(
            decode_block_data(&block_data).is_none(),
            "larger block-data body_len must be rejected"
        );

        let mut block_symbol = encode_block_symbol(21, 4, 2, 7, b"symbol");
        block_symbol[16..20].copy_from_slice(&15u32.to_be_bytes());
        assert!(
            decode_block_symbol(&block_symbol).is_none(),
            "shorter block-symbol body_len must be rejected"
        );

        let mut block_symbol = encode_block_symbol(21, 4, 2, 7, b"symbol");
        block_symbol[16..20].copy_from_slice(&64u32.to_be_bytes());
        assert!(
            decode_block_symbol(&block_symbol).is_none(),
            "larger block-symbol body_len must be rejected"
        );
    }

    #[test]
    fn decode_rejects_bad_magic_and_wrong_kinds() {
        let mut buf = encode_block_data(1, 1, b"x");
        buf[0] = 0;
        assert!(decode_block_data(&buf).is_none());

        let mut symbol = Vec::new();
        encode_block_symbol_into(&mut symbol, 1, 0, 0, 1, 0, b"y");
        assert!(decode_block_data(&symbol).is_none());
    }

    #[test]
    fn block_symbol_generation_roundtrips_at_body_bytes_14_16() {
        for generation in [0u16, 1, 0x1234, u16::MAX] {
            let frame = encode_block_symbol_with_generation(42, 9, 3, 5, generation, b"payload");
            let body = &frame[LosslessSessionHeader::LEN..];
            assert_eq!(&body[14..16], generation.to_be_bytes().as_slice());
            let (hdr, symbol, payload) = decode_block_symbol(&frame).expect("decode symbol");
            assert_eq!(hdr.version, 9);
            assert_eq!(symbol.generation, generation);
            assert_eq!(symbol.tree_id, 5);
            assert_eq!(payload, b"payload");
        }
        assert_eq!(
            encode_block_symbol(42, 9, 3, 5, b"payload"),
            encode_block_symbol_with_generation(42, 9, 3, 5, 0, b"payload")
        );
    }

    #[test]
    fn block_symbol_layout_is_byte_exact() {
        let frame = encode_block_symbol_with_generation(
            0x0102_0304_0506_0708,
            0x1112_1314_1516_1718,
            0x2122_2324,
            0x3132,
            0x4142,
            &[0xAA, 0xBB],
        );
        let mut expected = vec![
            0x52, 0x4C, 0x4D, 0x31, // magic
            9,    // version
            2,    // kind
            0,    // ctrl kind
            0,    // reserved
            1, 2, 3, 4, 5, 6, 7, 8, // session id
            0, 0, 0, 18, // body_len = 16 + 2
        ];
        expected.extend_from_slice(&[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18]);
        expected.extend_from_slice(&[0x21, 0x22, 0x23, 0x24, 0x31, 0x32, 0x41, 0x42]);
        expected.extend_from_slice(&[0xAA, 0xBB]);
        assert_eq!(frame, expected);
    }

    #[test]
    fn generation_patch_helper_is_in_place_and_independent_of_tree_id() {
        let mut frame = encode_block_symbol_with_generation(42, 7, 3, 5, 11, b"payload");
        let ptr = frame.as_ptr();
        let len = frame.len();
        set_block_symbol_generation(&mut frame, 12).expect("patch generation");
        set_block_symbol_tree_id(&mut frame, 9).expect("patch tree");
        assert_eq!(frame.as_ptr(), ptr);
        assert_eq!(frame.len(), len);
        let (_, symbol, body) = decode_block_symbol(&frame).expect("decode patched");
        assert_eq!(symbol.generation, 12);
        assert_eq!(symbol.tree_id, 9);
        assert_eq!(symbol.block_id, 7);
        assert_eq!(symbol.symbol_id, 3);
        assert_eq!(body, b"payload");

        let mut not_symbol = encode_block_data(1, 1, b"x");
        assert!(set_block_symbol_generation(&mut not_symbol, 1).is_none());
        assert!(set_block_symbol_tree_id(&mut not_symbol, 1).is_none());
    }
}
