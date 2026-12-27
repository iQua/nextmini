use std::num::TryFromIntError;

const BLOCK: usize = 128 * 1024;

/// Map clients require one zstd frame per JSON answer. Raw blocks need no compressor.
pub fn encode(mut json: &[u8]) -> Result<Vec<u8>, TryFromIntError> {
    let blocks = json.len().div_ceil(BLOCK).max(1);
    let size = u32::try_from(9 + 3 * blocks + json.len())?;
    let mut wire = Vec::with_capacity(4 + size as usize);
    wire.extend_from_slice(&size.to_le_bytes());
    // Single segment, four-byte content size, no dictionary or checksum.
    wire.extend_from_slice(&[0x28, 0xb5, 0x2f, 0xfd, 0xa0]);
    wire.extend_from_slice(&(json.len() as u32).to_le_bytes());

    // Even an empty answer needs a final block.
    loop {
        let (block, rest) = json.split_at(json.len().min(BLOCK));
        let header = (block.len() as u32) << 3 | u32::from(rest.is_empty());
        wire.extend_from_slice(&header.to_le_bytes()[..3]);
        wire.extend_from_slice(block);
        if rest.is_empty() {
            return Ok(wire);
        }
        json = rest;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_sized_single_segment_frames_and_exact_raw_block_headers() {
        let block = 128 * 1024;
        for (size, frame_size, first_header) in [
            (0, 12u32, [1, 0, 0]),
            (1, 13, [9, 0, 0]),
            (block, 131084, [1, 0, 0x10]),
            (block + 1, 131088, [0, 0, 0x10]),
            (8 * block, 1048609, [0, 0, 0x10]),
        ] {
            let input: Vec<u8> = (0..size).map(|i| (i * 7) as u8).collect();
            let encoded = encode(&input).unwrap();
            assert_eq!(encoded.len(), frame_size as usize + 4);
            assert_eq!(encoded[..4], frame_size.to_le_bytes());
            assert_eq!(encoded[4..9], [0x28, 0xb5, 0x2f, 0xfd, 0xa0]);
            assert_eq!(encoded[9..13], (size as u32).to_le_bytes());
            assert_eq!(encoded[13..16], first_header);
            let mut offset = 16;
            for (i, chunk) in input.chunks(block).enumerate() {
                if i > 0 {
                    let header = match (size, i) {
                        (131073, 1) => [9, 0, 0],
                        (1048576, 7) => [1, 0, 0x10],
                        _ => [0, 0, 0x10],
                    };
                    assert_eq!(encoded[offset..offset + 3], header);
                    offset += 3;
                }
                assert_eq!(&encoded[offset..offset + chunk.len()], chunk);
                offset += chunk.len();
            }
            assert_eq!(offset, encoded.len());
        }
    }
}
