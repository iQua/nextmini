//! The object of a transfer and its division into blocks.

use bytes::Bytes;

/// Block geometry of one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockPlan {
    total_bytes: u64,
    block_size: usize,
}

impl BlockPlan {
    pub(crate) fn new(total_bytes: u64, block_size: usize) -> Result<Self, &'static str> {
        if block_size == 0 {
            return Err("block_size must be >= 1");
        }
        Ok(Self {
            total_bytes,
            block_size,
        })
    }

    /// Return the byte span of one block. The final block can be shorter.
    pub(crate) fn block_span(&self, block_id: u64) -> Option<BlockSpan> {
        let offset = block_id.checked_mul(self.block_size as u64)?;
        let left = self.total_bytes.checked_sub(offset).filter(|&n| n > 0)?;
        let len = left.min(self.block_size as u64) as usize;
        Some(BlockSpan { offset, len })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockSpan {
    offset: u64,
    len: usize,
}

/// Source object wrapper used to derive block payloads and source symbols.
#[derive(Clone)]
pub(crate) struct BlockSource {
    bytes: Bytes,
    total_bytes: u64,
    synthetic: bool,
}

impl BlockSource {
    /// Without bytes, the blocks carry a pattern that the receiver can check.
    pub(crate) fn new(bytes: Bytes, total_bytes: u64) -> Self {
        let synthetic = bytes.is_empty() && total_bytes > 0;
        Self {
            bytes,
            total_bytes,
            synthetic,
        }
    }

    /// Materialize one logical block payload for the requested span.
    ///
    /// In-range spans are zero-copy slices of the source; synthetic and short-tail spans are
    /// freshly allocated.
    pub(crate) fn block_payload(&self, span: BlockSpan) -> Bytes {
        let len = span.len;
        if self.synthetic {
            let mut out = vec![0u8; len];
            fill_synthetic_payload(span.offset, self.total_bytes, &mut out);
            return Bytes::from(out);
        }
        let Some(offset) = usize::try_from(span.offset).ok() else {
            return Bytes::from(vec![0u8; len]);
        };
        if offset + len <= self.bytes.len() {
            return self.bytes.slice(offset..offset + len);
        }

        let mut out = vec![0u8; len];
        if offset < self.bytes.len() {
            let available = len.min(self.bytes.len() - offset);
            out[..available].copy_from_slice(&self.bytes[offset..offset + available]);
        }
        Bytes::from(out)
    }
}

pub(crate) fn synthetic_payload_byte(offset: u64) -> u8 {
    (offset as u8).wrapping_mul(31).wrapping_add(7)
}

fn fill_synthetic_payload(offset: u64, total_bytes: u64, out: &mut [u8]) {
    if offset >= total_bytes {
        return;
    }
    let copy_len = usize::try_from((total_bytes - offset).min(out.len() as u64)).unwrap_or(0);
    for (idx, byte) in out[..copy_len].iter_mut().enumerate() {
        *byte = synthetic_payload_byte(offset + idx as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_plan_tracks_full_and_final_blocks() {
        let plan = BlockPlan::new(25, 10).unwrap();
        let span = |offset, len| Some(BlockSpan { offset, len });
        assert_eq!(plan.block_span(0), span(0, 10));
        assert_eq!(plan.block_span(1), span(10, 10));
        assert_eq!(plan.block_span(2), span(20, 5));
        assert_eq!(plan.block_span(3), None);
        assert_eq!(plan.block_span(u64::MAX), None);
        assert!(BlockPlan::new(4, 0).is_err());
    }

    #[test]
    fn block_plan_handles_empty_and_exact_fit_objects() {
        assert_eq!(BlockPlan::new(0, 8).unwrap().block_span(0), None);
        let exact = BlockPlan::new(24, 8).unwrap();
        assert_eq!(exact.block_span(2), Some(BlockSpan { offset: 16, len: 8 }));
        assert_eq!(exact.block_span(3), None);
    }

    #[test]
    fn block_source_zero_fills_when_buffer_is_short() {
        let source = BlockSource::new(Bytes::from_static(b"ab"), 2);
        let plan = BlockPlan::new(8, 4).expect("valid plan");
        let payload = source.block_payload(plan.block_span(1).expect("second block"));
        assert_eq!(&payload[..], b"\0\0\0\0");
    }
}
