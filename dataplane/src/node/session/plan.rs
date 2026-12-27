//! Shared block and symbol geometry for block-first lossless sessions.

use std::error::Error;
use std::fmt::{Display, Formatter};

use nextmini_messages::lossless_session::{MAX_RAPTORQ_SOURCE_SYMBOLS, block_symbol_packet_len};

use crate::node::packet::{LOSSLESS_TRANSPORT_OVERHEAD, MAX_FRAMED_PACKET_SIZE};

/// Construction or derivation failures for shared block geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanError {
    BlockSizeZero,
    SymbolsPerBlockZero,
    SymbolsPerBlockTooLarge,
    SymbolSizeTooLarge,
}

impl Display for PlanError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BlockSizeZero => write!(f, "block_size must be >= 1"),
            Self::SymbolsPerBlockZero => write!(f, "symbols_per_block must be >= 1"),
            Self::SymbolsPerBlockTooLarge => write!(
                f,
                "symbols_per_block exceeds the RaptorQ limit of {MAX_RAPTORQ_SOURCE_SYMBOLS}"
            ),
            Self::SymbolSizeTooLarge => write!(f, "symbol payload does not fit a framed packet"),
        }
    }
}

impl Error for PlanError {}

/// Immutable geometry for a block-first session object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockPlan {
    total_bytes: u64,
    block_size: usize,
    total_blocks: u64,
}

impl BlockPlan {
    /// Derive block geometry for a transfer of `total_bytes` using `block_size`.
    pub fn new(total_bytes: u64, block_size: usize) -> Result<Self, PlanError> {
        if block_size == 0 {
            return Err(PlanError::BlockSizeZero);
        }

        let total_blocks = if total_bytes == 0 {
            0
        } else {
            total_bytes.div_ceil(block_size as u64)
        };

        Ok(Self {
            total_bytes,
            block_size,
            total_blocks,
        })
    }

    /// Return the total number of logical blocks in the transfer.
    pub const fn total_blocks(&self) -> u64 {
        self.total_blocks
    }

    /// Return the logical object length in bytes when it fits on this host.
    pub(crate) fn total_bytes_usize(&self) -> Option<usize> {
        usize::try_from(self.total_bytes).ok()
    }

    /// Report whether `block_id` lies within the planned transfer range.
    pub fn contains_block(&self, block_id: u64) -> bool {
        block_id < self.total_blocks
    }

    /// Return the highest valid block identifier, if any blocks exist.
    pub fn last_block_id(&self) -> Option<u64> {
        self.total_blocks.checked_sub(1)
    }

    /// Return the byte offset of the start of `block_id`.
    pub fn block_offset(&self, block_id: u64) -> Option<u64> {
        if !self.contains_block(block_id) {
            return None;
        }

        block_id.checked_mul(self.block_size as u64)
    }

    /// Return the payload length for `block_id`, trimming the final block as needed.
    pub fn block_len(&self, block_id: u64) -> Option<usize> {
        if !self.contains_block(block_id) {
            return None;
        }

        let is_final = Some(block_id) == self.last_block_id();
        if !is_final {
            return Some(self.block_size);
        }

        let tail = (self.total_bytes % self.block_size as u64) as usize;
        if tail == 0 {
            Some(self.block_size)
        } else {
            Some(tail)
        }
    }

    /// Return the absolute byte span for one block.
    pub(crate) fn block_span(&self, block_id: u64) -> Option<BlockSpan> {
        let offset = self.block_offset(block_id)?;
        let len = self.block_len(block_id)?;

        Some(BlockSpan { offset, len })
    }

    /// Derive the source-symbol layout used when FEC mode is enabled.
    pub fn symbol_geometry(&self, symbols_per_block: u32) -> Result<SymbolGeometry, PlanError> {
        SymbolGeometry::new(self.block_size, symbols_per_block)
    }
}

/// Absolute object span for a single block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockSpan {
    offset: u64,
    len: usize,
}

impl BlockSpan {
    /// Return the absolute byte offset of this block within the transfer object.
    pub(crate) const fn offset(&self) -> u64 {
        self.offset
    }

    /// Return the number of payload bytes stored in this block.
    pub(crate) const fn len(&self) -> usize {
        self.len
    }
}

/// Deterministic source-symbol layout derived from the shared block geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SymbolGeometry {
    symbols_per_block: u32,
    source_symbols: usize,
    symbol_size: usize,
}

impl SymbolGeometry {
    /// Construct source-symbol geometry for one block size and symbol count.
    pub fn new(block_size: usize, symbols_per_block: u32) -> Result<Self, PlanError> {
        if block_size == 0 {
            return Err(PlanError::BlockSizeZero);
        }
        if symbols_per_block == 0 {
            return Err(PlanError::SymbolsPerBlockZero);
        }

        if symbols_per_block > MAX_RAPTORQ_SOURCE_SYMBOLS {
            return Err(PlanError::SymbolsPerBlockTooLarge);
        }
        let source_symbols = symbols_per_block as usize;
        let symbol_size = block_size.div_ceil(source_symbols);
        if block_symbol_packet_len(symbol_size, LOSSLESS_TRANSPORT_OVERHEAD)
            .is_none_or(|packet_len| packet_len > MAX_FRAMED_PACKET_SIZE)
        {
            return Err(PlanError::SymbolSizeTooLarge);
        }

        Ok(Self {
            symbols_per_block,
            source_symbols,
            symbol_size,
        })
    }

    /// Return the configured source-symbol count per block.
    pub fn source_symbols(&self) -> usize {
        self.source_symbols
    }

    /// Return the fixed on-the-wire symbol size in bytes.
    pub const fn symbol_size(&self) -> usize {
        self.symbol_size
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BlockPlan, LOSSLESS_TRANSPORT_OVERHEAD, MAX_FRAMED_PACKET_SIZE, PlanError, SymbolGeometry,
    };

    #[test]
    fn block_plan_tracks_full_and_final_blocks() {
        let plan = BlockPlan::new(25, 10).expect("valid block plan");

        assert_eq!(plan.total_blocks(), 3);
        assert_eq!(plan.block_offset(0), Some(0));
        assert_eq!(plan.block_offset(1), Some(10));
        assert_eq!(plan.block_offset(2), Some(20));
        assert_eq!(plan.block_len(0), Some(10));
        assert_eq!(plan.block_len(1), Some(10));
        assert_eq!(plan.block_len(2), Some(5));
        assert_eq!(plan.block_len(3), None);
    }

    #[test]
    fn block_plan_handles_empty_and_exact_fit_objects() {
        let empty = BlockPlan::new(0, 8).expect("empty plan should still be valid");
        assert_eq!(empty.total_blocks(), 0);
        assert!(empty.block_span(0).is_none());

        let exact = BlockPlan::new(24, 8).expect("exact fit plan");
        let final_block = exact.block_span(2).expect("final block should exist");
        assert_eq!(final_block.len(), 8);
        assert_eq!(exact.last_block_id(), Some(2));
        assert_eq!(final_block.offset + final_block.len as u64, 24);
    }

    #[test]
    fn symbol_geometry_derives_ceil_symbol_size_and_tail_lengths() {
        let plan = BlockPlan::new(25, 10).expect("valid block plan");
        let symbols = plan.symbol_geometry(4).expect("valid symbol geometry");

        assert_eq!(symbols.symbol_size(), 3);
        let populated = |block_len: usize| {
            block_len
                .div_ceil(symbols.symbol_size())
                .min(symbols.source_symbols())
        };
        let source_symbol_len = |block_len: usize, symbol_id: usize| {
            let offset = symbol_id * symbols.symbol_size();
            block_len.saturating_sub(offset).min(symbols.symbol_size())
        };

        assert_eq!(populated(10), 4);
        assert_eq!(populated(5), 2);

        assert_eq!(source_symbol_len(10, 0), 3);
        assert_eq!(source_symbol_len(10, 1), 3);
        assert_eq!(source_symbol_len(10, 2), 3);
        assert_eq!(source_symbol_len(10, 3), 1);

        assert_eq!(source_symbol_len(5, 0), 3);
        assert_eq!(source_symbol_len(5, 1), 2);
        assert_eq!(source_symbol_len(5, 2), 0);
        assert_eq!(source_symbol_len(5, 3), 0);

        let block = plan.block_span(2).expect("final block should exist");
        assert_eq!(block.offset + symbols.symbol_size() as u64, 23);
    }

    #[test]
    fn symbol_geometry_enforces_raptorq_source_block_limit() {
        let symbols = SymbolGeometry::new(56_403 * 8, 56_403).expect("maximum RaptorQ K");
        assert_eq!(symbols.source_symbols(), 56_403);
        assert_eq!(symbols.symbol_size(), 8);
        for k in [56_404, 131_072, u32::MAX] {
            assert_eq!(
                SymbolGeometry::new(1_073_741_824, k),
                Err(PlanError::SymbolsPerBlockTooLarge)
            );
        }
    }

    #[test]
    fn plan_and_symbol_geometry_reject_zero_dimensions() {
        assert_eq!(BlockPlan::new(4, 0), Err(PlanError::BlockSizeZero));
        assert_eq!(
            SymbolGeometry::new(16, 0),
            Err(PlanError::SymbolsPerBlockZero)
        );
    }

    #[test]
    fn symbol_geometry_rejects_unframeable_symbol_payloads() {
        let max_symbol_size = MAX_FRAMED_PACKET_SIZE
            - LOSSLESS_TRANSPORT_OVERHEAD
            - nextmini_messages::lossless_session::LosslessSessionHeader::LEN
            - 16;

        assert!(SymbolGeometry::new(max_symbol_size, 1).is_ok());
        assert_eq!(
            SymbolGeometry::new(max_symbol_size + 1, 1),
            Err(PlanError::SymbolSizeTooLarge)
        );
    }
}
