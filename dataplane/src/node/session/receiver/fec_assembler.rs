//! Per-block FEC symbol assembly shared by the legacy `FecReceiver` and the TBP decode worker.
//!
//! Accepted symbols are copied into a compact per-block arena: systematic ESIs
//! `0..K` into one `K * symbol_size` buffer at their final offsets, repair ESIs packed back to
//! back in a side buffer. Callers drop the network frame right after the copy, so an incomplete
//! block never pins received frames, and a block whose `K` systematic symbols all arrived is
//! handed out as its arena without a further copy.

use std::collections::BTreeMap;

use tracing::warn;

use crate::node::session::fec as session_fec;
use crate::node::session::fec::{BlockParams, Decoder};
use crate::node::session::plan::SymbolGeometry;

/// Accumulated FEC symbols of one logical block.
#[derive(Default)]
pub(crate) struct FecBlockState {
    /// Systematic slots: ESI `e < K` lives at `e * symbol_size`. Sized `K * symbol_size` on the
    /// first systematic symbol.
    source: Vec<u8>,
    /// Presence bitmap of the systematic slots.
    source_present: Vec<u64>,
    source_count: usize,
    /// Repair symbols (ESI `>= K`) packed back to back in arrival order.
    repair: Vec<u8>,
    /// `(esi, arrival index)` of every repair symbol, sorted by ESI.
    repair_index: Vec<(u32, u32)>,
}

impl FecBlockState {
    /// Distinct symbols held.
    fn len(&self) -> usize {
        self.source_count + self.repair_index.len()
    }

    /// Bytes allocated by the arena.
    #[cfg(test)]
    fn held_bytes(&self) -> usize {
        self.source.capacity() + self.repair.capacity()
    }

    fn has_source(&self, esi: usize) -> bool {
        self.source_present
            .get(esi / 64)
            .is_some_and(|word| word & (1u64 << (esi % 64)) != 0)
    }

    /// Copies one symbol into the arena.
    fn insert(
        &mut self,
        symbol_id: u32,
        payload: &[u8],
        source_symbols: usize,
        symbol_size: usize,
    ) -> Result<(), InsertError> {
        let esi = symbol_id as usize;
        if esi < source_symbols {
            if self.has_source(esi) {
                return Err(InsertError::Duplicate);
            }
            if self.source_present.is_empty() {
                let arena_len = source_symbols
                    .checked_mul(symbol_size)
                    .ok_or(InsertError::Allocation)?;
                self.source
                    .try_reserve_exact(arena_len)
                    .map_err(|_| InsertError::Allocation)?;
                self.source.resize(arena_len, 0);
                self.source_present = vec![0; source_symbols.div_ceil(64)];
            }
            let offset = esi * symbol_size;
            self.source[offset..offset + symbol_size].copy_from_slice(payload);
            self.source_present[esi / 64] |= 1u64 << (esi % 64);
            self.source_count += 1;
            return Ok(());
        }
        let position = match self
            .repair_index
            .binary_search_by_key(&symbol_id, |(esi, _)| *esi)
        {
            Ok(_) => return Err(InsertError::Duplicate),
            Err(position) => position,
        };
        let arrival =
            u32::try_from(self.repair_index.len()).map_err(|_| InsertError::Allocation)?;
        self.repair
            .try_reserve(symbol_size)
            .map_err(|_| InsertError::Allocation)?;
        self.repair.extend_from_slice(payload);
        self.repair_index.insert(position, (symbol_id, arrival));
        Ok(())
    }

    fn repair_payload(&self, arrival: u32, symbol_size: usize) -> &[u8] {
        let offset = arrival as usize * symbol_size;
        &self.repair[offset..offset + symbol_size]
    }
}

enum InsertError {
    Duplicate,
    Allocation,
}

#[derive(Debug, Clone, Copy)]
enum DecodeStatus {
    Success,
    InsufficientSymbols,
}

/// Assembly counters.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FecAssemblerStats {
    pub(crate) accepted_symbols: u64,
    pub(crate) source_symbols: u64,
    pub(crate) repair_symbols: u64,
    pub(crate) duplicate_symbols: u64,
    pub(crate) decode_attempts: u64,
    pub(crate) decode_successes: u64,
    pub(crate) decode_insufficient_symbols: u64,
    /// Symbols dropped because their block arena could not be allocated.
    pub(crate) allocation_failures: u64,
}

impl FecAssemblerStats {
    fn record_accepted(&mut self, symbol_id: u32, symbols_per_block: usize) {
        self.accepted_symbols = self.accepted_symbols.saturating_add(1);
        if (symbol_id as usize) < symbols_per_block {
            self.source_symbols = self.source_symbols.saturating_add(1);
        } else {
            self.repair_symbols = self.repair_symbols.saturating_add(1);
        }
    }

    fn record_decode(&mut self, status: DecodeStatus) {
        self.decode_attempts = self.decode_attempts.saturating_add(1);
        match status {
            DecodeStatus::Success => {
                self.decode_successes = self.decode_successes.saturating_add(1);
            }
            DecodeStatus::InsufficientSymbols => {
                self.decode_insufficient_symbols =
                    self.decode_insufficient_symbols.saturating_add(1);
            }
        }
    }
}

/// What [`FecBlockAssembler::insert_symbol`] did with one symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SymbolInsert {
    /// Copied into the block arena.
    Accepted,
    /// The ESI was already held.
    Duplicate,
    /// The payload is not exactly one symbol.
    WrongSize,
    /// The block arena could not be allocated; the block cannot complete.
    AllocationFailed,
}

/// Collects distinct ESIs per block and reconstructs a block once `K` are present, using the
/// systematic fast path when ESIs `0..K` are all present and RaptorQ otherwise.
pub(crate) struct FecBlockAssembler {
    geometry: SymbolGeometry,
    pub(crate) blocks: BTreeMap<u64, FecBlockState>,
    stats: FecAssemblerStats,
    /// Test hook: every insert of a new block fails as if its arena could not be allocated.
    #[cfg(test)]
    pub(crate) fail_allocations: bool,
}

impl FecBlockAssembler {
    pub(crate) fn new(geometry: SymbolGeometry) -> Self {
        Self {
            geometry,
            blocks: BTreeMap::new(),
            stats: FecAssemblerStats::default(),
            #[cfg(test)]
            fail_allocations: false,
        }
    }

    pub(crate) fn stats(&self) -> FecAssemblerStats {
        self.stats
    }

    /// Copy one symbol into the block arena; the caller may drop the payload's backing frame
    /// right after. Returns false (counting a duplicate) when the ESI is already held, and
    /// false for a payload that is not exactly one symbol or cannot be stored.
    pub(crate) fn accept_symbol(&mut self, block_id: u64, symbol_id: u32, payload: &[u8]) -> bool {
        self.insert_symbol(block_id, symbol_id, payload) == SymbolInsert::Accepted
    }

    /// [`Self::accept_symbol`] reporting why a symbol was not stored. An allocation failure is
    /// logged once per assembler and counted in `allocation_failures`.
    pub(crate) fn insert_symbol(
        &mut self,
        block_id: u64,
        symbol_id: u32,
        payload: &[u8],
    ) -> SymbolInsert {
        let symbol_size = self.geometry.symbol_size();
        let source_symbols = self.geometry.source_symbols();
        if payload.len() != symbol_size {
            warn!(
                block_id,
                symbol_id,
                payload_len = payload.len(),
                symbol_size,
                "FEC assembler dropped a symbol of the wrong size"
            );
            return SymbolInsert::WrongSize;
        }
        #[cfg(test)]
        let forced_failure = self.fail_allocations && !self.blocks.contains_key(&block_id);
        #[cfg(not(test))]
        let forced_failure = false;
        let state = self.blocks.entry(block_id).or_default();
        let inserted = if forced_failure {
            Err(InsertError::Allocation)
        } else {
            state.insert(symbol_id, payload, source_symbols, symbol_size)
        };
        match inserted {
            Ok(()) => {
                self.stats.record_accepted(symbol_id, source_symbols);
                SymbolInsert::Accepted
            }
            Err(InsertError::Duplicate) => {
                self.stats.duplicate_symbols = self.stats.duplicate_symbols.saturating_add(1);
                SymbolInsert::Duplicate
            }
            Err(InsertError::Allocation) => {
                if state.len() == 0 {
                    self.blocks.remove(&block_id);
                }
                self.stats.allocation_failures = self.stats.allocation_failures.saturating_add(1);
                if self.stats.allocation_failures == 1 {
                    warn!(
                        block_id,
                        symbol_id,
                        "FEC assembler failed to allocate its block arena (further failures are \
                         only counted)"
                    );
                }
                SymbolInsert::AllocationFailed
            }
        }
    }

    /// Distinct symbols currently held for `block_id`.
    pub(crate) fn present_symbols(&self, block_id: u64) -> usize {
        self.blocks
            .get(&block_id)
            .map(FecBlockState::len)
            .unwrap_or_default()
    }

    /// Bytes allocated by the arenas of every incomplete block.
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> usize {
        self.blocks.values().map(FecBlockState::held_bytes).sum()
    }

    /// Source-equivalent symbols still missing for `block_id` (at least 1).
    pub(crate) fn block_deficit(&self, block_id: u64) -> u16 {
        let total = self.geometry.source_symbols();
        let present = self.present_symbols(block_id);
        if present >= total {
            1
        } else {
            u16::try_from(total - present).unwrap_or(u16::MAX).max(1)
        }
    }

    /// Try to reconstruct `block_id` (truncated to `block_len`). On success the block's
    /// assembly state is consumed (with every systematic symbol present, its arena becomes the
    /// block without a copy); on failure it is kept.
    pub(crate) fn try_decode(
        &mut self,
        session_id: u64,
        block_id: u64,
        block_len: usize,
    ) -> Option<Vec<u8>> {
        let source_symbols = self.geometry.source_symbols();
        let symbol_size = self.geometry.symbol_size();
        let block_state = self.blocks.get(&block_id)?;
        if block_state.len() < source_symbols {
            return None;
        }
        if block_state.source_count == source_symbols {
            let mut block = self.blocks.remove(&block_id)?.source;
            block.truncate(block_len);
            return Some(block);
        }

        let params = BlockParams::new(
            source_symbols,
            symbol_size,
            session_fec::block_seed(session_id, block_id),
        );
        let decoder = Decoder::from_block(params);
        let mut received = Vec::with_capacity(block_state.len());
        // RaptorQ's initial ESI range is systematic source data; later ESIs are repair symbols
        // from the same source block encoder.
        for esi in (0..source_symbols).filter(|esi| block_state.has_source(*esi)) {
            let offset = esi * symbol_size;
            received.push(decoder.source_symbol(
                esi as u32,
                block_state.source[offset..offset + symbol_size].to_vec(),
            ));
        }
        for &(esi, arrival) in &block_state.repair_index {
            received.push(decoder.coded_symbol(
                esi,
                block_state.repair_payload(arrival, symbol_size).to_vec(),
            ));
        }

        let decode_result = decoder.decode(&received);
        let decode_status = match &decode_result {
            Ok(_) => DecodeStatus::Success,
            Err(session_fec::DecodeError::InsufficientSymbols) => DecodeStatus::InsufficientSymbols,
        };
        self.stats.record_decode(decode_status);
        let output = decode_result.ok()?;

        let Some(block_capacity) = output.source_symbols.len().checked_mul(symbol_size) else {
            warn!(
                session_id,
                block_id, symbol_size, "Lossless receiver overflowed FEC block allocation geometry"
            );
            return None;
        };
        let mut block = Vec::new();
        if block.try_reserve_exact(block_capacity).is_err() {
            warn!(
                session_id,
                block_id,
                block_capacity,
                "Lossless receiver failed to reserve space for decoded FEC block"
            );
            return None;
        }
        for symbol in output.source_symbols {
            block.extend_from_slice(&symbol);
        }
        block.truncate(block_len);
        self.blocks.remove(&block_id);
        Some(block)
    }

    /// Drop the assembly state of a committed block.
    pub(crate) fn remove_block(&mut self, block_id: u64) {
        self.blocks.remove(&block_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::session::fec::Encoder;
    use crate::node::session::plan::BlockPlan;

    fn geometry() -> SymbolGeometry {
        BlockPlan::new(64, 16)
            .and_then(|plan| plan.symbol_geometry(4))
            .expect("geometry")
    }

    #[test]
    fn allocation_failures_are_counted_and_reported() {
        let mut assembler = FecBlockAssembler::new(geometry());
        assembler.fail_allocations = true;
        for esi in 0..3u32 {
            assert_eq!(
                assembler.insert_symbol(5, esi, &[1; 4]),
                SymbolInsert::AllocationFailed
            );
        }
        assert_eq!(assembler.stats().allocation_failures, 3);
        assert_eq!(assembler.stats().accepted_symbols, 0);
        assert!(assembler.blocks.is_empty(), "no empty block state is kept");
        assert!(!assembler.accept_symbol(5, 0, &[1; 4]));
        assembler.fail_allocations = false;
        assert_eq!(
            assembler.insert_symbol(5, 0, &[1; 4]),
            SymbolInsert::Accepted
        );
        assert_eq!(
            assembler.insert_symbol(5, 0, &[1; 4]),
            SymbolInsert::Duplicate
        );
        assert_eq!(
            assembler.insert_symbol(5, 1, &[1; 3]),
            SymbolInsert::WrongSize
        );
        assert_eq!(assembler.stats().allocation_failures, 4);
    }

    #[test]
    fn systematic_symbols_decode_without_raptorq() {
        let mut assembler = FecBlockAssembler::new(geometry());
        for esi in [3u32, 0, 2, 1] {
            assert!(assembler.accept_symbol(2, esi, &[esi as u8; 4]));
        }
        assert!(!assembler.accept_symbol(2, 1, &[9; 4]), "duplicate ESI");
        let arena = assembler.blocks[&2].source.as_ptr();
        let block = assembler.try_decode(7, 2, 14).expect("systematic decode");
        assert_eq!(block, vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3]);
        assert_eq!(
            block.as_ptr(),
            arena,
            "the systematic arena is the block (no copy)"
        );
        assert_eq!(
            assembler.present_symbols(2),
            0,
            "a decoded block is consumed"
        );
        let stats = assembler.stats();
        assert_eq!(stats.accepted_symbols, 4);
        assert_eq!(stats.duplicate_symbols, 1);
        assert_eq!(stats.decode_attempts, 0, "systematic path skips RaptorQ");
    }

    #[test]
    fn repair_symbols_decode_with_raptorq_and_deficit_tracks_presence() {
        let geometry = geometry();
        let session_id = 99;
        let block_id = 1;
        let source: Vec<u8> = (0..16u8).collect();
        let encoder = Encoder::from_block(
            BlockParams::new(4, 4, session_fec::block_seed(session_id, block_id)),
            &source,
        )
        .expect("encoder");
        let mut assembler = FecBlockAssembler::new(geometry);
        assert_eq!(assembler.block_deficit(block_id), 4);
        assembler.accept_symbol(block_id, 0, &source[0..4]);
        assembler.accept_symbol(block_id, 2, &source[8..12]);
        assert_eq!(assembler.block_deficit(block_id), 2);
        assert!(assembler.try_decode(session_id, block_id, 16).is_none());
        for esi in [5u32, 4] {
            assembler.accept_symbol(block_id, esi, &encoder.coded_symbol(esi).expect("repair"));
        }
        assert!(
            !assembler.accept_symbol(block_id, 5, &encoder.coded_symbol(5).expect("repair")),
            "duplicate repair ESI"
        );
        assert_eq!(assembler.block_deficit(block_id), 1);
        let block = assembler
            .try_decode(session_id, block_id, 16)
            .expect("RaptorQ decode");
        assert_eq!(block, source);
        assert_eq!(assembler.stats().decode_successes, 1);
        assert_eq!(assembler.stats().duplicate_symbols, 1);
        assembler.remove_block(block_id);
        assert_eq!(assembler.present_symbols(block_id), 0);
    }

    /// Accepting a symbol copies its payload, so the received frame is released as
    /// soon as the caller drops its slice, and incomplete blocks hold only compact arenas.
    #[test]
    fn accepted_symbols_release_their_frames_and_incomplete_blocks_stay_compact() {
        let geometry = geometry();
        let symbol_size = geometry.symbol_size();
        let mut assembler = FecBlockAssembler::new(geometry);
        for block_id in 0..32u64 {
            let mut frame = vec![0xEEu8; 64];
            frame[60..].copy_from_slice(&[block_id as u8; 4]);
            let frame = bytes::Bytes::from(frame);
            let payload = frame.slice(60..64);
            assert!(assembler.accept_symbol(block_id, 1, &payload));
            drop(payload);
            assert!(
                frame.is_unique(),
                "block {block_id}: the assembler must not keep the network frame alive"
            );
        }
        assert_eq!(
            assembler.held_bytes(),
            32 * 4 * symbol_size,
            "one K * symbol_size systematic arena per incomplete block"
        );
        for esi in 4..12u32 {
            assert!(assembler.accept_symbol(100, esi, &[esi as u8; 4]));
        }
        assert_eq!(assembler.present_symbols(100), 8);
        let repair_bytes = assembler.blocks[&100].held_bytes();
        assert!(
            (8 * symbol_size..=16 * symbol_size).contains(&repair_bytes),
            "repair-only block holds a compact side buffer, got {repair_bytes} B"
        );
        assert!(
            !assembler.accept_symbol(200, 0, &[1, 2, 3]),
            "wrong-size payload"
        );
        assert_eq!(assembler.present_symbols(200), 0);
    }
}
