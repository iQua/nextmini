use nextmini_messages::lossless_session::{
    self, LosslessSessionMode, NeedBlock, NeedReport, max_fec_need_blocks,
};

use crate::node::packet::{LOSSLESS_TRANSPORT_OVERHEAD, MAX_FRAMED_PACKET_SIZE};
use crate::node::session::api::InboundFrame;
use crate::node::session::plan::SymbolGeometry;

use super::fec_assembler::FecBlockAssembler;

/// FEC-mode receiver state machine.
pub(super) struct FecReceiver {
    pub(super) geometry: SymbolGeometry,
    pub(super) assembler: FecBlockAssembler,
    pub(super) last_source_done_round_id: Option<u32>,
    pub(super) last_round_need: Option<NeedReport>,
    complete_reported: bool,
    stats: FecReceiverStats,
}

/// Receiver-level counters; accept/duplicate/decode counters live in the assembler.
#[derive(Debug)]
struct FecReceiverStats {
    complete_block_symbols: u64,
    invalid_symbols: u64,
}

impl FecReceiverStats {
    fn new() -> Self {
        Self {
            complete_block_symbols: 0,
            invalid_symbols: 0,
        }
    }

    fn record_invalid(&mut self, _tree_id: u16) {
        self.invalid_symbols = self.invalid_symbols.saturating_add(1);
    }

    fn record_complete_block(&mut self, _tree_id: u16) {
        self.complete_block_symbols = self.complete_block_symbols.saturating_add(1);
    }
}

impl FecReceiver {
    pub(super) fn last_source_done_round_id(&self) -> Option<u32> {
        self.last_source_done_round_id
    }

    /// Build receiver-side FEC state from the negotiated symbol geometry.
    pub(super) fn new(geometry: SymbolGeometry) -> Self {
        assert_eq!(
            max_fec_need_blocks(MAX_FRAMED_PACKET_SIZE, LOSSLESS_TRANSPORT_OVERHEAD),
            Some(6545),
            "FEC Need sizing must match the lossless packet envelope"
        );
        Self {
            geometry,
            assembler: FecBlockAssembler::new(geometry),
            last_source_done_round_id: None,
            last_round_need: None,
            complete_reported: false,
            stats: FecReceiverStats::new(),
        }
    }

    /// Handle one FEC symbol frame.
    pub(super) async fn handle_block_symbol_frame(
        &mut self,
        shared: &mut super::ReceiverShared,
        frame: InboundFrame,
    ) {
        let Some(manifest) = shared.manifest.as_ref() else {
            return;
        };
        let LosslessSessionMode::Fec(fec_mode) = manifest.mode.clone() else {
            return;
        };
        let Some((_, symbol, payload)) = lossless_session::decode_block_symbol(&frame.bytes) else {
            return;
        };
        if manifest.validate_block_symbol(&symbol).is_err() {
            self.stats.record_invalid(symbol.tree_id);
            return;
        }
        if payload.len() != self.geometry.symbol_size() {
            self.stats.record_invalid(symbol.tree_id);
            return;
        }
        if shared.complete_blocks.contains(&symbol.block_id) {
            self.stats.record_complete_block(symbol.tree_id);
            return;
        }

        if fec_mode.scheme_kind().is_none() {
            self.stats.record_invalid(symbol.tree_id);
            return;
        }

        let accepted = self.accept_symbol(shared, &symbol, payload);
        // the payload now lives in the block arena: release the network frame before the block
        // is decoded and written
        drop(frame);
        if !accepted {
            return;
        }
        let _ = self.try_decode_fec_block(shared, symbol.block_id).await;
    }

    fn accept_symbol(
        &mut self,
        shared: &mut super::ReceiverShared,
        symbol: &nextmini_messages::lossless_session::LosslessSessionBlockSymbol,
        payload: &[u8],
    ) -> bool {
        if !self
            .assembler
            .accept_symbol(symbol.block_id, symbol.symbol_id, payload)
        {
            return false;
        }
        shared.mark_first_payload_unit();
        true
    }

    /// Attempt to decode a complete-enough FEC block.
    async fn try_decode_fec_block(
        &mut self,
        shared: &mut super::ReceiverShared,
        block_id: u64,
    ) -> bool {
        let Some(plan) = shared.plan else {
            return false;
        };
        let Some(block_len) = plan.block_len(block_id) else {
            return false;
        };
        let Some(block) = self
            .assembler
            .try_decode(shared.session_id, block_id, block_len)
        else {
            return false;
        };
        self.complete_block(shared, block_id, block).await;
        true
    }

    async fn complete_block(
        &mut self,
        shared: &mut super::ReceiverShared,
        block_id: u64,
        block: Vec<u8>,
    ) {
        shared.write_block(block_id, &block).await;
        shared.complete_blocks.insert(block_id);
        self.assembler.remove_block(block_id);
        if shared.has_all_blocks() {
            shared.mark_object_complete();
        }
    }

    /// Compute how many additional source-equivalent symbols are still needed.
    pub(super) fn block_deficit(&self, shared: &super::ReceiverShared, block_id: u64) -> u16 {
        let Some(manifest) = shared.manifest.as_ref() else {
            return 1;
        };
        let LosslessSessionMode::Fec(fec_mode) = &manifest.mode else {
            return 1;
        };
        let Ok(total) = usize::try_from(fec_mode.symbols_per_block) else {
            return 1;
        };
        let present = self.assembler.present_symbols(block_id);
        if present >= total {
            1
        } else {
            u16::try_from(total - present).unwrap_or(u16::MAX).max(1)
        }
    }

    pub(super) fn need_report(&self, shared: &super::ReceiverShared) -> Option<NeedReport> {
        let plan = shared.plan?;
        if plan.total_blocks() == 0 || shared.has_all_blocks() {
            return Some(NeedReport::Complete);
        }
        let mut blocks = Vec::new();
        let max_blocks = max_fec_need_blocks(MAX_FRAMED_PACKET_SIZE, LOSSLESS_TRANSPORT_OVERHEAD)
            .expect("lossless transport must fit a FEC Need frame");
        for block_id in 0..plan.total_blocks() {
            if shared.complete_blocks.contains(&block_id) {
                continue;
            }
            blocks.push(NeedBlock {
                block_id,
                deficit_symbols: self.block_deficit(shared, block_id),
            });
            if blocks.len() == max_blocks {
                break;
            }
        }
        Some(NeedReport::Fec { blocks })
    }

    pub(super) async fn handle_source_done(
        &mut self,
        shared: &super::ReceiverShared,
        round_id: u32,
    ) {
        if let Some(last_round_id) = self.last_source_done_round_id {
            if round_id < last_round_id {
                return;
            }
            if round_id == last_round_id {
                if let Some(report) = self.last_round_need.clone() {
                    shared.send_fec_need(last_round_id, &report).await;
                    self.complete_reported = matches!(report, NeedReport::Complete);
                }
                return;
            }
        }

        let Some(report) = self.need_report(shared) else {
            return;
        };
        self.last_source_done_round_id = Some(round_id);
        self.last_round_need = Some(report.clone());
        shared.send_fec_need(round_id, &report).await;
        self.complete_reported = matches!(report, NeedReport::Complete);
    }

    pub(super) fn is_complete(&self) -> bool {
        self.complete_reported
    }
}
