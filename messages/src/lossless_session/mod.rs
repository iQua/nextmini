//! Wire protocol definitions for dataplane lossless sessions.
//!
//! Version 9 is the `Manifest -> Ready -> payload sweep -> SourceDone ->
//! Need` protocol with 32-bit FEC `symbols_per_block`, tree generations on
//! `BlockSymbol`, `u16` manifest tree-id counts, and the optional TBP manifest
//! extension plus `Abort`/`TbpReport`/`TreeDescriptor`/`SessionEnd` controls.
//! The normative rewrite rules live in `plans/simple-lossless.md`.

mod block_frames;
mod control_frames;
mod header;
#[cfg(test)]
mod test_support;
mod types;
mod validation;

pub use block_frames::{
    BLOCK_SYMBOL_FIXED_BODY_LEN, block_data_frame_len, block_symbol_packet_len, decode_block_data,
    decode_block_symbol, encode_block_data, encode_block_data_into, encode_block_symbol,
    encode_block_symbol_into, encode_block_symbol_with_generation, set_block_symbol_generation,
    set_block_symbol_tree_id,
};
pub use control_frames::{
    control_packet_len, decode_control, encode_control, fec_need_packet_len, manifest_packet_len,
    max_fec_need_blocks,
};
pub use header::{LosslessSessionHeader, LosslessSessionRawHeader, peek_header};
pub use types::*;
pub use validation::arborescence_root;
