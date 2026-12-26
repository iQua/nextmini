//! Sender-side validation and mode selection for optional session FEC.

use std::fmt::{Display, Formatter};

use nextmini_messages::lossless_session::{
    LosslessSessionFecMode, LosslessSessionMode, MAX_MANIFEST_TREE_IDS, MAX_RAPTORQ_SOURCE_SYMBOLS,
    block_data_frame_len,
};

use crate::node::config::LosslessConfig;
use crate::node::packet::{LOSSLESS_TRANSPORT_OVERHEAD, MAX_FRAMED_PACKET_SIZE};
use crate::node::session::plan::{PlanError, SymbolGeometry};

/// Errors reported before a sender session is started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightError {
    InvalidBlockSize { value: usize },
    BlockSizeTooLarge { value: usize },
    ZeroSymbolsPerBlock,
    TooManySymbolsPerBlock { value: u32 },
    MissingTreeIds,
    TreeIdsMustBeSortedUnique { tree_ids: Vec<u16> },
    TooManyTreeIds { configured: usize, max: usize },
}

/// Runtime-derived sender policy after local validation succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SenderPolicy {
    pub mode: LosslessSessionMode,
}

/// Plain and Cloudcast send a whole block per packet. Only a symbol must fit for FEC.
pub(super) fn validate_block_size(
    block_size: usize,
    mode: &LosslessSessionMode,
) -> Result<u32, PreflightError> {
    if block_size == 0 {
        return Err(PreflightError::InvalidBlockSize { value: block_size });
    }

    let too_large = PreflightError::BlockSizeTooLarge { value: block_size };
    match mode {
        LosslessSessionMode::Plain => {
            if block_size
                > MAX_FRAMED_PACKET_SIZE - LOSSLESS_TRANSPORT_OVERHEAD - block_data_frame_len(0)
            {
                return Err(too_large);
            }
        }
        LosslessSessionMode::Fec(fec) => {
            SymbolGeometry::new(block_size, fec.symbols_per_block).map_err(
                |error| match error {
                    PlanError::SymbolsPerBlockZero => PreflightError::ZeroSymbolsPerBlock,
                    PlanError::SymbolsPerBlockTooLarge => PreflightError::TooManySymbolsPerBlock {
                        value: fec.symbols_per_block,
                    },
                    _ => too_large.clone(),
                },
            )?;
        }
    }
    u32::try_from(block_size).map_err(|_| too_large)
}

/// Derive the sender's transfer mode from the local runtime configuration.
pub(super) fn derive_sender_policy(
    runtime_config: &LosslessConfig,
) -> Result<SenderPolicy, PreflightError> {
    if !runtime_config.fec_enabled {
        return Ok(SenderPolicy {
            mode: LosslessSessionMode::Plain,
        });
    }

    let symbols_per_block = runtime_config.fec_default_symbols_per_block;
    if symbols_per_block == 0 {
        return Err(PreflightError::ZeroSymbolsPerBlock);
    }

    let tree_ids = derive_sender_tree_ids(runtime_config)?;

    Ok(SenderPolicy {
        mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(
            symbols_per_block,
            tree_ids,
        )),
    })
}

/// Resolve and validate the tree set used for FEC symbol striping.
pub(super) fn derive_sender_tree_ids(
    runtime_config: &LosslessConfig,
) -> Result<Vec<u16>, PreflightError> {
    let requested_tree_ids = runtime_config.fec_default_tree_ids.clone();

    if requested_tree_ids.is_empty() {
        return Err(PreflightError::MissingTreeIds);
    }
    if !requested_tree_ids.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err(PreflightError::TreeIdsMustBeSortedUnique {
            tree_ids: requested_tree_ids,
        });
    }

    let tree_count = requested_tree_ids.len();
    if tree_count > MAX_MANIFEST_TREE_IDS {
        return Err(PreflightError::TooManyTreeIds {
            configured: tree_count,
            max: MAX_MANIFEST_TREE_IDS,
        });
    }

    Ok(requested_tree_ids)
}

impl Display for PreflightError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidBlockSize { value } => {
                write!(f, "block_size must be >= 1 (got {value})")
            }
            Self::BlockSizeTooLarge { value } => {
                write!(
                    f,
                    "block_size {value} exceeds the framed packet limit for this transfer mode"
                )
            }
            Self::TooManySymbolsPerBlock { value } => {
                write!(
                    f,
                    "symbols_per_block {value} exceeds the RaptorQ limit of {MAX_RAPTORQ_SOURCE_SYMBOLS}"
                )
            }
            Self::ZeroSymbolsPerBlock => {
                write!(f, "symbols_per_block must be >= 1 for fec mode")
            }
            Self::MissingTreeIds => {
                write!(
                    f,
                    "fec_default_tree_ids must be non-empty for fec sender sessions"
                )
            }
            Self::TreeIdsMustBeSortedUnique { tree_ids } => write!(
                f,
                "fec tree_ids must be sorted ascending and unique (got {tree_ids:?})"
            ),
            Self::TooManyTreeIds { configured, max } => write!(
                f,
                "configured fec tree_ids length {configured} exceeds wire manifest capacity {max}"
            ),
        }
    }
}
