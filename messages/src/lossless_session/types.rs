use serde::{Deserialize, Serialize};

/// Magic constant ("RLM1" ASCII) used by lossless session frames.
pub const LOSSLESS_SESSION_MAGIC: u32 = 0x524C_4D31;
/// Protocol version 9: the lossless wire protocol with TBP support.
///
/// Relative to version 8: `BlockSymbol` carries a `generation` field, manifest
/// FEC tree-id counts are `u16`, manifests may carry an optional TBP extension,
/// `SourceDone` carries per-tree sent counts, and `Abort`, `TbpReport`,
/// `TreeDescriptor`, and `SessionEnd` control frames exist.
pub const LOSSLESS_SESSION_VERSION: u8 = 9;
/// Maximum number of tree ids representable in a manifest body.
/// RFC 6330 limits a RaptorQ source block to K'_max source symbols and its ESI to 24 bits.
pub const MAX_RAPTORQ_SOURCE_SYMBOLS: u32 = 56_403;
pub const MAX_RAPTORQ_SYMBOL_ID: u32 = (1 << 24) - 1;
pub const MAX_MANIFEST_TREE_IDS: usize = u16::MAX as usize;
/// Largest encoded session frame, including its session header.
pub const MAX_LOSSLESS_FRAME_SIZE: usize = 65_479;

/// Top-level frame kind carried in the header.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LosslessSessionKind {
    BlockData = 1,
    BlockSymbol = 2,
    Control = 3,
}

/// Control sub-kind (only meaningful when kind == Control).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LosslessSessionCtrlKind {
    Manifest = 1,
    Ready = 2,
    SourceDone = 5,
    Need = 6,
    Abort = 7,
    TbpReport = 8,
    TreeDescriptor = 9,
    SessionEnd = 10,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LosslessSessionModeKind {
    Plain = 1,
    Fec = 2,
}

impl LosslessSessionModeKind {
    #[inline]
    pub fn from_wire(raw: u8) -> Option<Self> {
        match raw {
            x if x == Self::Plain as u8 => Some(Self::Plain),
            x if x == Self::Fec as u8 => Some(Self::Fec),
            _ => None,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FecScheme {
    RaptorQ = 1,
}

impl FecScheme {
    #[inline]
    pub const fn to_wire(self) -> u8 {
        self as u8
    }

    #[inline]
    pub fn from_wire(raw: u8) -> Option<Self> {
        match raw {
            x if x == Self::RaptorQ as u8 => Some(Self::RaptorQ),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LosslessSessionFecMode {
    /// Raw wire scheme identifier to preserve clean handling for unknown schemes.
    pub scheme: u8,
    pub symbols_per_block: u32,
    pub tree_ids: Vec<u16>,
}

impl LosslessSessionFecMode {
    #[must_use]
    pub fn new_raptorq(symbols_per_block: u32, tree_ids: Vec<u16>) -> Self {
        Self {
            scheme: FecScheme::RaptorQ.to_wire(),
            symbols_per_block,
            tree_ids,
        }
    }

    #[inline]
    pub fn scheme_kind(&self) -> Option<FecScheme> {
        FecScheme::from_wire(self.scheme)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LosslessSessionMode {
    Plain,
    Fec(LosslessSessionFecMode),
}

impl LosslessSessionMode {
    #[inline]
    pub const fn kind(&self) -> LosslessSessionModeKind {
        match self {
            Self::Plain => LosslessSessionModeKind::Plain,
            Self::Fec(_) => LosslessSessionModeKind::Fec,
        }
    }

    #[inline]
    pub const fn is_fec(&self) -> bool {
        matches!(self, Self::Fec(_))
    }
}

/// How TBP trees are obtained for a session.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TbpTreeMode {
    /// Static family of trees carried in the manifest.
    Family = 1,
    /// Trees generated dynamically by the source and announced via `TreeDescriptor`.
    Generated = 2,
}

impl TbpTreeMode {
    #[inline]
    pub const fn to_wire(self) -> u8 {
        self as u8
    }

    #[inline]
    pub fn from_wire(raw: u8) -> Option<Self> {
        match raw {
            x if x == Self::Family as u8 => Some(Self::Family),
            x if x == Self::Generated as u8 => Some(Self::Generated),
            _ => None,
        }
    }
}

/// Edge list of one static family tree carried in a manifest TBP extension.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TbpTreeEdges {
    pub tree_id: u16,
    /// Directed `(parent, child)` edges.
    pub edges: Vec<(u32, u32)>,
}

/// Optional TBP extension appended to a FEC manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LosslessSessionTbpExt {
    pub tree_mode: TbpTreeMode,
    pub overlay_node_ids: Vec<u32>,
    pub receiver_ids: Vec<u32>,
    /// Directed overlay edges `(src, dst)`.
    pub directed_edges: Vec<(u32, u32)>,
    /// Static trees (Family mode only; must be empty in Generated mode).
    pub family_trees: Vec<TbpTreeEdges>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LosslessSessionManifest {
    pub block_size: u32,
    pub total_bytes: u64,
    pub total_blocks: u64,
    pub mode: LosslessSessionMode,
    /// Optional TBP extension (FEC mode only).
    #[serde(default)]
    pub tbp: Option<LosslessSessionTbpExt>,
}

/// Canonical missing-block range used by plain-mode end-of-round feedback.
///
/// `end_block_id` is exclusive, so `[start_block_id, end_block_id)` denotes the
/// missing logical blocks in this range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingBlockRange {
    pub start_block_id: u64,
    pub end_block_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeedBlock {
    pub block_id: u64,
    pub deficit_symbols: u16,
}

/// End-of-round receiver feedback emitted after `SourceDone`.
///
/// Empty plain/FEC payloads are canonicalized to `Complete` on encode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NeedReport {
    Complete,
    Plain { ranges: Vec<MissingBlockRange> },
    Fec { blocks: Vec<NeedBlock> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LosslessSessionValidationError {
    ZeroBlockSize,
    InconsistentTotalBlocks {
        expected: u64,
        actual: u64,
    },
    UnknownFecScheme {
        scheme: u8,
    },
    ZeroSymbolsPerBlock,
    TooManySourceSymbols {
        count: u32,
    },
    SymbolIdOutOfRange {
        symbol_id: u32,
    },
    FecTreeIdsEmpty,
    TooManyTreeIds {
        configured: usize,
        max: usize,
    },
    TreeIdsMustBeSortedUnique,
    ZeroDeficitSymbols,
    BlockDataRequiresPlainMode,
    BlockSymbolRequiresFecMode,
    NeedRequiresPlainMode,
    NeedRequiresFecMode,
    BlockIdOutOfRange {
        block_id: u64,
        total_blocks: u64,
    },
    BlockDataLenMismatch {
        block_id: u64,
        expected: u32,
        actual: u32,
    },
    BlockSymbolTreeIdNotAdvertised {
        tree_id: u16,
    },
    NeedRangesEmpty,
    MissingBlockRangeInvalid {
        start_block_id: u64,
        end_block_id: u64,
    },
    NeedRangeOutOfRange {
        end_block_id: u64,
        total_blocks: u64,
    },
    NeedRangesMustBeSortedMerged,
    TooManyNeedRanges {
        configured: usize,
        max: usize,
    },
    NeedBlocksEmpty,
    NeedBlocksMustBeSortedUnique,
    TooManyNeedBlocks {
        configured: usize,
        max: usize,
    },
    TbpExtRequiresFecMode,
    TbpReceiverNotInOverlay {
        node_id: u32,
    },
    TbpEdgeNotInOverlay {
        src: u32,
        dst: u32,
    },
    TbpFamilyTreeNotAdvertised {
        tree_id: u16,
    },
    TbpFamilyTreeDuplicate {
        tree_id: u16,
    },
    TbpGeneratedModeWithFamilyTrees,
    /// A Family tree is not an arborescence: empty, a node with two parents, a self-loop, a
    /// cycle, or edges not reachable from its single root.
    TbpFamilyTreeNotArborescence {
        tree_id: u16,
    },
    /// Family trees must all be rooted at the same node (the source).
    TbpFamilyTreeRootMismatch {
        tree_id: u16,
        root: u32,
        expected: u32,
    },
    ListTooLong {
        field: &'static str,
        len: usize,
        max: usize,
    },
    DuplicateTreeId {
        tree_id: u16,
    },
    ControlFrameTooLarge {
        frame_len: usize,
        max: usize,
    },
}

pub const MAX_NEED_RANGES: usize = u8::MAX as usize;
pub const MAX_NEED_BLOCKS: usize = u16::MAX as usize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LosslessSessionBlockData {
    pub block_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LosslessSessionBlockSymbol {
    pub block_id: u64,
    pub symbol_id: u32,
    pub tree_id: u16,
    /// Tree generation (body bytes 14..16). Zero except for generated trees.
    pub generation: u16,
}

/// CONTROL payload variants (follows `LosslessSessionHeader` when kind == Control).
///
/// Version 8 is the flag-day `Manifest -> Ready -> payload sweep -> SourceDone
/// -> Need` protocol. `Need` is the only live receiver-to-sender report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LosslessSessionControl {
    Manifest {
        manifest: LosslessSessionManifest,
    },
    Ready,
    /// End-of-sweep marker. `per_tree_sent` is empty for ordinary senders;
    /// TBP senders list `(tree_id, sent_symbols)` per tree.
    SourceDone {
        round_id: u32,
        per_tree_sent: Vec<(u16, u64)>,
    },
    Need {
        round_id: u32,
        report: NeedReport,
    },
    Abort {
        reason: u32,
    },
    TbpReport {
        report_seq: u64,
        node_mono_ns: u64,
        receiver: bool,
        object_complete: bool,
        /// `(dst_node_id, queue_symbols)`.
        edges: Vec<(u32, u32)>,
        /// `(tree_id, received_symbols)`.
        trees: Vec<(u16, u64)>,
        /// `(src_node_id, unread_symbols)`: bytes the reporting node has received on its data
        /// connection from `src` but not yet read, in symbols. The tail of edge `(src, reporter)`
        /// cannot see them, so the source adds them to that edge's queue. Encoded only when
        /// non-empty, so reports without it keep the original layout.
        in_edges: Vec<(u32, u32)>,
    },
    TreeDescriptor {
        tree_id: u16,
        generation: u16,
        /// `(parent, child)` edges.
        edges: Vec<(u32, u32)>,
    },
    SessionEnd {
        ctrl_seq: u32,
        flags: u32,
    },
}
