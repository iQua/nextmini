use std::collections::{HashMap, HashSet};

use super::{
    LosslessSessionBlockData, LosslessSessionBlockSymbol, LosslessSessionControl,
    LosslessSessionManifest, LosslessSessionMode, LosslessSessionTbpExt,
    LosslessSessionValidationError, MAX_LOSSLESS_FRAME_SIZE, MAX_MANIFEST_TREE_IDS,
    MAX_NEED_BLOCKS, MAX_NEED_RANGES, MAX_RAPTORQ_SOURCE_SYMBOLS, MAX_RAPTORQ_SYMBOL_ID,
    NeedReport, TbpTreeMode,
};

const MAX_U16_LIST: usize = u16::MAX as usize;

fn check_list_len(
    field: &'static str,
    len: usize,
    max: usize,
) -> Result<(), LosslessSessionValidationError> {
    if len > max {
        return Err(LosslessSessionValidationError::ListTooLong { field, len, max });
    }
    Ok(())
}

fn check_unique_tree_ids<'a>(
    ids: impl Iterator<Item = &'a u16>,
) -> Result<(), LosslessSessionValidationError> {
    let mut seen = HashSet::new();
    for tree_id in ids {
        if !seen.insert(*tree_id) {
            return Err(LosslessSessionValidationError::DuplicateTreeId { tree_id: *tree_id });
        }
    }
    Ok(())
}

fn check_frame_len(frame_len: usize) -> Result<(), LosslessSessionValidationError> {
    if frame_len > MAX_LOSSLESS_FRAME_SIZE {
        return Err(LosslessSessionValidationError::ControlFrameTooLarge {
            frame_len,
            max: MAX_LOSSLESS_FRAME_SIZE,
        });
    }
    Ok(())
}

impl LosslessSessionTbpExt {
    /// Validate the extension against the manifest's advertised (sorted) FEC tree ids.
    pub fn validate(&self, fec_tree_ids: &[u16]) -> Result<(), LosslessSessionValidationError> {
        check_list_len(
            "tbp.overlay_node_ids",
            self.overlay_node_ids.len(),
            MAX_U16_LIST,
        )?;
        check_list_len("tbp.receiver_ids", self.receiver_ids.len(), MAX_U16_LIST)?;
        check_list_len("tbp.family_trees", self.family_trees.len(), MAX_U16_LIST)?;
        for tree in &self.family_trees {
            check_list_len("tbp.family_trees.edges", tree.edges.len(), MAX_U16_LIST)?;
        }

        let overlay: HashSet<u32> = self.overlay_node_ids.iter().copied().collect();
        if let Some(node_id) = self.receiver_ids.iter().find(|id| !overlay.contains(id)) {
            return Err(LosslessSessionValidationError::TbpReceiverNotInOverlay {
                node_id: *node_id,
            });
        }
        let family_edges = self.family_trees.iter().flat_map(|tree| tree.edges.iter());
        for (src, dst) in self.directed_edges.iter().chain(family_edges) {
            if !overlay.contains(src) || !overlay.contains(dst) {
                return Err(LosslessSessionValidationError::TbpEdgeNotInOverlay {
                    src: *src,
                    dst: *dst,
                });
            }
        }

        if self.tree_mode == TbpTreeMode::Generated && !self.family_trees.is_empty() {
            return Err(LosslessSessionValidationError::TbpGeneratedModeWithFamilyTrees);
        }
        let mut seen = HashSet::new();
        for tree in &self.family_trees {
            if !seen.insert(tree.tree_id) {
                return Err(LosslessSessionValidationError::TbpFamilyTreeDuplicate {
                    tree_id: tree.tree_id,
                });
            }
            if fec_tree_ids.binary_search(&tree.tree_id).is_err() {
                return Err(LosslessSessionValidationError::TbpFamilyTreeNotAdvertised {
                    tree_id: tree.tree_id,
                });
            }
        }
        let mut common_root = None;
        for tree in &self.family_trees {
            let root = arborescence_root(&tree.edges).ok_or(
                LosslessSessionValidationError::TbpFamilyTreeNotArborescence {
                    tree_id: tree.tree_id,
                },
            )?;
            match common_root {
                None => common_root = Some(root),
                Some(expected) if expected != root => {
                    return Err(LosslessSessionValidationError::TbpFamilyTreeRootMismatch {
                        tree_id: tree.tree_id,
                        root,
                        expected,
                    });
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    /// Root shared by every Family tree (the source), once the extension validated.
    pub fn family_root(&self) -> Option<u32> {
        self.family_trees
            .first()
            .and_then(|tree| arborescence_root(&tree.edges))
    }
}

/// Root of a directed `(parent, child)` edge list when it forms an arborescence: non-empty, no
/// self-loop, in-degree at most 1, exactly one node of in-degree 0, and every node reachable
/// from it (which also rules out cycles). A node with two parents would count its symbols twice.
///
/// Used for Family trees here and for TBP-Generated `TreeDescriptor` edges by the dataplane.
pub fn arborescence_root(edges: &[(u32, u32)]) -> Option<u32> {
    let mut parent_of: HashMap<u32, u32> = HashMap::with_capacity(edges.len());
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    for &(parent, child) in edges {
        if parent == child || parent_of.insert(child, parent).is_some() {
            return None;
        }
        children.entry(parent).or_default().push(child);
    }
    let mut roots = children.keys().filter(|node| !parent_of.contains_key(node));
    let root = *roots.next()?;
    if roots.next().is_some() {
        return None;
    }
    let mut reached = 1usize;
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        for child in children.get(&node).into_iter().flatten() {
            reached += 1;
            stack.push(*child);
        }
    }
    // every node except the root has exactly one parent, so `parent_of.len() + 1` nodes exist
    (reached == parent_of.len() + 1).then_some(root)
}

impl NeedReport {
    pub fn validate(&self) -> Result<(), LosslessSessionValidationError> {
        match self {
            Self::Complete => Ok(()),
            Self::Plain { ranges } => {
                if ranges.len() > MAX_NEED_RANGES {
                    return Err(LosslessSessionValidationError::TooManyNeedRanges {
                        configured: ranges.len(),
                        max: MAX_NEED_RANGES,
                    });
                }
                let mut previous_end = None;
                for range in ranges {
                    if range.start_block_id >= range.end_block_id {
                        return Err(LosslessSessionValidationError::MissingBlockRangeInvalid {
                            start_block_id: range.start_block_id,
                            end_block_id: range.end_block_id,
                        });
                    }
                    if let Some(prev_end) = previous_end
                        && range.start_block_id <= prev_end
                    {
                        return Err(LosslessSessionValidationError::NeedRangesMustBeSortedMerged);
                    }
                    previous_end = Some(range.end_block_id);
                }
                Ok(())
            }
            Self::Fec { blocks } => {
                if blocks.len() > MAX_NEED_BLOCKS {
                    return Err(LosslessSessionValidationError::TooManyNeedBlocks {
                        configured: blocks.len(),
                        max: MAX_NEED_BLOCKS,
                    });
                }
                if blocks.iter().any(|status| status.deficit_symbols == 0) {
                    return Err(LosslessSessionValidationError::ZeroDeficitSymbols);
                }
                if !blocks
                    .windows(2)
                    .all(|pair| pair[0].block_id < pair[1].block_id)
                {
                    return Err(LosslessSessionValidationError::NeedBlocksMustBeSortedUnique);
                }
                Ok(())
            }
        }
    }

    pub fn validate_against_total_blocks(
        &self,
        total_blocks: u64,
    ) -> Result<(), LosslessSessionValidationError> {
        self.validate()?;
        match self {
            Self::Complete => Ok(()),
            Self::Plain { ranges } => {
                for range in ranges {
                    if range.end_block_id > total_blocks {
                        return Err(LosslessSessionValidationError::NeedRangeOutOfRange {
                            end_block_id: range.end_block_id,
                            total_blocks,
                        });
                    }
                }
                Ok(())
            }
            Self::Fec { blocks } => {
                for status in blocks {
                    if status.block_id >= total_blocks {
                        return Err(LosslessSessionValidationError::BlockIdOutOfRange {
                            block_id: status.block_id,
                            total_blocks,
                        });
                    }
                }
                Ok(())
            }
        }
    }
}

impl LosslessSessionManifest {
    pub fn total_blocks_for(
        total_bytes: u64,
        block_size: u32,
    ) -> Result<u64, LosslessSessionValidationError> {
        if block_size == 0 {
            return Err(LosslessSessionValidationError::ZeroBlockSize);
        }
        let block_size = u64::from(block_size);
        if total_bytes == 0 {
            Ok(0)
        } else {
            Ok(total_bytes.div_ceil(block_size))
        }
    }

    pub fn validate(&self) -> Result<(), LosslessSessionValidationError> {
        let expected = Self::total_blocks_for(self.total_bytes, self.block_size)?;
        if self.total_blocks != expected {
            return Err(LosslessSessionValidationError::InconsistentTotalBlocks {
                expected,
                actual: self.total_blocks,
            });
        }

        if let LosslessSessionMode::Fec(fec) = &self.mode {
            if fec.scheme_kind().is_none() {
                return Err(LosslessSessionValidationError::UnknownFecScheme {
                    scheme: fec.scheme,
                });
            }
            if fec.symbols_per_block == 0 {
                return Err(LosslessSessionValidationError::ZeroSymbolsPerBlock);
            }
            if fec.symbols_per_block > MAX_RAPTORQ_SOURCE_SYMBOLS {
                return Err(LosslessSessionValidationError::TooManySourceSymbols {
                    count: fec.symbols_per_block,
                });
            }
            if fec.tree_ids.is_empty() {
                return Err(LosslessSessionValidationError::FecTreeIdsEmpty);
            }
            if fec.tree_ids.len() > MAX_MANIFEST_TREE_IDS {
                return Err(LosslessSessionValidationError::TooManyTreeIds {
                    configured: fec.tree_ids.len(),
                    max: MAX_MANIFEST_TREE_IDS,
                });
            }
            if !fec.tree_ids.windows(2).all(|pair| pair[0] < pair[1]) {
                return Err(LosslessSessionValidationError::TreeIdsMustBeSortedUnique);
            }
        }

        if let Some(ext) = &self.tbp {
            let LosslessSessionMode::Fec(fec) = &self.mode else {
                return Err(LosslessSessionValidationError::TbpExtRequiresFecMode);
            };
            ext.validate(&fec.tree_ids)?;
        }

        // The whole manifest must fit in one framed packet.
        check_frame_len(self.frame_len())
    }

    pub fn validate_block_id(&self, block_id: u64) -> Result<(), LosslessSessionValidationError> {
        self.validate()?;
        if block_id >= self.total_blocks {
            return Err(LosslessSessionValidationError::BlockIdOutOfRange {
                block_id,
                total_blocks: self.total_blocks,
            });
        }
        Ok(())
    }

    pub fn expected_block_payload_len(
        &self,
        block_id: u64,
    ) -> Result<u32, LosslessSessionValidationError> {
        self.validate_block_id(block_id)?;
        if self.total_blocks == 0 {
            return Ok(0);
        }
        if block_id + 1 == self.total_blocks {
            let rem = (self.total_bytes % u64::from(self.block_size)) as u32;
            if rem == 0 {
                Ok(self.block_size)
            } else {
                Ok(rem)
            }
        } else {
            Ok(self.block_size)
        }
    }

    pub fn validate_block_data(
        &self,
        data: &LosslessSessionBlockData,
        payload_len: usize,
    ) -> Result<(), LosslessSessionValidationError> {
        if self.mode.is_fec() {
            return Err(LosslessSessionValidationError::BlockDataRequiresPlainMode);
        }
        let expected = self.expected_block_payload_len(data.block_id)?;
        let actual = u32::try_from(payload_len).unwrap_or(u32::MAX);
        if actual != expected {
            return Err(LosslessSessionValidationError::BlockDataLenMismatch {
                block_id: data.block_id,
                expected,
                actual,
            });
        }
        Ok(())
    }

    pub fn validate_block_symbol(
        &self,
        symbol: &LosslessSessionBlockSymbol,
    ) -> Result<(), LosslessSessionValidationError> {
        let LosslessSessionMode::Fec(fec) = &self.mode else {
            return Err(LosslessSessionValidationError::BlockSymbolRequiresFecMode);
        };
        self.validate_block_id(symbol.block_id)?;
        if symbol.symbol_id > MAX_RAPTORQ_SYMBOL_ID {
            return Err(LosslessSessionValidationError::SymbolIdOutOfRange {
                symbol_id: symbol.symbol_id,
            });
        }
        if !fec.tree_ids.contains(&symbol.tree_id) {
            return Err(
                LosslessSessionValidationError::BlockSymbolTreeIdNotAdvertised {
                    tree_id: symbol.tree_id,
                },
            );
        }
        Ok(())
    }

    pub fn validate_need_report(
        &self,
        report: &NeedReport,
    ) -> Result<(), LosslessSessionValidationError> {
        self.validate()?;
        match report {
            NeedReport::Complete => Ok(()),
            NeedReport::Plain { ranges } => {
                if self.mode.is_fec() && !ranges.is_empty() {
                    return Err(LosslessSessionValidationError::NeedRequiresPlainMode);
                }
                report.validate_against_total_blocks(self.total_blocks)
            }
            NeedReport::Fec { blocks } => {
                if !self.mode.is_fec() && !blocks.is_empty() {
                    return Err(LosslessSessionValidationError::NeedRequiresFecMode);
                }
                report.validate_against_total_blocks(self.total_blocks)
            }
        }
    }

    pub fn validate_control(
        &self,
        control: &LosslessSessionControl,
    ) -> Result<(), LosslessSessionValidationError> {
        self.validate()?;
        control.validate()?;
        match control {
            LosslessSessionControl::Manifest { manifest } => manifest.validate(),
            LosslessSessionControl::Need { report, .. } => self.validate_need_report(report),
            LosslessSessionControl::Ready
            | LosslessSessionControl::SourceDone { .. }
            | LosslessSessionControl::Abort { .. }
            | LosslessSessionControl::TbpReport { .. }
            | LosslessSessionControl::TreeDescriptor { .. }
            | LosslessSessionControl::SessionEnd { .. } => Ok(()),
        }
    }
}

impl LosslessSessionControl {
    pub fn validate(&self) -> Result<(), LosslessSessionValidationError> {
        match self {
            Self::Manifest { manifest } => return manifest.validate(),
            Self::Ready | Self::Abort { .. } | Self::SessionEnd { .. } => {}
            Self::Need { report, .. } => return report.validate(),
            Self::SourceDone { per_tree_sent, .. } => {
                check_list_len(
                    "source_done.per_tree_sent",
                    per_tree_sent.len(),
                    MAX_U16_LIST,
                )?;
                check_unique_tree_ids(per_tree_sent.iter().map(|(tree_id, _)| tree_id))?;
            }
            Self::TbpReport {
                edges,
                trees,
                in_edges,
                ..
            } => {
                check_list_len("tbp_report.edges", edges.len(), MAX_U16_LIST)?;
                check_list_len("tbp_report.trees", trees.len(), MAX_U16_LIST)?;
                check_list_len("tbp_report.in_edges", in_edges.len(), MAX_U16_LIST)?;
                check_unique_tree_ids(trees.iter().map(|(tree_id, _)| tree_id))?;
            }
            Self::TreeDescriptor { edges, .. } => {
                check_list_len("tree_descriptor.edges", edges.len(), MAX_U16_LIST)?;
            }
        }
        if self.is_size_bounded() {
            check_frame_len(self.frame_len())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lossless_session::test_support::{
        fec_manifest, fec_need, plain_manifest, plain_need,
    };
    use crate::lossless_session::{
        LosslessSessionBlockData, LosslessSessionBlockSymbol, LosslessSessionFecMode,
        LosslessSessionManifest, LosslessSessionMode, MissingBlockRange, NeedBlock,
    };

    #[test]
    fn manifest_validation_rejects_bad_shapes() {
        let zero_block = LosslessSessionManifest {
            block_size: 0,
            total_bytes: 1,
            total_blocks: 1,
            mode: LosslessSessionMode::Plain,
            tbp: None,
        };
        assert_eq!(
            zero_block.validate(),
            Err(LosslessSessionValidationError::ZeroBlockSize)
        );

        let bad_total_blocks = LosslessSessionManifest {
            block_size: 1024,
            total_bytes: 2049,
            total_blocks: 2,
            mode: LosslessSessionMode::Plain,
            tbp: None,
        };
        assert_eq!(
            bad_total_blocks.validate(),
            Err(LosslessSessionValidationError::InconsistentTotalBlocks {
                expected: 3,
                actual: 2,
            })
        );

        let bad_fec = LosslessSessionManifest {
            block_size: 1024,
            total_bytes: 1024,
            total_blocks: 1,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode {
                scheme: 99,
                symbols_per_block: 0,
                tree_ids: vec![],
            }),
            tbp: None,
        };
        assert_eq!(
            bad_fec.validate(),
            Err(LosslessSessionValidationError::UnknownFecScheme { scheme: 99 })
        );
    }

    #[test]
    fn manifest_validation_accepts_known_fec_schemes_and_rejects_unknown() {
        let raptorq = LosslessSessionManifest {
            block_size: 1024,
            total_bytes: 1024,
            total_blocks: 1,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(8, vec![1, 3])),
            tbp: None,
        };
        raptorq
            .validate()
            .expect("RaptorQ should be a known FEC scheme");

        let unknown = LosslessSessionManifest {
            block_size: 1024,
            total_bytes: 1024,
            total_blocks: 1,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode {
                scheme: 99,
                symbols_per_block: 8,
                tree_ids: vec![1, 3],
            }),
            tbp: None,
        };
        assert_eq!(
            unknown.validate(),
            Err(LosslessSessionValidationError::UnknownFecScheme { scheme: 99 })
        );
    }

    #[test]
    fn symbol_validation_enforces_the_24_bit_encoding_symbol_id() {
        let manifest = fec_manifest();
        let mut symbol = LosslessSessionBlockSymbol {
            block_id: 0,
            symbol_id: (1 << 24) - 1,
            tree_id: 1,
            generation: 0,
        };
        assert!(manifest.validate_block_symbol(&symbol).is_ok());
        for invalid in [1 << 24, u32::MAX] {
            symbol.symbol_id = invalid;
            assert!(manifest.validate_block_symbol(&symbol).is_err());
        }
    }

    #[test]
    fn plain_mode_rejects_fec_only_frames() {
        let manifest = plain_manifest();
        let symbol = LosslessSessionBlockSymbol {
            block_id: 0,
            symbol_id: 0,
            tree_id: 1,
            generation: 0,
        };
        assert_eq!(
            manifest.validate_block_symbol(&symbol),
            Err(LosslessSessionValidationError::BlockSymbolRequiresFecMode)
        );
        assert_eq!(
            manifest.validate_control(&fec_need(
                0,
                vec![NeedBlock {
                    block_id: 0,
                    deficit_symbols: 1,
                }],
            )),
            Err(LosslessSessionValidationError::NeedRequiresFecMode)
        );
        manifest
            .validate_control(&plain_need(0, vec![]))
            .expect("plain manifests should accept canonical and empty need reports");
    }

    #[test]
    fn fec_mode_rejects_plain_only_frames_and_unknown_tree_ids() {
        let manifest = fec_manifest();
        let data = LosslessSessionBlockData { block_id: 0 };
        assert_eq!(
            manifest.validate_block_data(&data, 1024),
            Err(LosslessSessionValidationError::BlockDataRequiresPlainMode)
        );

        let bad_symbol = LosslessSessionBlockSymbol {
            block_id: 0,
            symbol_id: 5,
            tree_id: 99,
            generation: 0,
        };
        assert_eq!(
            manifest.validate_block_symbol(&bad_symbol),
            Err(LosslessSessionValidationError::BlockSymbolTreeIdNotAdvertised { tree_id: 99 })
        );
        assert_eq!(
            manifest.validate_control(&plain_need(
                0,
                vec![MissingBlockRange {
                    start_block_id: 0,
                    end_block_id: 1,
                }],
            )),
            Err(LosslessSessionValidationError::NeedRequiresPlainMode)
        );
        manifest
            .validate_control(&fec_need(0, vec![]))
            .expect("fec manifests should accept canonical and empty need reports");
    }

    #[test]
    fn plain_manifest_validates_block_lengths() {
        let manifest = plain_manifest();
        let full_block = LosslessSessionBlockData { block_id: 0 };
        manifest
            .validate_block_data(&full_block, 1024)
            .expect("first block should use full block size");

        let tail_block = LosslessSessionBlockData { block_id: 2 };
        manifest
            .validate_block_data(&tail_block, 452)
            .expect("tail block should use the remainder");

        let bad_tail = LosslessSessionBlockData { block_id: 2 };
        assert_eq!(
            manifest.validate_block_data(&bad_tail, 1024),
            Err(LosslessSessionValidationError::BlockDataLenMismatch {
                block_id: 2,
                expected: 452,
                actual: 1024,
            })
        );
    }

    #[test]
    fn zero_deficit_need_block_is_rejected() {
        let control = fec_need(
            18,
            vec![NeedBlock {
                block_id: 1,
                deficit_symbols: 0,
            }],
        );
        assert_eq!(
            control.validate(),
            Err(LosslessSessionValidationError::ZeroDeficitSymbols)
        );
    }

    #[test]
    fn need_validation_rejects_bad_blocks() {
        let manifest = fec_manifest();

        manifest
            .validate_need_report(&NeedReport::Complete)
            .expect("complete need should validate");
        manifest
            .validate_need_report(&NeedReport::Fec {
                blocks: vec![
                    NeedBlock {
                        block_id: 0,
                        deficit_symbols: 2,
                    },
                    NeedBlock {
                        block_id: 2,
                        deficit_symbols: 1,
                    },
                ],
            })
            .expect("sorted in-range need blocks should validate");

        assert_eq!(NeedReport::Fec { blocks: vec![] }.validate(), Ok(()));
        assert_eq!(
            manifest.validate_need_report(&NeedReport::Fec {
                blocks: vec![NeedBlock {
                    block_id: 0,
                    deficit_symbols: 0,
                }],
            }),
            Err(LosslessSessionValidationError::ZeroDeficitSymbols)
        );
        assert_eq!(
            NeedReport::Fec {
                blocks: vec![
                    NeedBlock {
                        block_id: 1,
                        deficit_symbols: 2,
                    },
                    NeedBlock {
                        block_id: 1,
                        deficit_symbols: 3,
                    },
                ],
            }
            .validate(),
            Err(LosslessSessionValidationError::NeedBlocksMustBeSortedUnique)
        );
        assert_eq!(
            manifest.validate_need_report(&NeedReport::Fec {
                blocks: vec![NeedBlock {
                    block_id: 3,
                    deficit_symbols: 1,
                }],
            }),
            Err(LosslessSessionValidationError::BlockIdOutOfRange {
                block_id: 3,
                total_blocks: 3,
            })
        );

        assert_eq!(
            NeedReport::Fec {
                blocks: (0..(MAX_NEED_BLOCKS as u64 + 1))
                    .map(|block_id| NeedBlock {
                        block_id,
                        deficit_symbols: 1,
                    })
                    .collect(),
            }
            .validate(),
            Err(LosslessSessionValidationError::TooManyNeedBlocks {
                configured: MAX_NEED_BLOCKS + 1,
                max: MAX_NEED_BLOCKS,
            })
        );
    }

    #[test]
    fn need_validation_rejects_bad_ranges() {
        let manifest = plain_manifest();

        manifest
            .validate_need_report(&NeedReport::Complete)
            .expect("complete need should validate");
        manifest
            .validate_need_report(&NeedReport::Plain {
                ranges: vec![
                    MissingBlockRange {
                        start_block_id: 0,
                        end_block_id: 1,
                    },
                    MissingBlockRange {
                        start_block_id: 2,
                        end_block_id: 3,
                    },
                ],
            })
            .expect("sorted disjoint missing ranges should validate");

        assert_eq!(NeedReport::Plain { ranges: vec![] }.validate(), Ok(()));
        assert_eq!(
            manifest.validate_need_report(&NeedReport::Plain {
                ranges: vec![MissingBlockRange {
                    start_block_id: 2,
                    end_block_id: 2,
                }],
            }),
            Err(LosslessSessionValidationError::MissingBlockRangeInvalid {
                start_block_id: 2,
                end_block_id: 2,
            })
        );
        assert_eq!(
            manifest.validate_need_report(&NeedReport::Plain {
                ranges: vec![MissingBlockRange {
                    start_block_id: 2,
                    end_block_id: 4,
                }],
            }),
            Err(LosslessSessionValidationError::NeedRangeOutOfRange {
                end_block_id: 4,
                total_blocks: 3,
            })
        );
        assert_eq!(
            manifest.validate_need_report(&NeedReport::Plain {
                ranges: vec![
                    MissingBlockRange {
                        start_block_id: 1,
                        end_block_id: 3,
                    },
                    MissingBlockRange {
                        start_block_id: 2,
                        end_block_id: 3,
                    },
                ],
            }),
            Err(LosslessSessionValidationError::NeedRangesMustBeSortedMerged)
        );
    }
}
