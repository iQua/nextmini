use super::{
    LOSSLESS_TRANSPORT_OVERHEAD, LosslessSessionControl, LosslessSessionCtrlKind,
    LosslessSessionFecMode, LosslessSessionHeader, LosslessSessionKind, LosslessSessionManifest,
    LosslessSessionMode, LosslessSessionModeKind, LosslessSessionTbpExt, MAX_MANIFEST_TREE_IDS,
    MAX_NEED_BLOCKS, MAX_NEED_RANGES, MissingBlockRange, NeedBlock, NeedReport, TbpTreeEdges,
    TbpTreeMode,
};

const MANIFEST_FIXED_BODY_LEN: usize = 1 + 1 + 2 + 4 + 8 + 8 + 4;
const NEED_FIXED_BODY_LEN: usize = 4 + 1 + 2 + 1;
const NEED_RANGE_LEN: usize = 8 + 8;
const NEED_BLOCK_LEN: usize = 8 + 2;
const SOURCE_DONE_FIXED_BODY_LEN: usize = 4 + 2 + 2;
const SOURCE_DONE_TREE_LEN: usize = 2 + 2 + 8;
const ABORT_BODY_LEN: usize = 4;
const TBP_REPORT_FIXED_BODY_LEN: usize = 8 + 8 + 1 + 1 + 2 + 2;
const TBP_REPORT_EDGE_LEN: usize = 4 + 4;
const TBP_REPORT_TREE_LEN: usize = 2 + 2 + 8;
const TBP_REPORT_FLAG_RECEIVER: u8 = 0b01;
const TBP_REPORT_FLAG_OBJECT_COMPLETE: u8 = 0b10;
/// The report ends with an `in_edges` list (`u16` count, `u16` zero, entries).
const TBP_REPORT_FLAG_IN_EDGES: u8 = 0b100;
const TBP_REPORT_IN_EDGES_HEADER_LEN: usize = 2 + 2;
const TREE_DESCRIPTOR_FIXED_BODY_LEN: usize = 2 + 2 + 2 + 2;
const TREE_DESCRIPTOR_EDGE_LEN: usize = 4 + 4;
const SESSION_END_BODY_LEN: usize = 4 + 4;
const EDGE_LEN: usize = 4 + 4;

/// Return the largest FEC Need block list that fits in one framed packet.
pub fn max_fec_need_blocks(max_packet_size: usize, transport_overhead: usize) -> Option<usize> {
    let fixed_len = transport_overhead
        .checked_add(LosslessSessionHeader::LEN)?
        .checked_add(NEED_FIXED_BODY_LEN)?;
    let available = max_packet_size.checked_sub(fixed_len)?;
    Some(available / NEED_BLOCK_LEN)
}

/// Return the framed packet size for an FEC Need block list.
pub fn fec_need_packet_len(block_count: usize, transport_overhead: usize) -> Option<usize> {
    transport_overhead
        .checked_add(LosslessSessionHeader::LEN)?
        .checked_add(NEED_FIXED_BODY_LEN)?
        .checked_add(block_count.checked_mul(NEED_BLOCK_LEN)?)
}

/// Stack-friendly scratch size for common control frames.
///
/// Large `Need::Fec` reports can exceed this bound; callers that need to encode
/// arbitrarily large FEC feedback payloads should use [`encode_control`], which
/// allocates an exact-size `Vec<u8>`.
#[cfg(test)]
const MAX_CONTROL_FRAME_SIZE: usize = LosslessSessionHeader::LEN
    + max_control_body_len(
        MANIFEST_FIXED_BODY_LEN + (MAX_MANIFEST_TREE_IDS * 2) + 1,
        NEED_FIXED_BODY_LEN + (MAX_NEED_RANGES * NEED_RANGE_LEN),
        NEED_FIXED_BODY_LEN + (MAX_NEED_BLOCKS * NEED_BLOCK_LEN),
    );

#[cfg(test)]
const fn max_control_body_len(lhs: usize, mid: usize, rhs: usize) -> usize {
    let first = if lhs > mid { lhs } else { mid };
    if first > rhs { first } else { rhs }
}

fn manifest_tree_ids(mode: &LosslessSessionMode) -> &[u16] {
    match mode {
        LosslessSessionMode::Plain => &[],
        LosslessSessionMode::Fec(fec) => &fec.tree_ids,
    }
}

fn tbp_ext_body_len(ext: &LosslessSessionTbpExt) -> usize {
    let family: usize = ext
        .family_trees
        .iter()
        .map(|tree| 2 + 2 + tree.edges.len() * EDGE_LEN)
        .sum();
    1 + (2 + ext.overlay_node_ids.len() * 4)
        + (2 + ext.receiver_ids.len() * 4)
        + (4 + ext.directed_edges.len() * EDGE_LEN)
        + 2
        + family
}

/// Encoded manifest body length (including the TBP presence byte and extension).
pub(super) fn manifest_body_len(manifest: &LosslessSessionManifest) -> usize {
    MANIFEST_FIXED_BODY_LEN
        + (manifest_tree_ids(&manifest.mode).len() * 2)
        + 1
        + manifest.tbp.as_ref().map_or(0, tbp_ext_body_len)
}

/// Return the framed packet length of a manifest control frame, including
/// `LOSSLESS_TRANSPORT_OVERHEAD`. Compare against `LOSSLESS_MAX_FRAMED_PACKET_SIZE`.
pub fn manifest_packet_len(manifest: &LosslessSessionManifest) -> usize {
    LOSSLESS_TRANSPORT_OVERHEAD + LosslessSessionHeader::LEN + manifest_body_len(manifest)
}

/// Return the framed packet length of any control frame, including
/// `LOSSLESS_TRANSPORT_OVERHEAD`.
pub fn control_packet_len(control: &LosslessSessionControl) -> usize {
    LOSSLESS_TRANSPORT_OVERHEAD + LosslessSessionHeader::LEN + control_body_len(control)
}

/// Whether the control frame must fit in one framed packet. `Need` is excluded
/// because receivers chunk it by [`max_fec_need_blocks`].
pub(super) fn control_is_size_bounded(control: &LosslessSessionControl) -> bool {
    matches!(
        control,
        LosslessSessionControl::Manifest { .. }
            | LosslessSessionControl::SourceDone { .. }
            | LosslessSessionControl::TbpReport { .. }
            | LosslessSessionControl::TreeDescriptor { .. }
    )
}

pub(super) fn control_body_len(control: &LosslessSessionControl) -> usize {
    match control {
        LosslessSessionControl::Manifest { manifest } => manifest_body_len(manifest),
        LosslessSessionControl::Ready => 0,
        LosslessSessionControl::SourceDone { per_tree_sent, .. } => {
            SOURCE_DONE_FIXED_BODY_LEN + (per_tree_sent.len() * SOURCE_DONE_TREE_LEN)
        }
        LosslessSessionControl::Need { report, .. } => match report {
            NeedReport::Complete => NEED_FIXED_BODY_LEN,
            NeedReport::Plain { ranges } => {
                if ranges.is_empty() {
                    NEED_FIXED_BODY_LEN
                } else {
                    NEED_FIXED_BODY_LEN + (ranges.len() * NEED_RANGE_LEN)
                }
            }
            NeedReport::Fec { blocks } => {
                if blocks.is_empty() {
                    NEED_FIXED_BODY_LEN
                } else {
                    NEED_FIXED_BODY_LEN + (blocks.len() * NEED_BLOCK_LEN)
                }
            }
        },
        LosslessSessionControl::Abort { .. } => ABORT_BODY_LEN,
        LosslessSessionControl::TbpReport {
            edges,
            trees,
            in_edges,
            ..
        } => {
            TBP_REPORT_FIXED_BODY_LEN
                + (edges.len() * TBP_REPORT_EDGE_LEN)
                + (trees.len() * TBP_REPORT_TREE_LEN)
                + if in_edges.is_empty() {
                    0
                } else {
                    TBP_REPORT_IN_EDGES_HEADER_LEN + in_edges.len() * TBP_REPORT_EDGE_LEN
                }
        }
        LosslessSessionControl::TreeDescriptor { edges, .. } => {
            TREE_DESCRIPTOR_FIXED_BODY_LEN + (edges.len() * TREE_DESCRIPTOR_EDGE_LEN)
        }
        LosslessSessionControl::SessionEnd { .. } => SESSION_END_BODY_LEN,
    }
}

/// Sequential big-endian writer over a pre-sized body slice.
struct BodyWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> BodyWriter<'a> {
    fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn put(&mut self, bytes: &[u8]) {
        self.buf[self.pos..self.pos + bytes.len()].copy_from_slice(bytes);
        self.pos += bytes.len();
    }

    fn u8(&mut self, value: u8) {
        self.put(&[value]);
    }

    fn u16(&mut self, value: u16) {
        self.put(&value.to_be_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.put(&value.to_be_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.put(&value.to_be_bytes());
    }

    fn edges(&mut self, edges: &[(u32, u32)]) {
        for (a, b) in edges {
            self.u32(*a);
            self.u32(*b);
        }
    }
}

/// Sequential big-endian reader over a body slice; every read is bounds-checked.
struct BodyReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> BodyReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.remaining() < n {
            return None;
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Some(out)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }

    /// Read `count` edges; fails before allocating if the body is too short.
    fn edges(&mut self, count: usize) -> Option<Vec<(u32, u32)>> {
        if self.remaining() < count.checked_mul(EDGE_LEN)? {
            return None;
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push((self.u32()?, self.u32()?));
        }
        Some(out)
    }

    fn node_ids(&mut self, count: usize) -> Option<Vec<u32>> {
        if self.remaining() < count.checked_mul(4)? {
            return None;
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(self.u32()?);
        }
        Some(out)
    }

    fn is_empty(&self) -> bool {
        self.remaining() == 0
    }
}

fn encode_tbp_ext(w: &mut BodyWriter<'_>, ext: &LosslessSessionTbpExt) {
    w.u8(ext.tree_mode.to_wire());
    w.u16(ext.overlay_node_ids.len() as u16);
    for id in &ext.overlay_node_ids {
        w.u32(*id);
    }
    w.u16(ext.receiver_ids.len() as u16);
    for id in &ext.receiver_ids {
        w.u32(*id);
    }
    w.u32(ext.directed_edges.len() as u32);
    w.edges(&ext.directed_edges);
    w.u16(ext.family_trees.len() as u16);
    for tree in &ext.family_trees {
        w.u16(tree.tree_id);
        w.u16(tree.edges.len() as u16);
        w.edges(&tree.edges);
    }
}

fn decode_tbp_ext(r: &mut BodyReader<'_>) -> Option<LosslessSessionTbpExt> {
    let tree_mode = TbpTreeMode::from_wire(r.u8()?)?;
    let overlay_count = usize::from(r.u16()?);
    let overlay_node_ids = r.node_ids(overlay_count)?;
    let receiver_count = usize::from(r.u16()?);
    let receiver_ids = r.node_ids(receiver_count)?;
    let edge_count = usize::try_from(r.u32()?).ok()?;
    let directed_edges = r.edges(edge_count)?;
    let family_count = usize::from(r.u16()?);
    // Each family tree needs at least 4 bytes; bound the allocation.
    if r.remaining() < family_count.checked_mul(4)? {
        return None;
    }
    let mut family_trees = Vec::with_capacity(family_count);
    for _ in 0..family_count {
        let tree_id = r.u16()?;
        let tree_edge_count = usize::from(r.u16()?);
        let edges = r.edges(tree_edge_count)?;
        family_trees.push(TbpTreeEdges { tree_id, edges });
    }
    Some(LosslessSessionTbpExt {
        tree_mode,
        overlay_node_ids,
        receiver_ids,
        directed_edges,
        family_trees,
    })
}

/// Encode a CONTROL frame into the provided buffer.
///
/// The buffer must be at least `LosslessSessionHeader::LEN + control_body_len(control)` bytes.
fn encode_control_into<'a>(
    buf: &'a mut [u8],
    session_id: u64,
    control: &LosslessSessionControl,
) -> &'a [u8] {
    control
        .validate()
        .expect("lossless control must validate before encoding");
    let body_len = control_body_len(control);
    assert!(
        buf.len() >= LosslessSessionHeader::LEN + body_len,
        "buffer too small for encoded control frame"
    );

    let mut w = BodyWriter::new(
        &mut buf[LosslessSessionHeader::LEN..LosslessSessionHeader::LEN + body_len],
    );
    let ctrl_kind = match control {
        LosslessSessionControl::Manifest { manifest } => {
            let (scheme, symbols_per_block, tree_ids) = match &manifest.mode {
                LosslessSessionMode::Plain => (0u8, 0u32, &[][..]),
                LosslessSessionMode::Fec(fec) => {
                    (fec.scheme, fec.symbols_per_block, fec.tree_ids.as_slice())
                }
            };
            assert!(
                tree_ids.len() <= MAX_MANIFEST_TREE_IDS,
                "manifest tree set exceeds wire capacity"
            );

            w.u8(manifest.mode.kind() as u8);
            w.u8(scheme);
            w.u16(tree_ids.len() as u16);
            w.u32(manifest.block_size);
            w.u64(manifest.total_bytes);
            w.u64(manifest.total_blocks);
            w.u32(symbols_per_block);
            for tree_id in tree_ids {
                w.u16(*tree_id);
            }
            match &manifest.tbp {
                None => w.u8(0),
                Some(ext) => {
                    w.u8(1);
                    encode_tbp_ext(&mut w, ext);
                }
            }
            LosslessSessionCtrlKind::Manifest as u8
        }
        LosslessSessionControl::Ready => LosslessSessionCtrlKind::Ready as u8,
        LosslessSessionControl::SourceDone {
            round_id,
            per_tree_sent,
        } => {
            w.u32(*round_id);
            w.u16(per_tree_sent.len() as u16);
            w.u16(0);
            for (tree_id, sent) in per_tree_sent {
                w.u16(*tree_id);
                w.u16(0);
                w.u64(*sent);
            }
            LosslessSessionCtrlKind::SourceDone as u8
        }
        LosslessSessionControl::Need { round_id, report } => {
            w.u32(*round_id);
            match report {
                NeedReport::Complete => {
                    w.u8(0);
                    w.u16(0);
                    w.u8(0);
                }
                NeedReport::Plain { ranges } if ranges.is_empty() => {
                    w.u8(0);
                    w.u16(0);
                    w.u8(0);
                }
                NeedReport::Plain { ranges } => {
                    assert!(
                        ranges.len() <= MAX_NEED_RANGES,
                        "missing block ranges exceed wire capacity"
                    );
                    w.u8(1);
                    w.u16(ranges.len() as u16);
                    w.u8(0);
                    for range in ranges {
                        w.u64(range.start_block_id);
                        w.u64(range.end_block_id);
                    }
                }
                NeedReport::Fec { blocks } if blocks.is_empty() => {
                    w.u8(0);
                    w.u16(0);
                    w.u8(0);
                }
                NeedReport::Fec { blocks } => {
                    assert!(
                        blocks.len() <= MAX_NEED_BLOCKS,
                        "fec need blocks exceed wire capacity"
                    );
                    w.u8(2);
                    w.u16(blocks.len() as u16);
                    w.u8(0);
                    for block in blocks {
                        w.u64(block.block_id);
                        w.u16(block.deficit_symbols);
                    }
                }
            }
            LosslessSessionCtrlKind::Need as u8
        }
        LosslessSessionControl::Abort { reason } => {
            w.u32(*reason);
            LosslessSessionCtrlKind::Abort as u8
        }
        LosslessSessionControl::TbpReport {
            report_seq,
            node_mono_ns,
            receiver,
            object_complete,
            edges,
            trees,
            in_edges,
        } => {
            w.u64(*report_seq);
            w.u64(*node_mono_ns);
            let mut flags = 0u8;
            if *receiver {
                flags |= TBP_REPORT_FLAG_RECEIVER;
            }
            if *object_complete {
                flags |= TBP_REPORT_FLAG_OBJECT_COMPLETE;
            }
            if !in_edges.is_empty() {
                flags |= TBP_REPORT_FLAG_IN_EDGES;
            }
            w.u8(flags);
            w.u8(0);
            w.u16(edges.len() as u16);
            w.u16(trees.len() as u16);
            w.edges(edges);
            for (tree_id, received) in trees {
                w.u16(*tree_id);
                w.u16(0);
                w.u64(*received);
            }
            if !in_edges.is_empty() {
                w.u16(in_edges.len() as u16);
                w.u16(0);
                w.edges(in_edges);
            }
            LosslessSessionCtrlKind::TbpReport as u8
        }
        LosslessSessionControl::TreeDescriptor {
            tree_id,
            generation,
            edges,
        } => {
            w.u16(*tree_id);
            w.u16(*generation);
            w.u16(edges.len() as u16);
            w.u16(0);
            w.edges(edges);
            LosslessSessionCtrlKind::TreeDescriptor as u8
        }
        LosslessSessionControl::SessionEnd { ctrl_seq, flags } => {
            w.u32(*ctrl_seq);
            w.u32(*flags);
            LosslessSessionCtrlKind::SessionEnd as u8
        }
    };
    debug_assert_eq!(w.pos, body_len);

    LosslessSessionHeader {
        magic: super::LOSSLESS_SESSION_MAGIC,
        version: super::LOSSLESS_SESSION_VERSION,
        kind: LosslessSessionKind::Control,
        ctrl_kind,
        session_id,
        body_len: body_len as u32,
    }
    .encode_into(&mut buf[..LosslessSessionHeader::LEN]);

    &buf[..LosslessSessionHeader::LEN + body_len]
}

/// Encode a CONTROL frame (header + control body) into a fresh `Vec<u8>`.
pub fn encode_control(session_id: u64, control: &LosslessSessionControl) -> Vec<u8> {
    let mut buf = vec![0u8; LosslessSessionHeader::LEN + control_body_len(control)];
    encode_control_into(&mut buf, session_id, control);
    buf
}

fn decode_manifest_body(body: &[u8]) -> Option<LosslessSessionManifest> {
    if body.len() < MANIFEST_FIXED_BODY_LEN + 1 {
        return None;
    }
    let mut r = BodyReader::new(body);
    let mode_kind = LosslessSessionModeKind::from_wire(r.u8()?)?;
    let scheme = r.u8()?;
    let tree_count = usize::from(r.u16()?);
    let block_size = r.u32()?;
    let total_bytes = r.u64()?;
    let total_blocks = r.u64()?;
    let symbols_per_block = r.u32()?;

    if r.remaining() < tree_count * 2 + 1 {
        return None;
    }
    let mut tree_ids = Vec::with_capacity(tree_count);
    for _ in 0..tree_count {
        tree_ids.push(r.u16()?);
    }

    let mode = match mode_kind {
        LosslessSessionModeKind::Plain => {
            if scheme != 0 || symbols_per_block != 0 || !tree_ids.is_empty() {
                return None;
            }
            LosslessSessionMode::Plain
        }
        LosslessSessionModeKind::Fec => LosslessSessionMode::Fec(LosslessSessionFecMode {
            scheme,
            symbols_per_block,
            tree_ids,
        }),
    };

    let tbp = match r.u8()? {
        0 => None,
        1 => Some(decode_tbp_ext(&mut r)?),
        _ => return None,
    };
    if !r.is_empty() {
        return None;
    }
    let manifest = LosslessSessionManifest {
        block_size,
        total_bytes,
        total_blocks,
        mode,
        tbp,
    };
    manifest.validate().ok()?;
    Some(manifest)
}

/// Try to decode a CONTROL frame; returns (header, parsed control).
pub fn decode_control(buf: &[u8]) -> Option<(LosslessSessionHeader, LosslessSessionControl)> {
    let (hdr, off) = LosslessSessionHeader::decode_from(buf)?;
    if hdr.kind != LosslessSessionKind::Control {
        return None;
    }
    if buf.len() < off + hdr.body_len as usize {
        return None;
    }
    let body = &buf[off..off + hdr.body_len as usize];
    let ctrl = match hdr.ctrl_kind {
        x if x == LosslessSessionCtrlKind::Manifest as u8 => LosslessSessionControl::Manifest {
            manifest: decode_manifest_body(body)?,
        },
        x if x == LosslessSessionCtrlKind::Ready as u8 => {
            if !body.is_empty() {
                return None;
            }
            LosslessSessionControl::Ready
        }
        x if x == LosslessSessionCtrlKind::SourceDone as u8 => {
            if body.len() < SOURCE_DONE_FIXED_BODY_LEN {
                return None;
            }
            let mut r = BodyReader::new(body);
            let round_id = r.u32()?;
            let tree_count = usize::from(r.u16()?);
            if r.u16()? != 0 {
                return None;
            }
            if r.remaining() != tree_count * SOURCE_DONE_TREE_LEN {
                return None;
            }
            let mut per_tree_sent = Vec::with_capacity(tree_count);
            for _ in 0..tree_count {
                let tree_id = r.u16()?;
                if r.u16()? != 0 {
                    return None;
                }
                per_tree_sent.push((tree_id, r.u64()?));
            }
            LosslessSessionControl::SourceDone {
                round_id,
                per_tree_sent,
            }
        }
        x if x == LosslessSessionCtrlKind::Need as u8 => {
            if body.len() < NEED_FIXED_BODY_LEN {
                return None;
            }

            let round_id = u32::from_be_bytes(body[0..4].try_into().ok()?);
            let report_kind = body[4];
            let report_count = usize::from(u16::from_be_bytes(body[5..7].try_into().ok()?));
            if body[7] != 0 {
                return None;
            }

            let report = match report_kind {
                0 => {
                    if report_count != 0 || body.len() != NEED_FIXED_BODY_LEN {
                        return None;
                    }
                    NeedReport::Complete
                }
                1 => {
                    if report_count == 0 || report_count > MAX_NEED_RANGES {
                        return None;
                    }
                    if body.len() != NEED_FIXED_BODY_LEN + (report_count * NEED_RANGE_LEN) {
                        return None;
                    }
                    let mut ranges = Vec::with_capacity(report_count);
                    let mut pos = NEED_FIXED_BODY_LEN;
                    for _ in 0..report_count {
                        ranges.push(MissingBlockRange {
                            start_block_id: u64::from_be_bytes(body[pos..pos + 8].try_into().ok()?),
                            end_block_id: u64::from_be_bytes(
                                body[pos + 8..pos + 16].try_into().ok()?,
                            ),
                        });
                        pos += NEED_RANGE_LEN;
                    }
                    NeedReport::Plain { ranges }
                }
                2 => {
                    if report_count == 0 || report_count > MAX_NEED_BLOCKS {
                        return None;
                    }
                    if body.len() != NEED_FIXED_BODY_LEN + (report_count * NEED_BLOCK_LEN) {
                        return None;
                    }
                    let mut blocks = Vec::with_capacity(report_count);
                    let mut pos = NEED_FIXED_BODY_LEN;
                    for _ in 0..report_count {
                        blocks.push(NeedBlock {
                            block_id: u64::from_be_bytes(body[pos..pos + 8].try_into().ok()?),
                            deficit_symbols: u16::from_be_bytes(
                                body[pos + 8..pos + 10].try_into().ok()?,
                            ),
                        });
                        pos += NEED_BLOCK_LEN;
                    }
                    NeedReport::Fec { blocks }
                }
                _ => return None,
            };
            report.validate().ok()?;
            LosslessSessionControl::Need { round_id, report }
        }
        x if x == LosslessSessionCtrlKind::Abort as u8 => {
            if body.len() != ABORT_BODY_LEN {
                return None;
            }
            LosslessSessionControl::Abort {
                reason: u32::from_be_bytes(body[0..4].try_into().ok()?),
            }
        }
        x if x == LosslessSessionCtrlKind::TbpReport as u8 => {
            if body.len() < TBP_REPORT_FIXED_BODY_LEN {
                return None;
            }
            let mut r = BodyReader::new(body);
            let report_seq = r.u64()?;
            let node_mono_ns = r.u64()?;
            let flags = r.u8()?;
            if flags
                & !(TBP_REPORT_FLAG_RECEIVER
                    | TBP_REPORT_FLAG_OBJECT_COMPLETE
                    | TBP_REPORT_FLAG_IN_EDGES)
                != 0
            {
                return None;
            }
            if r.u8()? != 0 {
                return None;
            }
            let edge_count = usize::from(r.u16()?);
            let tree_count = usize::from(r.u16()?);
            let lists_len = edge_count * TBP_REPORT_EDGE_LEN + tree_count * TBP_REPORT_TREE_LEN;
            let has_in_edges = flags & TBP_REPORT_FLAG_IN_EDGES != 0;
            if has_in_edges {
                if r.remaining() < lists_len + TBP_REPORT_IN_EDGES_HEADER_LEN {
                    return None;
                }
            } else if r.remaining() != lists_len {
                return None;
            }
            let edges = r.edges(edge_count)?;
            let mut trees = Vec::with_capacity(tree_count);
            for _ in 0..tree_count {
                let tree_id = r.u16()?;
                if r.u16()? != 0 {
                    return None;
                }
                trees.push((tree_id, r.u64()?));
            }
            let in_edges = if has_in_edges {
                let count = usize::from(r.u16()?);
                // canonical: the flag is set only for a non-empty list
                if count == 0 || r.u16()? != 0 || r.remaining() != count * TBP_REPORT_EDGE_LEN {
                    return None;
                }
                r.edges(count)?
            } else {
                Vec::new()
            };
            LosslessSessionControl::TbpReport {
                report_seq,
                node_mono_ns,
                receiver: flags & TBP_REPORT_FLAG_RECEIVER != 0,
                object_complete: flags & TBP_REPORT_FLAG_OBJECT_COMPLETE != 0,
                edges,
                trees,
                in_edges,
            }
        }
        x if x == LosslessSessionCtrlKind::TreeDescriptor as u8 => {
            if body.len() < TREE_DESCRIPTOR_FIXED_BODY_LEN {
                return None;
            }
            let mut r = BodyReader::new(body);
            let tree_id = r.u16()?;
            let generation = r.u16()?;
            let edge_count = usize::from(r.u16()?);
            if r.u16()? != 0 {
                return None;
            }
            if r.remaining() != edge_count * TREE_DESCRIPTOR_EDGE_LEN {
                return None;
            }
            LosslessSessionControl::TreeDescriptor {
                tree_id,
                generation,
                edges: r.edges(edge_count)?,
            }
        }
        x if x == LosslessSessionCtrlKind::SessionEnd as u8 => {
            if body.len() != SESSION_END_BODY_LEN {
                return None;
            }
            LosslessSessionControl::SessionEnd {
                ctrl_seq: u32::from_be_bytes(body[0..4].try_into().ok()?),
                flags: u32::from_be_bytes(body[4..8].try_into().ok()?),
            }
        }
        _ => return None,
    };
    ctrl.validate().ok()?;
    Some((hdr, ctrl))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lossless_session::test_support::{
        fec_manifest, fec_need, plain_manifest, plain_need,
    };
    use crate::lossless_session::{
        FecScheme, LOSSLESS_MAX_FRAMED_PACKET_SIZE, LOSSLESS_TRANSPORT_OVERHEAD,
        LosslessSessionControl, LosslessSessionFecMode, LosslessSessionHeader,
        LosslessSessionManifest, LosslessSessionMode, LosslessSessionTbpExt,
        LosslessSessionValidationError, NeedBlock, NeedReport, TbpTreeEdges, TbpTreeMode,
        encode_block_data,
    };

    #[test]
    fn fec_need_packet_sizing_accepts_only_the_framed_boundary() {
        const MAX_PACKET_SIZE: usize = u16::MAX as usize;
        const TRANSPORT_OVERHEAD: usize = 56;

        let max_blocks = max_fec_need_blocks(MAX_PACKET_SIZE, TRANSPORT_OVERHEAD)
            .expect("transport overhead should leave room for a Need frame");

        assert_eq!(max_blocks, 6545);
        assert!(
            fec_need_packet_len(max_blocks, TRANSPORT_OVERHEAD)
                .is_some_and(|len| len <= MAX_PACKET_SIZE)
        );
        assert!(
            fec_need_packet_len(max_blocks + 1, TRANSPORT_OVERHEAD)
                .is_some_and(|len| len > MAX_PACKET_SIZE)
        );
    }

    #[test]
    fn roundtrip_controls() {
        let manifest_plain = LosslessSessionControl::Manifest {
            manifest: plain_manifest(),
        };
        let manifest_fec = LosslessSessionControl::Manifest {
            manifest: fec_manifest(),
        };
        let ctrls = vec![
            manifest_plain,
            manifest_fec,
            LosslessSessionControl::Ready,
            LosslessSessionControl::SourceDone {
                round_id: 7,
                per_tree_sent: vec![],
            },
            LosslessSessionControl::Need {
                round_id: 8,
                report: NeedReport::Complete,
            },
            plain_need(
                9,
                vec![
                    MissingBlockRange {
                        start_block_id: 0,
                        end_block_id: 1,
                    },
                    MissingBlockRange {
                        start_block_id: 2,
                        end_block_id: 3,
                    },
                ],
            ),
            fec_need(
                10,
                vec![
                    NeedBlock {
                        block_id: 0,
                        deficit_symbols: 2,
                    },
                    NeedBlock {
                        block_id: 2,
                        deficit_symbols: 1,
                    },
                ],
            ),
        ];

        for ctrl in ctrls {
            let buf = encode_control(77, &ctrl);
            let (hdr, decoded) = decode_control(&buf).expect("decode control");
            assert_eq!(hdr.session_id, 77);
            assert_eq!(hdr.version, super::super::LOSSLESS_SESSION_VERSION);
            assert_eq!(decoded, ctrl);
        }
    }

    #[test]
    fn ready_control_uses_empty_body() {
        let ctrl = LosslessSessionControl::Ready;
        let buf = encode_control(77, &ctrl);
        let (hdr, decoded) = decode_control(&buf).expect("decode ready");
        assert_eq!(hdr.body_len, 0);
        assert_eq!(buf.len(), LosslessSessionHeader::LEN);
        assert_eq!(decoded, ctrl);
    }

    #[test]
    fn fec_manifest_roundtrips_large_symbols_per_block() {
        let symbols_per_block = 131_072u32;
        let ctrl = LosslessSessionControl::Manifest {
            manifest: LosslessSessionManifest {
                block_size: 1_073_741_824,
                total_bytes: 1_073_741_824,
                total_blocks: 1,
                mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(
                    symbols_per_block,
                    vec![2, 4],
                )),
                tbp: None,
            },
        };

        let encoded = encode_control(89, &ctrl);
        let body_start = LosslessSessionHeader::LEN;
        assert_eq!(
            &encoded[body_start + 24..body_start + 28],
            symbols_per_block.to_be_bytes().as_slice()
        );
        let (_, decoded) = decode_control(&encoded).expect("decode large-K FEC manifest");
        assert_eq!(decoded, ctrl);
    }

    #[test]
    fn encode_control_into_matches_encode_control() {
        let ctrls = vec![
            LosslessSessionControl::Manifest {
                manifest: plain_manifest(),
            },
            LosslessSessionControl::Manifest {
                manifest: fec_manifest(),
            },
            LosslessSessionControl::Ready,
            LosslessSessionControl::SourceDone {
                round_id: 11,
                per_tree_sent: vec![],
            },
            plain_need(
                12,
                vec![MissingBlockRange {
                    start_block_id: 1,
                    end_block_id: 2,
                }],
            ),
            fec_need(
                13,
                vec![NeedBlock {
                    block_id: 1,
                    deficit_symbols: 4,
                }],
            ),
        ];

        for ctrl in ctrls {
            let heap_encoded = encode_control(42, &ctrl);
            let mut buf = [0u8; MAX_CONTROL_FRAME_SIZE];
            let stack_encoded = encode_control_into(&mut buf, 42, &ctrl);
            assert_eq!(heap_encoded.as_slice(), stack_encoded);
            let (_, decoded_heap) = decode_control(&heap_encoded).expect("decode heap");
            let (_, decoded_stack) = decode_control(stack_encoded).expect("decode stack");
            assert_eq!(decoded_heap, ctrl);
            assert_eq!(decoded_stack, ctrl);
        }
    }

    #[test]
    fn need_empty_payloads_canonicalize_to_complete() {
        let complete = encode_control(
            7,
            &LosslessSessionControl::Need {
                round_id: 16,
                report: NeedReport::Complete,
            },
        );
        let empty_plain = encode_control(7, &plain_need(16, vec![]));
        let empty_fec = encode_control(7, &fec_need(16, vec![]));

        assert_eq!(complete, empty_plain);
        assert_eq!(complete, empty_fec);

        let (_, decoded) = decode_control(&complete).expect("decode complete need");
        assert_eq!(
            decoded,
            LosslessSessionControl::Need {
                round_id: 16,
                report: NeedReport::Complete,
            }
        );
    }

    #[test]
    fn need_encoding_is_byte_stable_for_equal_semantics() {
        let ctrl = plain_need(
            19,
            vec![MissingBlockRange {
                start_block_id: 2,
                end_block_id: 4,
            }],
        );
        let first = encode_control(55, &ctrl);
        let second = encode_control(55, &ctrl);
        assert_eq!(first, second);
    }

    #[test]
    fn decode_control_rejects_invalid_manifest_and_short_bodies() {
        let good = encode_control(
            9,
            &LosslessSessionControl::Manifest {
                manifest: plain_manifest(),
            },
        );
        let mut truncated = good.clone();
        truncated.truncate(LosslessSessionHeader::LEN);
        assert!(decode_control(&truncated).is_none());

        let ready = encode_control(1, &LosslessSessionControl::Ready);
        let mut bad_ready = ready.clone();
        bad_ready[16..20].copy_from_slice(&4u32.to_be_bytes());
        assert!(decode_control(&bad_ready).is_none());

        let need = encode_control(
            1,
            &LosslessSessionControl::Need {
                round_id: 5,
                report: NeedReport::Complete,
            },
        );
        let mut bad_need = need.clone();
        bad_need.truncate(LosslessSessionHeader::LEN + 1);
        assert!(decode_control(&bad_need).is_none());

        let mut bad_mode = good.clone();
        bad_mode[LosslessSessionHeader::LEN] = 9;
        assert!(decode_control(&bad_mode).is_none());

        let mut bad_tree_count = encode_control(
            10,
            &LosslessSessionControl::Manifest {
                manifest: fec_manifest(),
            },
        );
        bad_tree_count[LosslessSessionHeader::LEN + 2] = 7;
        assert!(decode_control(&bad_tree_count).is_none());
    }

    #[test]
    fn decode_control_rejects_removed_legacy_control_ids() {
        let mut legacy_source_done = encode_control(
            16,
            &LosslessSessionControl::SourceDone {
                round_id: 16,
                per_tree_sent: vec![],
            },
        );
        legacy_source_done[6] = 3;
        assert!(
            decode_control(&legacy_source_done).is_none(),
            "removed ctrl_kind=3 must not be reinterpreted as a live control"
        );

        let mut legacy_need = encode_control(
            17,
            &LosslessSessionControl::Need {
                round_id: 17,
                report: NeedReport::Complete,
            },
        );
        legacy_need[6] = 7;
        assert!(
            decode_control(&legacy_need).is_none(),
            "ctrl_kind=7 is Abort; a Need-shaped body must not decode as one"
        );
    }

    #[test]
    fn decode_control_rejects_invalid_need_payload_shapes() {
        let mut bad_kind = encode_control(
            12,
            &LosslessSessionControl::Need {
                round_id: 12,
                report: NeedReport::Complete,
            },
        );
        bad_kind[LosslessSessionHeader::LEN + 4] = 9;
        assert!(
            decode_control(&bad_kind).is_none(),
            "need decode must reject unsupported report kinds"
        );

        let mut malformed_ranges = encode_control(
            13,
            &plain_need(
                13,
                vec![MissingBlockRange {
                    start_block_id: 1,
                    end_block_id: 2,
                }],
            ),
        );
        let body_start = LosslessSessionHeader::LEN;
        malformed_ranges
            [body_start + NEED_FIXED_BODY_LEN + 8..body_start + NEED_FIXED_BODY_LEN + 16]
            .copy_from_slice(&1u64.to_be_bytes());
        assert!(
            decode_control(&malformed_ranges).is_none(),
            "need decode must reject malformed missing ranges"
        );

        let mut malformed_complete = encode_control(
            14,
            &LosslessSessionControl::Need {
                round_id: 14,
                report: NeedReport::Complete,
            },
        );
        malformed_complete[LosslessSessionHeader::LEN + 5] = 1;
        assert!(
            decode_control(&malformed_complete).is_none(),
            "complete need reports must stay canonical"
        );

        let mut malformed_fec = encode_control(
            15,
            &fec_need(
                15,
                vec![NeedBlock {
                    block_id: 1,
                    deficit_symbols: 2,
                }],
            ),
        );
        malformed_fec[LosslessSessionHeader::LEN + 5] = 0;
        malformed_fec[LosslessSessionHeader::LEN + 6] = 0;
        assert!(
            decode_control(&malformed_fec).is_none(),
            "need decode must reject zero-length fec payloads"
        );
    }

    #[test]
    fn need_roundtrips_at_max_block_limit() {
        let control = fec_need(
            16,
            (0..MAX_NEED_BLOCKS as u64)
                .map(|block_id| NeedBlock {
                    block_id,
                    deficit_symbols: 4,
                })
                .collect(),
        );

        let encoded = encode_control(16, &control);
        let (_, decoded) = decode_control(&encoded).expect("decode max-size need report");
        assert_eq!(decoded, control);
    }

    #[test]
    fn decode_control_rejects_plain_manifest_with_fec_fields() {
        let mut encoded = encode_control(
            11,
            &LosslessSessionControl::Manifest {
                manifest: plain_manifest(),
            },
        );
        let body_start = LosslessSessionHeader::LEN;

        encoded[body_start + 1] = FecScheme::RaptorQ as u8;
        encoded[body_start + 2] = 1;
        encoded[body_start + 24..body_start + 28].copy_from_slice(&4u32.to_be_bytes());
        encoded.extend_from_slice(&7u16.to_be_bytes());

        let body_len = MANIFEST_FIXED_BODY_LEN + 2;
        encoded[16..20].copy_from_slice(&(body_len as u32).to_be_bytes());

        assert!(
            decode_control(&encoded).is_none(),
            "plain manifests must not carry FEC scheme, symbol, or tree-id fields"
        );
    }

    #[test]
    fn decode_control_rejects_noncanonical_need_shapes() {
        let mut bad_plain = encode_control(
            21,
            &plain_need(
                21,
                vec![MissingBlockRange {
                    start_block_id: 0,
                    end_block_id: 1,
                }],
            ),
        );
        bad_plain[LosslessSessionHeader::LEN + 4] = 0;
        assert!(decode_control(&bad_plain).is_none());

        let mut bad_fec = encode_control(
            22,
            &fec_need(
                22,
                vec![NeedBlock {
                    block_id: 0,
                    deficit_symbols: 1,
                }],
            ),
        );
        bad_fec[LosslessSessionHeader::LEN + 4] = 0;
        assert!(decode_control(&bad_fec).is_none());
    }

    #[test]
    fn control_decoding_stays_separate_from_block_frames() {
        let payload = encode_block_data(1, 1, b"x");
        assert!(decode_control(&payload).is_none());
    }

    // ---------------------------------------------------------------------
    // v9 wire protocol tests
    // ---------------------------------------------------------------------

    fn frame_with_body(ctrl_kind: u8, session_id: u64, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&[0x52, 0x4C, 0x4D, 0x31]); // magic
        out.push(9); // version
        out.push(3); // kind = Control
        out.push(ctrl_kind);
        out.push(0); // reserved
        out.extend_from_slice(&session_id.to_be_bytes());
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn tbp_ext(mode: TbpTreeMode) -> LosslessSessionTbpExt {
        LosslessSessionTbpExt {
            tree_mode: mode,
            overlay_node_ids: vec![1, 2, 3, 4],
            receiver_ids: vec![3, 4],
            directed_edges: vec![(1, 2), (2, 3), (2, 4), (1, 4)],
            family_trees: if mode == TbpTreeMode::Family {
                vec![
                    TbpTreeEdges {
                        tree_id: 1,
                        edges: vec![(1, 2), (2, 3), (2, 4)],
                    },
                    TbpTreeEdges {
                        tree_id: 3,
                        edges: vec![(1, 4)],
                    },
                ]
            } else {
                vec![]
            },
        }
    }

    fn tbp_manifest(mode: TbpTreeMode) -> LosslessSessionManifest {
        let mut manifest = fec_manifest();
        manifest.tbp = Some(tbp_ext(mode));
        manifest
    }

    fn wide_fec_manifest(tree_count: u16) -> LosslessSessionManifest {
        LosslessSessionManifest {
            block_size: 1024,
            total_bytes: 2048,
            total_blocks: 2,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(
                8,
                (0..tree_count).collect(),
            )),
            tbp: None,
        }
    }

    fn roundtrip(session_id: u64, ctrl: &LosslessSessionControl) {
        let buf = encode_control(session_id, ctrl);
        let (hdr, decoded) = decode_control(&buf).expect("decode control");
        assert_eq!(hdr.session_id, session_id);
        assert_eq!(hdr.version, 9);
        assert_eq!(
            hdr.body_len as usize,
            buf.len() - LosslessSessionHeader::LEN
        );
        assert_eq!(&decoded, ctrl);
        assert_eq!(encode_control(session_id, &decoded), buf, "canonical");
    }

    fn tbp_report(edges: usize, trees: usize) -> LosslessSessionControl {
        LosslessSessionControl::TbpReport {
            report_seq: 0xDEAD_BEEF_0000_0001,
            node_mono_ns: u64::MAX - 5,
            receiver: true,
            object_complete: false,
            edges: (0..edges).map(|i| (i as u32, (i as u32) * 3)).collect(),
            trees: (0..trees).map(|i| (i as u16, (i as u64) << 33)).collect(),
            in_edges: vec![],
        }
    }

    #[test]
    fn v9_roundtrips_every_control_including_edge_cases() {
        let ctrls = vec![
            LosslessSessionControl::Ready,
            LosslessSessionControl::SourceDone {
                round_id: 0,
                per_tree_sent: vec![],
            },
            LosslessSessionControl::SourceDone {
                round_id: u32::MAX,
                per_tree_sent: vec![(0, 0), (7, u64::MAX), (u16::MAX, 1)],
            },
            LosslessSessionControl::Abort { reason: 0 },
            LosslessSessionControl::Abort { reason: u32::MAX },
            tbp_report(0, 0),
            tbp_report(1, 0),
            tbp_report(0, 1),
            tbp_report(37, 11),
            LosslessSessionControl::TbpReport {
                report_seq: 9,
                node_mono_ns: 10,
                receiver: true,
                object_complete: true,
                edges: vec![(1, 2)],
                trees: vec![(3, 4)],
                in_edges: vec![(u32::MAX, u32::MAX), (0, 0)],
            },
            LosslessSessionControl::TbpReport {
                report_seq: 0,
                node_mono_ns: 0,
                receiver: false,
                object_complete: true,
                edges: vec![],
                trees: vec![],
                in_edges: vec![],
            },
            LosslessSessionControl::TreeDescriptor {
                tree_id: 0,
                generation: 0,
                edges: vec![],
            },
            LosslessSessionControl::TreeDescriptor {
                tree_id: u16::MAX,
                generation: u16::MAX,
                edges: vec![(1, 2), (u32::MAX, 0)],
            },
            LosslessSessionControl::SessionEnd {
                ctrl_seq: 0,
                flags: 0,
            },
            LosslessSessionControl::SessionEnd {
                ctrl_seq: u32::MAX,
                flags: 0xA5A5_5A5A,
            },
            LosslessSessionControl::Manifest {
                manifest: tbp_manifest(TbpTreeMode::Family),
            },
            LosslessSessionControl::Manifest {
                manifest: tbp_manifest(TbpTreeMode::Generated),
            },
        ];
        for ctrl in &ctrls {
            roundtrip(0x1122_3344_5566_7788, ctrl);
        }
    }

    #[test]
    fn v9_max_count_frames_fit_one_framed_packet_and_roundtrip() {
        let max_edges = (LOSSLESS_MAX_FRAMED_PACKET_SIZE
            - LOSSLESS_TRANSPORT_OVERHEAD
            - LosslessSessionHeader::LEN
            - TREE_DESCRIPTOR_FIXED_BODY_LEN)
            / TREE_DESCRIPTOR_EDGE_LEN;
        let descriptor = LosslessSessionControl::TreeDescriptor {
            tree_id: 9,
            generation: 2,
            edges: (0..max_edges as u32).map(|i| (i, i + 1)).collect(),
        };
        assert!(control_packet_len(&descriptor) <= LOSSLESS_MAX_FRAMED_PACKET_SIZE);
        roundtrip(1, &descriptor);
        let too_many = LosslessSessionControl::TreeDescriptor {
            tree_id: 9,
            generation: 2,
            edges: (0..=max_edges as u32).map(|i| (i, i + 1)).collect(),
        };
        assert!(matches!(
            too_many.validate(),
            Err(LosslessSessionValidationError::ControlFrameTooLarge { .. })
        ));

        // Largest SourceDone that fits.
        let max_trees = (LOSSLESS_MAX_FRAMED_PACKET_SIZE
            - LOSSLESS_TRANSPORT_OVERHEAD
            - LosslessSessionHeader::LEN
            - SOURCE_DONE_FIXED_BODY_LEN)
            / SOURCE_DONE_TREE_LEN;
        let source_done = LosslessSessionControl::SourceDone {
            round_id: 1,
            per_tree_sent: (0..max_trees as u16).map(|t| (t, u64::from(t))).collect(),
        };
        assert!(control_packet_len(&source_done) <= LOSSLESS_MAX_FRAMED_PACKET_SIZE);
        roundtrip(2, &source_done);

        // Largest TbpReport with a realistic tree count (edges fill the rest).
        let trees = 64usize;
        let max_report_edges = (LOSSLESS_MAX_FRAMED_PACKET_SIZE
            - LOSSLESS_TRANSPORT_OVERHEAD
            - LosslessSessionHeader::LEN
            - TBP_REPORT_FIXED_BODY_LEN
            - trees * TBP_REPORT_TREE_LEN)
            / TBP_REPORT_EDGE_LEN;
        let report = tbp_report(max_report_edges, trees);
        assert!(control_packet_len(&report) <= LOSSLESS_MAX_FRAMED_PACKET_SIZE);
        roundtrip(3, &report);
        assert!(matches!(
            tbp_report(max_report_edges + 1, trees).validate(),
            Err(LosslessSessionValidationError::ControlFrameTooLarge { .. })
        ));
        // Count fields are u16 on the wire.
        assert!(matches!(
            tbp_report(usize::from(u16::MAX) + 1, 0).validate(),
            Err(LosslessSessionValidationError::ListTooLong { .. })
        ));
    }

    #[test]
    fn source_done_layout_is_byte_exact() {
        let ctrl = LosslessSessionControl::SourceDone {
            round_id: 0x0102_0304,
            per_tree_sent: vec![(0x0506, 0x1112_1314_1516_1718), (0x0708, 9)],
        };
        let body: Vec<u8> = vec![
            1, 2, 3, 4, // round_id
            0, 2, // tree_count
            0, 0, // reserved
            5, 6, 0, 0, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, // entry 0
            7, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, // entry 1
        ];
        assert_eq!(encode_control(5, &ctrl), frame_with_body(5, 5, &body));

        // Legacy sender: empty vector is 8 bytes.
        let legacy = LosslessSessionControl::SourceDone {
            round_id: 7,
            per_tree_sent: vec![],
        };
        assert_eq!(
            encode_control(5, &legacy),
            frame_with_body(5, 5, &[0, 0, 0, 7, 0, 0, 0, 0])
        );
    }

    #[test]
    fn abort_and_session_end_layouts_are_byte_exact() {
        assert_eq!(
            encode_control(
                9,
                &LosslessSessionControl::Abort {
                    reason: 0x0A0B_0C0D
                }
            ),
            frame_with_body(7, 9, &[0x0A, 0x0B, 0x0C, 0x0D])
        );
        assert_eq!(
            encode_control(
                9,
                &LosslessSessionControl::SessionEnd {
                    ctrl_seq: 0x0102_0304,
                    flags: 0x0506_0708,
                }
            ),
            frame_with_body(10, 9, &[1, 2, 3, 4, 5, 6, 7, 8])
        );
    }

    #[test]
    fn tbp_report_layout_is_byte_exact() {
        let ctrl = LosslessSessionControl::TbpReport {
            report_seq: 0x0102_0304_0506_0708,
            node_mono_ns: 0x1112_1314_1516_1718,
            receiver: true,
            object_complete: true,
            edges: vec![(0x2122_2324, 0x3132_3334)],
            trees: vec![(0x4142, 0x5152_5354_5556_5758), (0x6162, 1)],
            in_edges: vec![],
        };
        let body: Vec<u8> = vec![
            1, 2, 3, 4, 5, 6, 7, 8, // report_seq
            0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, // node_mono_ns
            0b11, // flags: receiver | object_complete
            0,    // reserved
            0, 1, // edge_count
            0, 2, // tree_count
            0x21, 0x22, 0x23, 0x24, 0x31, 0x32, 0x33, 0x34, // edge
            0x41, 0x42, 0, 0, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, // tree 0
            0x61, 0x62, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, // tree 1
        ];
        assert_eq!(body.len(), 22 + 8 + 2 * 12);
        assert_eq!(encode_control(3, &ctrl), frame_with_body(8, 3, &body));

        let receiver_only = LosslessSessionControl::TbpReport {
            report_seq: 1,
            node_mono_ns: 2,
            receiver: true,
            object_complete: false,
            edges: vec![],
            trees: vec![],
            in_edges: vec![],
        };
        let buf = encode_control(3, &receiver_only);
        assert_eq!(buf[LosslessSessionHeader::LEN + 16], 0b01);
        let helper_complete = LosslessSessionControl::TbpReport {
            report_seq: 1,
            node_mono_ns: 2,
            receiver: false,
            object_complete: true,
            edges: vec![],
            trees: vec![],
            in_edges: vec![],
        };
        let buf = encode_control(3, &helper_complete);
        assert_eq!(buf[LosslessSessionHeader::LEN + 16], 0b10);
        assert_eq!(buf.len(), LosslessSessionHeader::LEN + 22);
    }

    #[test]
    fn tbp_report_in_edges_trail_the_report_only_when_present() {
        let ctrl = LosslessSessionControl::TbpReport {
            report_seq: 1,
            node_mono_ns: 2,
            receiver: false,
            object_complete: false,
            edges: vec![(5, 6)],
            trees: vec![],
            in_edges: vec![(0x0102_0304, 0x1112_1314), (7, 0)],
        };
        let body: Vec<u8> = vec![
            0, 0, 0, 0, 0, 0, 0, 1, // report_seq
            0, 0, 0, 0, 0, 0, 0, 2,     // node_mono_ns
            0b100, // flags: in_edges present
            0,     // reserved
            0, 1, // edge_count
            0, 0, // tree_count
            0, 0, 0, 5, 0, 0, 0, 6, // edge
            0, 2, // in_edge_count
            0, 0, // reserved
            1, 2, 3, 4, 0x11, 0x12, 0x13, 0x14, // in-edge 0
            0, 0, 0, 7, 0, 0, 0, 0, // in-edge 1
        ];
        let buf = encode_control(3, &ctrl);
        assert_eq!(buf, frame_with_body(8, 3, &body));
        assert_eq!(decode_control(&buf).map(|(_, c)| c), Some(ctrl.clone()));
        roundtrip(3, &ctrl);

        // Without in_edges the layout is the original one (no flag, no trailer).
        let LosslessSessionControl::TbpReport { in_edges, .. } = &ctrl else {
            unreachable!()
        };
        assert_eq!(in_edges.len(), 2);
        let plain = LosslessSessionControl::TbpReport {
            report_seq: 1,
            node_mono_ns: 2,
            receiver: false,
            object_complete: false,
            edges: vec![(5, 6)],
            trees: vec![],
            in_edges: vec![],
        };
        assert_eq!(
            encode_control(3, &plain),
            frame_with_body(8, 3, &body[..30])
                .iter()
                .enumerate()
                .map(|(i, b)| if i == LosslessSessionHeader::LEN + 16 {
                    0
                } else {
                    *b
                })
                .collect::<Vec<u8>>()
        );

        // Non-canonical or inconsistent trailers are rejected.
        let mut empty_list = body[..30].to_vec();
        empty_list.extend_from_slice(&[0, 0, 0, 0]);
        assert!(decode_control(&frame_with_body(8, 3, &empty_list)).is_none());
        let mut short = body.clone();
        short.pop();
        assert!(decode_control(&frame_with_body(8, 3, &short)).is_none());
        let mut long = body.clone();
        long.push(0);
        assert!(decode_control(&frame_with_body(8, 3, &long)).is_none());
        let mut reserved = body.clone();
        reserved[33] = 1;
        assert!(decode_control(&frame_with_body(8, 3, &reserved)).is_none());
        let mut missing = body[..30].to_vec();
        missing[16] = 0b100;
        assert!(decode_control(&frame_with_body(8, 3, &missing)).is_none());
    }

    #[test]
    fn tree_descriptor_layout_is_byte_exact() {
        let ctrl = LosslessSessionControl::TreeDescriptor {
            tree_id: 0x0102,
            generation: 0x0304,
            edges: vec![(0x0A0B_0C0D, 0x1A1B_1C1D), (1, 2)],
        };
        let body: Vec<u8> = vec![
            1, 2, // tree_id
            3, 4, // generation
            0, 2, // edge_count
            0, 0, // reserved
            0x0A, 0x0B, 0x0C, 0x0D, 0x1A, 0x1B, 0x1C, 0x1D, // edge 0
            0, 0, 0, 1, 0, 0, 0, 2, // edge 1
        ];
        assert_eq!(encode_control(4, &ctrl), frame_with_body(9, 4, &body));
    }

    #[test]
    fn manifest_with_and_without_tbp_ext_is_byte_exact_and_roundtrips() {
        // Without extension: tree count is u16 and the presence byte is 0.
        let plain_fec = LosslessSessionControl::Manifest {
            manifest: LosslessSessionManifest {
                block_size: 0x0000_0400,
                total_bytes: 2500,
                total_blocks: 3,
                mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(
                    8,
                    vec![1, 300],
                )),
                tbp: None,
            },
        };
        let mut body: Vec<u8> = vec![
            2, // mode = Fec
            1, // scheme = RaptorQ
            0, 2, // tree_count (u16)
            0, 0, 4, 0, // block_size
            0, 0, 0, 0, 0, 0, 0x09, 0xC4, // total_bytes = 2500
            0, 0, 0, 0, 0, 0, 0, 3, // total_blocks
            0, 0, 0, 8, // symbols_per_block
            0, 1, 1, 0x2C, // tree ids 1, 300
            0,    // tbp absent
        ];
        assert_eq!(encode_control(6, &plain_fec), frame_with_body(1, 6, &body));
        roundtrip(6, &plain_fec);

        // With extension (Family mode).
        let ext_manifest = LosslessSessionManifest {
            block_size: 0x0000_0400,
            total_bytes: 2500,
            total_blocks: 3,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(8, vec![1, 300])),
            tbp: Some(LosslessSessionTbpExt {
                tree_mode: TbpTreeMode::Family,
                overlay_node_ids: vec![10, 11],
                receiver_ids: vec![11],
                directed_edges: vec![(10, 11)],
                family_trees: vec![TbpTreeEdges {
                    tree_id: 300,
                    edges: vec![(10, 11)],
                }],
            }),
        };
        let ext_ctrl = LosslessSessionControl::Manifest {
            manifest: ext_manifest,
        };
        body.pop();
        body.extend_from_slice(&[
            1, // tbp present
            1, // tree_mode = Family
            0, 2, 0, 0, 0, 10, 0, 0, 0, 11, // overlay ids
            0, 1, 0, 0, 0, 11, // receiver ids
            0, 0, 0, 1, 0, 0, 0, 10, 0, 0, 0, 11, // directed edges
            0, 1, // family tree count
            1, 0x2C, 0, 1, 0, 0, 0, 10, 0, 0, 0, 11, // tree 300 with one edge
        ]);
        assert_eq!(encode_control(6, &ext_ctrl), frame_with_body(1, 6, &body));
        roundtrip(6, &ext_ctrl);
    }

    #[test]
    fn manifest_roundtrips_more_than_255_tree_ids() {
        for count in [255u16, 256, 300, 1000] {
            let ctrl = LosslessSessionControl::Manifest {
                manifest: wide_fec_manifest(count),
            };
            roundtrip(8, &ctrl);
            let buf = encode_control(8, &ctrl);
            assert_eq!(
                &buf[LosslessSessionHeader::LEN + 2..LosslessSessionHeader::LEN + 4],
                count.to_be_bytes().as_slice()
            );
        }
        // The widest manifest that fits one framed packet roundtrips, one more does not.
        let max_ids = (LOSSLESS_MAX_FRAMED_PACKET_SIZE
            - LOSSLESS_TRANSPORT_OVERHEAD
            - LosslessSessionHeader::LEN
            - MANIFEST_FIXED_BODY_LEN
            - 1)
            / 2;
        let widest = wide_fec_manifest(max_ids as u16);
        assert!(manifest_packet_len(&widest) <= LOSSLESS_MAX_FRAMED_PACKET_SIZE);
        roundtrip(
            8,
            &LosslessSessionControl::Manifest {
                manifest: widest.clone(),
            },
        );
        let too_wide = wide_fec_manifest(max_ids as u16 + 1);
        assert!(manifest_packet_len(&too_wide) > LOSSLESS_MAX_FRAMED_PACKET_SIZE);
        assert!(matches!(
            too_wide.validate(),
            Err(LosslessSessionValidationError::ControlFrameTooLarge { .. })
        ));
    }

    #[test]
    fn manifest_tbp_ext_validation_rejects_bad_shapes() {
        let mut plain = plain_manifest();
        plain.tbp = Some(tbp_ext(TbpTreeMode::Generated));
        assert_eq!(
            plain.validate(),
            Err(LosslessSessionValidationError::TbpExtRequiresFecMode)
        );

        let mut bad_receiver = tbp_manifest(TbpTreeMode::Family);
        bad_receiver.tbp.as_mut().unwrap().receiver_ids.push(99);
        assert_eq!(
            bad_receiver.validate(),
            Err(LosslessSessionValidationError::TbpReceiverNotInOverlay { node_id: 99 })
        );

        let mut bad_edge = tbp_manifest(TbpTreeMode::Family);
        bad_edge.tbp.as_mut().unwrap().directed_edges.push((1, 77));
        assert_eq!(
            bad_edge.validate(),
            Err(LosslessSessionValidationError::TbpEdgeNotInOverlay { src: 1, dst: 77 })
        );

        let mut bad_family_edge = tbp_manifest(TbpTreeMode::Family);
        bad_family_edge.tbp.as_mut().unwrap().family_trees[0]
            .edges
            .push((5, 2));
        assert_eq!(
            bad_family_edge.validate(),
            Err(LosslessSessionValidationError::TbpEdgeNotInOverlay { src: 5, dst: 2 })
        );

        let mut unadvertised = tbp_manifest(TbpTreeMode::Family);
        unadvertised.tbp.as_mut().unwrap().family_trees[0].tree_id = 2;
        assert_eq!(
            unadvertised.validate(),
            Err(LosslessSessionValidationError::TbpFamilyTreeNotAdvertised { tree_id: 2 })
        );

        let mut duplicate = tbp_manifest(TbpTreeMode::Family);
        duplicate.tbp.as_mut().unwrap().family_trees[1].tree_id = 1;
        assert_eq!(
            duplicate.validate(),
            Err(LosslessSessionValidationError::TbpFamilyTreeDuplicate { tree_id: 1 })
        );

        // Family trees must be arborescences rooted at one common source
        let not_trees: [Vec<(u32, u32)>; 5] = [
            vec![],                               // empty
            vec![(1, 2), (2, 2)],                 // self-loop
            vec![(1, 2), (1, 3), (2, 4), (3, 4)], // node 4 has two parents
            vec![(1, 2), (3, 4), (4, 3)],         // cycle unreachable from the root
            vec![(1, 2), (3, 4)],                 // two roots
        ];
        for edges in not_trees {
            let mut bad_shape = tbp_manifest(TbpTreeMode::Family);
            bad_shape.tbp.as_mut().unwrap().family_trees[0].edges = edges.clone();
            assert_eq!(
                bad_shape.validate(),
                Err(LosslessSessionValidationError::TbpFamilyTreeNotArborescence { tree_id: 1 }),
                "{edges:?}"
            );
        }
        let mut other_root = tbp_manifest(TbpTreeMode::Family);
        other_root.tbp.as_mut().unwrap().family_trees[1].edges = vec![(2, 4)];
        assert_eq!(
            other_root.validate(),
            Err(LosslessSessionValidationError::TbpFamilyTreeRootMismatch {
                tree_id: 3,
                root: 2,
                expected: 1,
            })
        );
        assert_eq!(
            tbp_manifest(TbpTreeMode::Family)
                .tbp
                .as_ref()
                .unwrap()
                .family_root(),
            Some(1)
        );

        let mut generated_with_family = tbp_manifest(TbpTreeMode::Family);
        generated_with_family.tbp.as_mut().unwrap().tree_mode = TbpTreeMode::Generated;
        assert_eq!(
            generated_with_family.validate(),
            Err(LosslessSessionValidationError::TbpGeneratedModeWithFamilyTrees)
        );

        // Oversized extension: must not fit one framed packet.
        let mut huge = tbp_manifest(TbpTreeMode::Generated);
        {
            let ext = huge.tbp.as_mut().unwrap();
            ext.overlay_node_ids = (0..1000).collect();
            ext.directed_edges = (0..8000u32).map(|i| (i % 1000, (i + 1) % 1000)).collect();
        }
        assert!(manifest_packet_len(&huge) > LOSSLESS_MAX_FRAMED_PACKET_SIZE);
        assert!(matches!(
            huge.validate(),
            Err(LosslessSessionValidationError::ControlFrameTooLarge { .. })
        ));
    }

    #[test]
    fn tbp_tree_mode_wire_and_serde_names() {
        assert_eq!(TbpTreeMode::Family.to_wire(), 1);
        assert_eq!(TbpTreeMode::Generated.to_wire(), 2);
        assert_eq!(TbpTreeMode::from_wire(1), Some(TbpTreeMode::Family));
        assert_eq!(TbpTreeMode::from_wire(2), Some(TbpTreeMode::Generated));
        assert_eq!(TbpTreeMode::from_wire(0), None);
        assert_eq!(TbpTreeMode::from_wire(3), None);
        assert_eq!(
            serde_json::to_string(&TbpTreeMode::Family).unwrap(),
            "\"family\""
        );
        assert_eq!(
            serde_json::from_str::<TbpTreeMode>("\"generated\"").unwrap(),
            TbpTreeMode::Generated
        );
    }

    #[test]
    fn manifest_decode_rejects_malformed_tbp_shapes() {
        let good = LosslessSessionControl::Manifest {
            manifest: tbp_manifest(TbpTreeMode::Family),
        };
        let buf = encode_control(1, &good);
        let body = buf[LosslessSessionHeader::LEN..].to_vec();
        let fixed_trees = MANIFEST_FIXED_BODY_LEN + 3 * 2;
        assert!(decode_control(&frame_with_body(1, 1, &body)).is_some());

        // Truncated or extended at every position.
        for cut in 0..body.len() {
            assert!(
                decode_control(&frame_with_body(1, 1, &body[..cut])).is_none(),
                "truncation at {cut} must be rejected"
            );
        }
        let mut longer = body.clone();
        longer.push(0);
        assert!(decode_control(&frame_with_body(1, 1, &longer)).is_none());

        // Presence byte other than 0/1.
        let mut bad_presence = body.clone();
        bad_presence[fixed_trees] = 2;
        assert!(decode_control(&frame_with_body(1, 1, &bad_presence)).is_none());

        // Unknown tree mode.
        let mut bad_mode = body.clone();
        bad_mode[fixed_trees + 1] = 3;
        assert!(decode_control(&frame_with_body(1, 1, &bad_mode)).is_none());
        bad_mode[fixed_trees + 1] = 0;
        assert!(decode_control(&frame_with_body(1, 1, &bad_mode)).is_none());

        // Overlay count claims far more ids than the body holds.
        let mut bad_count = body.clone();
        bad_count[fixed_trees + 2] = 0xFF;
        bad_count[fixed_trees + 3] = 0xFF;
        assert!(decode_control(&frame_with_body(1, 1, &bad_count)).is_none());

        // Absent extension followed by trailing bytes.
        let none_ctrl = LosslessSessionControl::Manifest {
            manifest: fec_manifest(),
        };
        let mut none_body = encode_control(1, &none_ctrl)[LosslessSessionHeader::LEN..].to_vec();
        assert!(decode_control(&frame_with_body(1, 1, &none_body)).is_some());
        none_body.push(0);
        assert!(decode_control(&frame_with_body(1, 1, &none_body)).is_none());

        // A v8-style body (no presence byte) is rejected as short/misaligned.
        let v8_len = body.len() - 1 - tbp_ext_body_len(&tbp_ext(TbpTreeMode::Family));
        assert!(decode_control(&frame_with_body(1, 1, &body[..v8_len])).is_none());

        // Semantically invalid extension (receiver not in overlay) is rejected on decode.
        let mut bad_receiver = body.clone();
        // receiver id #0 lives right after overlay ids: count(2)+4*4 bytes + count(2).
        let pos = fixed_trees + 2 + 2 + 4 * 4 + 2 + 3;
        bad_receiver[pos] = 0x63;
        assert!(decode_control(&frame_with_body(1, 1, &bad_receiver)).is_none());
    }

    #[test]
    fn source_done_decode_rejects_malformed_bodies() {
        let good = vec![
            0, 0, 0, 1, // round
            0, 1, // count
            0, 0, // reserved
            0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, // entry
        ];
        assert!(decode_control(&frame_with_body(5, 1, &good)).is_some());

        for cut in 0..good.len() {
            assert!(
                decode_control(&frame_with_body(5, 1, &good[..cut])).is_none(),
                "truncated at {cut}"
            );
        }
        let mut long = good.clone();
        long.push(0);
        assert!(decode_control(&frame_with_body(5, 1, &long)).is_none());

        let mut reserved = good.clone();
        reserved[7] = 1;
        assert!(decode_control(&frame_with_body(5, 1, &reserved)).is_none());

        let mut entry_reserved = good.clone();
        entry_reserved[10] = 1;
        assert!(decode_control(&frame_with_body(5, 1, &entry_reserved)).is_none());

        let mut count_mismatch = good.clone();
        count_mismatch[5] = 2;
        assert!(decode_control(&frame_with_body(5, 1, &count_mismatch)).is_none());
        count_mismatch[5] = 0;
        assert!(decode_control(&frame_with_body(5, 1, &count_mismatch)).is_none());

        // v8 four-byte body is no longer accepted.
        assert!(decode_control(&frame_with_body(5, 1, &[0, 0, 0, 1])).is_none());

        // Duplicate tree ids.
        let mut dup = vec![0, 0, 0, 1, 0, 2, 0, 0];
        dup.extend_from_slice(&[0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5]);
        dup.extend_from_slice(&[0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 6]);
        assert!(decode_control(&frame_with_body(5, 1, &dup)).is_none());
        assert_eq!(
            LosslessSessionControl::SourceDone {
                round_id: 1,
                per_tree_sent: vec![(4, 5), (4, 6)],
            }
            .validate(),
            Err(LosslessSessionValidationError::DuplicateTreeId { tree_id: 4 })
        );
    }

    #[test]
    fn tbp_report_decode_rejects_malformed_bodies() {
        let good = encode_control(1, &tbp_report(2, 2))[LosslessSessionHeader::LEN..].to_vec();
        assert!(decode_control(&frame_with_body(8, 1, &good)).is_some());

        for cut in 0..good.len() {
            assert!(
                decode_control(&frame_with_body(8, 1, &good[..cut])).is_none(),
                "truncated at {cut}"
            );
        }
        let mut long = good.clone();
        long.push(0);
        assert!(decode_control(&frame_with_body(8, 1, &long)).is_none());

        // Unknown flag bits.
        for bit in 2..8 {
            let mut flags = good.clone();
            flags[16] |= 1 << bit;
            assert!(decode_control(&frame_with_body(8, 1, &flags)).is_none());
        }
        // Reserved byte.
        let mut reserved = good.clone();
        reserved[17] = 1;
        assert!(decode_control(&frame_with_body(8, 1, &reserved)).is_none());
        // Counts that do not match the body length.
        let mut edge_count = good.clone();
        edge_count[19] = 3;
        assert!(decode_control(&frame_with_body(8, 1, &edge_count)).is_none());
        let mut tree_count = good.clone();
        tree_count[21] = 1;
        assert!(decode_control(&frame_with_body(8, 1, &tree_count)).is_none());
        // Per-tree reserved bytes.
        let mut tree_reserved = good.clone();
        let tree0 = 22 + 2 * 8;
        tree_reserved[tree0 + 2] = 1;
        assert!(decode_control(&frame_with_body(8, 1, &tree_reserved)).is_none());
        // Duplicate tree ids.
        let mut dup = good.clone();
        let tree1 = tree0 + 12;
        dup[tree1] = dup[tree0];
        dup[tree1 + 1] = dup[tree0 + 1];
        assert!(decode_control(&frame_with_body(8, 1, &dup)).is_none());
        assert_eq!(
            LosslessSessionControl::TbpReport {
                report_seq: 0,
                node_mono_ns: 0,
                receiver: false,
                object_complete: false,
                edges: vec![],
                trees: vec![(2, 1), (2, 3)],
                in_edges: vec![],
            }
            .validate(),
            Err(LosslessSessionValidationError::DuplicateTreeId { tree_id: 2 })
        );
    }

    #[test]
    fn tree_descriptor_abort_session_end_decode_reject_malformed_bodies() {
        let good = encode_control(
            1,
            &LosslessSessionControl::TreeDescriptor {
                tree_id: 3,
                generation: 4,
                edges: vec![(1, 2), (2, 3)],
            },
        )[LosslessSessionHeader::LEN..]
            .to_vec();
        assert!(decode_control(&frame_with_body(9, 1, &good)).is_some());
        for cut in 0..good.len() {
            assert!(decode_control(&frame_with_body(9, 1, &good[..cut])).is_none());
        }
        let mut long = good.clone();
        long.push(0);
        assert!(decode_control(&frame_with_body(9, 1, &long)).is_none());
        let mut reserved = good.clone();
        reserved[7] = 1;
        assert!(decode_control(&frame_with_body(9, 1, &reserved)).is_none());
        let mut count = good.clone();
        count[5] = 1;
        assert!(decode_control(&frame_with_body(9, 1, &count)).is_none());

        for len in [0usize, 3, 5, 8] {
            assert!(decode_control(&frame_with_body(7, 1, &vec![0; len])).is_none());
        }
        assert!(decode_control(&frame_with_body(7, 1, &[0; 4])).is_some());
        for len in [0usize, 4, 7, 9, 12] {
            assert!(decode_control(&frame_with_body(10, 1, &vec![0; len])).is_none());
        }
        assert!(decode_control(&frame_with_body(10, 1, &[0; 8])).is_some());

        // Unknown control kinds remain rejected.
        assert!(decode_control(&frame_with_body(11, 1, &[0; 8])).is_none());
        assert!(decode_control(&frame_with_body(0, 1, &[])).is_none());
        assert!(decode_control(&frame_with_body(3, 1, &[0; 8])).is_none());
        assert!(decode_control(&frame_with_body(4, 1, &[0; 8])).is_none());
    }

    #[test]
    fn v9_control_frames_reject_other_protocol_versions() {
        let mut buf = encode_control(1, &LosslessSessionControl::Abort { reason: 1 });
        assert!(decode_control(&buf).is_some());
        buf[4] = 8;
        assert!(decode_control(&buf).is_none());
        buf[4] = 10;
        assert!(decode_control(&buf).is_none());
    }

    #[test]
    fn encode_control_into_matches_encode_control_for_v9_frames() {
        let ctrls = vec![
            LosslessSessionControl::SourceDone {
                round_id: 3,
                per_tree_sent: vec![(1, 2), (3, 4)],
            },
            LosslessSessionControl::Abort { reason: 5 },
            tbp_report(3, 2),
            LosslessSessionControl::TreeDescriptor {
                tree_id: 1,
                generation: 2,
                edges: vec![(1, 2)],
            },
            LosslessSessionControl::SessionEnd {
                ctrl_seq: 9,
                flags: 1,
            },
            LosslessSessionControl::Manifest {
                manifest: tbp_manifest(TbpTreeMode::Family),
            },
        ];
        for ctrl in ctrls {
            let heap = encode_control(11, &ctrl);
            let mut buf = vec![0xAAu8; heap.len() + 16];
            let stack = encode_control_into(&mut buf, 11, &ctrl);
            assert_eq!(heap.as_slice(), stack);
        }
    }
}
