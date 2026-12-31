use std::io::{self, ErrorKind::InvalidData, IoSlice};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes};
use nextmini_messages::MAX_WIRE_ID;
use smallvec::SmallVec;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;

use super::fec::{MAX_RAPTORQ_SOURCE_SYMBOLS, MAX_RAPTORQ_SYMBOL_ID};
use crate::node::FlowId;
use crate::node::header::{CONTROL, Header, LOSSLESS};
use crate::node::network::tcp_max;
use crate::node::route::{HopBuffer, RoutingTable};

const FORM: u8 = 4;
const MAX_TOTAL: u64 = 1 << 40;
pub(super) const MAX_BLOCK: u32 = 4 << 20;
const END_ROUND: u32 = u32::MAX;
pub(super) const MAX_MISSING: u32 = 1 << 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Opening {
    pub header: Header,
    pub endpoints: FlowId,
    pub key: u64,
    pub total: u64,
    pub block_size: u32,
    pub symbols: u16,
    pub trees: u16,
}

impl Opening {
    pub fn striped(self) -> bool {
        self.symbols > 1 || self.trees > 1
    }

    pub fn roster(self) -> bool {
        self.group() || self.striped()
    }

    pub fn group(self) -> bool {
        self.header.path as usize >= nextmini_messages::FIRST_TREE_PATH
    }

    /// Keep the path, hop budget and unique transfer number chosen at the source.
    pub fn plain(header: Header, id: FlowId, key: u64, total: u64, block_size: u32) -> Self {
        Self {
            header: Header {
                kind: CONTROL,
                ..header
            },
            endpoints: id & (u128::MAX << 64),
            key,
            total,
            block_size,
            symbols: 1,
            trees: 1,
        }
    }

    /// For a multicast path the header names the group. Its IP comes from the directory.
    pub fn follow(self, table: &RoutingTable) -> io::Result<HopBuffer> {
        let mut id = 0;
        let hops = table
            .follow(
                Header {
                    kind: LOSSLESS,
                    ..self.header
                },
                &mut id,
            )
            .map_err(|_| InvalidData)?;
        if id != self.endpoints | u128::from(self.header.label) {
            return Err(InvalidData.into());
        }
        Ok(hops)
    }

    // One denotes uncoded data. The otherwise out-of-range value keeps K=1
    // FEC distinct from a plain transfer or a Cloudcast stripe.
    pub fn k(self) -> u32 {
        if self.symbols == u16::MAX {
            1
        } else {
            self.symbols.into()
        }
    }

    pub fn record_size(self) -> u32 {
        self.block_size.div_ceil(self.k())
    }

    /// A tree's share of the bytes in flight. The receiver counts a larger
    /// record in shares of scale 1. A sender that does not stop at a multiple
    /// of those waits for a report that never comes.
    pub fn flight(self, scale: u64) -> u64 {
        scale * super::flight(self.record_size()).min((4 << 20) / u64::from(self.trees))
    }

    pub fn check(self) -> io::Result<()> {
        let symbols = self.k();
        if self.header.kind != CONTROL
            || self.header.hops == 0
            || !(1..=MAX_WIRE_ID).contains(&(self.header.path as usize))
            || self.header.source as usize > MAX_WIRE_ID
            || self.header.destination as usize > MAX_WIRE_ID
            || self.endpoints as u64 != 0
            || !(1..=MAX_TOTAL).contains(&self.total)
            || !(1..=MAX_BLOCK).contains(&self.block_size)
            || self.total.div_ceil(u64::from(self.block_size)) > u64::from(END_ROUND)
            || !(1..=MAX_RAPTORQ_SOURCE_SYMBOLS).contains(&symbols)
            || symbols > self.block_size
            || (self.symbols > 1 && self.record_size() > u16::MAX as u32)
            || !(1..=256).contains(&self.trees)
        {
            return Err(InvalidData.into());
        }
        Ok(())
    }

    pub fn blocks(self) -> u32 {
        self.total.div_ceil(u64::from(self.block_size)) as u32
    }

    pub fn block_len(self, block: u32) -> usize {
        let size = u64::from(self.block_size);
        (self.total - u64::from(block) * size).min(size) as usize
    }

    pub async fn read(r: &mut (impl AsyncRead + Unpin), limit: Duration) -> io::Result<Self> {
        timeout(limit, async {
            let (header, FORM, endpoints) = tcp_max::read_opening(r).await? else {
                return Err(InvalidData.into());
            };
            let mut tail = [0; 24];
            r.read_exact(&mut tail).await?;
            let mut fields = &tail[..];
            let open = Self {
                header,
                endpoints,
                key: fields.get_u64(),
                total: fields.get_u64(),
                block_size: fields.get_u32(),
                symbols: fields.get_u16(),
                trees: fields.get_u16(),
            };
            open.check()?;
            Ok(open)
        })
        .await?
    }

    pub async fn write(self, w: &mut (impl AsyncWrite + Unpin), limit: Duration) -> io::Result<()> {
        self.check()?;
        let mut bytes = [0; 66];
        let mut dst = io::Cursor::new(&mut bytes[..]);
        tcp_max::write_opening(&mut dst, self.header, FORM, self.endpoints).await?;
        let mut tail = &mut bytes[42..];
        tail.put_u64(self.key);
        tail.put_u64(self.total);
        tail.put_u32(self.block_size);
        tail.put_u16(self.symbols);
        tail.put_u16(self.trees);
        timeout(limit, async {
            w.write_all(&bytes).await?;
            w.flush().await
        })
        .await?
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Record {
    pub block: u32,
    pub symbol: u32,
    pub bytes: Bytes,
}

impl Record {
    pub fn includes(&self, node: u32) -> bool {
        let (ids, _) = self.bytes.as_chunks::<4>();
        self.block == END_ROUND && ids.binary_search(&node.to_be_bytes()).is_ok()
    }

    pub async fn read(r: &mut (impl AsyncRead + Unpin), open: Opening) -> io::Result<Self> {
        let (block, symbol, len) = Self::head(r, open).await?;
        let mut bytes = Vec::with_capacity(len);
        Self::body(r, &mut bytes, len).await?;
        Self::finish(block, symbol, bytes)
    }

    pub async fn head(
        r: &mut (impl AsyncRead + Unpin),
        open: Opening,
    ) -> io::Result<(u32, u32, usize)> {
        let mut prefix = [0; 12];
        r.read_exact(&mut prefix).await?;
        let mut fields = &prefix[..];
        let (block, symbol, len) = (fields.get_u32(), fields.get_u32(), fields.get_u32());
        let valid = if block == END_ROUND {
            (open.symbols > 1 && len == 0)
                || (open.roster()
                    && symbol == 0
                    && len.is_multiple_of(4)
                    && (1..=super::MAX_RECEIVERS as u32).contains(&(len / 4)))
        } else if block >= open.blocks() {
            false
        } else if open.symbols == 1 {
            symbol == 0 && len as usize == open.block_len(block)
        } else {
            symbol <= MAX_RAPTORQ_SYMBOL_ID && len == open.record_size()
        };
        if !valid {
            return Err(InvalidData.into());
        }
        Ok((block, symbol, len as usize))
    }

    // Fill spare capacity directly, without consuming the next header or credit window.
    pub async fn body(
        r: &mut (impl AsyncRead + Unpin),
        bytes: &mut Vec<u8>,
        len: usize,
    ) -> io::Result<()> {
        let mut body = r.take(len as u64);
        while body.limit() > 0 {
            if body.read_buf(bytes).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(())
    }

    pub fn finish(block: u32, symbol: u32, bytes: Vec<u8>) -> io::Result<Self> {
        if block == END_ROUND {
            let (ids, _) = bytes.as_chunks::<4>();
            let max = (MAX_WIRE_ID as u32).to_be_bytes();
            if !ids.is_sorted_by(|a, b| a < b) || ids.last().is_some_and(|id| *id > max) {
                return Err(InvalidData.into());
            }
        }
        Ok(Self {
            block,
            symbol,
            bytes: bytes.into(),
        })
    }

    pub fn prefix(&self) -> [u8; 12] {
        let mut prefix = [0; 12];
        let mut dst = &mut prefix[..];
        dst.put_u32(self.block);
        dst.put_u32(self.symbol);
        dst.put_u32(self.bytes.len() as u32);
        prefix
    }

    #[cfg(test)]
    pub async fn write(&self, w: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        Self::write_many(std::slice::from_ref(self), w).await
    }

    pub async fn write_many(batch: &[Self], w: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        let prefixes: SmallVec<_, 4> = batch.iter().map(Self::prefix).collect();
        let mut parts = SmallVec::<_, 8>::with_capacity(2 * batch.len());
        for (prefix, record) in prefixes.iter().zip(batch) {
            parts.push(IoSlice::new(prefix));
            parts.push(IoSlice::new(&record.bytes));
        }
        let mut rest = parts.as_mut_slice();
        while !rest.is_empty() {
            let n = w.write_vectored(rest).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            IoSlice::advance_slices(&mut rest, n);
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Answer {
    Here(u32, u64),
    Ready(u32),
    Missing(u32, u32, Vec<(u32, u32)>),
    Done(u32),
    Lost(u32),
}

impl Answer {
    pub async fn read(r: &mut (impl AsyncRead + Unpin), open: Opening) -> io::Result<Self> {
        let mut bytes = [0; 13];
        r.read_exact(&mut bytes).await?;
        let mut fields = &bytes[..];
        let (kind, node, value) = (fields.get_u8(), fields.get_u32(), fields.get_u64());
        if node as usize > MAX_WIRE_ID {
            return Err(InvalidData.into());
        }
        Ok(match (kind, value) {
            (1, _) => Self::Here(node, value),
            (2, 0) => Self::Ready(node),
            (3, _) if open.symbols > 1 => {
                let count = value as u32;
                if count > open.blocks().min(MAX_MISSING) {
                    return Err(InvalidData.into());
                }
                let mut body = vec![0; 8 * count as usize];
                r.read_exact(&mut body).await?;
                let mut fields = body.as_slice();
                let mut pairs = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    let (block, missing) = (fields.get_u32(), fields.get_u32());
                    if block >= open.blocks()
                        || !(1..=open.k()).contains(&missing)
                        || pairs.last().is_some_and(|&(last, _)| last >= block)
                    {
                        return Err(InvalidData.into());
                    }
                    pairs.push((block, missing));
                }
                Self::Missing(node, (value >> 32) as u32, pairs)
            }
            (4, 0) => Self::Done(node),
            (5, 0) => Self::Lost(node),
            _ => return Err(InvalidData.into()),
        })
    }

    pub async fn write(&self, w: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        let (kind, node, value) = match self {
            Self::Here(n, bytes) => (1, n, *bytes),
            Self::Ready(n) => (2, n, 0),
            Self::Missing(n, round, pairs) => (3, n, u64::from(*round) << 32 | pairs.len() as u64),
            Self::Done(n) => (4, n, 0),
            Self::Lost(n) => (5, n, 0),
        };
        let mut bytes = [0; 13];
        let mut dst = &mut bytes[..];
        dst.put_u8(kind);
        dst.put_u32(*node);
        dst.put_u64(value);
        if let Self::Missing(_, _, pairs) = self {
            let mut report = Vec::with_capacity(bytes.len() + 8 * pairs.len());
            report.extend_from_slice(&bytes);
            for &(block, count) in pairs {
                report.put_u32(block);
                report.put_u32(count);
            }
            return w.write_all(&report).await;
        }
        w.write_all(&bytes).await
    }
}
