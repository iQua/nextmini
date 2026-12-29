use std::io;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::timeout;
use tracing::warn;

use crate::node::NodeId;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TransportScope {
    Default,
    Tree(u16),
    /// Coded symbols and tree descriptors of tree backpressure. Never carries packets.
    TbpData,
    /// Control frames of tree backpressure. Never carries packets.
    TbpControl,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ScopedNode {
    pub remote_node_id: NodeId,
    pub scope: TransportScope,
}

impl ScopedNode {
    pub const fn new(remote_node_id: NodeId, scope: TransportScope) -> Self {
        Self {
            remote_node_id,
            scope,
        }
    }
}

impl From<Option<u16>> for TransportScope {
    fn from(tree_id: Option<u16>) -> Self {
        tree_id.map_or(Self::Default, Self::Tree)
    }
}

impl TransportScope {
    pub const ENCODED_LEN: usize = 8;
    const HELLO: u8 = 7;
    const VERSION: u8 = 2;
    /// Slots 1 to 256 are trees 0 to 255.
    const TBP_DATA_SLOT: u16 = 257;
    const TBP_CONTROL_SLOT: u16 = 258;

    pub fn tree_id(self) -> Option<u16> {
        match self {
            Self::Tree(id) => Some(id),
            Self::Default | Self::TbpData | Self::TbpControl => None,
        }
    }

    pub fn encode_handshake(self, local_node_id: NodeId) -> [u8; Self::ENCODED_LEN] {
        let slot = match self {
            Self::Default => 0,
            Self::Tree(id) => id.saturating_add(1),
            Self::TbpData => Self::TBP_DATA_SLOT,
            Self::TbpControl => Self::TBP_CONTROL_SLOT,
        };
        let [high, low] = slot.to_be_bytes();
        let [_, a, b, c] = (local_node_id as u32).to_be_bytes();
        [Self::HELLO, Self::VERSION, high, low, 0, a, b, c]
    }

    pub(super) fn hello_scope(buf: &[u8; Self::ENCODED_LEN]) -> Option<Self> {
        match u16::from_be_bytes([buf[2], buf[3]]) {
            0 => Some(Self::Default),
            n @ 1..=256 => Some(Self::Tree(n - 1)),
            Self::TBP_DATA_SLOT => Some(Self::TbpData),
            Self::TBP_CONTROL_SLOT => Some(Self::TbpControl),
            _ => None,
        }
    }

    pub fn decode_handshake(buf: &[u8; Self::ENCODED_LEN]) -> Option<(NodeId, Self)> {
        if buf[0] != Self::HELLO || buf[1] != Self::VERSION || buf[4] != 0 {
            return None;
        }
        let node = u32::from_be_bytes([0, buf[5], buf[6], buf[7]]) as NodeId;
        Some((node, Self::hello_scope(buf)?))
    }

    pub(super) fn check_hello(
        buf: &[u8; Self::ENCODED_LEN],
        expected: Option<(NodeId, Self)>,
    ) -> Option<(NodeId, Self)> {
        if let Some(peer) = Self::decode_handshake(buf)
            && expected.is_none_or(|want| want == peer)
        {
            return Some(peer);
        }
        let peer_node = u32::from_be_bytes([0, buf[5], buf[6], buf[7]]) as NodeId;
        let scope = Self::hello_scope(buf);
        warn!(
            peer_node, expected_node = expected.map(|(node, _)| node),
            local_version = Self::VERSION, peer_version = buf[1], first_byte = buf[0],
            ?scope, expected_scope = ?expected.map(|(_, scope)| scope),
            "Rejected incompatible link hello"
        );
        None
    }

    /// Keep the same read across the warning, including any partial answer.
    pub(super) async fn read_answer(
        self,
        reader: &mut (impl AsyncRead + Unpin),
        node: NodeId,
    ) -> io::Result<()> {
        let mut buf = [0; Self::ENCODED_LEN];
        {
            let mut read = std::pin::pin!(reader.read_exact(&mut buf));
            let result = if let Ok(result) = timeout(Duration::from_secs(5), &mut read).await {
                result
            } else {
                warn!(
                    "node {node} hasn't answered, it may run an older version or trust another signer"
                );
                read.await
            };
            result.inspect_err(|error| {
                warn!(scope = ?self, %error, "No hello from node {node}, it closed the link before answering. It may run an older version or trust another signer");
            })?;
        }
        Self::check_hello(&buf, Some((node, self)))
            .map(|_| ())
            .ok_or_else(|| io::ErrorKind::InvalidData.into())
    }
}
