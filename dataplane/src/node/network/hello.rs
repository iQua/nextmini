//! The first bytes in each direction of a packet link name the node that sends them.

use std::io;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::timeout;
use tracing::warn;

use crate::node::NodeId;

pub const LEN: usize = 8;
const FORM: u8 = 7;
const VERSION: u8 = 3;

pub fn encode(local_node_id: NodeId) -> [u8; LEN] {
    let [_, a, b, c] = (local_node_id as u32).to_be_bytes();
    [FORM, VERSION, 0, 0, 0, a, b, c]
}

pub(crate) fn decode(buf: &[u8; LEN]) -> Option<NodeId> {
    matches!(buf, [FORM, VERSION, 0, 0, 0, ..]).then(|| node_id(buf))
}

/// Every version has the node ID here.
fn node_id(buf: &[u8; LEN]) -> NodeId {
    u32::from_be_bytes([0, buf[5], buf[6], buf[7]]) as NodeId
}

pub(super) fn check(buf: &[u8; LEN], expected: Option<NodeId>) -> Option<NodeId> {
    let peer_node = node_id(buf);
    let reason = if expected.is_some_and(|want| want != peer_node) {
        "It names another node"
    } else if decode(buf).is_none() {
        "Run the same Nextmini release on both sides"
    } else {
        return Some(peer_node);
    };
    warn!(
        peer_node,
        expected_node = expected,
        local_version = VERSION,
        peer_version = buf[1],
        first_byte = buf[0],
        "Refused a link hello. {reason}"
    );
    None
}

/// Keep the same read across the warning, including any partial answer.
pub(super) async fn read_answer(
    reader: &mut (impl AsyncRead + Unpin),
    node: NodeId,
) -> io::Result<()> {
    let mut buf = [0; LEN];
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
            warn!(%error, "No hello from node {node}, it closed the link before answering. It may run an older version or trust another signer");
        })?;
    }
    check(&buf, Some(node))
        .map(|_| ())
        .ok_or_else(|| io::ErrorKind::InvalidData.into())
}
