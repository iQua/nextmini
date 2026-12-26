use crate::node::NodeId;
use crate::node::packet::Packet;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TransportScope {
    /// Tag 0: the shared per-neighbor data socket.
    Default,
    /// Tag 1: a legacy per-tree socket.
    Tree(u16),
    /// Tag 2: the dedicated out-of-band control socket per neighbor pair (TBP only).
    ///
    /// Control routing is always explicit: [`TransportScope::from_packet`] never yields this scope.
    Control,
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

impl TransportScope {
    pub const ENCODED_LEN: usize = std::mem::size_of::<u64>() + 1 + std::mem::size_of::<u16>();

    const TAG_DEFAULT: u8 = 0;
    const TAG_TREE: u8 = 1;
    const TAG_CONTROL: u8 = 2;

    /// Selects the data-plane scope for a packet. Never returns [`TransportScope::Control`].
    pub fn from_packet(packet: &Packet) -> Self {
        match packet.lossless_fec_tree_id() {
            Some(tree_id) => Self::Tree(tree_id),
            None => Self::Default,
        }
    }

    pub fn encode_handshake(self, local_node_id: NodeId) -> [u8; Self::ENCODED_LEN] {
        let mut buf = [0u8; Self::ENCODED_LEN];
        buf[..8].copy_from_slice(&(local_node_id as u64).to_be_bytes());
        match self {
            Self::Default => {
                buf[8] = Self::TAG_DEFAULT;
            }
            Self::Tree(tree_id) => {
                buf[8] = Self::TAG_TREE;
                buf[9..11].copy_from_slice(&tree_id.to_be_bytes());
            }
            Self::Control => {
                buf[8] = Self::TAG_CONTROL;
            }
        }
        buf
    }

    pub fn decode_handshake(buf: &[u8; Self::ENCODED_LEN]) -> Option<(NodeId, Self)> {
        let remote_node_id = u64::from_be_bytes(buf[..8].try_into().ok()?) as NodeId;
        let scope = match buf[8] {
            Self::TAG_DEFAULT => Self::Default,
            Self::TAG_TREE => Self::Tree(u16::from_be_bytes(buf[9..11].try_into().ok()?)),
            Self::TAG_CONTROL => Self::Control,
            _ => return None,
        };
        Some((remote_node_id, scope))
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use crate::node::packet::LosslessTransportMeta;

    #[test]
    fn control_scope_handshake_uses_tag_2_and_roundtrips() {
        let encoded = TransportScope::Control.encode_handshake(42);
        assert_eq!(&encoded[..8], &42u64.to_be_bytes());
        assert_eq!(encoded[8], 2, "Control must be encoded with tag 2");
        assert_eq!(&encoded[9..11], &[0, 0], "Control aux must be zero");
        assert_eq!(
            TransportScope::decode_handshake(&encoded),
            Some((42, TransportScope::Control))
        );
    }

    #[test]
    fn all_scopes_roundtrip_and_unknown_tags_are_rejected() {
        for scope in [
            TransportScope::Default,
            TransportScope::Tree(0),
            TransportScope::Tree(u16::MAX),
            TransportScope::Control,
        ] {
            let encoded = scope.encode_handshake(7);
            assert_eq!(TransportScope::decode_handshake(&encoded), Some((7, scope)));
        }

        let mut unknown = TransportScope::Default.encode_handshake(7);
        unknown[8] = 3;
        assert_eq!(TransportScope::decode_handshake(&unknown), None);
    }

    #[test]
    fn from_packet_never_yields_control() {
        let src = Ipv4Addr::new(10, 0, 0, 1);
        let dst = Ipv4Addr::new(10, 0, 0, 2);
        let plain = Packet::build_ipv4_tcp_packet(src, 1000, dst, 2000, b"plain");
        assert_eq!(TransportScope::from_packet(&plain), TransportScope::Default);

        for tree_id in [None, Some(0), Some(9)] {
            let packet = Packet::build_ipv4_tcp_packet_with_lossless_meta(
                src,
                1000,
                dst,
                2000,
                Some(LosslessTransportMeta {
                    session_id: 1,
                    tree_id,
                }),
                b"lossless",
            );
            let scope = TransportScope::from_packet(&packet);
            assert_ne!(scope, TransportScope::Control);
            assert_eq!(
                scope,
                tree_id.map_or(TransportScope::Default, TransportScope::Tree)
            );
        }
    }
}
