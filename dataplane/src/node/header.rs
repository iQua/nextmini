use byteorder::{BigEndian, ByteOrder};

pub const IPV4: u16 = 0x0800;
pub const LOSSLESS: u16 = 0x88b5;
pub const CONTROL: u16 = 0x88b6;
/// A complete WireGuard message for the path's last node. Relays cannot open it.
pub const WIREGUARD: u16 = 0x7a12;
pub const PROBE: u8 = 1;
pub const MAX_HOPS: u8 = u8::MAX;

/// Fixed Geneve header with one critical path option. Unknown kinds are
/// structurally valid so a reader can skip them without losing the stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    pub kind: u16,
    pub path: u32,
    pub hops: u8,
    pub source: u32,
    pub destination: u32,
    pub label: u64,
}

impl Header {
    pub const LEN: usize = 28;
    const BASE: [u8; 2] = [0x05, 0x40];
    const OPTION: [u8; 4] = [0xff, 0x4e, 0x81, 0x04];

    /// Only a relay consumes a hop. The last hop is for delivery.
    pub fn advance(&mut self) -> bool {
        if self.hops <= 1 {
            return false;
        }
        self.hops -= 1;
        true
    }

    pub fn to_bytes(self) -> [u8; Self::LEN] {
        let mut b = [0; Self::LEN];
        b[..2].copy_from_slice(&Self::BASE);
        BigEndian::write_u16(&mut b[2..], self.kind);
        BigEndian::write_u24(&mut b[4..], self.path);
        b[8..12].copy_from_slice(&Self::OPTION);
        b[12] = self.hops;
        BigEndian::write_u24(&mut b[13..], self.source);
        BigEndian::write_u24(&mut b[17..], self.destination);
        BigEndian::write_u64(&mut b[20..], self.label);
        b
    }

    pub fn parse(bytes: &[u8]) -> Option<Self> {
        let b = bytes.first_chunk::<{ Self::LEN }>()?;
        if b[..2] != Self::BASE || b[7] != 0 || b[8..12] != Self::OPTION || b[16] != 0 {
            return None;
        }
        let kind = BigEndian::read_u16(&b[2..]);
        let path = BigEndian::read_u24(&b[4..]);
        if path == 0 && kind != CONTROL {
            return None;
        }
        Some(Self {
            kind,
            path,
            hops: b[12],
            source: BigEndian::read_u24(&b[13..]),
            destination: BigEndian::read_u24(&b[17..]),
            label: BigEndian::read_u64(&b[20..]),
        })
    }
}

#[cfg(test)]
pub const TEST_HEADER: Header = Header {
    kind: IPV4,
    path: 1,
    hops: 64,
    source: 1,
    destination: 2,
    label: 42,
};

#[cfg(test)]
mod tests {
    use super::*;

    const WIRE: [u8; 28] = [
        0x05, 0x40, 0x08, 0, 0x01, 0x23, 0x45, 0, 0xff, 0x4e, 0x81, 4, 64, 0xab, 0xcd, 0xef, 0,
        0x12, 0x34, 0x56, 1, 2, 3, 4, 5, 6, 7, 8,
    ];

    #[test]
    fn header_uses_exactly_28_network_order_bytes() {
        let header = Header {
            kind: IPV4,
            path: 0x012345,
            hops: 64,
            source: 0xabcdef,
            destination: 0x123456,
            label: 0x0102030405060708,
        };
        assert_eq!(header.to_bytes(), WIRE);
        assert_eq!(Header::parse(&WIRE), Some(header));
        for hops in [0, 1, 64, 255] {
            let h = Header { hops, ..header };
            assert_eq!(Header::parse(&h.to_bytes()), Some(h));
        }
    }

    #[test]
    fn header_checks_every_constant_and_all_truncations() {
        for cut in 0..WIRE.len() {
            assert!(Header::parse(&WIRE[..cut]).is_none());
        }
        for i in [0, 1, 7, 8, 9, 10, 11, 16] {
            for bit in 0..8 {
                let mut bad = WIRE;
                bad[i] ^= 1 << bit;
                assert!(Header::parse(&bad).is_none(), "byte {i}, bit {bit}");
            }
        }
        let mut bytes = WIRE;
        bytes[4..7].fill(0);
        for kind in [IPV4, 0x88b5, 0x86dd, 0x7a11, 0x7a12, 0xffff, CONTROL] {
            bytes[2..4].copy_from_slice(&kind.to_be_bytes());
            assert_eq!(Header::parse(&bytes).is_some(), kind == CONTROL);
        }
    }
}
