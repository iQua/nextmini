use std::net::{Ipv4Addr, Ipv6Addr};

use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};

/// Skip each reservation for every subsequent row, so no two IDs can converge.
pub fn addresses(id: i64) -> Result<(Ipv4Addr, Ipv6Addr)> {
    const BASE: u32 = Ipv4Addr::new(100, 64, 0, 0).to_bits();
    const END: i64 = (1 << 22) - 1 - 512;
    ensure!(
        (1..END).contains(&id),
        "tailnet node ID outside address pool"
    );
    let mut ip = BASE + id as u32;
    if ip >= Ipv4Addr::new(100, 100, 100, 100).to_bits() {
        ip += 1;
    }
    if ip >= Ipv4Addr::new(100, 115, 92, 0).to_bits() {
        ip += 512;
    }
    // tsaddr.Tailscale4To6 embeds the low 24 bits under the client's /104.
    let prefix = Ipv6Addr::new(0xfd7a, 0x115c, 0xa1e0, 0xab12, 0x4843, 0xcd96, 0x6200, 0);
    Ok((
        ip.into(),
        (prefix.to_bits() | u128::from(ip & 0xff_ffff)).into(),
    ))
}

/// Keep IDs positive and exactly representable by JavaScript (tailcfg.ID).
pub fn user_id(name: &str) -> i64 {
    let hash = Sha256::digest(name);
    let prefix = u64::from_be_bytes(hash[..8].try_into().expect("SHA-256 has 32 bytes"));
    (prefix >> 11).max(1) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assigns_distinct_pairs_around_both_reserved_ranges() {
        for (id, ip) in [
            (1, "100.64.0.1"),
            (2_384_995, "100.100.100.99"),
            (2_384_996, "100.100.100.101"),
            (3_365_886, "100.115.91.255"),
            (3_365_887, "100.115.94.0"),
            (4_193_790, "100.127.255.255"),
        ] {
            let (v4, v6) = addresses(id).unwrap();
            assert_eq!(v4.to_string(), ip);
            assert_eq!(&v6.octets()[13..], &v4.octets()[1..]);
        }
        assert_eq!(
            addresses(1).unwrap().1.to_string(),
            "fd7a:115c:a1e0:ab12:4843:cd96:6240:1"
        );
        for gap in [2_384_996, 3_365_887] {
            for id in gap - 513..=gap + 513 {
                let (a, b) = addresses(id).unwrap();
                let (c, d) = addresses(id + 1).unwrap();
                assert!(a < c && b < d);
            }
        }
    }

    #[test]
    fn rejects_ids_outside_the_address_pool() {
        for id in [i64::MIN, -1, 0, 4_193_791, 1 << 32, i64::MAX] {
            assert!(addresses(id).is_err());
        }
    }

    #[test]
    fn user_numbers_are_stable_positive_and_fit_in_json_numbers() {
        assert_eq!(user_id("alice"), 1_542_618_457_563_584);
        assert_ne!(user_id("alice"), user_id("Alice"));
        for name in ["alice", "bob", "李"] {
            assert!((1..1 << 53).contains(&user_id(name)));
        }
    }
}
