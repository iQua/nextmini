//! IPv4 destinations shared by the controller, the entry and each exit.
use std::{fmt, net::Ipv4Addr, str::FromStr};

use serde::{Deserialize, Serialize};

/// A zero mask stands for `internet`. A literal /0 would include protected addresses.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Destination {
    #[serde(with = "crate::ip_ser")]
    pub network: Ipv4Addr,
    #[serde(with = "crate::ip_ser")]
    pub mask: Ipv4Addr,
}

fn prefix_mask(prefix: u32) -> Ipv4Addr {
    Ipv4Addr::from_bits(u32::MAX.checked_shl(32 - prefix).unwrap_or(0))
}

impl Destination {
    pub const INTERNET: Self = Self {
        network: Ipv4Addr::UNSPECIFIED,
        mask: Ipv4Addr::UNSPECIFIED,
    };

    pub fn contains(self, ip: Ipv4Addr) -> bool {
        if self == Self::INTERNET {
            return !ip.is_private() && !reserved(ip, Ipv4Addr::BROADCAST);
        }
        ip & self.mask == self.network
    }

    pub fn overlaps(self, base: Ipv4Addr, mask: Ipv4Addr) -> bool {
        base & mask & self.mask == self.network & mask & self.mask
    }
}

// Documentation networks count as public, so an experiment can be self-contained.
fn reserved(ip: Ipv4Addr, mask: Ipv4Addr) -> bool {
    let range = Destination { network: ip, mask };
    [
        ([0, 0, 0, 0], 8),
        ([100, 64, 0, 0], 10),
        ([127, 0, 0, 0], 8),
        ([168, 63, 129, 16], 32),
        ([169, 254, 0, 0], 16),
        ([192, 0, 0, 0], 24),
        ([224, 0, 0, 0], 3),
    ]
    .into_iter()
    .any(|(base, bits)| range.overlaps(base.into(), prefix_mask(bits)))
}

impl FromStr for Destination {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        if text == "internet" {
            return Ok(Self::INTERNET);
        }
        let invalid = || format!("Expected internet, an IPv4 address or a prefix, got {text:?}.");
        let (address, bits) = text.split_once('/').unwrap_or((text, "32"));
        let ip: Ipv4Addr = address.parse().map_err(|_| invalid())?;
        let length = bits
            .parse()
            .ok()
            .filter(|&n| n <= 32 && !bits.starts_with('+'))
            .ok_or_else(invalid)?;
        let mask = prefix_mask(length);
        let range = Self {
            network: ip & mask,
            mask,
        };
        if ip != range.network {
            return Err(format!(
                "Use {range} instead of {text}, with the first address of the range."
            ));
        }
        let private = [
            ([10, 0, 0, 0], 8),
            ([172, 16, 0, 0], 12),
            ([192, 168, 0, 0], 16),
        ];
        if reserved(ip, mask)
            || private
                .into_iter()
                .any(|(base, bits)| length < bits && range.contains(base.into()))
        {
            return Err(format!(
                "{text} includes protected addresses or crosses a private network boundary."
            ));
        }
        Ok(range)
    }
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if *self == Self::INTERNET {
            return f.write_str("internet");
        }
        write!(f, "{}", self.network)?;
        if self.mask != Ipv4Addr::BROADCAST {
            write!(f, "/{}", self.mask.to_bits().count_ones())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Destination, String> {
        text.parse()
    }

    #[test]
    fn destinations_are_canonical_ipv4_prefixes_or_the_public_internet() {
        for text in [
            "*",
            "",
            "internet/0",
            "localhost",
            "0.0.0.0/0",
            "8.8.8.8/33",
            "8.8.8.8/-1",
            "8.8.8.8/+32",
            "8.8.8.8/8/8",
            "2001:db8::/32",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        assert!(
            parse("203.0.113.1/24")
                .unwrap_err()
                .contains("203.0.113.0/24")
        );
        assert_eq!(parse("8.8.8.8"), parse("8.8.8.8/32"));
        let subnet = parse("203.0.113.0/24").unwrap();
        assert!(subnet.contains([203, 0, 113, 255].into()));
        assert!(!subnet.contains([203, 0, 114, 0].into()));
        let internet = parse("internet").unwrap();
        assert!(internet.contains([203, 0, 113, 7].into()));
        for ip in [
            "10.1.1.1",
            "172.29.0.1",
            "192.168.22.1",
            "127.0.0.1",
            "169.254.169.254",
        ] {
            assert!(!internet.contains(ip.parse().unwrap()));
        }
    }

    #[test]
    fn no_named_range_can_include_a_forbidden_address_or_straddle_private_space() {
        for text in [
            "0.1.2.3",
            "0.0.0.0/8",
            "100.64.0.0/10",
            "100.127.255.255",
            "100.0.0.0/9",
            "126.0.0.0/7",
            "127.1.2.3",
            "168.63.129.16",
            "168.63.0.0/16",
            "169.254.169.254",
            "169.0.0.0/8",
            "192.0.0.0/24",
            "192.0.0.8",
            "224.0.0.0/3",
            "255.255.255.255",
            "8.0.0.0/6",
            "10.0.0.0/7",
            "172.0.0.0/10",
            "192.168.0.0/15",
            "192.160.0.0/12",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        for text in [
            "10.0.0.0/8",
            "172.16.0.0/12",
            "192.168.0.0/16",
            "10.20.1.2",
            "100.63.255.255",
            "100.128.0.0/9",
            "168.63.129.17",
            "169.255.0.0/16",
            "192.0.1.0/24",
            "203.0.113.0/24",
            "223.255.255.255",
        ] {
            assert_eq!(parse(text).unwrap().to_string(), text);
        }
    }
}
