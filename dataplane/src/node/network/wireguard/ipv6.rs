/// The app needs both default routes to offer an exit. Refuse IPv6 TCP opens immediately
/// so callers can try IPv4. Other traffic, including extension headers, gets no answer.
pub(super) fn reset(ip: &[u8]) -> Option<[u8; 60]> {
    const FIN: u8 = 0x01;
    const SYN: u8 = 0x02;
    const RST: u8 = 0x04;
    const ACK: u8 = 0x10;
    if ip.len() < 60 || ip[0] >> 4 != 6 || ip[6] != 6 || ip[53] & (FIN | SYN | RST | ACK) != SYN {
        return None;
    }
    let payload = u16::from_be_bytes([ip[4], ip[5]]);
    let header = u16::from(ip[52] >> 4) * 4;
    if header < 20 || ip.len().checked_sub(40 + usize::from(payload))? > 15 {
        return None;
    }
    let data = payload.checked_sub(header)?;
    let seq = u32::from_be_bytes(*ip[44..].first_chunk()?);
    let ack = seq.wrapping_add(1 + u32::from(data));

    let mut reply = [0; 60];
    reply[..8].copy_from_slice(&[0x60, 0, 0, 0, 0, 20, 6, 64]);
    reply[8..24].copy_from_slice(&ip[24..40]);
    reply[24..40].copy_from_slice(&ip[8..24]);
    reply[40..42].copy_from_slice(&ip[42..44]);
    reply[42..44].copy_from_slice(&ip[40..42]);
    reply[48..52].copy_from_slice(&ack.to_be_bytes());
    reply[52] = 5 << 4;
    reply[53] = RST | ACK;

    // The IPv6 pseudo-header adds the TCP length and protocol to the two addresses.
    let mut sum: u32 = 20 + 6;
    for &word in reply[8..].as_chunks::<2>().0 {
        sum += u32::from(u16::from_be_bytes(word));
    }
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    reply[56..58].copy_from_slice(&(!(sum as u16)).to_be_bytes());
    Some(reply)
}

#[cfg(test)]
mod tests {
    use super::reset;
    use std::net::Ipv6Addr;

    fn syn() -> [u8; 80] {
        let mut ip = [0; 80];
        ip[..8].copy_from_slice(&[0x6a, 0xbc, 0, 1, 0, 27, 6, 64]);
        ip[8..24].copy_from_slice(&"fd7a:115c:a1e0::1".parse::<Ipv6Addr>().unwrap().octets());
        ip[24..40].copy_from_slice(&"2001:db8::2".parse::<Ipv6Addr>().unwrap().octets());
        // ECN, a four-byte MSS option, three data bytes and 13 bytes of WireGuard padding.
        ip[40..48].copy_from_slice(&[0xc1, 0x23, 1, 0xbb, 0xff, 0xff, 0xff, 0xfe]);
        ip[52..58].copy_from_slice(&[0x60, 0xc2, 0xfa, 0xf0, 0x36, 0xbf]);
        ip[60..67].copy_from_slice(b"\x02\x04\x05\xb4abc");
        ip
    }

    #[test]
    fn the_reset_acknowledges_the_syn_and_data_without_options_or_padding() {
        let ip = syn();
        let reply = reset(&ip).unwrap();
        assert_eq!(reset(&ip[..67]), Some(reply));
        assert_eq!(&reply[..8], &[0x60, 0, 0, 0, 0, 20, 6, 64]);
        assert_eq!(&reply[8..24], &ip[24..40]);
        assert_eq!(&reply[24..40], &ip[8..24]);
        assert_eq!(&reply[40..44], &[1, 0xbb, 0xc1, 0x23]);
        assert_eq!(&reply[44..52], &2u64.to_be_bytes());
        assert_eq!(&reply[52..], &[0x50, 0x14, 0, 0, 0x0e, 0x7d, 0, 0]);
    }

    #[test]
    fn only_a_complete_ipv6_tcp_syn_gets_a_reset() {
        let ip = syn();
        for end in 0..67 {
            assert_eq!(reset(&ip[..end]), None);
        }
        for (offset, value) in [
            (0, 0x45),
            (6, 17),
            (6, 44),
            (6, 58),
            (5, 19),
            (5, 24),
            (5, 41),
            (52, 0x40),
            (52, 0x70),
            (53, 0x10),
            (53, 0x12),
            (53, 0x06),
            (53, 0x03),
        ] {
            let mut other = ip;
            other[offset] = value;
            assert_eq!(reset(&other), None, "offset {offset}, value {value}");
        }
    }
}
