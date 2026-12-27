// Copyright 2022 The Fuchsia Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.
// TCP builder adapted from netstack3/core/tcp/src/socket/demux.rs.
use std::net::SocketAddrV4;
use std::num::NonZeroU16;

use net_types::ip::Ipv4Addr;
use netstack3_base::{Control, Payload, Segment, VerifiedTcpSegment};
use packet::{
    InnerPacketBuilder, NestablePacketBuilder, NestableSerializer, NoOpSerializationContext,
    ParsablePacket, Serializer,
};
use packet_formats::ip::{FragmentOffset, IpProto, Ipv4Proto};
use packet_formats::ipv4::{Ipv4Header, Ipv4Packet, Ipv4PacketBuilder};
use packet_formats::tcp::{
    TcpParseArgs, TcpSegment, TcpSegmentBuilder, TcpSegmentBuilderWithOptions,
};

const TCP: Ipv4Proto = Ipv4Proto::Proto(IpProto::Tcp);

type Address = (Ipv4Addr, NonZeroU16);

#[derive(Clone, Copy)]
pub(super) struct Wire(Address, Address, u16);

impl Wire {
    pub fn new(local: SocketAddrV4, peer: SocketAddrV4, mtu: u16) -> Option<Self> {
        fn address(a: SocketAddrV4) -> Option<Address> {
            Some((Ipv4Addr::new(a.ip().octets()), NonZeroU16::new(a.port())?))
        }
        Some(Self(address(local)?, address(peer)?, mtu))
    }

    pub fn encode<P: Payload + InnerPacketBuilder>(self, segment: Segment<P>) -> Option<Vec<u8>> {
        let Self((src, sp), (dst, dp), _) = self;
        let (h, data) = segment.into_parts();
        let (seq, ack) = (h.seq.into(), h.ack.map(Into::into));
        let mut tcp = TcpSegmentBuilder::new(src, dst, sp, dp, seq, ack, h.wnd.into());
        tcp.psh(h.push);
        match h.control {
            Some(Control::SYN) => tcp.syn(true),
            Some(Control::FIN) => tcp.fin(true),
            Some(Control::RST) => tcp.rst(true),
            None => {}
        }
        Some(
            TcpSegmentBuilderWithOptions::new(tcp, h.options.builder())
                .ok()?
                .wrap_body(data.into_serializer())
                .wrap_in(Ipv4PacketBuilder::new(src, dst, 64, TCP))
                .serialize_vec_outer_no_reuse(&mut NoOpSerializationContext)
                .ok()?
                .into_inner(),
        )
    }

    pub fn decode(self, mut bytes: &[u8]) -> Option<VerifiedTcpSegment<'_>> {
        let Self((dst, dp), (src, sp), mtu) = self;
        if bytes.len() > usize::from(mtu) || bytes.len() < 40 || bytes[0] >> 4 != 4 {
            return None;
        }
        let ip = Ipv4Packet::parse(&mut bytes, ()).ok()?;
        if ip.src_ip() != src
            || ip.dst_ip() != dst
            || ip.proto() != TCP
            || ip.mf_flag()
            || ip.fragment_offset() != FragmentOffset::ZERO
        {
            return None;
        }
        // The IPv4 parser leaves just the payload in the slice, excluding padding.
        let tcp = TcpSegment::parse(&mut bytes, TcpParseArgs::new(src, dst)).ok()?;
        if tcp.src_port() != sp || tcp.dst_port() != dp {
            return None;
        }
        VerifiedTcpSegment::try_from(tcp).ok()
    }
}
