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
    ParseBuffer, Serializer,
};
use packet_formats::ip::{FragmentOffset, IpProto, Ipv4Proto};
use packet_formats::ipv4::{Ipv4Header, Ipv4Packet, Ipv4PacketBuilder};
use packet_formats::tcp::{
    TcpParseArgs, TcpSegment, TcpSegmentBuilder, TcpSegmentBuilderWithOptions,
};

const TCP: Ipv4Proto = Ipv4Proto::Proto(IpProto::Tcp);

#[derive(Clone, Copy)]
pub(super) struct Address(Ipv4Addr, NonZeroU16);

impl Address {
    pub fn new(addr: SocketAddrV4) -> Option<Self> {
        Some(Self(
            Ipv4Addr::new(addr.ip().octets()),
            NonZeroU16::new(addr.port())?,
        ))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Wire(pub Address, pub Address, pub u16);

impl Wire {
    pub fn encode<P: Payload + InnerPacketBuilder>(self, segment: Segment<P>) -> Option<Vec<u8>> {
        let Self(Address(src, sp), Address(dst, dp), _) = self;
        let (h, data) = segment.into_parts();
        let mut tcp = TcpSegmentBuilder::new(
            src,
            dst,
            sp,
            dp,
            h.seq.into(),
            h.ack.map(Into::into),
            h.wnd.into(),
        );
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

    pub fn decode<T>(
        self,
        mut bytes: &[u8],
        accept: impl FnOnce(Segment<&[u8]>) -> T,
    ) -> Option<T> {
        let Self(Address(dst, dp), Address(src, sp), mtu) = self;
        if bytes.len() > usize::from(mtu) || bytes.len() < 40 || bytes[0] >> 4 != 4 {
            return None;
        }
        let ip = bytes.parse::<Ipv4Packet<_>>().ok()?;
        if ip.src_ip() != src
            || ip.dst_ip() != dst
            || ip.proto() != TCP
            || ip.mf_flag()
            || ip.fragment_offset() != FragmentOffset::ZERO
        {
            return None;
        }
        let mut body = ip.body();
        let tcp = body
            .parse_with::<_, TcpSegment<_>>(TcpParseArgs::new(src, dst))
            .ok()?;
        if tcp.src_port() != sp || tcp.dst_port() != dp {
            return None;
        }
        Some(accept(Segment::from(
            &VerifiedTcpSegment::try_from(tcp).ok()?,
        )))
    }
}
