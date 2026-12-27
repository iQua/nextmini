// Copyright 2025 The Fuchsia Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

//! Facilities for tracking the counts of various TCP events.

use netstack3_base::{
    Counter, CounterContext, Inspectable, Inspector, InspectorExt as _, ResourceCounterContext,
    WeakDeviceIdentifier,
};

/// The IP agnostic version of [`TcpCountersWithSocket`].
///
/// The counter type `C` is generic to facilitate testing.
// TODO(https://fxbug.dev/42052878): Add counters for SYN cookies.
#[derive(Default, Debug)]
#[cfg_attr(
    any(test, feature = "testutils"),
    derive(PartialEq, netstack3_macros::CounterCollection)
)]
pub struct TcpCountersWithSocketInner<C = Counter> {
    /// Count of received TCP segments that were successfully dispatched to a
    /// socket.
    pub received_segments_dispatched: C,
    /// Count of received TCP segments that were dropped because the listener
    /// queue was full.
    pub listener_queue_overflow: C,
    /// Count of TCP segments that failed to send.
    pub segment_send_errors: C,
    /// Count of TCP segments that were sent.
    pub segments_sent: C,
    /// Count of passive open attempts that failed because the stack doesn't
    /// have route to the peer.
    pub passive_open_no_route_errors: C,
    /// Count of passive connections that have been opened.
    pub passive_connection_openings: C,
    /// Count of active open attempts that have failed because the stack doesn't
    /// have a route to the peer.
    pub active_open_no_route_errors: C,
    /// Count of active connections that have been opened.
    pub active_connection_openings: C,
    /// Count of all failed connection attempts, including both passive and
    /// active opens.
    pub failed_connection_attempts: C,
    /// Count of port reservation attempts that failed.
    pub failed_port_reservations: C,
    /// Count of received segments with the RST flag set.
    pub resets_received: C,
    /// Count of sent segments with the RST flag set.
    pub resets_sent: C,
    /// Count of received segments with the SYN flag set.
    pub syns_received: C,
    /// Count of sent segments with the SYN flag set.
    pub syns_sent: C,
    /// Count of received segments with the FIN flag set.
    pub fins_received: C,
    /// Count of sent segments with the FIN flag set.
    pub fins_sent: C,
    /// Count of retransmission timeouts.
    pub timeouts: C,
    /// Count of retransmissions of segments.
    pub retransmits: C,
    /// Count of retransmissions of segments while in slow start.
    pub slow_start_retransmits: C,
    /// Count of retransmissions of segments while in fast recovery.
    pub fast_retransmits: C,
    /// Count of retransmissions of segments while in SACK recovery.
    pub sack_retransmits: C,
    /// Count of times fast recovery was initiated to recover from packet loss.
    pub fast_recovery: C,
    /// Count of times SACK recovery was initiated to recover from packet loss.
    pub sack_recovery: C,
    /// Count of times an established TCP connection transitioned to CLOSED.
    pub established_closed: C,
    /// Count of times an established TCP connection transitioned to CLOSED due
    /// to a RST segment.
    pub established_resets: C,
    /// Count of times an established TCP connection transitioned to CLOSED due
    /// to a timeout (e.g. a keep-alive or retransmit timeout).
    pub established_timedout: C,
    /// Count of times loss recovery completes successfully.
    pub loss_recovered: C,
    /// Count of times duplicate ACKs were received.
    pub dup_acks: C,
}

/// Holds references to the stack-wide and per-socket counters.
///
/// This is used to easily increment both counters in contexts that don't have
/// access to `ResourceCounterContext`. This is currently used by the TCP state
/// machine, which does not operate on a core context so that it can remain
/// IP agnostic (and thus avoid duplicate code generation).
pub(crate) struct TcpCountersRefs<'a> {
    pub(crate) stack_wide: &'a TcpCountersWithSocketInner,
    pub(crate) per_socket: &'a TcpCountersWithSocketInner,
}

impl<'a> TcpCountersRefs<'a> {
    pub(crate) fn increment<F: Fn(&TcpCountersWithSocketInner<Counter>) -> &Counter>(&self, cb: F) {
        let Self { stack_wide, per_socket } = self;
        cb(stack_wide).increment();
        cb(per_socket).increment();
    }
}
