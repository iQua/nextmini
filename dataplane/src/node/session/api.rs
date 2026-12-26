//! Lightweight runtime-facing types shared across the lossless session actor.

use std::fmt::{Display, Formatter};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};

use nextmini_messages::lossless_session::NeedReport;

use crate::node::session::runtime::{
    PreflightError, ReceiverRequest, SenderRequest, TransportRoute,
};

/// Opaque identifier used to route lossless session control and data frames.
pub type SessionId = u64;

/// Bit set in every multicast and unicast-flow session id derived from application fields.
#[cfg_attr(not(feature = "python-extension"), allow(dead_code))]
const DERIVED_SESSION_ID_BIT: u64 = 0x8000_0000_0000_0000;

/// SplitMix64 finalizer (a bijection on `u64`).
#[cfg_attr(not(feature = "python-extension"), allow(dead_code))]
const fn splitmix64(value: u64) -> u64 {
    let mut z = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Session id of transfer `epoch` from `source_node_id` to `group_id`, computed identically by
/// the source and every receiver so they meet without a handshake.
///
/// Session ids are single-use: a TBP session tombstones its id on every overlay node when it
/// ends, so every transfer between the same group and source needs a new `epoch` (an attempt
/// counter). The mix is a fixed-seed SplitMix64 chain (stable across builds and platforms);
/// bit 63 is always set.
#[cfg_attr(not(feature = "python-extension"), allow(dead_code))]
pub fn deterministic_multicast_session_id(
    group_id: u64,
    source_node_id: usize,
    epoch: u64,
) -> SessionId {
    const SEED: u64 = 0x6E65_7874_6D69_6E69; // "nextmini"
    let mut mixed = splitmix64(SEED ^ group_id);
    mixed = splitmix64(mixed ^ source_node_id as u64);
    mixed = splitmix64(mixed ^ epoch);
    mixed | DERIVED_SESSION_ID_BIT
}

pub use crate::node::session::runtime::LosslessRuntimeHandle;

/// Metadata and payload extracted from inbound lossless frames.
#[derive(Clone, Debug)]
pub struct InboundFrame {
    /// Raw session frame bytes.
    pub bytes: Bytes,
    /// Optional peer identity derived from the lower transport path.
    pub peer_id: Option<usize>,
}

/// Final outcome reported by a completed lossless session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionOutcome {
    Completed,
    Aborted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SessionState {
    Running,
    Finished(SessionOutcome),
}

/// abort() needs LosslessSessionHandle to talk back to the runtime.
/// Here we simply wrap the abort sender.
#[derive(Debug)]
struct SessionAbortHandle {
    sender: mpsc::Sender<LosslessRuntimeMessage>,
}

impl SessionAbortHandle {
    fn new(sender: mpsc::Sender<LosslessRuntimeMessage>) -> Self {
        Self { sender }
    }

    fn abort(&self, session_id: SessionId) {
        let sender = self.sender.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = sender
                    .send(LosslessRuntimeMessage::Abort { session_id })
                    .await;
            });
        } else {
            let _ = sender.try_send(LosslessRuntimeMessage::Abort { session_id });
        }
    }
}

/// Public handle for one started lossless session.
#[derive(Debug)]
pub struct LosslessSessionHandle {
    session_id: SessionId,
    state_receiver: watch::Receiver<SessionState>,
    abort_handle: SessionAbortHandle,
}

/// Aborts the session when dropped unless [`Self::disarm`] was called first (cancel safety for
/// callers whose wait future may be dropped, e.g. a cancelled asyncio task).
#[derive(Debug)]
pub struct AbortOnDrop {
    session_id: SessionId,
    abort_handle: Option<SessionAbortHandle>,
}

impl AbortOnDrop {
    /// Keep the session running when this guard drops.
    // used by the Python bindings; the dataplane binary never disarms a guard
    #[allow(dead_code)]
    pub fn disarm(&mut self) {
        self.abort_handle = None;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.abort_handle.take() {
            handle.abort(self.session_id);
        }
    }
}

impl LosslessSessionHandle {
    pub(super) fn new(
        session_id: SessionId,
        state_receiver: watch::Receiver<SessionState>,
        abort_sender: mpsc::Sender<LosslessRuntimeMessage>,
    ) -> Self {
        Self {
            session_id,
            state_receiver,
            abort_handle: SessionAbortHandle::new(abort_sender),
        }
    }

    pub fn id(&self) -> SessionId {
        self.session_id
    }

    /// Guard that aborts this session if it is dropped while still armed.
    // used by the Python bindings; the dataplane binary never aborts a session
    #[allow(dead_code)]
    pub fn abort_on_drop(&self) -> AbortOnDrop {
        AbortOnDrop {
            session_id: self.session_id,
            abort_handle: Some(SessionAbortHandle::new(self.abort_handle.sender.clone())),
        }
    }

    pub async fn wait(&mut self) -> SessionOutcome {
        loop {
            match &*self.state_receiver.borrow() {
                SessionState::Running => {}
                SessionState::Finished(outcome) => return outcome.clone(),
            }

            if self.state_receiver.changed().await.is_err() {
                return SessionOutcome::Aborted;
            }
        }
    }

    /// Ask the runtime to abort this session. The session is cancelled cooperatively (TBP
    /// sessions tell their peers) and its task is force-aborted if it is still running 250 ms
    /// later; `wait` then reports `Aborted`.
    // used by the Python bindings and tests; the dataplane binary never aborts a session
    #[allow(dead_code)]
    pub fn abort(&self) {
        self.abort_handle.abort(self.session_id);
    }
}

/// Errors returned when starting a sender or receiver session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartError {
    RuntimeChannelClosed,
    SessionAlreadyActive {
        session_id: SessionId,
    },
    /// The session was aborted recently (by its source, a peer, or locally): session ids are
    /// single-use, so a late `start_*` fails instead of waiting for a transfer that is over.
    SessionAborted {
        session_id: SessionId,
        reason: u32,
    },
    /// A TBP session with this id already ended on this node (its id is tombstoned): it can
    /// never receive a manifest or frames again.
    SessionEnded {
        session_id: SessionId,
    },
    Preflight(PreflightError),
}

impl From<PreflightError> for StartError {
    fn from(value: PreflightError) -> Self {
        Self::Preflight(value)
    }
}

impl Display for StartError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RuntimeChannelClosed => {
                write!(
                    f,
                    "lossless runtime channel closed before session start completed"
                )
            }
            Self::SessionAlreadyActive { session_id } => {
                write!(f, "session {session_id} is already active")
            }
            Self::SessionAborted { session_id, reason } => {
                write!(
                    f,
                    "session {session_id} was aborted (reason {reason:#x}); session ids are \
                     single-use, start a new transfer epoch"
                )
            }
            Self::SessionEnded { session_id } => {
                write!(
                    f,
                    "session {session_id} already ended on this node; session ids are \
                     single-use, start a new transfer epoch"
                )
            }
            Self::Preflight(err) => Display::fmt(err, f),
        }
    }
}

/// Replay state retained for receivers that completed before late duplicate
/// frames fully drained out of the runtime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CompletedReceiverReplay {
    Plain {
        round_id: u32,
        route: TransportRoute,
        report: NeedReport,
    },
    Fec {
        round_id: u32,
        route: TransportRoute,
        report: NeedReport,
    },
}

/// Messages sent to the background lossless runtime task.
pub(super) enum LosslessRuntimeMessage {
    /// Start a sender task for the provided session request.
    StartSender {
        cfg: SenderRequest,
        reply: oneshot::Sender<Result<LosslessSessionHandle, StartError>>,
    },
    /// Start a receiver task for the provided session request.
    StartReceiver {
        cfg: ReceiverRequest,
        reply: oneshot::Sender<Result<LosslessSessionHandle, StartError>>,
    },
    /// Abort and remove a running session task.
    Abort { session_id: SessionId },
    /// Deliver one decoded session frame to the matching task.
    Deliver {
        session: SessionId,
        frame: InboundFrame,
    },
    /// Register a completed receiver replay before its inbox is torn down.
    ReceiverCompleted {
        session_id: SessionId,
        replay: CompletedReceiverReplay,
        ack: oneshot::Sender<()>,
    },
    /// Report one child session exit back into the runtime actor. `entry_gen` identifies the
    /// session entry, so the exit of an aborted task never removes a newer entry with the same
    /// session id.
    SessionExited {
        session_id: SessionId,
        entry_gen: u64,
        outcome: SessionOutcome,
    },
    /// Open (or close) the controller topology gate (TBP senders).
    SetControllerTopologyReady { ready: bool },
    /// Open (or close) the legacy group topology gate (legacy senders).
    SetLegacyGroupTopologyReady { ready: bool },
    /// Report the live and recently aborted session ids (tests).
    #[cfg(test)]
    Snapshot {
        reply: oneshot::Sender<crate::node::session::runtime::RuntimeSnapshot>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multicast_session_ids_are_stable_distinct_per_epoch_and_tagged() {
        let sid = deterministic_multicast_session_id(7, 1, 0);
        assert_eq!(sid, deterministic_multicast_session_id(7, 1, 0));
        // golden value: the derivation must not change between builds or platforms
        assert_eq!(sid, 0xAB93_BA62_A09E_F8BE);
        let mut seen = std::collections::HashSet::new();
        for group in 0..8u64 {
            for source in 1..8usize {
                for epoch in 0..64u64 {
                    let sid = deterministic_multicast_session_id(group, source, epoch);
                    assert_ne!(sid & DERIVED_SESSION_ID_BIT, 0);
                    assert!(seen.insert(sid), "collision at {group}/{source}/{epoch}");
                }
            }
        }
    }
}
