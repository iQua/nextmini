//! Lightweight runtime-facing types shared across the lossless session actor.

use std::fmt::{Display, Formatter};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};

use nextmini_messages::lossless_session::{
    self, LosslessSessionBlockSymbol, LosslessSessionControl, LosslessSessionManifest,
    LosslessSessionMode, NeedReport,
};

use crate::node::packet::MAX_LOSSLESS_FRAME_SIZE;
use crate::node::session::fec_policy;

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

/// Payloads borrow the original frame. Handlers only see indices and sizes that
/// are valid for the installed manifest and the transport envelope.
pub(super) enum ValidatedFrame<'a> {
    Control(LosslessSessionControl),
    Data(u64, &'a [u8]),
    Symbol(LosslessSessionBlockSymbol, &'a [u8]),
}

impl InboundFrame {
    pub(super) fn validate(
        &self,
        manifest: Option<&LosslessSessionManifest>,
    ) -> Option<ValidatedFrame<'_>> {
        if self.bytes.len() > MAX_LOSSLESS_FRAME_SIZE {
            return None;
        }
        if let Some((_, control)) = lossless_session::decode_control(&self.bytes) {
            match &control {
                LosslessSessionControl::Manifest { manifest } => {
                    fec_policy::validate_block_size(manifest.block_size as usize, &manifest.mode)
                        .ok()?;
                    if manifest.total_bytes > isize::MAX as u64 {
                        return None;
                    }
                }
                LosslessSessionControl::Need { report, .. } => {
                    manifest?.validate_need_report(report).ok()?;
                }
                _ => {}
            }
            return Some(ValidatedFrame::Control(control));
        }
        let manifest = manifest?;
        match &manifest.mode {
            LosslessSessionMode::Plain => {
                let (_, data, payload) = lossless_session::decode_block_data(&self.bytes)?;
                manifest.validate_block_data(&data, payload.len()).ok()?;
                Some(ValidatedFrame::Data(data.block_id, payload))
            }
            LosslessSessionMode::Fec(fec) => {
                let (_, symbol, payload) = lossless_session::decode_block_symbol(&self.bytes)?;
                manifest.validate_block_symbol(&symbol).ok()?;
                let size = manifest.block_size.div_ceil(fec.symbols_per_block) as usize;
                (payload.len() == size).then_some(ValidatedFrame::Symbol(symbol, payload))
            }
        }
    }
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
    Finished(Result<SessionOutcome, String>),
}

/// abort() needs LosslessSessionHandle to talk back to the runtime.
/// Here we simply wrap the abort sender.
#[derive(Clone, Debug)]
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
#[derive(Clone, Debug)]
pub struct LosslessSessionHandle {
    session_id: SessionId,
    state_receiver: watch::Receiver<SessionState>,
    abort_handle: SessionAbortHandle,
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

    pub async fn wait(&mut self) -> SessionOutcome {
        self.wait_result().await.unwrap_or(SessionOutcome::Aborted)
    }

    /// Preserve the local cause of a failed transfer for callers that can surface it.
    pub async fn wait_result(&mut self) -> Result<SessionOutcome, String> {
        loop {
            match &*self.state_receiver.borrow() {
                SessionState::Running => {}
                SessionState::Finished(outcome) => return outcome.clone(),
            }

            if self.state_receiver.changed().await.is_err() {
                return Ok(SessionOutcome::Aborted);
            }
        }
    }

    /// Ask the runtime to abort this session; `wait` then reports `Aborted`. A TBP session tells
    /// its peers before it stops.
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
        outcome: Result<SessionOutcome, String>,
    },
    /// Open (or close) the controller topology gate (TBP senders).
    SetControllerTopologyReady { ready: bool },
    /// Open (or close) the group topology gate (ordinary senders).
    SetGroupTopologyReady { ready: bool },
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
