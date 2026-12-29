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
    #[allow(dead_code, reason = "packet session API kept for integration tests")]
    state_receiver: watch::Receiver<SessionState>,
    // abort remains part of the public session API can be called
    #[allow(dead_code)]
    abort_handle: SessionAbortHandle,
}

#[allow(dead_code, reason = "packet session API kept for integration tests")]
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

    #[allow(dead_code)]
    pub fn abort(&self) {
        self.abort_handle.abort(self.session_id);
    }
}

/// Errors returned when starting a sender or receiver session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartError {
    #[allow(dead_code, reason = "packet session API kept for integration tests")]
    RuntimeChannelClosed,
    SessionAlreadyActive {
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
    #[allow(dead_code, reason = "packet session API kept for integration tests")]
    StartSender {
        cfg: SenderRequest,
        reply: oneshot::Sender<Result<LosslessSessionHandle, StartError>>,
    },
    /// Start a receiver task for the provided session request.
    #[allow(dead_code, reason = "packet session API kept for integration tests")]
    StartReceiver {
        cfg: ReceiverRequest,
        reply: oneshot::Sender<Result<LosslessSessionHandle, StartError>>,
    },
    /// Abort and remove a running session task.
    #[allow(dead_code)]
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
    /// Report one child session exit back into the runtime actor.
    SessionExited {
        session_id: SessionId,
        outcome: Result<SessionOutcome, String>,
    },
    /// Update the sender-side topology-ready gate shared by new sessions.
    SetTopologyReady { ready: bool },
}
