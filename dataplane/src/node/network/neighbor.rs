//! One task for each neighbor that the controller told this node to dial keeps the two connected.
use std::io;

use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tokio::time::{Duration, Instant, sleep, timeout};
use tokio_util::task::AbortOnDropHandle;
use tracing::{info, warn};

use crate::node::NodeId;
use crate::node::config::LocalConfig;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::LinkSender;

const RETRY: Duration = Duration::from_secs(1);
const LOG_INTERVAL: Duration = Duration::from_secs(60);
/// A peer that refuses our hello ends every link at once. Dial it less and less often.
const SHORT_LIFE: Duration = Duration::from_secs(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

pub(crate) struct Neighbor {
    pub(crate) config: LocalConfig,
    pub(crate) id: NodeId,
    pub(crate) address: String,
    pub(crate) processors: ProcessorHandle,
    pub(crate) reporter: ControllerReporterHandle,
}

impl Neighbor {
    /// The receiver hears of the first link. With a new address, the present link leads to a
    /// process that is gone, even if it still looks alive.
    pub(crate) fn keep(self, moved: bool) -> (AbortOnDropHandle<()>, oneshot::Receiver<()>) {
        let (up, connected) = oneshot::channel();
        let task = tokio::spawn(async move {
            // It ends with the processors, or with an address that cannot work.
            let _ = self.run(moved, up).await;
        });
        (AbortOnDropHandle::new(task), connected)
    }

    /// The link that the processors send on, whichever side dialed it.
    async fn link(&self) -> io::Result<Option<LinkSender>> {
        let link = self.processors.link(self.id).await?;
        Ok(link.filter(|link| !link.is_closed()))
    }

    async fn dial(&self) -> io::Result<(LinkSender, AbortHandle)> {
        let before = self.link().await?;
        let (scheduler, task) = NetworkInterfaceHandle::connect(
            self.config.clone(),
            self.id,
            self.address.clone(),
            self.processors.clone(),
            self.reporter.clone(),
        )
        .await?;
        let link = scheduler.sender();
        let arrived = self.link().await?.is_some_and(|link| {
            before
                .as_ref()
                .is_none_or(|before| !before.same_channel(&link))
        });
        if arrived && self.config.node_id < self.id {
            task.abort();
        } else {
            self.processors.add_node(self.id, scheduler)?;
        }
        Ok((link, task))
    }

    async fn run(self, mut moved: bool, up: oneshot::Sender<()>) -> io::Result<()> {
        let (node_id, peer) = (self.config.node_id, self.id);
        let mut up = Some(up);
        let mut own: Option<(LinkSender, AbortHandle)> = None;
        let (mut ended, mut pause) = (false, RETRY);
        let mut logged: Option<Instant> = None;
        loop {
            let link = self.link().await?;
            // The peer's link has replaced ours, and ours still works. If the peer dialed at the
            // same time, it can have replaced its own link by ours. Then each node sends on
            // another link, and if both gave way, nobody would dial again. So the node with the
            // higher number dials once more, which replaces both, and the other one gives way.
            let crossed = link.as_ref().zip(own.as_ref());
            let crossed = crossed.is_some_and(|(link, (mine, task))| {
                !task.is_finished() && !link.same_channel(mine)
            });
            match link {
                Some(link) if !moved && !(crossed && node_id > peer) => {
                    if let Some(up) = up.take() {
                        let _ = up.send(());
                    }
                    let start = Instant::now();
                    if crossed && let Some((_, task)) = own.take() {
                        // The peer may send on ours until it has dialed again.
                        let _ = timeout(2 * RETRY, link.closed()).await;
                        task.abort();
                    }
                    link.closed().await;
                    if start.elapsed() >= SHORT_LIFE {
                        pause = RETRY;
                    }
                    ended = true;
                    continue;
                }
                None if ended => {
                    info!(
                        node_id,
                        peer,
                        ?pause,
                        "Lost the link to a neighbor, dialing again"
                    );
                    sleep(pause).await;
                    pause = (2 * pause).min(LONGEST_PAUSE);
                    ended = false;
                    continue;
                }
                _ => {}
            }
            match self.dial().await {
                Ok(link) => {
                    if let Some((_, replaced)) = own.replace(link) {
                        replaced.abort();
                    }
                    (moved, logged) = (false, None);
                }
                Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                    warn!(node_id, peer, address = %self.address, %error, "Cannot use the address of a neighbor");
                    return Err(error);
                }
                Err(error) => {
                    if logged.is_none_or(|last| last.elapsed() >= LOG_INTERVAL) {
                        warn!(node_id, peer, address = %self.address, %error, "Cannot dial a neighbor, trying again every second");
                        logged = Some(Instant::now());
                    }
                    sleep(RETRY).await;
                }
            }
        }
    }
}
