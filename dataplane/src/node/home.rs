//! A node's newest established QUIC socket hosts its lanes. None ends the node.
use std::io;

use nextmini_messages::Protocol;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::task::AbortOnDropHandle;

use super::config::{Feature, LocalConfig};

/// The links propose their sockets here, and the lanes hear which one is the home now.
#[derive(Clone, Debug)]
pub(super) struct Homes {
    proposals: mpsc::UnboundedSender<Option<Home>>,
    changes: Changes,
}
pub(super) type Changes = watch::Receiver<Option<Home>>;

#[derive(Clone, Debug)]
pub(crate) struct Home {
    pub(super) runtime: Handle,
    // A runtime handle alone does not keep its thread alive.
    pub(super) alive: Option<mpsc::Sender<()>>,
}

/// Ends a socket's thread together with the runtime that started it. That runtime
/// waits for the thread, so the node's ports are free once its shutdown returns.
/// Start threads only from the node's runtime, because another socket's can end early.
struct Owner(Option<(mpsc::Sender<()>, std::thread::JoinHandle<()>)>);

impl Drop for Owner {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.0.take() {
            drop(stop);
            let _ = thread.join();
        }
    }
}

pub(super) fn channel(config: &LocalConfig) -> Option<Homes> {
    (cfg!(target_os = "linux")
        && config.protocol == Protocol::Quic
        && !(config.feature == Feature::Concurrent && config.enforce_tcp_order))
        .then(Homes::start)
}

impl Homes {
    fn start() -> Self {
        let (proposals, mut received) = mpsc::unbounded_channel::<Option<Home>>();
        let home = Home::workers();
        let mut current = home.runtime.id();
        let (publish, changes) = watch::channel(Some(home));
        // This task alone decides. It ends with the node, so a late handshake cannot restart it.
        tokio::spawn(async move {
            while let Some(Some(home)) = received.recv().await {
                // Accepted links share a socket.
                if home.runtime.id() != current {
                    current = home.runtime.id();
                    publish.send_replace(Some(home));
                }
            }
            publish.send_replace(None);
        });
        Self { proposals, changes }
    }

    /// Hears of every change from now on.
    pub(super) fn subscribe(&self) -> Changes {
        let mut changes = self.changes.clone();
        changes.mark_unchanged();
        changes
    }

    /// Ends all threads that follow the home.
    pub(super) fn end(&self) {
        let _ = self.proposals.send(None);
    }
}

impl Home {
    /// The runtime that runs this call.
    pub(super) fn workers() -> Self {
        Self {
            runtime: Handle::current(),
            alive: None,
        }
    }

    pub(super) fn start(name: &str, mut changes: Changes) -> io::Result<Self> {
        Self::start_until(name, async move {
            let _ = changes.wait_for(Option::is_none).await;
        })
    }

    /// A flow socket lives with its handles and never hosts packet lanes.
    pub(super) fn flow() -> io::Result<Self> {
        Self::start_until("quic-flow", std::future::pending())
    }

    pub(super) fn start_until(
        name: &str,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> io::Result<Self> {
        let (alive, mut done) = mpsc::channel(1);
        // Start the thread first. A spawn failure must not drop a runtime inside Tokio.
        let (start, ready) = oneshot::channel::<Runtime>();
        let (stop, mut stopped) = mpsc::channel(1);
        let thread = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                if let Ok(runtime) = ready.blocking_recv() {
                    runtime.block_on(async {
                        tokio::select! {
                            _ = done.recv() => {}
                            _ = stopped.recv() => {}
                            _ = shutdown => {}
                        }
                    });
                }
            })?;
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let handle = runtime.handle().clone();
        start.send(runtime).map_err(|rt| {
            rt.shutdown_background();
            io::Error::other("Thread exited before startup")
        })?;
        let mut owner = Owner(Some((stop, thread)));
        tokio::spawn(async move {
            if let Some((stop, _)) = &owner.0 {
                stop.closed().await;
            }
            // The thread has ended by itself. Don't wait for it here.
            drop(owner.0.take());
        });
        Ok(Self {
            runtime: handle,
            alive: Some(alive),
        })
    }

    pub(super) fn established(&self, homes: &Homes) {
        let _ = homes.proposals.send(Some(self.clone()));
    }

    pub(super) fn spawn(self, task: impl Future<Output = ()> + Send + 'static) -> JoinHandle<()> {
        self.runtime.spawn(async move {
            let _alive = self.alive;
            task.await;
        })
    }
}

/// Runs a listener that serves no packet links on a thread of its own. Dropping the future ends
/// the thread, and with it all connections that the listener has accepted.
pub(super) async fn listen<T: Send + 'static>(
    listener: impl Future<Output = T> + Send + 'static,
) -> io::Result<T> {
    let home = Home::flow()?;
    let task = home.runtime.spawn(listener);
    AbortOnDropHandle::new(task).await.map_err(io::Error::other)
}

pub(super) async fn on_socket<T: Send + 'static, F>(
    homes: Option<&Homes>,
    start: impl FnOnce(Option<Home>) -> F,
) -> io::Result<T>
where
    F: Future<Output = T> + Send + 'static,
{
    let Some(homes) = homes else {
        return Ok(start(None).await);
    };
    let socket = Home::start("quic", homes.subscribe())?;
    let task = socket.runtime.spawn(start(Some(socket.clone())));
    AbortOnDropHandle::new(task).await.map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stopped_runtime_ends_its_socket_threads_and_frees_their_ports() {
        let node = Runtime::new().unwrap();
        let (addr, home) = node.block_on(async {
            let home = Home::flow().unwrap();
            let bind = async { tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap() };
            let socket = home.runtime.spawn(bind).await.unwrap();
            let addr = socket.local_addr().unwrap();
            // Like a flow on a dialled link, the task keeps its own thread alive.
            home.clone().spawn(async move {
                let _socket = socket;
                std::future::pending().await
            });
            (addr, home)
        });
        node.shutdown_timeout(std::time::Duration::from_secs(5));
        std::net::UdpSocket::bind(addr).unwrap();
        drop(home);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nothing_starts_again_after_the_end_however_many_links_come_up() {
        let limit = std::time::Duration::from_secs(20);
        for _ in 0..20 {
            let homes = Homes::start();
            let mut changes = homes.subscribe();
            let mut links = tokio::task::JoinSet::new();
            for link in 0..12 {
                let homes = homes.clone();
                let socket = Home::start("quic", homes.subscribe()).unwrap();
                links.spawn(async move {
                    socket.established(&homes);
                    if link == 5 {
                        homes.end();
                    }
                    socket.established(&homes);
                });
            }
            let watched = async {
                let _ = changes.wait_for(Option::is_none).await.unwrap();
                links.join_all().await;
                // The owner is gone, so nobody can publish any more.
                assert!(changes.changed().await.is_err());
                assert!(changes.borrow().is_none());
                let late = Home::start("quic", homes.subscribe()).unwrap();
                let task = late.runtime.spawn(std::future::pending::<()>());
                late.established(&homes);
                assert!(task.await.unwrap_err().is_cancelled());
            };
            tokio::time::timeout(limit, watched).await.unwrap();
        }
    }

    #[tokio::test]
    async fn only_another_socket_moves_the_lanes() {
        let homes = Homes::start();
        let mut changes = homes.subscribe();
        let sockets = [(); 2].map(|_| Home::start("quic", homes.subscribe()).unwrap());
        for (socket, moves) in [(0, true), (0, false), (1, true), (0, true)] {
            sockets[socket].established(&homes);
            // The owner handles this on the only thread while the test yields.
            tokio::task::yield_now().await;
            assert_eq!(changes.has_changed().unwrap(), moves);
            let home = changes.borrow_and_update().clone().unwrap();
            assert_eq!(home.runtime.id(), sockets[socket].runtime.id());
        }
    }

    #[tokio::test]
    async fn linux_quic_moves_workers_without_a_reorder_buffer_in_both_deployments() {
        let mut config = LocalConfig::default();
        assert!(channel(&config).is_none());
        config.protocol = Protocol::Quic;
        assert_eq!(channel(&config).is_some(), cfg!(target_os = "linux"));
        config.n_nodes = 2;
        assert_eq!(channel(&config).is_some(), cfg!(target_os = "linux"));
        config.n_nodes = 1;
        config.feature = Feature::Concurrent;
        config.enforce_tcp_order = true;
        assert!(channel(&config).is_none());
        config.enforce_tcp_order = false;
        assert_eq!(channel(&config).is_some(), cfg!(target_os = "linux"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_panicking_dial_fails_without_moving_the_lanes() {
        let config = LocalConfig {
            protocol: Protocol::Quic,
            ..Default::default()
        };
        let homes = channel(&config).unwrap();
        let before = homes.subscribe();
        let result = on_socket(Some(&homes), |_| async { panic!("dial failed") }).await;
        assert!(result.is_err());
        assert!(!before.has_changed().unwrap());
    }
}
