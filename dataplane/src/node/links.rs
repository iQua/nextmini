//! One task hands every TCP and QUIC link of the node to the processor workers, whichever side
//! dialed it. Two tasks could reach two workers in opposite orders, and then each worker would
//! end the link that the other one sends on. WireGuard links come from one task already.
use std::io;

use ahash::AHashMap;
use tokio::sync::{mpsc, oneshot};

use super::NodeId;
use super::processor::ProcessorHandle;
use super::scheduler::sched::{LinkSender, SchedulerHandle};

#[derive(Clone, Debug)]
pub(super) struct Links(mpsc::UnboundedSender<Request>);

#[derive(Debug)]
enum Request {
    /// The workers come with the request. Holding them here would keep them alive for ever.
    Add(
        Box<ProcessorHandle>,
        NodeId,
        SchedulerHandle,
        Rule,
        Answer<bool>,
    ),
    Newest(NodeId, Answer<Option<LinkSender>>),
}

type Answer<T> = oneshot::Sender<T>;

#[derive(Debug)]
pub(crate) enum Rule {
    Replace,
    /// Leaves the present link if it works and is another one than this.
    UnlessNewerThan(Option<LinkSender>),
}

impl Links {
    pub(super) fn start() -> Self {
        let (requests, mut queue) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut newest = AHashMap::<NodeId, LinkSender>::new();
            while let Some(request) = queue.recv().await {
                match request {
                    Request::Newest(node, answer) => {
                        let link = newest.get(&node).filter(|link| !link.is_closed());
                        let _ = answer.send(link.cloned());
                    }
                    Request::Add(workers, node, link, rule, added) => {
                        if let Rule::UnlessNewerThan(known) = rule
                            && let Some(present) = newest.get(&node).filter(|l| !l.is_closed())
                            && known.is_none_or(|known| !known.same_channel(present))
                        {
                            let _ = added.send(false);
                            continue;
                        }
                        let sender = link.sender();
                        // Without an answer, the caller sees that the workers have ended.
                        if workers.add_node(node, link).is_ok() {
                            newest.insert(node, sender);
                            let _ = added.send(true);
                        }
                    }
                }
            }
        });
        Self(requests)
    }

    /// For tests without a runtime.
    #[cfg(test)]
    pub(super) fn unused() -> Self {
        Self(mpsc::unbounded_channel().0)
    }

    async fn ask<T>(&self, request: impl FnOnce(Answer<T>) -> Request) -> io::Result<T> {
        let (answer, result) = oneshot::channel();
        let _ = self.0.send(request(answer));
        result.await.map_err(|_| io::ErrorKind::BrokenPipe.into())
    }
}

impl ProcessorHandle {
    /// Returns whether the processors send on this link now.
    pub(crate) async fn add_link(
        &self,
        node: NodeId,
        link: SchedulerHandle,
        rule: Rule,
    ) -> io::Result<bool> {
        let add = |added| Request::Add(self.clone().into(), node, link, rule, added);
        self.links().ask(add).await
    }

    /// The link that the processors send on, if it still works.
    pub(crate) async fn link(&self, node: NodeId) -> io::Result<Option<LinkSender>> {
        self.links()
            .ask(|answer| Request::Newest(node, answer))
            .await
    }
}

#[cfg(test)]
mod tests {
    use tokio::task::JoinSet;

    use super::*;
    use crate::node::config::LocalConfig;
    use crate::node::processor::ProcessorMessage;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_worker_gets_the_links_of_several_tasks_in_the_same_order() {
        let mut processors = ProcessorHandle::new(LocalConfig::default());
        let mut workers = [(); 2].map(|()| processors.watch_workers());
        let mut tasks = JoinSet::new();
        for _ in 0..4 {
            let processors = processors.clone();
            tasks.spawn(async move {
                for _ in 0..500 {
                    let link = SchedulerHandle::new_for_test(mpsc::channel(1).0, false);
                    processors.add_link(2, link, Rule::Replace).await.unwrap();
                }
            });
        }
        tasks.join_all().await;
        let [first, second] = &mut workers;
        for _ in 0..2000 {
            let [
                ProcessorMessage::AddNode { scheduler: a, .. },
                ProcessorMessage::AddNode { scheduler: b, .. },
            ] = [first.try_recv().unwrap(), second.try_recv().unwrap()]
            else {
                panic!("expected only links")
            };
            assert!(a.sender().same_channel(&b.sender()));
        }
    }
}
