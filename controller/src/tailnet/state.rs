//! One owner applies committed changes, even when the reply can no longer be delivered.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;

use futures_util::stream::{FuturesUnordered, StreamExt};
use sqlx::PgPool;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info};

use super::keys::MachineKey;
use super::messages::RegisterRequest;
use super::store::{self, Device, Registration, StoreError};

#[derive(Clone)]
pub(super) struct Tailnet(mpsc::Sender<Join>);

pub(super) enum Answer {
    Registered(String),
    LoggedOut,
    MissingKey,
    Refused,
    NotFound,
    Invalid,
    Busy,
    Failed,
}

struct Join {
    machine: MachineKey,
    cap: u16,
    req: RegisterRequest,
    logout: bool,
    reply: oneshot::Sender<Answer>,
}

impl Tailnet {
    pub async fn start(pool: PgPool) -> Result<Self, StoreError> {
        let nodes = store::load_nodes(&pool)
            .await?
            .into_iter()
            .map(|n| (n.id, n))
            .collect();
        Ok(Self::spawn(pool, nodes).0)
    }

    pub(super) fn spawn(
        pool: PgPool,
        nodes: BTreeMap<i64, Device>,
    ) -> (Self, tokio::task::JoinHandle<BTreeMap<i64, Device>>) {
        let (tx, rx) = mpsc::channel(128);
        (Self(tx), tokio::spawn(run(pool, rx, nodes)))
    }

    pub async fn register(&self, machine: MachineKey, cap: u16, req: RegisterRequest) -> Answer {
        let logout = match &req.expiry {
            None => false,
            Some(value) if value.len() <= 64 => match OffsetDateTime::parse(value, &Rfc3339) {
                Ok(expiry) => expiry < OffsetDateTime::now_utc(),
                Err(_) => return Answer::Invalid,
            },
            Some(_) => return Answer::Invalid,
        };
        let (reply, result) = oneshot::channel();
        if self
            .0
            .try_send(Join {
                machine,
                cap,
                req,
                logout,
                reply,
            })
            .is_err()
        {
            return Answer::Busy;
        }
        result.await.unwrap_or(Answer::Failed)
    }
}

async fn save(pool: &PgPool, job: &Join) -> Result<Option<Registration>, StoreError> {
    let (result, tx) = if job.logout {
        let mut tx = pool.begin().await?;
        let id = store::delete_node(&mut *tx, job.machine, job.req.node_key).await?;
        (
            id.map_or(Registration::WrongMachine, Registration::LoggedOut),
            tx,
        )
    } else {
        store::prepare_registration(pool, job.machine, job.cap, &job.req).await?
    };
    // After this point only the registry can cancel COMMIT, never the socket.
    if job.reply.is_closed() {
        return Ok(None);
    }
    tx.commit().await?;
    Ok(Some(result))
}

async fn run(
    pool: PgPool,
    mut joins: mpsc::Receiver<Join>,
    mut nodes: BTreeMap<i64, Device>,
) -> BTreeMap<i64, Device> {
    use Registration::*;
    let mut counts = HashMap::new();
    let mut busy = HashSet::new();
    let mut writes = FuturesUnordered::new();
    let mut closed = false;
    loop {
        tokio::select! {
            job = joins.recv(), if !closed => {
                let Some(job) = job else { closed = true; continue };
                if job.reply.is_closed() { continue; }
                // Do not let two commits from the same machine reach us out of order.
                if busy.len() >= 64 || !busy.insert(job.machine) {
                    let _ = job.reply.send(Answer::Busy);
                    continue;
                }
                let pool = &pool;
                writes.push(async move {
                    let result = save(pool, &job).await;
                    (job, result)
                });
            }
            Some((job, result)) = writes.next() => {
                busy.remove(&job.machine);
                let answer = match result {
                    Ok(None) => continue,
                    Ok(Some(LoggedOut(id))) => {
                        nodes.remove(&id);
                        info!(node_id = id, "Logged out tailnet node");
                        Answer::LoggedOut
                    }
                    Ok(Some(Refused)) if job.req.auth.is_none() => Answer::MissingKey,
                    Ok(Some(Refused)) => Answer::Refused,
                    Ok(Some(WrongMachine)) => Answer::NotFound,
                    Ok(Some(Known(node) | Renewed(node))) => {
                        let user = node.user_name.clone();
                        nodes.insert(node.id, node);
                        Answer::Registered(user)
                    }
                    Ok(Some(Created(node, key))) => {
                        if let Some(key) = key {
                            let count = counts.entry(key).or_insert(0u64);
                            *count += 1;
                            info!(node_id = node.id, count = *count, "Registered tailnet node with reusable key");
                        } else {
                            info!(node_id = node.id, "Registered tailnet node with single-use key");
                        }
                        let user = node.user_name.clone();
                        nodes.insert(node.id, node);
                        Answer::Registered(user)
                    }
                    Err(StoreError::InvalidHost) => Answer::Invalid,
                    Err(e) => {
                        // Display omits PostgreSQL's DETAIL, which can contain a whole row.
                        error!(error = %e, cause = e.source(), "Could not store tailnet registration");
                        Answer::Failed
                    }
                };
                let _ = job.reply.send(answer);
            }
            else => break,
        }
    }
    nodes
}

#[cfg(all(test, feature = "postgres-tests"))]
mod tests {
    use super::super::keys::NodeKey;
    use super::super::store::KeyOptions;
    use super::*;

    fn request(node: u8, key: &str, expiry: Option<&str>) -> RegisterRequest {
        serde_json::from_value(serde_json::json!({
            "NodeKey": NodeKey([node; 32]), "Auth":{"AuthKey":key}, "Expiry":expiry,
            "Hostinfo":{"Hostname":"host"}
        }))
        .unwrap()
    }

    #[sqlx::test]
    async fn logout_precedes_keys_and_uses_the_client_time_zone(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        store::create_tables(&pool).await?;
        let actor = Tailnet::start(pool.clone()).await?;
        let owner = MachineKey([1; 32]);
        let other = MachineKey([2; 32]);
        let key = store::create_key(&pool, KeyOptions::new("alice"))
            .await?
            .into_string();
        let logout = Some("1969-12-31T19:02:03-05:00");
        assert!(matches!(
            actor.register(owner, 148, request(1, &key, logout)).await,
            Answer::NotFound
        ));
        assert!(matches!(
            actor.register(owner, 148, request(1, &key, None)).await,
            Answer::Registered(_)
        ));
        assert!(matches!(
            actor.register(other, 148, request(1, &key, logout)).await,
            Answer::NotFound
        ));
        assert!(matches!(
            actor
                .register(owner, 148, request(1, &key, Some("bogus")))
                .await,
            Answer::Invalid
        ));
        assert_eq!(store::load_nodes(&pool).await?.len(), 1);
        assert!(matches!(
            actor.register(owner, 148, request(1, &key, logout)).await,
            Answer::LoggedOut
        ));
        assert!(store::load_nodes(&pool).await?.is_empty());
        Ok(())
    }

    #[sqlx::test]
    async fn logs_owner_mismatches_and_counts_new_nodes_per_reusable_key(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        use tracing::instrument::WithSubscriber;
        store::create_tables(&pool).await?;
        let mut options = KeyOptions::new("al\u{202e}ice");
        options.reusable = true;
        let a = store::create_key(&pool, options).await?.into_string();
        let b = store::create_key(&pool, KeyOptions::new("bob"))
            .await?
            .into_string();
        let (send, rx) = mpsc::channel(4);
        let (read, write) = std::io::pipe()?;
        let log = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || write.try_clone().unwrap())
            .finish();
        let task = tokio::spawn(run(pool.clone(), rx, Default::default()).with_subscriber(log));
        let actor = Tailnet(send);
        for (n, key) in [(1, &a), (1, &b), (2, &a), (3, &b), (3, &b)] {
            let Answer::Registered(user) = actor
                .register(MachineKey([n; 32]), 148, request(n, key, None))
                .await
            else {
                panic!()
            };
            assert_eq!(user, if n == 3 { "bob" } else { "al\u{202e}ice" });
        }
        // PostgreSQL's DETAIL includes the rejected row, including the wire keys.
        sqlx::query("ALTER TABLE tailnet_nodes ADD CONSTRAINT reject_new CHECK (id < 4)")
            .execute(&pool)
            .await?;
        assert!(matches!(
            actor
                .register(MachineKey([4; 32]), 148, request(5, &a, None))
                .await,
            Answer::Failed
        ));
        store::drop_tables(&pool).await?;
        assert!(matches!(
            actor
                .register(MachineKey([6; 32]), 148, request(6, &a, None))
                .await,
            Answer::Failed
        ));
        drop(actor);
        task.await?;
        let text = std::io::read_to_string(read)?;
        assert!(!text.contains(['\u{202e}']) && !text.contains(&a) && !text.contains(&b));
        assert!(!text.contains(&"04".repeat(32)) && !text.contains(&"05".repeat(32)));
        assert!(
            text.lines()
                .any(|line| line.contains("ERROR") && line.contains("reject_new"))
        );
        assert!(text.lines().any(|line| line.contains("ERROR")
            && line.contains("tailnet_nodes")
            && line.contains("does not exist")));
        let single = text
            .lines()
            .filter(|line| line.contains("single-use"))
            .collect::<Vec<_>>();
        assert_eq!(single.len(), 1);
        assert!(single[0].contains("node_id=3"));
        assert!(text.lines().any(|line| line.contains("WARN")
            && line.contains("bob")
            && line.contains("al\\u{202e}ice")
            && line.contains("node_id=1")));
        for n in 1..=2 {
            assert!(
                text.lines()
                    .any(|line| line.contains(&format!("node_id={n}"))
                        && line.contains(&format!("count={n}")))
            );
        }
        Ok(())
    }
}
