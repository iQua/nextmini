//! One owner applies committed changes, even when the reply can no longer be delivered.

use std::collections::{BTreeMap, HashMap, HashSet};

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
        let (tx, rx) = mpsc::channel(128);
        tokio::spawn(run(pool, rx, nodes));
        Ok(Self(tx))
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
                    Ok(Some(Known(node) | Renewed(node) | Created(node, None))) => {
                        let user = node.user_name.clone();
                        nodes.insert(node.id, node);
                        Answer::Registered(user)
                    }
                    Ok(Some(Created(node, Some(key)))) => {
                        let count = counts.entry(key).or_insert(0u64);
                        *count += 1;
                        info!(node_id = node.id, count = *count, "Registered tailnet node with reusable key");
                        let user = node.user_name.clone();
                        nodes.insert(node.id, node);
                        Answer::Registered(user)
                    }
                    Err(StoreError::InvalidHost) => Answer::Invalid,
                    Err(e) => {
                        error!(error = %e, "Could not store tailnet registration");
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
    // Block either the INSERT or the COMMIT, and close the response channel while
    // PostgreSQL is still processing it. No scheduler timing decides the outcome.
    async fn cut(pool: PgPool, during_commit: bool) -> anyhow::Result<()> {
        store::create_tables(&pool).await?;
        let key = store::create_key(&pool, KeyOptions::new("alice"))
            .await?
            .into_string();
        sqlx::raw_sql(
            r#"
            CREATE FUNCTION wait_for_cut() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(42); RETURN NEW; END $$;
        "#,
        )
        .execute(&pool)
        .await?;
        let trigger = if during_commit {
            "CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON tailnet_nodes DEFERRABLE INITIALLY DEFERRED
             FOR EACH ROW WHEN (NEW.name = 'host') EXECUTE FUNCTION wait_for_cut()"
        } else {
            "CREATE TRIGGER hold AFTER INSERT ON tailnet_nodes
             FOR EACH ROW WHEN (NEW.name = 'host') EXECUTE FUNCTION wait_for_cut()"
        };
        sqlx::raw_sql(trigger).execute(&pool).await?;
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(42)")
            .execute(&mut *tx)
            .await?;
        let (send, rx) = mpsc::channel(4);
        let task = tokio::spawn(run(pool.clone(), rx, Default::default()));
        let actor = Tailnet(send);
        let call = tokio::spawn({
            let client = actor.clone();
            let req = request(1, &key, None);
            async move { client.register(MachineKey([1; 32]), 148, req).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objid=42
                 AND database = (SELECT oid FROM pg_database WHERE datname=current_database()))"
            ).fetch_one(&pool).await? {}
            Ok::<_, sqlx::Error>(())
        }).await??;
        let other = request(9, "wrong", None);
        assert!(matches!(
            actor.register(MachineKey([9; 32]), 148, other).await,
            Answer::Refused
        ));
        call.abort();
        assert!(call.await.is_err());
        drop(actor);
        tx.commit().await?;
        let nodes = task.await?;
        assert_eq!(nodes.len(), usize::from(during_commit));
        assert_eq!(store::load_nodes(&pool).await?.len(), nodes.len());
        let actor = Tailnet::start(pool).await?;
        let answer = actor
            .register(MachineKey([1; 32]), 148, request(2, &key, None))
            .await;
        assert!(matches!(
            (during_commit, answer),
            (true, Answer::Refused) | (false, Answer::Registered(_))
        ));
        Ok(())
    }

    #[sqlx::test]
    async fn disconnect_before_commit_preserves_the_grant(pool: PgPool) -> anyhow::Result<()> {
        cut(pool, false).await
    }

    #[sqlx::test]
    async fn disconnect_during_commit_preserves_the_node_and_spends_the_grant(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        cut(pool, true).await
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
        let task = tokio::spawn(run(pool, rx, Default::default()).with_subscriber(log));
        let actor = Tailnet(send);
        for (n, key) in [(1, &a), (1, &b), (2, &a), (3, &b)] {
            let Answer::Registered(user) = actor
                .register(MachineKey([n; 32]), 148, request(n, key, None))
                .await
            else {
                panic!()
            };
            assert_eq!(user, if n == 3 { "bob" } else { "al\u{202e}ice" });
        }
        drop(actor);
        task.await?;
        let text = std::io::read_to_string(read)?;
        assert!(!text.contains(['\u{202e}']) && !text.contains(&a) && !text.contains(&b));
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
