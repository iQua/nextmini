//! One owner applies committed changes, even when the reply can no longer be delivered.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::error::Error;
use std::net::IpAddr;
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use sqlx::postgres::PgListener;
use sqlx::{Executor, PgPool};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until, timeout};
use tracing::{error, info, warn};

use super::entry::Entry;
use super::keys::{MachineKey, NodeKey};
use super::map::{Deadline, Maps, StreamKey, Subscription};
use super::messages::{DerpMap, MapRequest, MapResponse, RegisterRequest};
use super::policy::Policy;
use super::store::{self, Device, LoginAttempt, Registration, ReusableKey, StoreError};

const MAX_LOGINS: usize = 4;

#[derive(Clone)]
pub(super) struct Tailnet {
    tx: mpsc::Sender<Command>,
    pub operator: Option<Operator>,
}

#[derive(Clone)]
pub(super) struct Operator {
    pub prefix: String,
    pub network: IpAddr,
    pub pool: PgPool,
}

pub(super) enum Answer {
    Registered(String),
    Link(String),
    LoggedOut,
    Expired,
    Full,
    Stream(Subscription),
    Reported,
    MissingKey,
    Refused,
    NotFound,
    Invalid,
    Busy,
    Failed,
}

enum Command {
    Request(Box<Job>),
    Verify(NodeKey, Option<MachineKey>, oneshot::Sender<bool>),
    Changes(StreamKey, Option<u64>, oneshot::Sender<(u64, MapResponse)>),
}

enum Operation {
    Register(RegisterRequest, Option<LoginAttempt>),
    Logout(NodeKey),
    Map(MapRequest),
    Expire(i64),
}

struct Job {
    machine: MachineKey,
    cap: u16,
    op: Operation,
    reply: Option<oneshot::Sender<Answer>>,
}

struct Pending {
    hash: String,
    check: Instant,
    job: Job,
}

impl Job {
    fn cancelled(&self) -> bool {
        self.reply.as_ref().is_some_and(oneshot::Sender::is_closed)
    }

    fn committed(
        self,
        change: Registration,
        maps: &mut Maps,
        counts: &mut HashMap<ReusableKey, u64>,
        waiting: &mut VecDeque<Pending>,
    ) {
        use Registration::*;
        let node = match change {
            LoggedOut(id) => {
                maps.remove(id);
                info!(node_id = id, "Removed tailnet node");
                return self.answer(Answer::LoggedOut);
            }
            Link(id) => return self.answer(Answer::Link(id)),
            Waiting(hash) => {
                // Recheck even if a notification raced the read or LISTEN was offline.
                waiting.retain(|p| !p.job.cancelled() && p.job.machine != self.machine);
                waiting.push_back(Pending {
                    hash,
                    check: Instant::now() + Duration::from_secs(10),
                    job: self,
                });
                return;
            }
            Refused if matches!(&self.op, Operation::Register(r, _) if r.auth.is_none()) => {
                return self.answer(Answer::MissingKey);
            }
            Refused => return self.answer(Answer::Refused),
            Expired => return self.answer(Answer::Expired),
            Full => return self.answer(Answer::Full),
            WrongMachine => return self.answer(Answer::NotFound),
            Known(node) | Renewed(node) => node,
            Approved(node) => {
                info!(node_id = node.id, "Approved an expired tailnet node again");
                node
            }
            Created(node, key) => {
                if let Some(key) = key {
                    let count = counts.entry(key).or_default();
                    *count += 1;
                    info!(
                        node_id = node.id,
                        count = *count,
                        "Registered tailnet node with reusable key"
                    );
                } else if matches!(self.op, Operation::Register(_, Some(_))) {
                    info!(node_id = node.id, "Operator approved tailnet registration");
                } else {
                    info!(
                        node_id = node.id,
                        "Registered tailnet node with single-use key"
                    );
                }
                node
            }
        };
        let answer = if matches!(self.op, Operation::Map(_)) {
            Answer::Reported
        } else {
            Answer::Registered(node.user_name.clone())
        };
        maps.insert(node);
        self.answer(answer);
    }

    fn answer(self, answer: Answer) {
        if let Some(reply) = self.reply {
            let _ = reply.send(answer);
        }
    }
}

impl Tailnet {
    pub async fn start(
        pool: PgPool,
        relays: DerpMap,
        policy: Option<Policy>,
        key_days: Option<i32>,
        entry: Option<Entry>,
    ) -> Result<Self, StoreError> {
        // Listen before reading so a removal cannot slip between the two.
        let listener = subscribe(&pool).await?;
        let nodes = store::load_nodes(&pool).await?;
        let mut maps = Maps::new(nodes, relays, policy);
        maps.key_days = key_days;
        if let Some(entry) = entry {
            maps.connect(entry);
        }
        Ok(Self::spawn(pool, maps, Some(listener)).0)
    }

    pub(super) fn spawn(
        pool: PgPool,
        maps: Maps,
        listener: Option<PgListener>,
    ) -> (Self, tokio::task::JoinHandle<BTreeMap<i64, Device>>) {
        let (tx, rx) = mpsc::channel(128);
        (
            Self { tx, operator: None },
            tokio::spawn(run(pool, rx, maps, listener)),
        )
    }

    pub fn is_logout(req: &RegisterRequest) -> Option<bool> {
        match &req.expiry {
            None => Some(false),
            Some(value) if value.len() <= 64 => {
                Some(OffsetDateTime::parse(value, &Rfc3339).ok()? < OffsetDateTime::now_utc())
            }
            Some(_) => None,
        }
    }

    pub async fn register(&self, machine: MachineKey, cap: u16, req: RegisterRequest) -> Answer {
        let Some(logout) = Self::is_logout(&req) else {
            return Answer::Invalid;
        };
        let op = if logout {
            Operation::Logout(req.node_key)
        } else if let Some(op) = &self.operator
            && req.auth.is_none()
        {
            let mut req = req;
            let hash = match req.followup.take().as_deref() {
                None | Some("") => None,
                Some(url) => match url.strip_prefix(&op.prefix).and_then(store::login_hash) {
                    Some(hash) => Some(hash),
                    None => return Answer::NotFound,
                },
            };
            let network = op.network;
            Operation::Register(req, Some(LoginAttempt { network, hash }))
        } else {
            Operation::Register(req, None)
        };
        self.request(machine, cap, op).await
    }

    pub async fn map(&self, machine: MachineKey, cap: u16, req: MapRequest) -> Answer {
        self.request(machine, cap, Operation::Map(req)).await
    }

    async fn request(&self, machine: MachineKey, cap: u16, op: Operation) -> Answer {
        let (reply, result) = oneshot::channel();
        let job = Job {
            machine,
            cap,
            op,
            reply: Some(reply),
        };
        if self.tx.try_send(Command::Request(Box::new(job))).is_err() {
            return Answer::Busy;
        }
        result.await.unwrap_or(Answer::Failed)
    }

    pub async fn known(&self, key: NodeKey, machine: Option<MachineKey>) -> bool {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Verify(key, machine, tx))
            .await
            .is_ok()
            && rx.await.unwrap_or(false)
    }

    pub async fn changes(&self, key: StreamKey, since: Option<u64>) -> Option<(u64, MapResponse)> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(Command::Changes(key, since, tx)).await.ok()?;
        rx.await.ok()
    }
}

async fn subscribe(pool: &PgPool) -> sqlx::Result<PgListener> {
    let mut listener = PgListener::connect_with(pool).await?;
    // Learn of an outage before the pool starts waiting for a new connection.
    listener.eager_reconnect(false);
    // The commands that change the tailnet look for this name, see `store::controller_listens`.
    let name = sqlx::query("SELECT set_config('application_name', $1, false)");
    listener.execute(name.bind(store::LISTENER)).await?;
    listener
        .listen_all([store::APPROVALS, store::REMOVALS])
        .await?;
    Ok(listener)
}

async fn next_change(
    pool: &PgPool,
    listener: Option<PgListener>,
) -> (Option<PgListener>, Option<String>) {
    if let Some(mut listener) = listener {
        let Ok(received) = timeout(Duration::from_secs(60), listener.try_recv()).await else {
            // A dead host may never close the socket. Probe the idle listener, then reload.
            let alive = timeout(Duration::from_secs(10), listener.execute("SELECT 1")).await;
            return (matches!(alive, Ok(Ok(_))).then_some(listener), None);
        };
        return match received {
            Ok(Some(n)) if n.channel() == store::APPROVALS => {
                (Some(listener), Some(n.payload().to_owned()))
            }
            Ok(Some(_)) => (Some(listener), None),
            Ok(None) => (None, None),
            Err(e) => {
                warn!(error = %e, "Lost the tailnet notification listener");
                (None, None)
            }
        };
    }
    while !pool.is_closed() {
        match subscribe(pool).await {
            Ok(listener) => return (Some(listener), None),
            Err(e) => warn!(error = %e, "Could not listen for tailnet changes"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    std::future::pending().await
}

async fn save(
    pool: &PgPool,
    job: &Job,
    key_days: Option<i32>,
    client_numbers: Option<i64>,
) -> Result<Option<Registration>, StoreError> {
    use Registration::*;
    let (mut result, mut tx) = match &job.op {
        Operation::Register(req, login) => loop {
            let (result, mut tx) =
                store::prepare_registration(pool, job.machine, job.cap, req, *login).await?;
            if let (Created(node, _), Some(numbers)) = (&result, client_numbers) {
                let (shared, others) = store::same_number(&mut tx, node.id, numbers).await?;
                if others >= numbers {
                    return Ok(Some(Full));
                }
                // The next attempt gets the next row ID. IDs never come back.
                if shared && !job.cancelled() {
                    continue;
                }
            }
            break (result, tx);
        },
        Operation::Logout(key) => {
            let mut tx = pool.begin().await?;
            let id = store::delete_node(&mut *tx, job.machine, *key).await?;
            (id.map_or(WrongMachine, LoggedOut), tx)
        }
        Operation::Expire(id) => {
            let mut tx = pool.begin().await?;
            store::delete_ephemeral(&mut *tx, &[*id]).await?;
            (LoggedOut(*id), tx)
        }
        Operation::Map(req) => {
            let updated = store::update_reported(pool, job.machine, job.cap, req).await?;
            return Ok(Some(updated.map_or(WrongMachine, Known)));
        }
    };
    if let Created(node, _) | Approved(node) = &mut result {
        *node = store::limit_key(&mut tx, node.id, key_days).await?;
    }
    // After this point only the registry can cancel COMMIT, never the socket.
    if job.cancelled() {
        return Ok(None);
    }
    tx.commit().await.map_err(StoreError::Commit)?;
    Ok(Some(result))
}

async fn reload_nodes(pool: &PgPool) -> Vec<Device> {
    loop {
        match store::load_nodes(pool).await {
            Ok(nodes) => return nodes,
            Err(e) => error!(error = %e, cause = e.source(), "Could not reload tailnet nodes"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run(
    pool: PgPool,
    mut commands: mpsc::Receiver<Command>,
    mut maps: Maps,
    listener: Option<PgListener>,
) -> BTreeMap<i64, Device> {
    let mut counts = HashMap::new();
    let mut busy = HashSet::new();
    let mut logins = 0;
    let mut waiting = VecDeque::<Pending>::new();
    let mut writes = FuturesUnordered::new();
    let mut ended = FuturesUnordered::new();
    let mut closed = false;
    let mut reload = false;
    let listen = listener.is_some();
    let mut database_offline = false;
    let mut snapshot = std::pin::pin!(reload_nodes(&pool));
    let mut changes = std::pin::pin!(next_change(&pool, listener));
    let mut entry = maps.entry.as_ref().map(|entry| entry.node.clone());
    loop {
        let command = tokio::select! {
            (listener, approval) = &mut changes, if listen && !closed => {
                if let Some(hash) = approval {
                    if let Some(i) = waiting.iter().position(|p| p.hash == hash)
                        && let Some(mut pending) = waiting.remove(i)
                    {
                        pending.check = Instant::now();
                        waiting.push_front(pending);
                    }
                } else if listener.is_some() {
                    // Reload after LISTEN resumes too, to cover missed notifications.
                    reload = true;
                    snapshot.set(reload_nodes(&pool));
                } else {
                    database_offline = true;
                }
                changes.set(next_change(&pool, listener));
                continue;
            }
            Some(pending) = async {
                sleep_until(waiting.front()?.check).await;
                waiting.pop_front()
            }, if !closed && !reload && !database_offline && busy.len() < 64 && logins < MAX_LOGINS => {
                Command::Request(Box::new(pending.job))
            }
            // A broken COMMIT can have succeeded. Drain writes, then keep serving
            // the current list while the same reload progresses across requests.
            nodes = &mut snapshot, if !closed && reload && writes.is_empty() => {
                maps.reconcile(nodes);
                reload = false;
                if database_offline {
                    for pending in &mut waiting {
                        pending.check = Instant::now();
                    }
                }
                database_offline = false;
                snapshot.set(reload_nodes(&pool));
                continue;
            }
            command = commands.recv(), if !closed => {
                let Some(command) = command else { closed = true; continue };
                command
            }
            Some(key) = ended.next(), if !closed => {
                maps.close(key);
                continue;
            }
            Some(()) = async { entry.as_mut()?.changed().await.ok() }, if !closed => {
                maps.entry_changed();
                continue;
            }
            (kind, node) = maps.expired((!reload && busy.len() < 64).then_some(&busy)), if !closed => {
                if kind == Deadline::Key {
                    info!(node_id = node.id, "The key of a tailnet node expired");
                    maps.lapse(node);
                    continue;
                }
                let op = Operation::Expire(node.id);
                Command::Request(Box::new(Job { machine: node.machine_key, cap: 0, op, reply: None }))
            }
            Some((job, result, login)) = writes.next() => {
                let job: Job = job;
                busy.remove(&job.machine);
                logins -= login;
                let answer = match result {
                    Ok(None) => continue,
                    Ok(Some(change)) => {
                        job.committed(change, &mut maps, &mut counts, &mut waiting);
                        continue;
                    }
                    Err(StoreError::InvalidHost) => Answer::Invalid,
                    Err(e) => {
                        reload |= matches!(e, StoreError::Commit(_));
                        if let Operation::Expire(id) = job.op {
                            maps.retry_expiry(id);
                        }
                        // Display omits PostgreSQL's DETAIL, which can contain a whole row.
                        error!(error = %e, cause = e.source(), "Could not store tailnet change");
                        Answer::Failed
                    }
                };
                job.answer(answer);
                continue;
            }
            else => break,
        };
        let job = match command {
            Command::Verify(key, machine, reply) => {
                let owns = |owner| maps.find(key).is_some_and(|node| node.machine_key == owner);
                let _ = reply.send(machine.map_or_else(|| maps.knows(key), owns));
                continue;
            }
            Command::Changes(key, since, reply) => {
                if !reply.is_closed()
                    && let Some(update) = maps.changes(key, since)
                {
                    let _ = reply.send(update);
                }
                continue;
            }
            Command::Request(job) => *job,
        };
        if job.cancelled() {
            continue;
        }
        if let Operation::Register(req, _) = &job.op
            && !busy.contains(&job.machine)
            && let Some(node) = maps.find(req.node_key)
            && node.machine_key == job.machine
            && let Some(host) = &req.hostinfo
            && host.hostname == node.reported.hostinfo.hostname
        {
            if store::check_host(host).is_err() {
                job.answer(Answer::Invalid);
                continue;
            }
            job.answer(Answer::Registered(node.user_name.clone()));
            continue;
        }
        if let Operation::Register(req, _) = &job.op
            && maps.has_lapsed(req.node_key, job.machine)
        {
            job.answer(Answer::Expired);
            continue;
        }
        if let Operation::Map(req) = &job.op {
            let Some(node) = maps
                .find(req.node_key)
                .filter(|n| n.machine_key == job.machine)
            else {
                job.answer(Answer::NotFound);
                continue;
            };
            if !reload && busy.contains(&job.machine) {
                job.answer(Answer::Busy);
                continue;
            }
            if req.stream {
                let (alive, dropped) = oneshot::channel();
                let stream = maps.open(node.id, alive);
                let key = stream.key.clone();
                ended.push(async move {
                    let _ = dropped.await;
                    key
                });
                job.answer(Answer::Stream(stream));
                continue;
            }
            match node.reported.updated(job.cap, req) {
                // A restart can send new endpoints and a disco key before opening
                // its stream. Share those now, but ask for a retry until durable.
                Ok(report) if database_offline => {
                    if report.hostinfo.hostname == node.reported.hostinfo.hostname
                        && report != node.reported
                    {
                        let mut node = node.clone();
                        node.reported = report;
                        maps.insert(node);
                    }
                    job.answer(Answer::Busy);
                    continue;
                }
                Ok(report) if report == node.reported => {
                    job.answer(Answer::Reported);
                    continue;
                }
                Err(_) => {
                    job.answer(Answer::Invalid);
                    continue;
                }
                Ok(_) => {}
            }
        }
        // Only the owner of a registered key can renew outside the login limit.
        let login = usize::from(matches!(&job.op, Operation::Register(req, Some(_))
            if maps.find(req.old_node_key).is_none_or(|n| n.machine_key != job.machine)));
        // Do not let two commits from the same machine reach us out of order.
        if reload || busy.len() >= 64 || logins + login > MAX_LOGINS || !busy.insert(job.machine) {
            job.answer(Answer::Busy);
            continue;
        }
        logins += login;
        let (pool, key_days) = (&pool, maps.key_days);
        let numbers = maps.entry.as_ref().map(|entry| entry.network.capacity());
        writes.push(async move {
            let result = save(pool, &job, key_days, numbers).await;
            (job, result, login)
        });
    }
    maps.nodes
}

#[cfg(all(test, feature = "postgres-tests"))]
mod tests {
    use super::super::entry::{EntryNode, Network, channels};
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
    async fn a_running_controller_is_found_in_its_database(pool: PgPool) -> anyhow::Result<()> {
        store::create_tables(&pool).await?;
        assert!(!store::controller_listens(&pool).await?);
        let _tailnet = Tailnet::start(pool.clone(), Default::default(), None, None, None).await?;
        assert!(store::controller_listens(&pool).await?);
        Ok(())
    }

    #[sqlx::test]
    async fn logout_precedes_keys_and_uses_the_client_time_zone(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        store::create_tables(&pool).await?;
        let actor = Tailnet::start(pool.clone(), Default::default(), None, None, None).await?;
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

    async fn open(actor: &Tailnet, n: u8) -> Subscription {
        let req = serde_json::from_value(serde_json::json!({
            "NodeKey": NodeKey([n;32]), "Stream":true
        }))
        .unwrap();
        let Answer::Stream(stream) = actor.map(MachineKey([n; 32]), 148, req).await else {
            panic!("stream refused")
        };
        stream
    }

    async fn report(actor: &Tailnet, n: u8, port: u16) {
        let req = serde_json::from_value(serde_json::json!({
            "NodeKey": NodeKey([n;32]), "OmitPeers":true,
            "Endpoints":[format!("192.0.2.1:{port}")]
        }))
        .unwrap();
        assert!(matches!(
            actor.map(MachineKey([n; 32]), 148, req).await,
            Answer::Reported
        ));
    }

    async fn members(pool: &PgPool, total: u8) -> anyhow::Result<Tailnet> {
        store::create_tables(pool).await?;
        let actor = Tailnet::start(pool.clone(), Default::default(), None, None, None).await?;
        let mut options = KeyOptions::new("alice");
        options.reusable = true;
        let key = store::create_key(pool, options).await?.into_string();
        for n in 1..=total {
            let mut req = request(n, &key, None);
            req.hostinfo.as_mut().unwrap().hostname = format!("node{n}");
            req.ephemeral = n == 2;
            assert!(matches!(
                actor.register(MachineKey([n; 32]), 148, req).await,
                Answer::Registered(_)
            ));
        }
        Ok(actor)
    }

    async fn logout(actor: &Tailnet, n: u8) {
        assert!(matches!(
            actor
                .register(
                    MachineKey([n; 32]),
                    148,
                    request(n, "", Some("1970-01-01T00:00:01Z"))
                )
                .await,
            Answer::LoggedOut
        ));
    }

    async fn join_as_bob(pool: &PgPool, actor: &Tailnet, n: u8) -> anyhow::Result<()> {
        let key = store::create_key(pool, KeyOptions::new("bob")).await?;
        let req = request(n, &key.into_string(), None);
        assert!(matches!(
            actor.register(MachineKey([n; 32]), 148, req).await,
            Answer::Registered(user) if user == "bob"
        ));
        Ok(())
    }

    #[sqlx::test]
    async fn logout_and_rejoin_move_a_machine_between_users_on_live_streams(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 2).await?;
        join_as_bob(&pool, &actor, 3).await?;
        let mut alice = open(&actor, 1).await;
        let mut bob = open(&actor, 3).await;
        let mut moving = open(&actor, 2).await;
        assert_eq!(alice.fetch(&actor).await.unwrap().peers[0].id, 2);
        assert!(bob.fetch(&actor).await.unwrap().peers.is_empty());
        assert_eq!(moving.fetch(&actor).await.unwrap().peers[0].id, 1);
        logout(&actor, 2).await;
        join_as_bob(&pool, &actor, 2).await?;
        assert!(moving.fetch(&actor).await.is_none());
        let limit = Duration::from_secs(5);
        let removed = timeout(limit, alice.next(&actor)).await?.unwrap();
        assert!(serde_json::to_value(removed)? == serde_json::json!({"PeersRemoved":[2]}));
        let added = timeout(limit, bob.next(&actor)).await?.unwrap();
        assert_eq!(added.peers_changed.len(), 1);
        assert_eq!(added.peers_changed[0].key, NodeKey([2; 32]));
        assert_eq!(added.user_profiles.len(), 1);
        assert_eq!(added.user_profiles[0].login_name, "bob");
        let new = open(&actor, 2).await.fetch(&actor).await.unwrap();
        assert_eq!(new.peers.len(), 1);
        assert_eq!(new.peers[0].id, 3);
        Ok(())
    }

    #[sqlx::test]
    async fn a_client_number_is_never_shared_and_a_full_network_says_so(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        store::create_tables(&pool).await?;
        // Room for the numbers 9 to 14.
        let (registry, entry) = channels(
            Network {
                entry: 1,
                user: Some("alice".into()),
                resolver: None,
                private: vec![],
                base_addr: [100, 96, 0, 0].into(),
                net_mask: [255, 255, 255, 240].into(),
                port: None,
                others: vec![],
            },
            vec![],
        );
        assert!(!store::has_user(&pool, "alice").await?);
        let mut options = KeyOptions::new("alice");
        options.reusable = true;
        let key = store::create_key(&pool, options).await?.into_string();
        assert!(store::has_user(&pool, "alice").await?);
        let actor =
            Tailnet::start(pool.clone(), Default::default(), None, None, Some(entry)).await?;
        let join = async |n: u8| {
            let request = request(n, &key, None);
            actor.register(MachineKey([n; 32]), 148, request).await
        };
        let numbers = || {
            let list = registry.list.borrow();
            list.clients.iter().map(|c| c.number).collect::<Vec<_>>()
        };
        for n in 1..=6 {
            assert!(matches!(join(n).await, Answer::Registered(_)));
        }
        assert_eq!(numbers(), [9, 10, 11, 12, 13, 14]);
        assert!(matches!(join(7).await, Answer::Full));
        logout(&actor, 3).await;
        assert_eq!(numbers(), [9, 10, 12, 13, 14]);
        // Rows 7 and 8 would share the numbers of rows 1 and 2.
        assert!(matches!(join(7).await, Answer::Registered(_)));
        let mut all = numbers();
        all.sort();
        assert_eq!(all, [9, 10, 11, 12, 13, 14]);
        assert_eq!(store::load_nodes(&pool).await?.last().unwrap().id % 6, 3);
        assert!(matches!(join(8).await, Answer::Full));
        // The machines that have a number are not affected.
        assert!(matches!(join(7).await, Answer::Registered(_)));

        // The relay asks for the entry too. It is no machine of any user.
        let key = NodeKey([99; 32]);
        assert!(!actor.known(key, None).await);
        registry.node.send_replace(Some(EntryNode {
            key,
            endpoint: None,
            online: true,
        }));
        assert!(actor.known(key, None).await);
        assert!(!actor.known(key, Some(MachineKey([99; 32]))).await);
        Ok(())
    }

    #[sqlx::test]
    async fn a_foreign_rename_or_restart_sends_no_machine_or_profile(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 1).await?;
        join_as_bob(&pool, &actor, 2).await?;
        let mut alice = open(&actor, 1).await;
        let mut bob = open(&actor, 2).await;
        alice.fetch(&actor).await.unwrap();
        bob.fetch(&actor).await.unwrap();
        let mut rename = request(2, "", None);
        rename.hostinfo.as_mut().unwrap().hostname = "renamed".into();
        assert!(matches!(
            actor.register(MachineKey([2; 32]), 148, rename).await,
            Answer::Registered(user) if user == "bob"
        ));
        let own = bob.fetch(&actor).await.unwrap().node.unwrap();
        assert_eq!(own.name, "renamed.tailnet.internal.");
        assert!(serde_json::to_string(&alice.fetch(&actor).await.unwrap())? == "{}");
        drop(bob);
        report(&actor, 2, 1234).await;
        let mut restarted = open(&actor, 2).await;
        assert!(restarted.fetch(&actor).await.unwrap().peers.is_empty());
        assert!(serde_json::to_string(&alice.fetch(&actor).await.unwrap())? == "{}");
        Ok(())
    }

    #[sqlx::test]
    async fn another_users_activity_does_not_postpone_a_keep_alive(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 1).await?;
        join_as_bob(&pool, &actor, 2).await?;
        let mut alice = open(&actor, 1).await;
        alice.fetch(&actor).await.unwrap();
        tokio::time::pause();
        let next = alice.next(&actor);
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        tokio::time::advance(Duration::from_secs(40)).await;
        let _bob = open(&actor, 2).await;
        let frame = timeout(Duration::from_secs(19), next).await;
        tokio::time::resume();
        assert!(frame?.unwrap().keep_alive);
        Ok(())
    }

    #[sqlx::test]
    async fn two_hundred_clients_converge_after_reports_and_logouts(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 200).await?;
        let mut clients = Vec::new();
        for n in 1..=200 {
            let mut stream = open(&actor, n).await;
            let map = stream.fetch(&actor).await.unwrap();
            assert_eq!(map.peers.len(), 199);
            clients.push((stream, map.peers));
            report(&actor, n, n.into()).await;
        }
        for n in 1..=100 {
            logout(&actor, n).await;
        }
        // Some observers missed more changes than fit in history. Others get deltas.
        let mut snapshots = 0;
        for (index, (stream, first)) in clients.iter_mut().enumerate().skip(100) {
            let mut list: BTreeMap<_, _> = first.drain(..).map(|node| (node.id, node)).collect();
            let update = stream.fetch(&actor).await.unwrap();
            if !update.peers.is_empty() {
                snapshots += 1;
                list.clear();
            }
            for node in update.peers.into_iter().chain(update.peers_changed) {
                list.insert(node.id, node);
            }
            for id in update.peers_removed {
                list.remove(&id);
            }
            assert_eq!(list.len(), 99);
            for id in (101..=200).filter(|id| *id != index as i64 + 1) {
                let peer = &list[&id];
                assert_eq!(peer.online, Some(true));
                assert_eq!(peer.endpoints[0].port(), id as u16);
            }
        }
        assert!((1..100).contains(&snapshots));
        Ok(())
    }

    #[sqlx::test]
    async fn duplicate_reports_are_silent_and_lag_cannot_hide_the_final_removal(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 2).await?;
        let mut a = open(&actor, 1).await;
        report(&actor, 2, 1).await;
        assert_eq!(a.fetch(&actor).await.unwrap().peers.len(), 1);
        report(&actor, 2, 1).await;
        assert_eq!(a.wake.len(), 0);
        for port in 2..=super::super::map::HISTORY as u16 + 2 {
            report(&actor, 2, port).await;
        }
        logout(&actor, 2).await;
        assert_eq!(a.wake.len(), 1);
        assert_eq!(a.wake.max_capacity(), 1);
        let map = a.fetch(&actor).await.unwrap();
        assert_eq!(map.peers_removed, [2]);
        Ok(())
    }

    #[sqlx::test]
    async fn only_offline_ephemeral_nodes_expire_and_restart_resets_the_clock(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 2).await?;
        let mut observer = open(&actor, 1).await;
        let ephemeral = open(&actor, 2).await;
        assert_eq!(
            observer.fetch(&actor).await.unwrap().peers[0].online,
            Some(true)
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(1801)).await;
        assert!(actor.known(NodeKey([2; 32]), None).await);
        drop(ephemeral);
        observer.wake.recv().await.unwrap();
        tokio::time::advance(Duration::from_secs(1799)).await;
        assert!(actor.known(NodeKey([2; 32]), None).await);
        drop((observer, actor));
        tokio::time::resume();

        let actor = Tailnet::start(pool.clone(), Default::default(), None, None, None).await?;
        let mut observer = open(&actor, 1).await;
        assert_eq!(
            observer.fetch(&actor).await.unwrap().peers[0].online,
            Some(false)
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(1799)).await;
        assert!(actor.known(NodeKey([2; 32]), None).await);
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::time::resume();
        observer.wake.recv().await.unwrap();
        assert_eq!(observer.fetch(&actor).await.unwrap().peers_removed, [2]);
        assert!(!actor.known(NodeKey([2; 32]), None).await);
        assert_eq!(store::load_nodes(&pool).await?.len(), 1);
        Ok(())
    }

    #[sqlx::test]
    async fn keys_expire_while_postgres_blocks_and_offline_ephemeral_rows_still_leave(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        drop(members(&pool, 3).await?);
        sqlx::query(
            "UPDATE tailnet_nodes SET key_expires_at = now() + interval '1 hour' WHERE id > 1",
        )
        .execute(&pool)
        .await?;
        let actor = Tailnet::start(pool.clone(), Default::default(), None, Some(90), None).await?;
        let mut observer = open(&actor, 1).await;
        let mut stream = open(&actor, 3).await;
        let map = observer.fetch(&actor).await.unwrap();
        let own = stream.fetch(&actor).await.unwrap().node.unwrap();
        assert!(map.node.unwrap().key_expiry.is_empty() && !own.key_expiry.is_empty());
        assert!(map.peers.iter().all(|p| p.key_expiry == own.key_expiry));

        let mut tx = pool.begin().await?;
        tx.execute("LOCK TABLE tailnet_nodes").await?;
        pool.execute("SELECT pg_notify('tailnet_removed', '')")
            .await?;
        store::wait_for_blocked_query(&mut tx).await?;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3601)).await;
        tokio::time::resume();
        let limit = Duration::from_secs(5);
        let mut removed = Vec::new();
        while removed.len() < 2 {
            timeout(limit, observer.wake.recv()).await?;
            removed.extend(observer.fetch(&actor).await.unwrap().peers_removed);
        }
        assert!(removed.contains(&2) && removed.contains(&3));
        assert!(stream.fetch(&actor).await.is_none());
        let (key, machine) = (NodeKey([3; 32]), MachineKey([3; 32]));
        assert!(!actor.known(key, None).await);
        assert!(matches!(
            actor.register(machine, 148, request(3, "", None)).await,
            Answer::Expired
        ));
        // Only the timer of the task jumped ahead. Let the database agree before the reload.
        tx.execute("UPDATE tailnet_nodes SET key_expires_at = now() WHERE id > 1")
            .await?;
        tx.commit().await?;
        // Node 2 went offline long before its key expired.
        timeout(limit, async {
            while store::load_nodes(&pool).await?.len() != 2 {}
            Ok::<_, StoreError>(())
        })
        .await??;

        let grant = store::create_key(&pool, KeyOptions::new("alice")).await?;
        let mut req = request(4, &grant.into_string(), None);
        req.old_node_key = key;
        assert!(matches!(
            actor.register(machine, 148, req).await,
            Answer::Registered(_)
        ));
        for limited in [true, false] {
            timeout(limit, observer.wake.recv()).await?;
            let peer = &observer.fetch(&actor).await.unwrap().peers_changed[0];
            assert!(peer.id == 3 && peer.key == NodeKey([4; 32]));
            assert_eq!(peer.key_expiry.is_empty(), !limited);
            assert!(store::never_expire(&pool, "node3").await?);
        }
        Ok(())
    }

    #[sqlx::test]
    async fn a_silent_listener_is_replaced_and_missed_removals_are_reloaded(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        drop(members(&pool, 3).await?);
        let mut listener = subscribe(&pool).await?;
        // Hold the backend in a query. It can neither send notifications nor reply to a probe.
        let mut tx = pool.begin().await?;
        let lock = "SELECT pg_advisory_xact_lock(42)";
        tx.execute(lock).await?;
        tokio::select! {
            _ = listener.execute(lock) => panic!("the listener did not block"),
            result = store::wait_for_blocked_query(&mut tx) => result?,
        }
        let maps = Maps::new(store::load_nodes(&pool).await?, Default::default(), None);
        let (actor, _) = Tailnet::spawn(pool.clone(), maps, Some(listener));
        let mut observer = open(&actor, 1).await;
        assert_eq!(observer.fetch(&actor).await.unwrap().peers.len(), 2);
        assert!(store::remove_by_name(&pool, "node2").await?);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        assert!(actor.known(NodeKey([2; 32]), None).await);
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::time::resume();
        timeout(Duration::from_secs(5), observer.wake.recv()).await?;
        assert_eq!(observer.fetch(&actor).await.unwrap().peers_removed, [2]);
        // The old backend is still blocked. Only a fresh LISTEN can get this one.
        assert!(store::remove_by_name(&pool, "node3").await?);
        timeout(Duration::from_secs(5), observer.wake.recv()).await?;
        assert_eq!(observer.fetch(&actor).await.unwrap().peers_removed, [3]);
        Ok(())
    }

    #[sqlx::test]
    async fn a_failed_commit_reconciles_the_registry_with_postgres(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let actor = members(&pool, 2).await?;
        let mut observer = open(&actor, 1).await;
        assert_eq!(observer.fetch(&actor).await.unwrap().peers[0].id, 2);
        // Model a committed delete and rejoin under a new ID missed by the actor.
        sqlx::raw_sql(
            r#"
            UPDATE tailnet_nodes SET id=DEFAULT WHERE id=2;
            CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'commit failed'; END $$;
            CREATE CONSTRAINT TRIGGER reject AFTER DELETE ON tailnet_nodes
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit();
        "#,
        )
        .execute(&pool)
        .await?;
        assert!(matches!(
            actor
                .register(
                    MachineKey([1; 32]),
                    148,
                    request(1, "", Some("1970-01-01T00:00:01Z"))
                )
                .await,
            Answer::Failed
        ));
        observer.wake.recv().await.unwrap();
        assert!(
            actor
                .known(NodeKey([2; 32]), Some(MachineKey([2; 32])))
                .await
        );
        let changes = observer.fetch(&actor).await.unwrap();
        assert_eq!(changes.peers_removed, [2]);
        assert_eq!(changes.peers_changed[0].id, 3);
        Ok(())
    }

    #[sqlx::test]
    async fn counts_new_nodes_per_reusable_key_without_logging_secrets(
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
        let task =
            tokio::spawn(run(pool.clone(), rx, Default::default(), None).with_subscriber(log));
        let actor = Tailnet {
            tx: send,
            operator: None,
        };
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
