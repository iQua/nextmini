//! Persistent identities only. Online status and expiry timers belong to the caller.

use std::collections::HashSet;
use std::fmt::{self, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use anyhow::{Result, ensure};
use chacha20poly1305::aead::common::getrandom;
use data_encoding::HEXLOWER;
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgRow;
use sqlx::types::{Json, time::OffsetDateTime};
use sqlx::{PgConnection, PgExecutor, PgPool, Postgres, Row, Transaction};

use tokio::time::Instant;
use tracing::warn;

use super::address::addresses;
use super::keys::{DiscoKey, MachineKey, NodeKey};
use super::messages::{Hostinfo, MAX_ENDPOINTS, MapRequest, RegisterRequest};

pub async fn create_tables(db: impl PgExecutor<'_>) -> Result<()> {
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS tailnet_nodes (
            id BIGSERIAL PRIMARY KEY,
            machine_key BYTEA NOT NULL,
            node_key BYTEA NOT NULL UNIQUE,
            user_name TEXT NOT NULL,
            name TEXT NOT NULL UNIQUE,
            ephemeral BOOLEAN NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            reported JSONB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS tailnet_auth_keys (
            hash BYTEA PRIMARY KEY,
            user_name TEXT NOT NULL,
            ephemeral BOOLEAN NOT NULL,
            reusable BOOLEAN NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            used_at TIMESTAMPTZ
        );
        CREATE TABLE IF NOT EXISTS tailnet_logins (
            id_hash BYTEA PRIMARY KEY,
            machine_key BYTEA NOT NULL UNIQUE,
            node_key BYTEA NOT NULL,
            hostname TEXT NOT NULL,
            network TEXT NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp() + interval '5 minutes'),
            approved_user TEXT
        );
        -- Even an ALTER without effect waits for all readers and blocks new ones.
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'tailnet_nodes'::regclass
                           AND attname = 'key_expires_at') THEN
                ALTER TABLE tailnet_nodes ADD COLUMN IF NOT EXISTS key_expires_at TIMESTAMPTZ;
            END IF;
        END $$",
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn drop_tables(db: impl PgExecutor<'_>) -> Result<()> {
    sqlx::query("DROP TABLE IF EXISTS tailnet_nodes, tailnet_auth_keys, tailnet_logins")
        .execute(db)
        .await?;
    Ok(())
}

pub struct KeyOptions<'a> {
    pub user_name: &'a str,
    pub ephemeral: bool,
    pub reusable: bool,
    pub lifetime: Duration,
}

impl<'a> KeyOptions<'a> {
    pub fn new(user_name: &'a str) -> Self {
        Self {
            user_name,
            ephemeral: false,
            reusable: false,
            lifetime: Duration::from_secs(3600),
        }
    }
}

pub struct JoinKey(String);

impl JoinKey {
    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Debug for JoinKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JoinKey([redacted])")
    }
}

// Avoid the client's OAuth, file and parameter store prefixes and --TL suffix.
const KEY_PREFIX: &str = "nmjoin-";

pub(super) fn check_user(user: &str) -> Result<()> {
    ensure!(
        user.len() <= 128
            && !user.contains(char::is_control)
            && user
                .chars()
                .any(|c| c.is_alphanumeric() || c.is_ascii_graphic()),
        "expected a visible user name of at most 128 bytes"
    );
    Ok(())
}

pub async fn create_key(db: impl PgExecutor<'_>, options: KeyOptions<'_>) -> Result<JoinKey> {
    let user = options.user_name;
    check_user(user)?;
    let mut secret = [0; 32];
    getrandom::fill(&mut secret)?;
    let mut text = String::from(KEY_PREFIX);
    for byte in secret {
        write!(text, "{byte:02x}")?;
    }
    sqlx::query(
        "INSERT INTO tailnet_auth_keys (hash, user_name, ephemeral, reusable, expires_at)
         VALUES ($1, $2, $3, $4, now() + $5::interval)",
    )
    .bind(Sha256::digest(&text).as_slice())
    .bind(user)
    .bind(options.ephemeral)
    .bind(options.reusable)
    .bind(options.lifetime)
    .execute(db)
    .await?;
    Ok(JoinKey(text))
}

pub(super) const APPROVALS: &str = "tailnet_approved";

pub(super) fn login_hash(id: &str) -> Option<[u8; 32]> {
    (id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())).then(|| Sha256::digest(id).into())
}

pub async fn approve(db: impl PgExecutor<'_>, id: &str, user: &str) -> Result<Option<String>> {
    check_user(user)?;
    let Some(hash) = login_hash(id) else {
        return Ok(None);
    };
    Ok(sqlx::query_scalar(
        "UPDATE tailnet_logins SET approved_user = $2
         WHERE id_hash = $1 AND approved_user IS NULL AND expires_at > clock_timestamp()
         RETURNING hostname, pg_notify($3, encode(id_hash, 'hex'))",
    )
    .bind(hash)
    .bind(user)
    .bind(APPROVALS)
    .fetch_optional(db)
    .await?)
}

pub(super) async fn login_name(pool: &PgPool, id: &str) -> sqlx::Result<Option<String>> {
    let Some(hash) = login_hash(id) else {
        return Ok(None);
    };
    sqlx::query_scalar(
        "SELECT hostname FROM tailnet_logins
         WHERE id_hash = $1 AND approved_user IS NULL AND expires_at > clock_timestamp()",
    )
    .bind(hash)
    .fetch_optional(pool)
    .await
}

#[derive(Clone, Copy)]
pub struct LoginAttempt {
    pub(super) network: IpAddr,
    pub(super) hash: Option<[u8; 32]>,
}

/// Whether anybody has ever issued a join key for this user, or it has a machine.
pub(super) async fn has_user(pool: &PgPool, user: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM tailnet_auth_keys WHERE user_name = $1)
             OR EXISTS (SELECT FROM tailnet_nodes WHERE user_name = $1)",
    )
    .bind(user)
    .fetch_one(pool)
    .await
}

/// Whether another row gets the same client number, and how many other rows there are.
pub(super) async fn same_number(
    db: &mut PgConnection,
    id: i64,
    numbers: i64,
) -> sqlx::Result<(bool, i64)> {
    sqlx::query_as(
        "SELECT count(*) FILTER (WHERE (id - $1) % $2 = 0) > 0, count(*)
         FROM tailnet_nodes WHERE id <> $1",
    )
    .bind(id)
    .bind(numbers)
    .fetch_one(db)
    .await
}

async fn new_login(
    db: &mut PgConnection,
    network: IpAddr,
    machine: MachineKey,
    req: &RegisterRequest,
) -> Result<String, StoreError> {
    let mut secret = [0; 32];
    getrandom::fill(&mut secret).map_err(anyhow::Error::from)?;
    let id = HEXLOWER.encode(&secret);
    // Serialize admissions so simultaneous first requests cannot exceed the cap.
    sqlx::query("LOCK TABLE tailnet_logins IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *db)
        .await?;
    sqlx::query(
        "DELETE FROM tailnet_logins WHERE machine_key = $1 OR expires_at <= clock_timestamp()",
    )
    .bind(machine.0)
    .execute(&mut *db)
    .await?;
    sqlx::query(
        "DELETE FROM tailnet_logins WHERE (SELECT count(*) FROM tailnet_logins) >= 200
         AND id_hash = (SELECT id_hash FROM tailnet_logins
                        ORDER BY count(*) OVER (PARTITION BY network) DESC, expires_at, id_hash LIMIT 1)",
    )
    .execute(&mut *db)
    .await?;
    sqlx::query(
        "INSERT INTO tailnet_logins (id_hash, machine_key, node_key, hostname, network)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(Sha256::digest(&id).as_slice())
    .bind(machine.0)
    .bind(req.node_key.0)
    .bind(req.hostinfo.as_ref().map_or("", |host| &host.hostname))
    .bind(network.to_string())
    .execute(db)
    .await?;
    Ok(id)
}

#[derive(Clone, Default, Deserialize, PartialEq, Serialize)]
#[serde(default)]
pub struct Reported {
    pub cap: u16,
    pub disco_key: Option<DiscoKey>,
    pub endpoints: Vec<SocketAddr>,
    pub hostinfo: Hostinfo,
}

impl Reported {
    pub(super) fn updated(&self, cap: u16, req: &MapRequest) -> Result<Self, StoreError> {
        let mut hostinfo = req.hostinfo.as_ref().unwrap_or(&self.hostinfo).clone();
        check_host(&hostinfo)?;
        // A new control client may report before its first network check.
        if hostinfo.net_info.is_none() {
            hostinfo.net_info.clone_from(&self.hostinfo.net_info);
        }
        Ok(Self {
            cap,
            disco_key: (req.disco_key != DiscoKey::default())
                .then_some(req.disco_key)
                .or(self.disco_key),
            endpoints: req.endpoints.iter().take(MAX_ENDPOINTS).copied().collect(),
            hostinfo,
        })
    }

    pub fn home_derp(&self) -> i64 {
        self.hostinfo
            .net_info
            .as_ref()
            .map_or(0, |net| net.preferred_derp)
    }
}

#[derive(thiserror::Error)]
pub enum StoreError {
    #[error("invalid tailnet host information")]
    InvalidHost,
    #[error("tailnet database operation failed")]
    Database(#[from] sqlx::Error),
    #[error("tailnet transaction commit failed")]
    Commit(#[source] sqlx::Error),
    #[error("invalid stored tailnet node")]
    Data(#[from] anyhow::Error),
}

// SQLx's Debug includes PostgreSQL DETAIL, which can contain an entire rejected row.
impl fmt::Debug for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

pub(super) fn check_host(host: &Hostinfo) -> Result<(), StoreError> {
    let valid = |s: &str, max| s.len() <= max && !s.contains(char::is_control);
    if valid(&host.hostname, 255)
        && valid(&host.os, 64)
        && valid(&host.ipn_version, 128)
        && host
            .net_info
            .as_ref()
            .is_none_or(|net| (0..1 << 53).contains(&net.preferred_derp))
    {
        Ok(())
    } else {
        Err(StoreError::InvalidHost)
    }
}

fn node_name(host: &str, number: u32) -> String {
    let suffix = if number == 0 {
        String::new()
    } else {
        format!("-{number}")
    };
    let label: String = host
        .bytes()
        .filter_map(|b| match b {
            b'.' | b' ' | b'_' | b'@' | b'-' => Some('-'),
            b if b.is_ascii_alphanumeric() => Some(b.to_ascii_lowercase() as char),
            _ => None,
        })
        .skip_while(|&c| c == '-')
        .take(63 - suffix.len())
        .collect();
    let base = label.trim_end_matches('-');
    let base = if base.is_empty() { "node" } else { base };
    format!("{base}{suffix}")
}

/// PostgreSQL's clock decides. The deadline translates it for the timer of the tailnet task.
#[derive(Clone, Copy)]
pub struct KeyLimit {
    pub at: OffsetDateTime,
    pub deadline: Instant,
}

// Each load computes a new deadline. Only a new time is a change that peers must hear of.
impl PartialEq for KeyLimit {
    fn eq(&self, other: &Self) -> bool {
        self.at == other.at
    }
}

#[derive(Clone, PartialEq)]
pub struct Device {
    pub id: i64,
    pub addresses: (Ipv4Addr, Ipv6Addr),
    pub machine_key: MachineKey,
    pub node_key: NodeKey,
    pub user_name: String,
    pub name: String,
    pub ephemeral: bool,
    pub created_at: OffsetDateTime,
    pub key_limit: Option<KeyLimit>,
    pub reported: Reported,
}

impl Device {
    pub(super) fn expired(&self) -> bool {
        self.key_limit
            .is_some_and(|limit| limit.deadline <= Instant::now())
    }
}

fn device(row: PgRow) -> Result<Device, StoreError> {
    let id = row.try_get("id")?;
    let now: OffsetDateTime = row.try_get("now")?;
    let key_expires_at: Option<OffsetDateTime> = row.try_get("key_expires_at")?;
    Ok(Device {
        id,
        addresses: addresses(id)?,
        machine_key: MachineKey(row.try_get("machine_key")?),
        node_key: NodeKey(row.try_get("node_key")?),
        user_name: row.try_get("user_name")?,
        name: row.try_get("name")?,
        ephemeral: row.try_get("ephemeral")?,
        created_at: row.try_get("created_at")?,
        key_limit: key_expires_at.map(|at| KeyLimit {
            at,
            deadline: Instant::now() + Duration::try_from(at - now).unwrap_or_default(),
        }),
        reported: row.try_get::<Json<Reported>, _>("reported")?.0,
    })
}

pub async fn load_nodes(db: impl PgExecutor<'_>) -> Result<Vec<Device>, StoreError> {
    sqlx::query("SELECT *, clock_timestamp() AS now FROM tailnet_nodes ORDER BY id")
        .fetch_all(db)
        .await?
        .into_iter()
        .map(device)
        .collect()
}

// The caller holds the row lock while it waits for others. With an old key only the
// machine itself may take it, because every peer knows that key.
async fn find(
    db: &mut PgConnection,
    key: NodeKey,
    machine: Option<MachineKey>,
) -> Result<Option<Device>, StoreError> {
    sqlx::query(
        "SELECT *, clock_timestamp() AS now FROM tailnet_nodes
         WHERE node_key = $1 AND ($2::bytea IS NULL OR machine_key = $2) FOR UPDATE",
    )
    .bind(key.0)
    .bind(machine.map(|key| key.0))
    .fetch_optional(db)
    .await?
    .map(device)
    .transpose()
}

// A numbered label can lose up to 11 bytes (hyphen and ten digits), then trailing hyphens.
async fn free_name(db: &mut PgConnection, host: &str, own_id: i64) -> sqlx::Result<String> {
    let mut name = node_name(host, 0);
    let prefix = name[..name.len().min(63 - 11)].trim_end_matches('-');
    let taken: HashSet<String> =
        sqlx::query_scalar("SELECT name FROM tailnet_nodes WHERE id <> $1 AND name LIKE $2")
            .bind(own_id)
            .bind(format!("{prefix}%"))
            .fetch(db)
            .try_collect()
            .await?;
    let mut number = 0;
    while taken.contains(&name) {
        number += 1;
        name = node_name(host, number);
    }
    Ok(name)
}

// Retry only when another transaction claimed the name or node key.
fn raced<T>(result: &sqlx::Result<T>) -> bool {
    matches!(result, Err(sqlx::Error::Database(e)) if e.is_unique_violation()
        && matches!(e.constraint(), Some("tailnet_nodes_name_key" | "tailnet_nodes_node_key_key")))
}

async fn save_report(db: &mut PgConnection, node: &Device) -> sqlx::Result<bool> {
    let updated = sqlx::query(
        "UPDATE tailnet_nodes SET name = $1, reported = $2
         WHERE id = $3 AND node_key = $4 AND machine_key = $5",
    )
    .bind(&node.name)
    .bind(Json(&node.reported))
    .bind(node.id)
    .bind(node.node_key.0)
    .bind(node.machine_key.0)
    .execute(db)
    .await;
    Ok(!raced(&updated) && updated?.rows_affected() == 1)
}

// None when another transaction claimed the new key first.
async fn rotate(
    db: &mut PgConnection,
    id: i64,
    key: NodeKey,
) -> Result<Option<Device>, StoreError> {
    let row = sqlx::query(
        "UPDATE tailnet_nodes SET node_key = $1 WHERE id = $2 RETURNING *, clock_timestamp() AS now",
    )
    .bind(key.0)
    .bind(id)
    .fetch_one(db)
    .await;
    if raced(&row) {
        return Ok(None);
    }
    device(row?).map(Some)
}

#[derive(Eq, Hash, PartialEq)]
pub struct ReusableKey([u8; 32]);

pub enum Registration {
    Known(Device),
    Renewed(Device),
    Created(Device, Option<ReusableKey>),
    /// The machine keeps its row and gets a new key.
    Approved(Device),
    Expired,
    /// Every number for a client of the entry node is in use.
    Full,
    Link(String),
    Waiting(String),
    LoggedOut(i64),
    Refused,
    WrongMachine,
}

/// Leave COMMIT to the tailnet task so it can abandon a disconnected request.
pub async fn prepare_registration(
    pool: &PgPool,
    machine: MachineKey,
    cap: u16,
    req: &RegisterRequest,
    login: Option<LoginAttempt>,
) -> Result<(Registration, Transaction<'static, Postgres>), StoreError> {
    use Registration::*;
    if let Some(host) = &req.hostinfo {
        check_host(host)?;
    }
    let hash = req
        .auth
        .as_ref()
        .filter(|auth| auth.auth_key.len() == KEY_PREFIX.len() + 64)
        .map(|auth| <[u8; 32]>::from(Sha256::digest(&auth.auth_key)));
    loop {
        let mut tx = pool.begin().await?;
        if req.node_key == NodeKey::default() {
            return Ok((Refused, tx));
        }
        if let Some(mut node) = find(&mut tx, req.node_key, None).await? {
            if node.machine_key != machine {
                return Ok((WrongMachine, tx));
            }
            // The client then makes a new key and tries once more with the same join key.
            if node.expired() {
                return Ok((Expired, tx));
            }
            if let Some(host) = &req.hostinfo
                && host.hostname != node.reported.hostinfo.hostname
            {
                node.name = free_name(&mut tx, &host.hostname, node.id).await?;
                node.reported.hostinfo.hostname.clone_from(&host.hostname);
                if !save_report(&mut tx, &node).await? {
                    continue;
                }
            }
            return Ok((Known(node), tx));
        }
        let mut lapsed = None;
        if req.old_node_key != NodeKey::default()
            && let Some(node) = find(&mut tx, req.old_node_key, Some(machine)).await?
        {
            if !node.expired() {
                let Some(node) = rotate(&mut tx, node.id, req.node_key).await? else {
                    continue;
                };
                return Ok((Renewed(node), tx));
            }
            lapsed = Some(node);
        }
        // An expired machine needs a new approval, and only its owner's counts.
        let owner = lapsed.as_ref().map(|node| &node.user_name);
        let (user, ephemeral, reusable) = if let Some(hash) = hash {
            let grant: Option<(String, bool, bool)> = sqlx::query_as(
                "UPDATE tailnet_auth_keys SET used_at = now()
                 WHERE hash = $1 AND (reusable OR used_at IS NULL) AND expires_at > now()
                 AND ($2::text IS NULL OR user_name = $2)
                 RETURNING user_name, ephemeral, reusable",
            )
            .bind(hash)
            .bind(owner)
            .fetch_optional(&mut *tx)
            .await?;
            let Some((user, ephemeral, reusable)) = grant else {
                return Ok((Refused, tx));
            };
            (user, ephemeral, reusable.then_some(ReusableKey(hash)))
        } else if let Some(login) = login
            && req.auth.is_none()
        {
            if let Some(hash) = login.hash
                && let Some((bound, approved)) = sqlx::query_as::<_, (bool, bool)>(
                    "SELECT id_hash = $1 AND machine_key = $2 AND node_key = $3, approved_user IS NOT NULL
                     FROM tailnet_logins WHERE (id_hash = $1 OR machine_key = $2)
                     AND expires_at > clock_timestamp()",
                )
                .bind(hash).bind(machine.0).bind(req.node_key.0)
                .fetch_optional(&mut *tx).await?
            {
                if !bound {
                    return Ok((WrongMachine, tx));
                }
                if !approved {
                    return Ok((Waiting(HEXLOWER.encode(&hash)), tx));
                }
                let user = sqlx::query_scalar(
                    "DELETE FROM tailnet_logins WHERE id_hash = $1 AND machine_key = $2 AND node_key = $3
                     AND approved_user IS NOT NULL AND expires_at > clock_timestamp() RETURNING approved_user",
                )
                .bind(hash).bind(machine.0).bind(req.node_key.0)
                .fetch_optional(&mut *tx).await?;
                let Some(user) = user else { continue };
                if let Some(node) = lapsed.as_ref().filter(|node| node.user_name != user) {
                    warn!(
                        node_id = node.id,
                        "Ignored a tailnet approval for another user than the owner"
                    );
                    let id = new_login(&mut tx, login.network, machine, req).await?;
                    return Ok((Link(id), tx));
                }
                (user, false, None)
            } else {
                let id = new_login(&mut tx, login.network, machine, req).await?;
                return Ok((Link(id), tx));
            }
        } else {
            return Ok((Refused, tx));
        };
        if let Some(node) = lapsed {
            let Some(node) = rotate(&mut tx, node.id, req.node_key).await? else {
                continue;
            };
            return Ok((Approved(node), tx));
        }
        let mut reported = Reported {
            cap,
            ..Reported::default()
        };
        if let Some(host) = &req.hostinfo {
            reported.hostinfo = host.clone();
        }
        let name = free_name(&mut tx, &reported.hostinfo.hostname, 0).await?;
        let row = sqlx::query(
            "INSERT INTO tailnet_nodes (machine_key, node_key, user_name, name, ephemeral, reported)
             VALUES ($1, $2, $3, $4, $5, $6) RETURNING *, clock_timestamp() AS now",
        )
        .bind(machine.0)
        .bind(req.node_key.0)
        .bind(user)
        .bind(name)
        .bind(ephemeral || req.ephemeral)
        .bind(Json(reported))
        .fetch_one(&mut *tx)
        .await;
        if raced(&row) {
            continue;
        }
        let node = device(row?)?;
        return Ok((Created(node, reusable), tx));
    }
}

/// Starts the lifetime of a key after a join or a new approval. No days mean no limit.
pub async fn limit_key(
    db: &mut PgConnection,
    id: i64,
    days: Option<i32>,
) -> Result<Device, StoreError> {
    let update =
        "UPDATE tailnet_nodes SET key_expires_at = clock_timestamp() + $1 * interval '24 hours'
                  WHERE id = $2 RETURNING *, clock_timestamp() AS now";
    device(
        sqlx::query(update)
            .bind(days)
            .bind(id)
            .fetch_one(db)
            .await?,
    )
}

/// The registry passes only changed short reports. Go omits an empty endpoint list.
pub async fn update_reported(
    pool: &PgPool,
    machine: MachineKey,
    cap: u16,
    req: &MapRequest,
) -> Result<Option<Device>, StoreError> {
    loop {
        let mut tx = pool.begin().await?;
        let Some(mut node) = find(&mut tx, req.node_key, None).await? else {
            return Ok(None);
        };
        if node.machine_key != machine || node.expired() {
            return Ok(None);
        }
        let report = node.reported.updated(cap, req)?;
        if report.hostinfo.hostname != node.reported.hostinfo.hostname {
            node.name = free_name(&mut tx, &report.hostinfo.hostname, node.id).await?;
        }
        node.reported = report;
        if !save_report(&mut tx, &node).await? {
            continue;
        }
        tx.commit().await.map_err(StoreError::Commit)?;
        return Ok(Some(node));
    }
}

pub async fn delete_node(
    db: impl PgExecutor<'_>,
    machine: MachineKey,
    key: NodeKey,
) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar(
        "DELETE FROM tailnet_nodes WHERE machine_key = $1 AND node_key = $2 RETURNING id",
    )
    .bind(machine.0)
    .bind(key.0)
    .fetch_optional(db)
    .await
}

// The registry reloads all nodes on this notification.
pub(super) const REMOVALS: &str = "tailnet_removed";

/// The `application_name` of the connection on which a running controller waits for changes.
pub(super) const LISTENER: &str = "nextmini-tailnet";

/// Whether a controller is connected to this database and hears of a change now.
pub async fn controller_listens(db: impl PgExecutor<'_>) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM pg_stat_activity
         WHERE datname = current_database() AND application_name = $1)",
    )
    .bind(LISTENER)
    .fetch_one(db)
    .await
}

pub async fn never_expire(db: impl PgExecutor<'_>, name: &str) -> sqlx::Result<bool> {
    let result = sqlx::query(
        "UPDATE tailnet_nodes SET key_expires_at = NULL WHERE name = $1 RETURNING pg_notify($2, '')",
    )
    .bind(name)
    .bind(REMOVALS)
    .execute(db)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn remove_by_name(db: impl PgExecutor<'_>, name: &str) -> sqlx::Result<bool> {
    // RETURNING sends the notification only for a deleted row, in the same transaction.
    let result =
        sqlx::query("DELETE FROM tailnet_nodes WHERE name = $1 RETURNING pg_notify($2, '')")
            .bind(name)
            .bind(REMOVALS)
            .execute(db)
            .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn delete_ephemeral(db: impl PgExecutor<'_>, ids: &[i64]) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar("DELETE FROM tailnet_nodes WHERE ephemeral AND id = ANY($1) RETURNING id")
        .bind(ids)
        .fetch_all(db)
        .await
}

#[cfg(all(test, feature = "postgres-tests"))]
pub(super) async fn wait_for_blocked_query(lock: &mut PgConnection) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
             AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *lock)
        .await?
        {}
        Ok::<_, sqlx::Error>(())
    })
    .await??;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tailnet::messages::NetInfo;

    #[tokio::test]
    async fn malformed_login_ids_need_no_database() {
        let pool = PgPool::connect_lazy_with(Default::default());
        pool.close().await;
        let page = login_name(&pool, "invalid").await;
        let approval = approve(&pool, "invalid", "alice").await;
        assert!(matches!((page, approval), (Ok(None), Ok(None))));
    }

    #[test]
    fn names_are_short_ascii_labels_even_after_numbering() {
        assert_eq!(node_name(" REX.Box 3- ", 0), "rex-box-3");
        assert_eq!(node_name("Büro_2", 0), "bro-2");
        assert_eq!(node_name("ä-. Ö!", 0), "node");
        assert_eq!(node_name("", 1), "node-1");
        assert_eq!(node_name("rex", 2), "rex-2");
        let long = "X".repeat(255);
        assert_eq!(node_name(&long, 0), "x".repeat(63));
        assert_eq!(node_name(&long, 12), format!("{}-12", "x".repeat(60)));
    }

    #[test]
    fn older_reports_default_missing_fields() {
        let report: Reported = serde_json::from_str(r#"{"cap":148}"#).unwrap();
        assert_eq!(report.cap, 148);
        assert!(report.endpoints.is_empty());
        assert_eq!(report.home_derp(), 0);
    }

    #[test]
    fn checks_report_limits_before_storage() {
        let mut host = Hostinfo {
            hostname: "é".repeat(128),
            ..Hostinfo::default()
        };
        assert!(check_host(&host).is_err());
        host.hostname = "a".repeat(255);
        host.os = "bad\0os".into();
        assert!(check_host(&host).is_err());
        host.os = "a".repeat(65);
        assert!(check_host(&host).is_err());
        host.os = "linux".into();
        host.ipn_version = "a".repeat(129);
        assert!(check_host(&host).is_err());
        host.ipn_version.clear();
        for relay in [-1, 0, 999, 1 << 53] {
            host.net_info = Some(NetInfo {
                preferred_derp: relay,
            });
            assert_eq!(check_host(&host).is_ok(), matches!(relay, 0 | 999));
        }
    }
}

#[cfg(all(test, feature = "postgres-tests"))]
mod postgres_tests {
    use super::Registration::*;
    use super::*;
    use crate::tailnet::messages::RegisterAuth;
    use crate::tailnet::state::{Answer, Tailnet};

    async fn issue(pool: &PgPool, user: &str) -> Result<String> {
        Ok(create_key(pool, KeyOptions::new(user)).await?.into_string())
    }

    fn request(n: u8, key: &str) -> RegisterRequest {
        RegisterRequest {
            node_key: NodeKey([n; 32]),
            followup: None,
            old_node_key: NodeKey::default(),
            auth: Some(RegisterAuth {
                auth_key: key.into(),
            }),
            expiry: None,
            ephemeral: false,
            hostinfo: Some(Hostinfo {
                hostname: "Rex".into(),
                ..Hostinfo::default()
            }),
        }
    }

    async fn join(pool: &PgPool, n: u8, req: &RegisterRequest) -> Result<Registration, StoreError> {
        let (result, tx) = prepare_registration(pool, MachineKey([n; 32]), 148, req, None).await?;
        tx.commit().await?;
        Ok(result)
    }

    #[sqlx::test]
    async fn races_obey_single_use_expiry_and_reuse(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        for (n, reusable, seconds, expected) in
            [(1, false, 3600, 1), (3, true, 0, 0), (5, true, 3600, 2)]
        {
            let key = create_key(
                &pool,
                KeyOptions {
                    user_name: "alice",
                    ephemeral: true,
                    reusable,
                    lifetime: Duration::from_secs(seconds),
                },
            )
            .await?
            .into_string();
            let (a, b) = (request(n, &key), request(n + 1, &key));
            let (x, y) = tokio::try_join!(join(&pool, n, &a), join(&pool, n + 1, &b))?;
            let mut wins = 0;
            for result in [x, y] {
                match result {
                    Created(node, _) => {
                        wins += 1;
                        assert!(node.ephemeral && node.user_name == "alice");
                    }
                    Refused => {}
                    _ => panic!("unexpected registration result"),
                }
            }
            assert_eq!(wins, expected);
        }
        let names: Vec<String> = sqlx::query_scalar("SELECT name FROM tailnet_nodes ORDER BY name")
            .fetch_all(&pool)
            .await?;
        assert_eq!(names, ["rex", "rex-1", "rex-2"]);
        Ok(())
    }

    #[sqlx::test]
    async fn independent_keys_racing_for_one_name_both_register(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let a = request(1, &issue(&pool, "a").await?);
        let b = request(2, &issue(&pool, "b").await?);
        let (Created(first, _), Created(second, _)) =
            tokio::try_join!(join(&pool, 1, &a), join(&pool, 2, &b))?
        else {
            panic!()
        };
        let mut names = [first.name, second.name];
        names.sort();
        assert_eq!(names, ["rex", "rex-1"]);
        assert_ne!(first.addresses, second.addresses);
        Ok(())
    }

    #[sqlx::test]
    async fn only_the_owner_can_reconnect_or_renew_after_reload(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let key = issue(&pool, "alice").await?;
        let mut req = request(1, &key);
        let Created(original, _) = join(&pool, 1, &req).await? else {
            panic!()
        };
        sqlx::query("ALTER TABLE tailnet_nodes DROP COLUMN key_expires_at")
            .execute(&pool)
            .await?;
        create_tables(&pool).await?;
        let mut reader = pool.begin().await?;
        let nodes = load_nodes(&mut *reader).await?;
        assert!(nodes.len() == 1 && nodes[0].key_limit.is_none());
        // With the column in place a command must not wait for a long backup.
        tokio::time::timeout(Duration::from_secs(5), create_tables(&pool)).await??;
        drop(reader);
        let Known(known) = join(&pool, 1, &req).await? else {
            panic!()
        };
        assert_eq!(known.addresses, nodes[0].addresses);
        assert_eq!(known.addresses, original.addresses);
        assert!(matches!(join(&pool, 2, &req).await?, WrongMachine));
        req.old_node_key = req.node_key;
        req.node_key = NodeKey([3; 32]);
        assert!(matches!(join(&pool, 2, &req).await?, Refused));
        req.auth = None;
        let Renewed(new) = join(&pool, 1, &req).await? else {
            panic!()
        };
        assert_eq!(
            (new.id, new.name, new.addresses),
            (original.id, original.name, original.addresses)
        );
        assert_eq!(load_nodes(&pool).await?[0].node_key, req.node_key);
        assert!(matches!(join(&pool, 1, &request(1, &key)).await?, Refused));
        Ok(())
    }

    #[sqlx::test]
    async fn an_expired_key_returns_only_with_a_fresh_join_key_of_its_owner(
        pool: PgPool,
    ) -> Result<()> {
        create_tables(&pool).await?;
        let mut req = request(1, &issue(&pool, "alice").await?);
        let Created(first, _) = join(&pool, 1, &req).await? else {
            panic!()
        };
        let expire = "UPDATE tailnet_nodes SET key_expires_at = clock_timestamp()";
        let later = format!("{expire} + interval '1 hour'");
        sqlx::query(sqlx::AssertSqlSafe(later))
            .execute(&pool)
            .await?;
        let limit = load_nodes(&pool).await?[0].key_limit;
        (req.old_node_key, req.node_key, req.auth) = (req.node_key, NodeKey([2; 32]), None);
        let Renewed(node) = join(&pool, 1, &req).await? else {
            panic!()
        };
        assert!(limit.is_some() && node.key_limit == limit);

        sqlx::query(expire).execute(&pool).await?;
        let alice = issue(&pool, "alice").await?;
        let same = request(2, &alice);
        assert!(matches!(join(&pool, 1, &same).await?, Expired));
        assert!(matches!(join(&pool, 2, &same).await?, WrongMachine));
        let report = serde_json::from_value(serde_json::json!({
            "NodeKey":req.node_key, "OmitPeers":true, "Endpoints":["192.0.2.1:1"]
        }))?;
        let saved = update_reported(&pool, first.machine_key, 148, &report).await?;
        assert!(saved.is_none());
        (req.old_node_key, req.node_key) = (req.node_key, NodeKey([3; 32]));
        assert!(matches!(join(&pool, 1, &req).await?, Refused));
        req.auth = request(3, &issue(&pool, "bob").await?).auth;
        assert!(matches!(join(&pool, 1, &req).await?, Refused));
        req.auth = request(3, &alice).auth;
        let Approved(node) = join(&pool, 1, &req).await? else {
            panic!()
        };
        assert_eq!((node.id, node.name), (first.id, first.name));
        // The refused key stays usable.
        let unused: String =
            sqlx::query_scalar("SELECT user_name FROM tailnet_auth_keys WHERE used_at IS NULL")
                .fetch_one(&pool)
                .await?;
        assert_eq!(unused, "bob");
        Ok(())
    }

    #[sqlx::test]
    async fn failed_creation_leaves_the_join_key_usable_and_private(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let key = issue(&pool, "alice").await?;
        let req = request(1, &key);
        sqlx::query("ALTER SEQUENCE tailnet_nodes_id_seq RESTART WITH 4193791")
            .execute(&pool)
            .await?;
        let Err(error) = join(&pool, 1, &req).await else {
            panic!()
        };
        assert!(!format!("{error:?} {error}").contains(&key));
        assert!(load_nodes(&pool).await?.is_empty());
        sqlx::query("ALTER SEQUENCE tailnet_nodes_id_seq RESTART WITH 1")
            .execute(&pool)
            .await?;
        assert!(matches!(join(&pool, 1, &req).await?, Created(_, _)));
        // A broken sequence is a database error, not a name collision.
        sqlx::query("ALTER SEQUENCE tailnet_nodes_id_seq RESTART WITH 1")
            .execute(&pool)
            .await?;
        let next = request(2, &issue(&pool, "alice").await?);
        assert!(join(&pool, 2, &next).await.is_err());
        assert!(matches!(join(&pool, 2, &next).await?, Created(_, _)));
        Ok(())
    }

    #[sqlx::test]
    async fn node_ownership_takes_priority_over_a_fresh_join_key(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let a = issue(&pool, "alice").await?;
        let b = issue(&pool, "bob").await?;
        assert!(matches!(join(&pool, 1, &request(0, &a)).await?, Refused));
        assert!(matches!(
            join(&pool, 1, &request(1, "invalid")).await?,
            Refused
        ));
        assert!(matches!(
            join(&pool, 1, &request(1, &a)).await?,
            Created(_, _)
        ));
        let mut reconnect = request(1, &b);
        reconnect.hostinfo.as_mut().unwrap().hostname = "Changed Name".into();
        let Known(owner) = join(&pool, 1, &reconnect).await? else {
            panic!()
        };
        assert_eq!(owner.name, "changed-name");
        assert_eq!(owner.user_name, "alice");
        assert!(matches!(
            join(&pool, 2, &request(1, &b)).await?,
            WrongMachine
        ));
        assert!(matches!(
            join(&pool, 2, &request(2, &b)).await?,
            Created(_, _)
        ));
        Ok(())
    }

    #[sqlx::test]
    async fn reports_rename_the_owned_node_and_survive_reload(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let mut options = KeyOptions::new("alice");
        options.reusable = true;
        let key = create_key(&pool, options).await?.into_string();
        let req = request(1, &key);
        let Created(first, _) = join(&pool, 1, &req).await? else {
            panic!()
        };
        let Created(second, _) = join(&pool, 2, &request(2, &key)).await? else {
            panic!()
        };
        let mut map: MapRequest = serde_json::from_value(serde_json::json!({
            "Version": 1, "NodeKey": req.node_key, "DiscoKey": DiscoKey([7;32]),
            "Endpoints": ["192.0.2.1:41641", "[2001:db8::1]:41641"],
            "Hostinfo": {"Hostname":"Rex", "OS":"O'S", "IPNVersion":"1.104.7", "NetInfo":{"PreferredDERP": 999}}
        }))?;
        assert!(
            update_reported(&pool, second.machine_key, 149, &map)
                .await?
                .is_none()
        );
        map.hostinfo.as_mut().unwrap().hostname = "New.Name".into();
        let updated = update_reported(&pool, first.machine_key, 149, &map)
            .await?
            .unwrap();
        assert_eq!(updated.name, "new-name");
        let nodes = load_nodes(&pool).await?;
        let saved = &nodes[0];
        assert_eq!(saved.created_at, first.created_at);
        assert_eq!(saved.addresses, first.addresses);
        assert_eq!(saved.name, "new-name");
        assert_eq!(saved.reported.cap, 149);
        assert_eq!(saved.reported.disco_key, Some(map.disco_key));
        assert_eq!(saved.reported.endpoints, map.endpoints);
        assert_eq!(saved.reported.home_derp(), 999);
        assert_eq!(saved.reported.hostinfo.os, "O'S");
        assert_eq!(saved.reported.hostinfo.ipn_version, "1.104.7");
        map.node_key = second.node_key;
        let other = update_reported(&pool, second.machine_key, 149, &map)
            .await?
            .unwrap();
        assert_eq!(other.name, "new-name-1");
        map.stream = true;
        map.disco_key = DiscoKey([8; 32]);
        map.hostinfo.as_mut().unwrap().hostname = "stale".into();
        map.endpoints.clear();
        let actor = Tailnet::start(pool.clone(), Default::default(), None, None, None).await?;
        let Answer::Stream(mut stream) = actor.map(second.machine_key, 149, map).await else {
            panic!("stream refused")
        };
        let node = stream.fetch(&actor).await.unwrap().node.unwrap();
        assert_eq!(node.name, "new-name-1.tailnet.internal.");
        assert_eq!(node.disco_key, saved.reported.disco_key);
        assert_eq!(node.endpoints, saved.reported.endpoints);
        let current = load_nodes(&pool).await?;
        assert_eq!(current[1].name, other.name);
        assert_eq!(current[1].reported.endpoints, node.endpoints);
        Ok(())
    }

    #[sqlx::test]
    async fn a_reconnecting_node_cannot_skip_host_validation(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let mut req = request(1, &issue(&pool, "alice").await?);
        join(&pool, 1, &req).await?;
        req.hostinfo.as_mut().unwrap().os = "x".repeat(65);
        assert!(matches!(
            join(&pool, 1, &req).await,
            Err(StoreError::InvalidHost)
        ));
        drop_tables(&pool).await?;
        req.hostinfo = None;
        assert!(matches!(
            join(&pool, 1, &req).await,
            Err(StoreError::Database(_))
        ));
        Ok(())
    }

    #[sqlx::test]
    async fn rejected_rows_do_not_leak_wire_keys_through_debug(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        sqlx::query("ALTER TABLE tailnet_nodes ADD CHECK (id < 0)")
            .execute(&pool)
            .await?;
        let key = issue(&pool, "alice").await?;
        let Err(error) = join(&pool, 17, &request(34, &key)).await else {
            panic!()
        };
        let text = format!("{error:?} {error}");
        assert!(
            !text.contains(&key)
                && !text.contains(&"11".repeat(16))
                && !text.contains(&"22".repeat(16))
        );
        Ok(())
    }

    #[sqlx::test]
    async fn a_duplicate_short_report_never_rewrites_the_row(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let req = request(1, &issue(&pool, "alice").await?);
        let Created(node, _) = join(&pool, 1, &req).await? else {
            panic!()
        };
        let mut report: MapRequest = serde_json::from_value(serde_json::json!({
            "NodeKey":node.node_key, "OmitPeers":true, "DiscoKey": DiscoKey([4; 32]),
            "Hostinfo":{"Hostname":"box","NetInfo":{"PreferredDERP":999}},
            "Endpoints":["192.0.2.10:1234"]
        }))?;
        update_reported(&pool, node.machine_key, 148, &report).await?;
        // Omitting NetInfo retains the same snapshot.
        report.hostinfo.as_mut().unwrap().net_info = None;
        let revision = || {
            sqlx::query_scalar::<_, String>("SELECT xmin::text FROM tailnet_nodes").fetch_one(&pool)
        };
        let before = revision().await?;
        let actor = Tailnet::start(pool.clone(), Default::default(), None, None, None).await?;
        assert!(matches!(
            actor.map(node.machine_key, 148, report).await,
            Answer::Reported
        ));
        assert_eq!(revision().await?, before);
        Ok(())
    }

    #[sqlx::test]
    async fn short_host_report_keeps_the_relay_until_the_next_network_check(
        pool: PgPool,
    ) -> Result<()> {
        create_tables(&pool).await?;
        let req = request(1, &issue(&pool, "alice").await?);
        let Created(node, _) = join(&pool, 1, &req).await? else {
            panic!()
        };
        for (host, relay) in [
            (serde_json::json!({"NetInfo":{"PreferredDERP":7}}), 7),
            (serde_json::json!({"Hostname":"new"}), 7),
            (serde_json::json!({"NetInfo":{}}), 0),
        ] {
            let req = serde_json::from_value(serde_json::json!({
                "NodeKey":node.node_key, "Hostinfo":host, "OmitPeers":true
            }))?;
            update_reported(&pool, node.machine_key, 148, &req).await?;
            assert_eq!(load_nodes(&pool).await?[0].reported.home_derp(), relay);
        }
        Ok(())
    }

    #[sqlx::test]
    async fn numbered_names_need_one_scan_even_when_the_base_is_truncated(
        pool: PgPool,
    ) -> Result<()> {
        create_tables(&pool).await?;
        let host = "x".repeat(80);
        let mut options = KeyOptions::new("alice");
        options.reusable = true;
        let key = create_key(&pool, options).await?.into_string();
        for n in 1..=11 {
            let mut req = request(n, &key);
            req.hostinfo.as_mut().unwrap().hostname.clone_from(&host);
            join(&pool, n, &req).await?;
        }
        let mut tx = pool.begin().await?;
        let scans = || {
            sqlx::query_scalar::<_, i64>(
                "SELECT seq_scan + idx_scan FROM pg_stat_xact_user_tables WHERE relname = 'tailnet_nodes'",
            )
        };
        let before = scans().fetch_one(&mut *tx).await?;
        assert_eq!(free_name(&mut tx, &host, 0).await?, node_name(&host, 11));
        assert_eq!(scans().fetch_one(&mut *tx).await? - before, 1);
        assert_eq!(free_name(&mut tx, &host, 3).await?, node_name(&host, 2));
        Ok(())
    }

    #[sqlx::test]
    async fn reading_a_report_locks_its_row_until_the_write(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let req = request(1, &issue(&pool, "alice").await?);
        join(&pool, 1, &req).await?;
        let mut tx = pool.begin().await?;
        assert!(find(&mut tx, req.node_key, None).await?.is_some());
        let result = sqlx::query("SELECT id FROM tailnet_nodes FOR UPDATE NOWAIT")
            .execute(&pool)
            .await;
        assert!(
            matches!(result, Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("55P03"))
        );
        Ok(())
    }

    #[sqlx::test]
    async fn a_short_report_with_no_endpoints_clears_the_last_address(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        let req = request(1, &issue(&pool, "alice").await?);
        let Created(node, _) = join(&pool, 1, &req).await? else {
            panic!()
        };
        let mut report: MapRequest = serde_json::from_value(serde_json::json!({
            "Version":148, "NodeKey":req.node_key, "OmitPeers":true,
            "DiscoKey":DiscoKey([7;32]), "Hostinfo":{"NetInfo":{"PreferredDERP":999}}
        }))?;
        report.endpoints = vec!["192.0.2.1:41641".parse()?; 65];
        update_reported(&pool, node.machine_key, 148, &report).await?;
        assert_eq!(load_nodes(&pool).await?[0].reported.endpoints.len(), 64);
        report.endpoints.truncate(1);
        update_reported(&pool, node.machine_key, 148, &report).await?;
        assert_eq!(load_nodes(&pool).await?[0].reported.endpoints.len(), 1);
        let empty = serde_json::from_value(serde_json::json!({
            "Version":148, "NodeKey":req.node_key, "OmitPeers":true
        }))?;
        update_reported(&pool, node.machine_key, 148, &empty).await?;
        let nodes = load_nodes(&pool).await?;
        assert!(nodes[0].reported.endpoints.is_empty());
        assert_eq!(nodes[0].reported.disco_key, Some(report.disco_key));
        assert_eq!(nodes[0].reported.home_derp(), 999);
        Ok(())
    }

    #[sqlx::test]
    async fn logout_checks_both_keys_and_timeout_removes_only_ephemeral_ids(
        pool: PgPool,
    ) -> Result<()> {
        create_tables(&pool).await?;
        let mut options = KeyOptions::new("alice");
        options.ephemeral = true;
        options.reusable = true;
        let key = create_key(&pool, options).await?.into_string();
        let Created(a, _) = join(&pool, 1, &request(1, &key)).await? else {
            panic!()
        };
        let Created(b, _) = join(&pool, 2, &request(2, &key)).await? else {
            panic!()
        };
        let key = issue(&pool, "alice").await?;
        let Created(c, _) = join(&pool, 3, &request(3, &key)).await? else {
            panic!()
        };
        assert_eq!(delete_node(&pool, b.machine_key, a.node_key).await?, None);
        assert_eq!(delete_ephemeral(&pool, &[a.id, c.id]).await?, [a.id]);
        assert_eq!(
            delete_node(&pool, c.machine_key, c.node_key).await?,
            Some(c.id)
        );
        let remaining = load_nodes(&pool).await?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, b.id);
        Ok(())
    }

    #[sqlx::test]
    async fn join_keys_are_fresh_redacted_and_stored_only_as_hashes(pool: PgPool) -> Result<()> {
        let mut tx = pool.begin().await?;
        create_tables(&mut *tx).await?;
        let key = create_key(&mut *tx, KeyOptions::new("alice")).await?;
        let debug = format!("{key:?}");
        let text = key.into_string();
        let hex = text.strip_prefix("nmjoin-").unwrap();
        assert!(hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!debug.contains(hex));
        let (hash, row, defaults): (Vec<u8>, String, bool) = sqlx::query_as(
            "SELECT hash, row_to_json(k)::text, user_name='alice' AND NOT ephemeral AND NOT reusable
                AND used_at IS NULL AND expires_at=now() + interval '1 hour' FROM tailnet_auth_keys k",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert!(defaults && !row.contains(hex));
        assert_eq!(hash, Sha256::digest(&text).as_slice());
        let other = create_key(
            &mut *tx,
            KeyOptions {
                lifetime: Duration::from_secs(90),
                ephemeral: true,
                reusable: true,
                user_name: "alice",
            },
        )
        .await?;
        assert!(other.into_string() != text);
        let custom: bool = sqlx::query_scalar(
            "SELECT ephemeral AND expires_at=now() + interval '90 seconds'
             FROM tailnet_auth_keys WHERE reusable",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert!(custom);
        Ok(())
    }

    #[sqlx::test]
    async fn keys_require_a_bounded_visible_user_name(pool: PgPool) -> Result<()> {
        create_tables(&pool).await?;
        for invalid in ["", "   ", "\u{200b}", "a\0b", &"a".repeat(129)] {
            assert!(create_key(&pool, KeyOptions::new(invalid)).await.is_err());
        }
        create_key(&pool, KeyOptions::new("李")).await?;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tailnet_auth_keys")
            .fetch_one(&pool)
            .await?;
        assert_eq!(count, 1);
        Ok(())
    }

    #[sqlx::test]
    async fn logins_replace_one_machine_then_the_busiest_networks_oldest(
        pool: PgPool,
    ) -> Result<()> {
        create_tables(&pool).await?;
        for n in (1..=200).chain([2, 201]) {
            let mut req = request(n, "");
            req.auth = None;
            let network = IpAddr::from([192, 0, 2, u8::from(n == 1)]);
            let login = Some(LoginAttempt {
                network,
                hash: None,
            });
            let (result, tx) =
                prepare_registration(&pool, MachineKey([n; 32]), 148, &req, login).await?;
            assert!(matches!(result, Link(_)));
            tx.commit().await?;
        }
        let machines: Vec<[u8; 32]> = sqlx::query_scalar("SELECT machine_key FROM tailnet_logins")
            .fetch_all(&pool)
            .await?;
        assert_eq!(machines.len(), 200);
        assert!(machines.contains(&[1; 32]) && machines.contains(&[2; 32]));
        assert!(!machines.contains(&[3; 32]) && machines.contains(&[201; 32]));
        Ok(())
    }

    #[sqlx::test]
    async fn bootstrap_is_repeatable_and_reset_drops_all_tailnet_tables(
        pool: PgPool,
    ) -> Result<()> {
        let mut tx = pool.begin().await?;
        create_tables(&mut *tx).await?;
        create_key(&mut *tx, KeyOptions::new("alice")).await?;
        create_tables(&mut *tx).await?;
        assert!(load_nodes(&mut *tx).await?.is_empty());
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tailnet_auth_keys")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(count, 1);
        drop_tables(&mut *tx).await?;
        drop_tables(&mut *tx).await?;
        let gone: bool = sqlx::query_scalar(
            "SELECT to_regclass('tailnet_nodes') IS NULL AND to_regclass('tailnet_auth_keys') IS NULL
             AND to_regclass('tailnet_logins') IS NULL",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert!(gone);
        Ok(())
    }
}
