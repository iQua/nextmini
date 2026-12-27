//! Persistent identities only. Online status and expiry timers belong to the caller.

use std::fmt::{self, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use anyhow::{Result, ensure};
use chacha20poly1305::aead::common::getrandom;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgRow;
use sqlx::types::{Json, time::OffsetDateTime};
use sqlx::{PgExecutor, Row};

use super::address::addresses;
use super::keys::{DiscoKey, MachineKey, NodeKey};
use super::messages::Hostinfo;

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
        )",
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn drop_tables(db: impl PgExecutor<'_>) -> Result<()> {
    sqlx::query("DROP TABLE IF EXISTS tailnet_nodes, tailnet_auth_keys")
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

pub async fn create_key(db: impl PgExecutor<'_>, options: KeyOptions<'_>) -> Result<JoinKey> {
    let user = options.user_name;
    ensure!(
        user.len() <= 128
            && !user.contains(char::is_control)
            && user
                .chars()
                .any(|c| c.is_alphanumeric() || c.is_ascii_graphic()),
        "expected a visible user name of at most 128 bytes"
    );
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

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct Reported {
    pub cap: u16,
    pub disco_key: Option<DiscoKey>,
    pub endpoints: Vec<SocketAddr>,
    pub hostinfo: Hostinfo,
}

impl Reported {
    pub fn home_derp(&self) -> i64 {
        self.hostinfo
            .net_info
            .as_ref()
            .map_or(0, |net| net.preferred_derp)
    }
}

#[derive(Clone)]
pub struct Device {
    pub id: i64,
    pub addresses: (Ipv4Addr, Ipv6Addr),
    pub machine_key: MachineKey,
    pub node_key: NodeKey,
    pub user_name: String,
    pub name: String,
    pub ephemeral: bool,
    pub created_at: OffsetDateTime,
    pub reported: Reported,
}

fn device(row: PgRow) -> Result<Device> {
    let id = row.try_get("id")?;
    Ok(Device {
        id,
        addresses: addresses(id)?,
        machine_key: MachineKey(row.try_get("machine_key")?),
        node_key: NodeKey(row.try_get("node_key")?),
        user_name: row.try_get("user_name")?,
        name: row.try_get("name")?,
        ephemeral: row.try_get("ephemeral")?,
        created_at: row.try_get("created_at")?,
        reported: row.try_get::<Json<Reported>, _>("reported")?.0,
    })
}

pub async fn load_nodes(db: impl PgExecutor<'_>) -> Result<Vec<Device>> {
    sqlx::query("SELECT * FROM tailnet_nodes ORDER BY id")
        .fetch_all(db)
        .await?
        .into_iter()
        .map(device)
        .collect()
}

#[cfg(all(test, feature = "postgres-tests"))]
mod tests {
    use super::*;
    use sqlx::PgPool;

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
    async fn bootstrap_is_repeatable_and_reset_drops_both_tables(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let mut tx = pool.begin().await?;
        create_tables(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO tailnet_auth_keys (hash,user_name,ephemeral,reusable,expires_at)
             VALUES ('sample', 'alice', false, false, now())",
        )
        .execute(&mut *tx)
        .await?;
        create_tables(&mut *tx).await?;
        assert!(load_nodes(&mut *tx).await?.is_empty());
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tailnet_auth_keys")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(count, 1);
        drop_tables(&mut *tx).await?;
        drop_tables(&mut *tx).await?;
        let gone: bool = sqlx::query_scalar(
            "SELECT to_regclass('tailnet_nodes') IS NULL AND to_regclass('tailnet_auth_keys') IS NULL",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert!(gone);
        Ok(())
    }
}
