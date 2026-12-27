//! Persistent identities only. Online status and expiry timers belong to the caller.

use anyhow::Result;
use sqlx::PgExecutor;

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

#[cfg(all(test, feature = "postgres-tests"))]
mod tests {
    use super::*;
    use sqlx::PgPool;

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
