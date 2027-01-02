use anyhow::Result as AnyResult;
use sqlx::PgConnection;
use tracing::{info, warn};

pub(crate) async fn apply_schema(conn: &mut PgConnection) -> AnyResult<()> {
    for &statement in SCHEMA_BOOTSTRAP {
        sqlx::query(statement).execute(&mut *conn).await?;
    }

    Ok(())
}

/// Only TCP links carry probes. Failing the insert tells the requester at once, while a
/// dropped probe looks like a slow one. `apply_schema` restores the normal trigger.
pub(super) async fn refuse_probes(conn: &mut PgConnection) -> AnyResult<()> {
    sqlx::query(
        r#"
CREATE OR REPLACE FUNCTION notify_probe_request_function()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Probes work only on TCP links. Set protocol = "tcp" in the controller configuration.'
        USING ERRCODE = 'feature_not_supported';
END;
$$ LANGUAGE plpgsql
"#,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Called only on an explicit reset, within the startup transaction.
pub(super) async fn reset_db(conn: &mut PgConnection) -> AnyResult<()> {
    warn!("Resetting controller database - dropping tables and reapplying schema...");

    // Drop controller-owned tables so schema bootstrap can be reapplied.
    controller::tailnet::store::drop_tables(&mut *conn).await?;
    for (table, sql) in [
        (
            "probe_requests",
            "DROP TABLE IF EXISTS probe_requests CASCADE",
        ),
        (
            "probe_results",
            "DROP TABLE IF EXISTS probe_results CASCADE",
        ),
        ("metrics", "DROP TABLE IF EXISTS metrics CASCADE"),
        ("app_flows", "DROP TABLE IF EXISTS app_flows CASCADE"),
        ("flow_routes", "DROP TABLE IF EXISTS flow_routes CASCADE"),
        ("flows", "DROP TABLE IF EXISTS flows CASCADE"),
        ("group_routes", "DROP TABLE IF EXISTS group_routes CASCADE"),
        (
            "group_members",
            "DROP TABLE IF EXISTS group_members CASCADE",
        ),
        ("groups", "DROP TABLE IF EXISTS groups CASCADE"),
        ("exits", "DROP TABLE IF EXISTS exits CASCADE"),
        ("routes", "DROP TABLE IF EXISTS routes CASCADE"),
        ("nodes", "DROP TABLE IF EXISTS nodes CASCADE"),
    ] {
        sqlx::query(sql).execute(&mut *conn).await?;
        info!("Dropped table {}.", table);
    }

    Ok(())
}

const SCHEMA_BOOTSTRAP: &[&str] = &[
    r#"
CREATE TABLE IF NOT EXISTS nodes (
    id SERIAL PRIMARY KEY,
    private_network_name TEXT,
    private_network_addr TEXT NOT NULL,
    public_network_addr TEXT NOT NULL
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS flows (
    id SERIAL PRIMARY KEY,
    src_node_id INTEGER NOT NULL,
    dst_node_id INTEGER NOT NULL,
    flow_len_type TEXT NOT NULL CHECK (flow_len_type IN ('bytes', 'duration')),
    flow_len_bytes BIGINT,
    flow_len_duration DOUBLE PRECISION,
    flow_rate BIGINT,
    flow_weight INTEGER,
    start_time BIGINT,
    finish_time BIGINT,
    is_finished BOOLEAN NOT NULL DEFAULT FALSE,
    is_probe BOOLEAN NOT NULL DEFAULT FALSE
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS routes (
    route_id SERIAL PRIMARY KEY,
    src_node_id INTEGER NOT NULL,
    dst_node_id INTEGER NOT NULL,
    edges JSONB NOT NULL
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS exits (
    node_id INTEGER NOT NULL,
    destination TEXT NOT NULL,
    priority INTEGER NOT NULL
)
"#,
    // File imports and direct SQL writes must store the same spelling. Leave
    // numeric endings alone, including a mistyped address with a final dot.
    r#"
CREATE OR REPLACE FUNCTION normalize_exit_name()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.destination COLLATE "C" ~ '[.][a-zA-Z0-9-]*[a-zA-Z-][a-zA-Z0-9-]*[.]?$' THEN
        NEW.destination := lower(rtrim(NEW.destination, '.') COLLATE "C");
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql
"#,
    "DROP TRIGGER IF EXISTS exit_name ON exits",
    r#"
CREATE TRIGGER exit_name BEFORE INSERT OR UPDATE OF destination ON exits
FOR EACH ROW EXECUTE FUNCTION normalize_exit_name()
"#,
    // PostgreSQL folds identical notifications in one transaction into one.
    r#"
CREATE OR REPLACE FUNCTION notify_exits_change()
RETURNS TRIGGER AS $$
BEGIN
    NOTIFY auto_sync_exits;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql
"#,
    "DROP TRIGGER IF EXISTS exits_change ON exits",
    r#"
CREATE TRIGGER exits_change
AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON exits
FOR EACH STATEMENT EXECUTE FUNCTION notify_exits_change()
"#,
    r#"
CREATE TABLE IF NOT EXISTS flow_routes (
    flow_id INTEGER NOT NULL,
    route_id INTEGER NOT NULL,
    PRIMARY KEY (flow_id, route_id),
    FOREIGN KEY (flow_id) REFERENCES flows(id) ON DELETE CASCADE,
    FOREIGN KEY (route_id) REFERENCES routes(route_id) ON DELETE CASCADE
)
"#,
    "CREATE INDEX IF NOT EXISTS idx_flow_routes_flow_id ON flow_routes(flow_id)",
    r#"
CREATE TABLE IF NOT EXISTS metrics (
    id SERIAL PRIMARY KEY,
    flow_id BYTEA NOT NULL,
    local_node_id INTEGER NOT NULL,
    remote_node_id INTEGER NOT NULL,
    bytes BIGINT NOT NULL,
    time_read TIMESTAMP WITH TIME ZONE NOT NULL
)
"#,
    // CREATE TABLE IF NOT EXISTS does not change the types of existing columns.
    r#"
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'metrics'::regclass
               AND attname = 'bytes' AND atttypid = 'integer'::regtype) THEN
        ALTER TABLE metrics ALTER COLUMN bytes TYPE BIGINT;
    END IF;
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'flows'::regclass
               AND attname = 'flow_rate' AND atttypid = 'integer'::regtype) THEN
        ALTER TABLE flows ALTER COLUMN flow_rate TYPE BIGINT;
    END IF;
END $$
"#,
    r#"
CREATE TABLE IF NOT EXISTS app_flows (
    id SERIAL PRIMARY KEY,
    flow_id BYTEA NOT NULL,
    start_time BIGINT NOT NULL,
    src_node_id INTEGER,
    dst_node_id INTEGER,
    is_finished BOOLEAN NOT NULL DEFAULT FALSE,
    finish_time BIGINT,
    route_id INTEGER,
    UNIQUE (flow_id, start_time)
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS groups (
    id SERIAL PRIMARY KEY,
    label TEXT UNIQUE NOT NULL,
    src_node_id INTEGER NOT NULL,
    group_ip TEXT UNIQUE NOT NULL,
    created_at BIGINT DEFAULT (EXTRACT(EPOCH FROM NOW())::BIGINT * 1000)
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS group_members (
    group_id INTEGER NOT NULL REFERENCES groups (id) ON DELETE CASCADE,
    node_id INTEGER NOT NULL,
    joined_at BIGINT DEFAULT (EXTRACT(EPOCH FROM NOW())::BIGINT * 1000),
    PRIMARY KEY (group_id, node_id)
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS group_routes (
    group_id INTEGER NOT NULL REFERENCES groups (id) ON DELETE CASCADE,
    tree_id INTEGER NOT NULL DEFAULT 0,
    src_node_id INTEGER NOT NULL,
    edges JSONB NOT NULL,
    weight DOUBLE PRECISION,
    updated_at BIGINT DEFAULT (EXTRACT(EPOCH FROM NOW())::BIGINT * 1000),
    PRIMARY KEY (group_id, tree_id),
    CONSTRAINT group_routes_tree_id_nonnegative CHECK (tree_id >= 0)
)
"#,
    "CREATE INDEX IF NOT EXISTS idx_group_routes_group_id ON group_routes (group_id)",
    "CREATE INDEX IF NOT EXISTS idx_group_routes_src_node_id ON group_routes (src_node_id)",
    r#"
CREATE TABLE IF NOT EXISTS probe_results (
    id SERIAL PRIMARY KEY,
    probe_id BIGINT NOT NULL,
    from_node_id INTEGER NOT NULL,
    to_node_id INTEGER NOT NULL,
    bandwidth_mbps DOUBLE PRECISION NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
)
"#,
    r#"
CREATE TABLE IF NOT EXISTS probe_requests (
    id SERIAL PRIMARY KEY,
    from_node_id INTEGER NOT NULL,
    to_node_id INTEGER NOT NULL,
    probe_bytes INTEGER NOT NULL DEFAULT 1360000,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
)
"#,
    r#"
CREATE OR REPLACE FUNCTION notify_probe_request_function()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify(
        'probe_requested',
        '{"id":"' || NEW.id || '","from_node_id":"' || NEW.from_node_id || '","to_node_id":"' || NEW.to_node_id || '","probe_bytes":"' || NEW.probe_bytes || '"}'
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql
"#,
    "DROP TRIGGER IF EXISTS probe_request_trigger ON probe_requests",
    r#"
CREATE TRIGGER probe_request_trigger
AFTER INSERT ON probe_requests
FOR EACH ROW
EXECUTE FUNCTION notify_probe_request_function()
"#,
    r#"
CREATE OR REPLACE FUNCTION notify_group_membership_change()
RETURNS TRIGGER AS $$
DECLARE gid INTEGER;
DECLARE nid INTEGER;
BEGIN
    IF (TG_OP = 'INSERT') THEN
        gid := NEW.group_id;
        nid := NEW.node_id;
    ELSE
        gid := OLD.group_id;
        nid := OLD.node_id;
    END IF;
    PERFORM pg_notify(
        'sync_group_routes',
        '{"group_id":"' || gid || '","node_id":"' || nid || '"}'
    );
    RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql
"#,
    "DROP TRIGGER IF EXISTS group_membership_change_trigger ON group_members",
    r#"
CREATE TRIGGER group_membership_change_trigger
AFTER INSERT OR DELETE ON group_members
FOR EACH ROW
EXECUTE FUNCTION notify_group_membership_change()
"#,
    r#"
CREATE OR REPLACE FUNCTION notify_trigger_function()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify(
        'auto_sync_routes',
        '{"op":"' || TG_OP || '","route_id":"' || COALESCE(NEW.route_id, OLD.route_id) || '"}'
    );
    RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql
"#,
    "DROP TRIGGER IF EXISTS new_flow_trigger ON routes",
    r#"
CREATE TRIGGER new_flow_trigger
AFTER INSERT OR UPDATE OR DELETE ON routes
FOR EACH ROW
EXECUTE FUNCTION notify_trigger_function()
"#,
    r#"
CREATE OR REPLACE FUNCTION notify_flow_trigger_function()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify(
        'auto_sync_flows',
        '{"newly_inserted_id":"' || NEW.id || '","src_node_id":"' || NEW.src_node_id || '","dst_node_id":"' || NEW.dst_node_id || '"}'
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql
"#,
    "DROP TRIGGER IF EXISTS flow_notification_trigger ON flows",
    r#"
CREATE TRIGGER flow_notification_trigger
AFTER INSERT ON flows
FOR EACH ROW
EXECUTE FUNCTION notify_flow_trigger_function()
"#,
];

#[cfg(all(test, feature = "postgres-tests"))]
mod tests {
    use crate::db::{add_group_member, create_group, load_group_members, remove_group_member};
    use sqlx::PgPool;
    use sqlx::types::time::OffsetDateTime;

    async fn apply_schema(pool: &PgPool) -> anyhow::Result<()> {
        let mut conn = pool.acquire().await?;
        super::apply_schema(&mut conn).await
    }

    #[sqlx::test]
    async fn exits_notify_once_per_committed_transaction(pool: PgPool) -> anyhow::Result<()> {
        use sqlx::Executor;

        apply_schema(&pool).await?;
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await?;
        listener.listen("auto_sync_exits").await?;
        for change in [
            "INSERT INTO exits VALUES (4, 'internet', 1), (5, 'internet', 2)",
            "UPDATE exits SET priority = priority + 1",
            "DELETE FROM exits WHERE node_id = 4",
            "TRUNCATE exits",
            "INSERT INTO exits VALUES (4, 'internet', 1); UPDATE exits SET node_id = 5; DELETE FROM exits",
        ] {
            let mut tx = pool.begin().await?;
            tx.execute(change).await?;
            // The marker follows this transaction's changes, even if no trigger fired.
            tx.execute("NOTIFY auto_sync_exits, 'end'").await?;
            tx.commit().await?;
            assert_eq!(listener.recv().await?.payload(), "", "{change}");
            assert_eq!(listener.recv().await?.payload(), "end", "{change}");
        }
        Ok(())
    }

    #[sqlx::test]
    async fn metric_bytes_survive_the_wire_and_insert_without_wrapping(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        apply_schema(&pool).await?;
        let mut metric = nextmini_messages::Metric {
            flow_id: [1; 16],
            local_node_id: 1,
            remote_node_id: 2,
            bytes: 3_000_000_000,
            time_read: OffsetDateTime::now_utc(),
        };
        for bytes in [3_000_000_000, 5_000_000_000, i64::MAX as u64] {
            metric.bytes = bytes;
            let decoded = rmp_serde::from_slice(&rmp_serde::to_vec(&metric)?)?;
            assert_eq!(
                crate::db::reports::insert_metrics(&pool, &[decoded]).await?,
                1
            );
        }
        let stored: Vec<i64> = sqlx::query_scalar("SELECT bytes FROM metrics ORDER BY id")
            .fetch_all(&pool)
            .await?;
        assert_eq!(stored, [3_000_000_000, 5_000_000_000, i64::MAX]);
        metric.bytes = u64::MAX;
        assert_eq!(
            crate::db::reports::insert_metrics(&pool, &[metric]).await?,
            0
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM metrics")
            .fetch_one(&pool)
            .await?;
        assert_eq!(count, 3);
        Ok(())
    }

    #[sqlx::test]
    async fn upgrades_existing_byte_columns_without_losing_samples(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        apply_schema(&pool).await?;
        sqlx::query("ALTER TABLE metrics ALTER COLUMN bytes TYPE INTEGER")
            .execute(&pool)
            .await?;
        sqlx::query("ALTER TABLE flows ALTER COLUMN flow_rate TYPE INTEGER")
            .execute(&pool)
            .await?;
        sqlx::query(
            "INSERT INTO metrics (flow_id, local_node_id, remote_node_id, bytes, time_read)
                     VALUES ('sample', 1, 2, 2147483647, now())",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_rate)
                     VALUES (1, 2, 'bytes', 12345)",
        )
        .execute(&pool)
        .await?;
        apply_schema(&pool).await?;
        apply_schema(&pool).await?;
        let bytes: i64 = sqlx::query_scalar("SELECT bytes FROM metrics")
            .fetch_one(&pool)
            .await?;
        let rate: i64 = sqlx::query_scalar("SELECT flow_rate FROM flows")
            .fetch_one(&pool)
            .await?;
        assert_eq!(bytes, 2_147_483_647);
        assert_eq!(rate, 12_345);
        Ok(())
    }

    // SQLx creates a separate database per test using DATABASE_URL.
    #[sqlx::test]
    async fn metric_timestamp_preserves_microseconds(pool: PgPool) -> anyhow::Result<()> {
        apply_schema(&pool).await?;
        let timestamp = OffsetDateTime::from_unix_timestamp_nanos(1_234_567_000)?;
        let stored: OffsetDateTime = sqlx::query_scalar(
            "INSERT INTO metrics (flow_id, local_node_id, remote_node_id, bytes, time_read)
             VALUES ($1, 1, 2, 64, $2) RETURNING time_read",
        )
        .bind(&[0u8; 16][..])
        .bind(timestamp)
        .fetch_one(&pool)
        .await?;
        assert_eq!(stored, timestamp);
        Ok(())
    }

    #[sqlx::test]
    async fn group_membership_round_trips_through_postgres(pool: PgPool) -> anyhow::Result<()> {
        apply_schema(&pool).await?;
        let group =
            create_group(&pool, "test", 1, "239.0.0.0".parse()?, "255.0.0.0".parse()?).await?;
        add_group_member(&pool, group.id, 2).await?;
        let members = load_group_members(&pool, group.id).await?;
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].node_id, 2);

        remove_group_member(&pool, group.id, 2).await?;
        assert!(load_group_members(&pool, group.id).await?.is_empty());
        Ok(())
    }
}
