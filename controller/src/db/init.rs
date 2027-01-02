use anyhow::{Context, Result};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgConnection, PgPool};
use tracing::{info, warn};

use crate::config::Config;
use crate::utils::merge_all_routes;

use super::schema::{apply_schema, refuse_probes, reset_db};

pub fn connect_options(config: &Config) -> PgConnectOptions {
    let db = &config.db;
    PgConnectOptions::new()
        .host(&db.host)
        .port(db.port)
        .database(&db.database)
        .username(&db.user)
        .password(&db.password)
}

pub async fn init_db(config: &Config, reset: bool) -> Result<PgPool> {
    info!("Connecting to PostgreSQL.");
    let pool = PgPoolOptions::new()
        .max_connections(100)
        .min_connections(50)
        .connect_with(connect_options(config))
        .await
        .context("Failed to connect to PostgreSQL")?;

    initialize(&pool, config, reset).await?;
    Ok(pool)
}

async fn initialize(pool: &PgPool, config: &Config, reset: bool) -> Result<()> {
    let mut tx = pool.begin().await?;
    if reset {
        reset_db(&mut tx).await?;
    }
    // Older databases have routes but no exits table. An existing empty table is deliberate.
    let seed_exits: bool = sqlx::query_scalar("SELECT to_regclass('exits') IS NULL")
        .fetch_one(&mut *tx)
        .await?;
    apply_schema(&mut tx).await?;
    if config.protocol != nextmini_messages::Protocol::Tcp {
        refuse_probes(&mut tx).await?;
    }
    if let Some(tailnet) = &config.tailnet {
        controller::tailnet::store::create_tables(&mut *tx).await?;
        if seed_exits {
            for (index, exit) in tailnet.exits.iter().enumerate() {
                sqlx::query("INSERT INTO exits (node_id, destination, priority) SELECT $1, unnest($2::text[]), $3")
                    .bind(i32::try_from(exit.node)?)
                    .bind(&exit.to)
                    .bind(i32::try_from(index + 1)?)
                    .execute(&mut *tx)
                    .await?;
            }
        } else if !tailnet.exits.is_empty() {
            warn!(
                "Configured exits were not applied. The exits table determines which nodes to use. Add rows with INSERT INTO exits."
            );
        }
    }

    // Identical flow specifications and multiple paths for one pair are intentional.
    // Seed the experiment as a unit so a restart preserves IDs, edits and finished flows.
    let seeded: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM routes) OR EXISTS (SELECT FROM flows)")
            .fetch_one(&mut *tx)
            .await?;
    if !seeded {
        seed_routes(&mut tx, config).await?;
        seed_custom_flows(&mut tx, config).await?;
    } else if !config.routes.is_empty()
        || !config.flows.is_empty()
        || (config.routing.protocol.is_some() && config.topology.edges.iter().any(|(a, b)| a != b))
    {
        warn!(
            "The database already holds an experiment. Configured routes and flows were not applied. Use --reset-db or a new database to apply them."
        );
    }
    tx.commit().await?;
    Ok(())
}

async fn seed_routes(conn: &mut PgConnection, config: &Config) -> Result<()> {
    let routes = merge_all_routes(config);
    info!("Adding {} routes to the database.", routes.len());
    for (src, dst, edges) in routes {
        sqlx::query("INSERT INTO routes (src_node_id, dst_node_id, edges) VALUES ($1, $2, $3)")
            .bind(i32::try_from(src)?)
            .bind(i32::try_from(dst)?)
            .bind(sqlx::types::Json(edges))
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

async fn seed_custom_flows(conn: &mut PgConnection, config: &Config) -> Result<()> {
    info!(
        "Adding {} configured flows to the database.",
        config.flows.len()
    );
    for flow in &config.flows {
        let spec = flow.flow_spec.get_ref();
        let (length_type, bytes, duration) = match spec.flow_len {
            nextmini_messages::FlowLen::Bytes(n) => ("bytes", Some(i64::try_from(n)?), None),
            nextmini_messages::FlowLen::Duration(n) => ("duration", None, Some(n)),
        };

        sqlx::query(
            "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes,
                                flow_len_duration, flow_rate, flow_weight)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(i32::try_from(flow.src_node_id)?)
        .bind(i32::try_from(flow.dst_node_id)?)
        .bind(length_type)
        .bind(bytes)
        .bind(duration)
        .bind(spec.flow_rate.map(i64::try_from).transpose()?)
        .bind(spec.flow_weight.map(i32::try_from).transpose()?)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

#[cfg(all(test, feature = "postgres-tests"))]
mod tests {
    use super::*;

    fn exit_config() -> Config {
        toml::from_str(
            r#"
            [tailnet]
            listen = "127.0.0.1:0"
            server_url = "http://localhost"
            key_file = "tailnet.key"
            entry = 1
            entry_user = "alice"
            resolver = "9.9.9.9"
            [[tailnet.exits]]
            node = 4
            to = ["internet", "10.20.0.0/16"]
            [[tailnet.exits]]
            node = 2
            to = ["internet"]
            "#,
        )
        .unwrap()
    }

    #[sqlx::test]
    async fn exit_names_are_canonical_after_import_insert_and_update(pool: PgPool) -> Result<()> {
        let mut config = exit_config();
        config.tailnet.as_mut().unwrap().exits[0]
            .to
            .push("YouTube.CoM.".into());
        initialize(&pool, &config, false).await?;
        let node: i32 =
            sqlx::query_scalar("SELECT node_id FROM exits WHERE destination = 'youtube.com'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(node, 4);
        let inserted: String = sqlx::query_scalar(
            "INSERT INTO exits VALUES (2, 'Wiki.Example.ORG.', 3) RETURNING destination",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(inserted, "wiki.example.org");
        let changed: String = sqlx::query_scalar(
            "UPDATE exits SET destination = 'News.EXAMPLE.org' WHERE priority = 3 RETURNING destination"
        ).fetch_one(&pool).await?;
        assert_eq!(changed, "news.example.org");
        // Normalization must never turn an invalid destination into a valid address.
        let typo: String = sqlx::query_scalar(
            "INSERT INTO exits VALUES (2, '10.0.0.1.', 3) RETURNING destination",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(typo, "10.0.0.1.");
        Ok(())
    }

    #[sqlx::test]
    async fn an_upgrade_imports_exits_alongside_existing_routes(pool: PgPool) -> Result<()> {
        let config = exit_config();
        initialize(&pool, &config, false).await?;
        // Recreate the schema of an experiment from before the exits table.
        sqlx::query("DROP TABLE exits").execute(&pool).await?;
        sqlx::query(
            "INSERT INTO routes (src_node_id, dst_node_id, edges) VALUES (1, 4, '[[1,4]]')",
        )
        .execute(&pool)
        .await?;
        initialize(&pool, &config, false).await?;
        let nodes: Vec<i32> = sqlx::query_scalar(
            "SELECT node_id FROM exits WHERE destination = 'internet' ORDER BY priority",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(nodes, [4, 2]);
        let routes: i64 = sqlx::query_scalar("SELECT count(*) FROM routes")
            .fetch_one(&pool)
            .await?;
        assert_eq!(routes, 1);
        Ok(())
    }

    #[sqlx::test]
    async fn an_existing_exits_table_wins_even_when_empty(pool: PgPool) -> Result<()> {
        let config = exit_config();
        let rows = || {
            sqlx::query_as::<_, (i32, String, i32)>(
                "SELECT node_id, destination, priority FROM exits ORDER BY priority, destination",
            )
            .fetch_all(&pool)
        };
        // No routes or flows can tell us whether the database is new.
        initialize(&pool, &config, false).await?;
        let original = rows().await?;
        assert_eq!(
            original,
            [
                (4, "10.20.0.0/16".into(), 1),
                (4, "internet".into(), 1),
                (2, "internet".into(), 2),
            ]
        );
        sqlx::query("UPDATE exits SET node_id = 3 WHERE priority = 2")
            .execute(&pool)
            .await?;
        initialize(&pool, &config, false).await?;
        assert_eq!(rows().await?[2].0, 3);
        sqlx::query("DELETE FROM exits").execute(&pool).await?;
        initialize(&pool, &config, false).await?;
        assert!(rows().await?.is_empty());
        initialize(&pool, &config, true).await?;
        assert_eq!(rows().await?, original);
        Ok(())
    }

    #[sqlx::test]
    async fn tailnet_tables_are_optional_persistent_and_reset_together(pool: PgPool) -> Result<()> {
        use controller::tailnet::keys::{MachineKey, NodeKey};
        use controller::tailnet::store::{self, KeyOptions, Registration};

        let mut config = Config::default();
        initialize(&pool, &config, false).await?;
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regclass('tailnet_nodes') IS NULL AND to_regclass('tailnet_auth_keys') IS NULL",
        ).fetch_one(&pool).await?;
        assert!(absent);
        config.tailnet = Some(toml::from_str(
            r#"
            listen = "127.0.0.1:0"
            server_url = "http://localhost"
            key_file = "tailnet.key"
        "#,
        )?);
        initialize(&pool, &config, false).await?;
        let key = store::create_key(&pool, KeyOptions::new("alice")).await?;
        let req = serde_json::from_value(serde_json::json!({
            "NodeKey": NodeKey([1;32]), "Auth": {"AuthKey":key.into_string()}
        }))?;
        let (result, tx) =
            store::prepare_registration(&pool, MachineKey([1; 32]), 148, &req, None).await?;
        assert!(matches!(result, Registration::Created(..)));
        tx.commit().await?;
        let counts = || {
            sqlx::query_as::<_, (i64, i64)>(
                "SELECT (SELECT count(*) FROM tailnet_nodes), (SELECT count(*) FROM tailnet_auth_keys)",
            )
        };
        initialize(&pool, &config, false).await?;
        assert_eq!(counts().fetch_one(&pool).await?, (1, 1));
        initialize(&pool, &config, true).await?;
        assert_eq!(counts().fetch_one(&pool).await?, (0, 0));
        Ok(())
    }

    #[sqlx::test]
    async fn a_probe_is_refused_at_once_with_the_reason_unless_links_use_tcp(
        pool: PgPool,
    ) -> Result<()> {
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await?;
        listener.listen("probe_requested").await?;
        let probe = || {
            sqlx::query("INSERT INTO probe_requests (from_node_id, to_node_id) VALUES (2, 1)")
                .execute(&pool)
        };
        for protocol in ["wireguard", "quic", "tcp"] {
            let config = toml::from_str(&format!("protocol = '{protocol}'"))?;
            initialize(&pool, &config, false).await?;
            if protocol != "tcp" {
                let error = probe().await.unwrap_err().to_string();
                assert!(error.contains("protocol = \"tcp\""), "{error}");
            }
        }
        probe().await?;
        let request = listener.recv().await?;
        assert!(request.payload().contains(r#""from_node_id":"2""#));
        let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM probe_requests")
            .fetch_one(&pool)
            .await?;
        assert_eq!(stored, 1);
        Ok(())
    }

    #[sqlx::test]
    #[allow(clippy::disallowed_types)]
    async fn warns_once_when_a_kept_experiment_skips_configured_seeds(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        use tracing::instrument::WithSubscriber;

        let routes = "[[routes]]\nroute = [1, 2]";
        let flows = "[[flows]]\nsrc_node_id = 1\ndst_node_id = 2\nflow_spec = { flow_len = { Bytes = 10 } }";
        let generated = "[topology]\nedges = [[1, 2]]\n[routing]\nprotocol = 'shortest_path'";
        for (settings, expected) in [
            (routes, 0), // first start
            (routes, 1),
            (flows, 1),
            (generated, 1),
            (&format!("{routes}\n{flows}\n{generated}"), 1),
            ("[topology]\nedges = [[1, 2]]", 0),
            (
                "[topology]\nedges = [[1, 1]]\n[routing]\nprotocol = 'shortest_path'",
                0,
            ),
            ("", 0),
        ] {
            let config = toml::from_str(settings)?;
            let (reader, writer) = std::io::pipe()?;
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_writer(std::sync::Mutex::new(writer))
                .finish();
            initialize(&pool, &config, false)
                .with_subscriber(subscriber)
                .await?;
            let log = std::io::read_to_string(reader)?;
            let warnings = log.lines().filter(|line| {
                line.contains("routes and flows were not applied")
                    && line.contains("--reset-db")
                    && line.contains("new database")
            });
            assert_eq!(warnings.count(), expected, "{settings}: {log}");
        }
        Ok(())
    }

    // Requires a disposable PostgreSQL instance with permission to create test databases.
    #[sqlx::test]
    async fn restart_preserves_routes_duplicate_flow_specs_and_metrics(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        let config: Config = toml::from_str(
            r#"
            [topology]
            edges = [[1, 2]]
            [routing]
            protocol = "shortest_path"
            [[flows]]
            src_node_id = 1
            dst_node_id = 2
            flow_spec = { flow_len = { Bytes = 5000000000 }, flow_rate = 3000000000 }
            [[flows]]
            src_node_id = 1
            dst_node_id = 2
            flow_spec = { flow_len = { Bytes = 5000000000 }, flow_rate = 3000000000 }
        "#,
        )?;
        initialize(&pool, &config, false).await?;
        sqlx::query("UPDATE flows SET is_finished = true WHERE id = 1")
            .execute(&pool)
            .await?;
        sqlx::query(
            "INSERT INTO metrics (flow_id, local_node_id, remote_node_id, bytes, time_read)
                     VALUES ('sample', 1, 2, 42, now())",
        )
        .execute(&pool)
        .await?;
        let snapshot = "SELECT (SELECT jsonb_agg(r ORDER BY route_id) FROM routes r),
                               (SELECT jsonb_agg(f ORDER BY id) FROM flows f),
                               (SELECT jsonb_agg(m ORDER BY id) FROM metrics m)";
        type Snapshot = (serde_json::Value, serde_json::Value, serde_json::Value);
        let before: Snapshot = sqlx::query_as(snapshot).fetch_one(&pool).await?;
        assert_eq!(before.0.as_array().unwrap().len(), 2);
        assert_eq!(before.1.as_array().unwrap().len(), 2);
        assert_eq!(before.2[0]["bytes"], 42);
        initialize(&pool, &config, false).await?;
        let after: Snapshot = sqlx::query_as(snapshot).fetch_one(&pool).await?;
        assert_eq!(after, before);
        assert_eq!(after.1[0]["flow_rate"], 3_000_000_000_i64);
        assert_eq!(after.1[0]["flow_len_bytes"], 5_000_000_000_i64);

        initialize(&pool, &config, true).await?;
        let metrics: i64 = sqlx::query_scalar("SELECT count(*) FROM metrics")
            .fetch_one(&pool)
            .await?;
        let active: i64 = sqlx::query_scalar("SELECT count(*) FROM flows WHERE NOT is_finished")
            .fetch_one(&pool)
            .await?;
        assert_eq!((metrics, active), (0, 2));
        Ok(())
    }
}
