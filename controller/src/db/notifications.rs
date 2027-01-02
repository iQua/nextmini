use std::time::Duration;

use anyhow::Context;
use sqlx::postgres::PgListener;
use sqlx::{Executor, PgPool};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tracing::{info, warn};

use super::events::DbEvent;

async fn subscribe(pool: &PgPool) -> sqlx::Result<PgListener> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.eager_reconnect(false);
    listener
        .listen_all([
            "auto_sync_routes",
            "auto_sync_exits",
            "sync_routes",
            "sync_group_routes",
            "auto_sync_flows",
            "probe_requested",
        ])
        .await?;
    Ok(listener)
}

pub async fn setup_notifications(pool: &PgPool, sender: mpsc::Sender<DbEvent>) {
    // Finish the initial LISTEN before the controller starts accepting clients.
    let mut listener = subscribe(pool).await;
    let pool = pool.clone();
    tokio::spawn(async move {
        while !pool.is_closed() {
            match listener {
                Ok(active) => {
                    if let Err(e) = forward(active, &sender).await {
                        warn!(error = %e, "Lost the database notification listener");
                    }
                }
                Err(e) => {
                    warn!(error = %e, "Could not subscribe to database notifications");
                    sleep(Duration::from_secs(1)).await;
                }
            }
            listener = subscribe(&pool).await;
            // Routes and exits can be refreshed without a payload. Flow, group and
            // probe notifications sent during the gap are lost.
            if listener.is_ok()
                && (sender.send(DbEvent::RoutesChanged).await.is_err()
                    || sender.send(DbEvent::ExitsChanged).await.is_err())
            {
                return;
            }
        }
    });
}

async fn forward(mut listener: PgListener, sender: &mpsc::Sender<DbEvent>) -> anyhow::Result<()> {
    loop {
        let Ok(received) = timeout(Duration::from_secs(60), listener.try_recv()).await else {
            // A dead host can leave an idle socket open indefinitely.
            timeout(Duration::from_secs(10), listener.execute("SELECT 1")).await??;
            continue;
        };
        let notification = received?.context("connection closed")?;
        let channel = notification.channel();
        let Some(event) = parse_event(channel, notification.payload()) else {
            warn!(channel, "Ignored malformed database notification");
            continue;
        };
        info!(channel, ?event, "Received database notification");
        sender.send(event).await?;
    }
}

fn parse_event(channel: &str, payload: &str) -> Option<DbEvent> {
    if channel == "auto_sync_exits" {
        return Some(DbEvent::ExitsChanged);
    }
    if matches!(channel, "auto_sync_routes" | "sync_routes") {
        return Some(DbEvent::RoutesChanged);
    }
    let data: serde_json::Value = serde_json::from_str(payload).ok()?;
    let number = |field: &str| match data.get(field)? {
        serde_json::Value::String(s) => s.parse::<i32>().ok(),
        serde_json::Value::Number(n) => i32::try_from(n.as_i64()?).ok(),
        _ => None,
    };
    match channel {
        "auto_sync_flows" => Some(DbEvent::FlowInserted {
            flow_id: data.get("newly_inserted_id")?.as_str()?.parse().ok()?,
        }),
        "sync_group_routes" => Some(DbEvent::GroupRoutesSync {
            group_id: number("group_id")?,
            prior_nodes: number("node_id")
                .and_then(|id| u32::try_from(id).ok())
                .into_iter()
                .collect(),
        }),
        "probe_requested" => Some(DbEvent::ProbeRequested {
            id: number("id")?,
            from_node_id: number("from_node_id")?,
            to_node_id: number("to_node_id")?,
            probe_bytes: number("probe_bytes")?,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_changes_have_no_payload() {
        assert!(parse_event("auto_sync_exits", "").is_some());
    }

    #[test]
    fn parse_group_sync_payload_accepts_legacy_payload_without_node_id() {
        let payload = r#"{"group_id":"42"}"#;
        assert!(matches!(
            parse_event("sync_group_routes", payload),
            Some(DbEvent::GroupRoutesSync { group_id: 42, prior_nodes }) if prior_nodes.is_empty()
        ));
    }

    #[test]
    fn parse_group_sync_payload_extracts_node_id_hint() {
        let payload = r#"{"group_id":"7","node_id":"19"}"#;
        assert!(matches!(
            parse_event("sync_group_routes", payload),
            Some(DbEvent::GroupRoutesSync { group_id: 7, prior_nodes }) if prior_nodes == [19]
        ));
    }
}

#[cfg(all(test, feature = "postgres-tests"))]
mod postgres_tests {
    use super::DbEvent::*;
    use super::*;
    use tokio::time::{advance, pause, resume};

    const WAIT: Duration = Duration::from_secs(5);

    #[sqlx::test]
    async fn probes_the_idle_listening_connection(pool: sqlx::PgPool) -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        setup_notifications(&pool, tx).await;
        let pid: i32 = sqlx::query_scalar(
            "SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND query LIKE 'LISTEN %'",
        )
        .fetch_one(&pool)
        .await?;
        pause();
        advance(Duration::from_secs(60)).await;
        resume();
        timeout(WAIT, async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT query = 'SELECT 1' AND state = 'idle' FROM pg_stat_activity WHERE pid = $1",
            )
            .bind(pid)
            .fetch_one(&pool)
            .await?
            {}
            Ok::<_, sqlx::Error>(())
        })
        .await??;
        pool.execute("NOTIFY auto_sync_flows, '{\"newly_inserted_id\":\"4\"}'")
            .await?;
        assert!(matches!(
            timeout(WAIT, rx.recv()).await?,
            Some(FlowInserted { flow_id: 4 })
        ));
        Ok(())
    }

    #[sqlx::test]
    async fn a_lost_listener_resyncs_routes_and_resubscribes_to_all_channels(
        pool: sqlx::PgPool,
    ) -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(8);
        setup_notifications(&pool, tx).await;
        let killed = sqlx::query_scalar::<_, bool>(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE datname=current_database() AND query LIKE 'LISTEN %'",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(killed, [true]);
        assert!(matches!(
            timeout(WAIT, rx.recv()).await?,
            Some(RoutesChanged)
        ));

        assert!(matches!(
            timeout(WAIT, rx.recv()).await?,
            Some(ExitsChanged)
        ));

        pool.execute(r#"
            NOTIFY auto_sync_routes;
            NOTIFY auto_sync_exits;
            NOTIFY auto_sync_flows, '{"newly_inserted_id":"7"}';
            NOTIFY auto_sync_flows, 'malformed';
            NOTIFY auto_sync_flows, '{"newly_inserted_id":"3"}';
            NOTIFY sync_group_routes, '{"group_id":"9","node_id":"2"}';
            NOTIFY probe_requested, '{"id":"1","from_node_id":"2","to_node_id":"3","probe_bytes":"4"}';
            NOTIFY sync_routes;
        "#).await?;
        let mut events = Vec::new();
        for _ in 0..7 {
            events.push(timeout(WAIT, rx.recv()).await?.unwrap());
        }
        assert!(
            matches!(
                events.as_slice(),
                [
                    RoutesChanged,
                    ExitsChanged,
                    FlowInserted { flow_id: 7 },
                    FlowInserted { flow_id: 3 },
                    GroupRoutesSync {
                        group_id: 9,
                        prior_nodes
                    },
                    ProbeRequested {
                        id: 1,
                        from_node_id: 2,
                        to_node_id: 3,
                        probe_bytes: 4
                    },
                    RoutesChanged,
                ] if prior_nodes == &[2]
            ),
            "{events:?}"
        );
        Ok(())
    }
}
