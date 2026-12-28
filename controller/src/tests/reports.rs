//! Requires a disposable PostgreSQL database. A pong covers all earlier report writes.

use super::*;
use nextmini_messages::{
    AppFlow, DataplaneToController as Report, FlowFinishedInfo, Metric, RouteAssignment,
    UserFlowStart,
};
use sqlx::PgPool;
use sqlx::types::time::OffsetDateTime;

async fn submit(
    node: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    reports: &[Report],
) -> AnyResult<()> {
    for report in reports {
        node.send(Message::binary(rmp_serde::to_vec(report)?))
            .await?;
    }
    node.send(Message::Ping(vec![1].into())).await?;
    timeout(Duration::from_secs(5), async {
        while !matches!(node.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await?;
    Ok(())
}

fn metric(bytes: u64) -> Metric {
    Metric {
        flow_id: [42; 16],
        local_node_id: 1,
        remote_node_id: 2,
        bytes,
        time_read: OffsetDateTime::UNIX_EPOCH,
    }
}

fn app(start_time: i64) -> AppFlow {
    AppFlow {
        flow_id: [42; 16],
        src_node_id: 1,
        dst_node_id: 2,
        start_time,
    }
}

fn route(time: i64, route_id: usize) -> RouteAssignment {
    RouteAssignment {
        flow_id: [42; 16],
        route_id,
        time,
    }
}

fn finish(controller_id: Option<i32>, start_time: i64) -> FlowFinishedInfo {
    FlowFinishedInfo {
        flow_id: [42; 16],
        controller_id,
        start_time,
        finish_time: start_time + 100,
    }
}

#[sqlx::test]
async fn repeated_finishes_report_every_missing_position_only(pool: PgPool) -> AnyResult<()> {
    db::apply_schema(&mut *pool.acquire().await?).await?;
    sqlx::query(
        "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes)
         VALUES (1, 2, 'bytes', 100)",
    )
    .execute(&pool)
    .await?;
    db::reports::insert_app_flows(&pool, &[app(10)]).await?;
    let flows = [
        finish(Some(1), 10),
        finish(None, 10),
        finish(Some(2), 10),
        finish(None, 20),
        finish(Some(1), 30),
        FlowFinishedInfo {
            finish_time: 99,
            ..finish(None, 10)
        },
        finish(None, 20),
        finish(Some(2), 30),
    ];
    for _ in 0..2 {
        let mut missing = db::reports::finish_flows(&pool, &flows).await?;
        missing.sort_unstable();
        assert_eq!(missing, [3, 4, 7, 8]);
        let times: (i64, i64, i64) = sqlx::query_as(
            "SELECT start_time, finish_time, (SELECT finish_time FROM app_flows) FROM flows",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(times, (10, 130, 99));
    }
    Ok(())
}

#[sqlx::test]
async fn a_metrics_primary_key_conflict_is_reported(pool: PgPool) -> AnyResult<()> {
    db::apply_schema(&mut *pool.acquire().await?).await?;
    // A restored table can have a serial sequence behind its data.
    sqlx::query(
        "INSERT INTO metrics (id, flow_id, local_node_id, remote_node_id, bytes, time_read)
         VALUES (1, 'sample', 1, 2, 42, now())",
    )
    .execute(&pool)
    .await?;
    let error = db::reports::insert_metrics(&pool, &[metric(42)])
        .await
        .unwrap_err();
    assert!(error.as_database_error().unwrap().is_unique_violation());
    Ok(())
}

#[sqlx::test]
async fn each_report_executes_one_statement_regardless_of_row_count(pool: PgPool) -> AnyResult<()> {
    db::apply_schema(&mut *pool.acquire().await?).await?;
    sqlx::query(
        "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes)
         SELECT 1, 2, 'bytes', 100 FROM generate_series(1, 512)",
    )
    .execute(&pool)
    .await?;
    // Plan execution counters are per session. Exclude the counter query itself.
    let session = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let executions = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(sum(generic_plans + custom_plans), 0)::bigint
             FROM pg_prepared_statements",
        )
        .persistent(false)
        .fetch_one(&session)
    };
    let mut node = join(&context(session.clone()), 1, "127.0.0.1:1").await;
    read_control(&mut node).await;
    submit(&mut node, &[]).await?;
    let mut counts = Vec::new();
    // The larger batches exceed the registration limit for every report kind.
    for n in [1, 32, 512] {
        let reports = [
            Report::Metrics {
                metrics: (1..=n).map(|_| metric(10)).collect(),
            },
            Report::UserFlowStart {
                flows: (1..=n)
                    .map(|id| UserFlowStart {
                        controller_id: id,
                        flow_id: [42; 16],
                        start_time: id.into(),
                    })
                    .collect(),
            },
            Report::AppFlowStart {
                appflows: (1..=n).map(|id| app(id.into())).collect(),
            },
            Report::RouteAssigned {
                assignments: (1..=n).map(|id| route(id.into(), 7)).collect(),
            },
            Report::FlowFinished {
                flows: (1..=n)
                    .flat_map(|id| [finish(Some(id), id.into()), finish(None, id.into())])
                    .collect(),
            },
        ];
        for report in reports {
            let before = executions().await?;
            submit(&mut node, &[report]).await?;
            counts.push(executions().await? - before);
        }
    }
    assert_eq!(
        counts, [1; 15],
        "metrics, user starts, app starts, routes and mixed finishes"
    );
    let finished: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM flows WHERE is_finished),
                (SELECT count(*) FROM app_flows WHERE is_finished AND route_id = 7)",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(finished, (512, 512));
    Ok(())
}

#[sqlx::test]
async fn invalid_rows_do_not_wrap_or_discard_valid_siblings(pool: PgPool) -> AnyResult<()> {
    db::apply_schema(&mut *pool.acquire().await?).await?;
    let mut node = join(&context(pool.clone()), 1, "127.0.0.1:1").await;
    read_control(&mut node).await;
    submit(
        &mut node,
        &[
            Report::Metrics {
                metrics: vec![
                    metric(3_000_000_000),
                    metric(0),
                    metric(u64::MAX),
                    Metric {
                        remote_node_id: usize::MAX,
                        ..metric(50)
                    },
                    metric(42),
                ],
            },
            Report::AppFlowStart {
                appflows: vec![
                    app(10),
                    AppFlow {
                        src_node_id: usize::MAX,
                        ..app(20)
                    },
                    app(30),
                ],
            },
            Report::RouteAssigned {
                assignments: vec![
                    route(10, 5),
                    route(30, usize::MAX),
                    route(40, 7),
                    route(10, usize::MAX),
                ],
            },
        ],
    )
    .await?;
    let samples: Vec<(i64, OffsetDateTime)> =
        sqlx::query_as("SELECT bytes, time_read FROM metrics ORDER BY bytes")
            .fetch_all(&pool)
            .await?;
    assert_eq!(
        samples,
        [
            (42, OffsetDateTime::UNIX_EPOCH),
            (3_000_000_000, OffsetDateTime::UNIX_EPOCH)
        ]
    );
    let rows: Vec<(i64, Option<i32>)> =
        sqlx::query_as("SELECT start_time, route_id FROM app_flows ORDER BY start_time")
            .fetch_all(&pool)
            .await?;
    assert_eq!(rows, [(10, Some(5)), (30, None)]);
    Ok(())
}

#[sqlx::test]
async fn replayed_batches_keep_each_flow_and_its_own_times(pool: PgPool) -> AnyResult<()> {
    db::apply_schema(&mut *pool.acquire().await?).await?;
    sqlx::query(
        "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes)
         VALUES (1, 2, 'bytes', 100), (1, 2, 'bytes', 200)",
    )
    .execute(&pool)
    .await?;
    let mut node = join(&context(pool.clone()), 1, "127.0.0.1:1").await;
    read_control(&mut node).await;
    let reports = [
        Report::UserFlowStart {
            flows: [1, 999]
                .map(|controller_id| UserFlowStart {
                    controller_id,
                    flow_id: [42; 16],
                    start_time: 5,
                })
                .into(),
        },
        Report::AppFlowStart {
            appflows: vec![app(10), app(10), app(20)],
        },
        Report::RouteAssigned {
            assignments: vec![route(10, 5), route(10, 6), route(20, 7)],
        },
        Report::FlowFinished {
            flows: vec![
                finish(Some(1), 8),
                finish(None, 20),
                finish(Some(999), 11),
                finish(None, 99),
                finish(Some(2), 9),
                finish(None, 10),
                finish(Some(2), 13),
            ],
        },
    ];
    submit(&mut node, &reports).await?;
    submit(&mut node, &reports).await?;
    let users: Vec<(i64, i64, bool)> =
        sqlx::query_as("SELECT start_time, finish_time, is_finished FROM flows ORDER BY id")
            .fetch_all(&pool)
            .await?;
    assert_eq!(users, [(5, 108, true), (9, 113, true)]);
    let apps: Vec<(i64, i64, bool, i32)> = sqlx::query_as(
        "SELECT start_time, finish_time, is_finished, route_id FROM app_flows ORDER BY start_time",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(apps, [(10, 110, true, 6), (20, 120, true, 7)]);
    let last: i64 = sqlx::query_scalar("SELECT last_value FROM app_flows_id_seq")
        .fetch_one(&pool)
        .await?;
    assert_eq!(
        last, 2,
        "replaying or repeating an app start must not consume IDs"
    );
    Ok(())
}
