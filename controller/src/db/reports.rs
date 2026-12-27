//! Finish each report in one round trip so a busy connection can still read pings.
//! Out-of-range wire integers become NULL and are filtered before the write.

use nextmini_messages::{AppFlow, FlowFinishedInfo, Metric, RouteAssignment, UserFlowStart};
use sqlx::{PgPool, Result};

pub(crate) async fn insert_metrics(pool: &PgPool, metrics: &[Metric]) -> Result<u64> {
    let (ids, local, remote, bytes, times): (Vec<_>, Vec<_>, Vec<_>, Vec<_>, Vec<_>) = metrics
        .iter()
        .map(|m| {
            (
                m.flow_id.as_slice(),
                i32::try_from(m.local_node_id).ok(),
                i32::try_from(m.remote_node_id).ok(),
                i64::try_from(m.bytes).ok(),
                m.time_read,
            )
        })
        .collect();
    let result = sqlx::query(
        "INSERT INTO metrics (flow_id, local_node_id, remote_node_id, bytes, time_read)
         SELECT * FROM UNNEST($1::bytea[], $2::int[], $3::int[], $4::bigint[], $5::timestamptz[])
             AS m(flow_id, local_node_id, remote_node_id, bytes, time_read)
         WHERE local_node_id IS NOT NULL AND remote_node_id IS NOT NULL AND bytes > 0
         ON CONFLICT DO NOTHING",
    )
    .bind(ids)
    .bind(local)
    .bind(remote)
    .bind(bytes)
    .bind(times)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

pub(crate) async fn insert_app_flows(pool: &PgPool, flows: &[AppFlow]) -> Result<u64> {
    let (ids, times, sources, destinations): (Vec<_>, Vec<_>, Vec<_>, Vec<_>) = flows
        .iter()
        .map(|f| {
            (
                f.flow_id.as_slice(),
                f.start_time,
                i32::try_from(f.src_node_id).ok(),
                i32::try_from(f.dst_node_id).ok(),
            )
        })
        .collect();
    // Deduplicate before allocating serial IDs. ON CONFLICT also covers concurrent senders.
    let result = sqlx::query(
        "INSERT INTO app_flows (flow_id, start_time, src_node_id, dst_node_id)
         SELECT DISTINCT ON (r.flow_id, r.start_time) r.flow_id, r.start_time, r.src, r.dst
         FROM UNNEST($1::bytea[], $2::bigint[], $3::int[], $4::int[])
             WITH ORDINALITY AS r(flow_id, start_time, src, dst, ord)
         WHERE r.src IS NOT NULL AND r.dst IS NOT NULL
           AND NOT EXISTS (SELECT FROM app_flows a
                           WHERE a.flow_id = r.flow_id AND a.start_time = r.start_time)
         ORDER BY r.flow_id, r.start_time, r.ord
         ON CONFLICT DO NOTHING",
    )
    .bind(ids)
    .bind(times)
    .bind(sources)
    .bind(destinations)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

// Updates return only the positions of missing rows. The caller already has their flow IDs.
pub(crate) async fn start_user_flows(pool: &PgPool, flows: &[UserFlowStart]) -> Result<Vec<i64>> {
    let (ids, times): (Vec<_>, Vec<_>) = flows
        .iter()
        .map(|f| (f.controller_id, f.start_time))
        .unzip();
    sqlx::query_scalar(
        "WITH report AS (
             SELECT DISTINCT ON (id) id, start_time, ord
             FROM UNNEST($1::int[], $2::bigint[]) WITH ORDINALITY AS r(id, start_time, ord)
             ORDER BY id, ord DESC
         ), updated AS (
             UPDATE flows f SET start_time = r.start_time
             FROM report r WHERE f.id = r.id
             RETURNING r.ord
         )
         SELECT ord FROM report EXCEPT SELECT ord FROM updated",
    )
    .bind(ids)
    .bind(times)
    .fetch_all(pool)
    .await
}

pub(crate) async fn assign_routes(
    pool: &PgPool,
    assignments: &[RouteAssignment],
) -> Result<Vec<i64>> {
    let (ids, times, routes): (Vec<_>, Vec<_>, Vec<_>) = assignments
        .iter()
        .map(|a| (a.flow_id.as_slice(), a.time, i32::try_from(a.route_id).ok()))
        .collect();
    // A node can change routes several times in one interval. The last valid assignment wins.
    sqlx::query_scalar(
        "WITH report AS (
             SELECT DISTINCT ON (flow_id, start_time) flow_id, start_time, route_id, ord
             FROM UNNEST($1::bytea[], $2::bigint[], $3::int[])
                 WITH ORDINALITY AS r(flow_id, start_time, route_id, ord)
             WHERE route_id IS NOT NULL
             ORDER BY flow_id, start_time, ord DESC
         ), updated AS (
             UPDATE app_flows a SET route_id = r.route_id
             FROM report r WHERE a.flow_id = r.flow_id AND a.start_time = r.start_time
             RETURNING r.ord
         )
         SELECT ord FROM report EXCEPT SELECT ord FROM updated",
    )
    .bind(ids)
    .bind(times)
    .bind(routes)
    .fetch_all(pool)
    .await
}

pub(crate) async fn finish_flows(pool: &PgPool, flows: &[FlowFinishedInfo]) -> Result<Vec<i64>> {
    let (controllers, ids, starts, finishes): (Vec<_>, Vec<_>, Vec<_>, Vec<_>) = flows
        .iter()
        .map(|f| {
            (
                f.controller_id,
                f.flow_id.as_slice(),
                f.start_time,
                f.finish_time,
            )
        })
        .collect();
    // A frame can mix controller and application flows. Preserve the first start if it
    // was missing, and the last finish, exactly as successive updates would.
    sqlx::query_scalar(
        "WITH report AS (
             SELECT * FROM UNNEST($1::int[], $2::bytea[], $3::bigint[], $4::bigint[])
                 WITH ORDINALITY AS r(id, flow_id, start_time, finish_time, ord)
         ), users AS (
             UPDATE flows f SET is_finished = TRUE, finish_time = r.finish_time,
                 start_time = COALESCE(f.start_time, r.start_time)
             FROM (
                 SELECT DISTINCT ON (id) id, finish_time,
                     first_value(start_time) OVER (PARTITION BY id ORDER BY ord) AS start_time
                 FROM report WHERE id IS NOT NULL ORDER BY id, ord DESC
             ) r WHERE f.id = r.id
             RETURNING f.id
         ), apps AS (
             UPDATE app_flows a SET is_finished = TRUE, finish_time = r.finish_time
             FROM (
                 SELECT DISTINCT ON (flow_id, start_time) flow_id, start_time, finish_time
                 FROM report WHERE id IS NULL ORDER BY flow_id, start_time, ord DESC
             ) r WHERE a.flow_id = r.flow_id AND a.start_time = r.start_time
             RETURNING a.flow_id, a.start_time
         )
         SELECT r.ord FROM report r
         LEFT JOIN users u ON u.id = r.id
         LEFT JOIN apps a ON r.id IS NULL AND a.flow_id = r.flow_id AND a.start_time = r.start_time
         WHERE u.id IS NULL AND a.flow_id IS NULL",
    )
    .bind(controllers)
    .bind(ids)
    .bind(starts)
    .bind(finishes)
    .fetch_all(pool)
    .await
}
