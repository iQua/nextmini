//! Database access and controller-side database notifications.

mod events;
mod group_routes;
mod groups;
mod init;
mod notifications;
mod schema;

pub use events::DbEvent;
pub use groups::{
    add_group_member, create_group, load_group_directory, load_group_members, remove_group_member,
};
pub use init::init_db;
pub use notifications::{
    setup_flow_notification, setup_group_notification, setup_probe_notification,
    setup_route_notification,
};

pub(crate) use group_routes::{RecomputedGroupRoutes, recompute_group_routes};
#[cfg(all(test, feature = "postgres-tests"))]
pub(crate) use schema::apply_schema;

pub(crate) async fn insert_metric(
    pool: &sqlx::PgPool,
    metric: &nextmini_messages::Metric,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO metrics (flow_id, local_node_id, remote_node_id, bytes, time_read)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(metric.flow_id.as_ref())
    .bind(i32::try_from(metric.local_node_id)?)
    .bind(i32::try_from(metric.remote_node_id)?)
    .bind(i64::try_from(metric.bytes)?)
    .bind(metric.time_read)
    .execute(pool)
    .await?;
    Ok(())
}
