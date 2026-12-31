use std::net::Ipv4Addr;

use anyhow::{Context, Result as AnyResult};
use sqlx::{Pool, Postgres};

use crate::models::{Group, GroupMember};
use crate::utils::{allocate_multicast_ip, tree_path_number};

pub async fn create_group(
    db_pool: &Pool<Postgres>,
    label: &str,
    src_node_id: usize,
    base_addr: Ipv4Addr,
    mask: Ipv4Addr,
) -> AnyResult<Group> {
    let mut tx = db_pool.begin().await?;
    let next_id: i64 = sqlx::query_scalar("SELECT nextval('groups_id_seq')")
        .fetch_one(&mut *tx)
        .await?;
    if next_id < 0 {
        anyhow::bail!("groups_id_seq produced a negative id: {next_id}");
    }
    let next_id = usize::try_from(next_id).context("groups_id_seq produced out-of-range id")?;
    tree_path_number(next_id, 0).map_err(anyhow::Error::msg)?;

    let group_ip = allocate_multicast_ip(base_addr, mask, next_id as u32);
    let group_ip_string = group_ip.to_string();

    let group = sqlx::query_as::<_, Group>(
        r#"
        INSERT INTO groups (id, label, src_node_id, group_ip)
        VALUES ($1, $2, $3, $4)
        RETURNING id, src_node_id, group_ip
        "#,
    )
    .bind(next_id as i32)
    .bind(label)
    .bind(src_node_id as i32)
    .bind(&group_ip_string)
    .fetch_one(&mut *tx)
    .await
    .map_err(
        |error| match error.as_database_error().and_then(|e| e.constraint()) {
            Some("groups_label_key") => anyhow::anyhow!("a group with this label already exists"),
            Some("groups_group_ip_key") => anyhow::anyhow!("no multicast address is left"),
            _ => error.into(),
        },
    )?;

    tx.commit().await?;
    Ok(group)
}

pub async fn add_group_member(
    db_pool: &Pool<Postgres>,
    group_id: i32,
    node_id: usize,
) -> AnyResult<()> {
    sqlx::query(
        r#"
        INSERT INTO group_members (group_id, node_id)
        VALUES ($1, $2)
        ON CONFLICT DO NOTHING
        "#,
    )
    .bind(group_id)
    .bind(node_id as i32)
    .execute(db_pool)
    .await?;
    Ok(())
}

pub async fn remove_group_member(
    db_pool: &Pool<Postgres>,
    group_id: i32,
    node_id: usize,
) -> AnyResult<()> {
    sqlx::query(
        r#"
        DELETE FROM group_members
        WHERE group_id = $1 AND node_id = $2
        "#,
    )
    .bind(group_id)
    .bind(node_id as i32)
    .execute(db_pool)
    .await?;
    Ok(())
}

pub async fn load_group_directory(db_pool: &Pool<Postgres>) -> AnyResult<Vec<Group>> {
    let groups = sqlx::query_as::<_, Group>(
        r#"
        SELECT id, src_node_id, group_ip
        FROM groups
        ORDER BY id
        "#,
    )
    .fetch_all(db_pool)
    .await?;
    Ok(groups)
}

pub async fn load_group_members(
    db_pool: &Pool<Postgres>,
    group_id: i32,
) -> AnyResult<Vec<GroupMember>> {
    let members = sqlx::query_as::<_, GroupMember>(
        r#"
        SELECT node_id
        FROM group_members
        WHERE group_id = $1
        ORDER BY node_id
        "#,
    )
    .bind(group_id)
    .fetch_all(db_pool)
    .await?;
    Ok(members)
}
