//! Requires a disposable PostgreSQL database.

use super::*;
use nextmini_messages::DataplaneToController::{JoinGroup, SetGroupRoutesMulti};
use sqlx::PgPool;

type Node = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn start(pool: PgPool, count: usize) -> AnyResult<(ConnectionContext, Vec<Node>)> {
    crate::db::apply_schema(&mut *pool.acquire().await?).await?;
    let context = context(pool);
    setup_notifications(&context.db_pool, context.events.clone()).await;
    let mut nodes = Vec::new();
    for id in 1..=count {
        let mut node = join(&context, id, &format!("192.0.2.{id}:1")).await;
        // The directory ends the first snapshot while there are no groups.
        while !matches!(
            read_control(&mut node).await,
            ControllerToDataplane::InstallGroupDirectory { .. }
        ) {}
        nodes.push(node);
    }
    Ok((context, nodes))
}

async fn group(context: &ConnectionContext, label: &str) -> AnyResult<usize> {
    let (base, mask) = (
        context.config.multicast_pool_base,
        context.config.multicast_pool_mask,
    );
    Ok(create_group(&context.db_pool, label, 1, base, mask)
        .await?
        .id as usize)
}

fn trees(group_id: usize, trees: &[&[(u32, u32)]]) -> DataplaneToController {
    let tree = |(tree_id, edges): (usize, &&[(u32, u32)])| GroupRouteTree {
        tree_id,
        weight: None,
        edges: edges.to_vec(),
    };
    SetGroupRoutesMulti {
        group_id,
        trees: trees.iter().enumerate().map(tree).collect(),
    }
}

async fn report(node: &mut Node, message: DataplaneToController) -> AnyResult<()> {
    node.send(Message::binary(rmp_serde::to_vec(&message)?))
        .await?;
    Ok(())
}

async fn installed(node: &mut Node, group: usize) -> usize {
    loop {
        if let ControllerToDataplane::InstallGroupRoutes {
            group_id, routes, ..
        } = read_control(node).await
            && group_id == group
        {
            return routes.len();
        }
    }
}

#[sqlx::test]
async fn joins_never_replace_new_group_routes_with_older_ones(pool: PgPool) -> AnyResult<()> {
    let (context, mut nodes) = start(pool, 5).await?;
    for round in 0..200 {
        let group = group(&context, &format!("round {round}")).await?;
        let (source, members) = nodes.split_first_mut().unwrap();
        for member in members {
            report(member, JoinGroup { group_id: group }).await?;
        }
        let star: &[_] = &[(1, 2), (1, 3), (1, 4), (1, 5)];
        report(source, trees(group, &[star; 3])).await?;
        // One list for each of the four joins and one for the new trees.
        let mut lists = Vec::new();
        for _ in 0..5 {
            lists.push(installed(source, group).await);
        }
        assert!(
            lists.is_sorted() && lists[4] == 3,
            "round {round}: {lists:?}"
        );
    }
    Ok(())
}

#[sqlx::test]
async fn a_node_only_in_the_removed_trees_gets_an_empty_list(pool: PgPool) -> AnyResult<()> {
    let (context, mut nodes) = start(pool, 3).await?;
    let group = group(&context, "moved").await?;
    report(&mut nodes[1], JoinGroup { group_id: group }).await?;
    installed(&mut nodes[1], group).await;
    report(&mut nodes[0], trees(group, &[&[(1, 3), (3, 2)]])).await?;
    assert_eq!(installed(&mut nodes[2], group).await, 1);
    report(&mut nodes[0], trees(group, &[&[(1, 2)]])).await?;
    while installed(&mut nodes[2], group).await > 0 {}
    Ok(())
}

/// A node that sends a `node_key`, with or without the marker for refusals.
async fn keyed(context: &ConnectionContext, id: usize, reads_refusals: bool) -> Node {
    let mut node = open(context).await;
    let tls = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let startup = DataplaneToController::StartUp {
        private_network_name: String::new(),
        private_network_addr: format!("192.0.2.{id}:1"),
        public_network_addr: format!("192.0.2.{id}:1"),
        node_id: Some(id),
        tls_key: tls.public_key_raw().to_vec(),
        invite: None,
        node_key: Some(format!("nodekey:{}", format!("4{id}").repeat(32))),
        reads_refusals,
        allow_exit: false,
    };
    report(&mut node, startup).await.unwrap();
    node
}

/// Every answer about a group call up to the next pong, which follows all earlier calls.
async fn answers(node: &mut Node) -> AnyResult<Vec<ControllerToDataplane>> {
    use ControllerToDataplane::{GroupCreated, GroupRefused};
    node.send(Message::Ping(vec![1].into())).await?;
    let mut answers = Vec::new();
    loop {
        match timeout(FRAME_TIMEOUT, node.next()).await?.unwrap()? {
            Message::Binary(data) => {
                let message = rmp_serde::from_slice(&data)?;
                if matches!(message, GroupCreated { .. } | GroupRefused { .. }) {
                    answers.push(message);
                }
            }
            Message::Pong(_) => return Ok(answers),
            other => anyhow::bail!("unexpected frame: {other:?}"),
        }
    }
}

#[sqlx::test]
async fn refused_group_calls_are_answered_in_order_and_not_to_an_older_node(
    pool: PgPool,
) -> AnyResult<()> {
    use DataplaneToController::{CreateGroup, LeaveGroup, SetGroupRoutes};
    let (context, _) = start(pool, 0).await?;
    let mut new = keyed(&context, 2, true).await;
    let mut old = keyed(&context, 3, false).await;
    let group = group(&context, "taken").await?;
    let twice = GroupRouteTree {
        tree_id: 4,
        weight: None,
        edges: vec![(2, 3)],
    };
    // An ID that wraps around to an existing group must not reach that group.
    let wrapped = (1 << 32) + group;
    for (node, free) in [(&mut new, "new"), (&mut old, "old")] {
        for label in ["taken", free] {
            report(
                node,
                CreateGroup {
                    label: label.into(),
                },
            )
            .await?;
        }
        for group_id in [99, wrapped] {
            report(node, JoinGroup { group_id }).await?;
            report(node, LeaveGroup { group_id }).await?;
        }
        for group_id in [99, group] {
            report(
                node,
                SetGroupRoutes {
                    group_id,
                    edges: vec![(2, 3)],
                },
            )
            .await?;
        }
        // A member may join twice and leave twice.
        for _ in 0..2 {
            report(node, JoinGroup { group_id: group }).await?;
        }
        for _ in 0..2 {
            report(node, LeaveGroup { group_id: group }).await?;
        }
    }
    let mut received = answers(&mut new).await?;
    let ControllerToDataplane::GroupCreated { group_id: own, .. } = received.remove(1) else {
        panic!("the free label comes second, after {received:?}");
    };
    let trees = vec![twice.clone(), twice];
    report(
        &mut new,
        SetGroupRoutesMulti {
            group_id: own,
            trees,
        },
    )
    .await?;
    received.extend(answers(&mut new).await?);
    let refused = |call, reason: &str| ControllerToDataplane::GroupRefused {
        call,
        reason: reason.into(),
    };
    let missing = "group 99 does not exist";
    let far = format!("group {wrapped} does not exist");
    let source = format!("only node 1, the source of group {group}, can set its routes");
    let double = format!("duplicate tree_id 4 for group {own}");
    let expected = [
        refused(
            GroupCall::Create("taken".into()),
            "a group with this label already exists",
        ),
        refused(GroupCall::Join(99), missing),
        refused(GroupCall::Leave(99), missing),
        refused(GroupCall::Join(wrapped), &far),
        refused(GroupCall::Leave(wrapped), &far),
        refused(GroupCall::SetRoutes(99), missing),
        refused(GroupCall::SetRoutes(group), &source),
        refused(GroupCall::SetRoutes(own), &double),
    ];
    assert_eq!(received, expected);
    // The old node keeps its connection and hears only of its new group.
    let received = answers(&mut old).await?;
    assert!(
        matches!(received[..], [ControllerToDataplane::GroupCreated { .. }]),
        "{received:?}"
    );
    Ok(())
}
