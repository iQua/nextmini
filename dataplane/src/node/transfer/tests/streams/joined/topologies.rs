use super::*;
use std::collections::BTreeMap;

// Give every hop a socket and each receiving node one registration shared by
// all its trees. Halting a relay cancels every path running through that node.
async fn exercise(trees: &[Vec<(u32, u32)>], names: &[u32], dead: &[u32], early: bool, quic: bool) {
    let opts = Options {
        quic,
        queue_records: Some(1),
        ready: SECOND,
        ..Default::default()
    };
    let mut open = group_opening();
    open.trees = trees.len() as u16;
    open.symbols = 4;
    open.block_size = 2048;
    open.total = 64 * 1024 + 17;
    let src = Bytes::from_iter((0..open.total).map(|i| (i % 251) as u8));
    let mut actors = BTreeMap::new();
    let mut readers = BTreeMap::new();
    for &node in names {
        let actor = Actor::new(node);
        let (sink, file) = duplex(1024);
        let done = actor.register(open.key, open.total, sink).await.unwrap();
        actors.insert(node, actor);
        readers.insert(node, (file, done));
    }
    let mut survivors = JoinSet::new();
    let mut victims = JoinSet::new();
    let mut routes = vec![];
    let mut accepts = vec![];
    for edges in trees {
        let mut outgoing = BTreeMap::<_, Vec<_>>::new();
        let mut listeners = vec![];
        for &(from, to) in edges {
            let (mut link, accept) = hop(from as usize, to as usize, quic).await;
            // QUIC repeats a lost handshake packet only after about a second.
            // `ready` is for the transfer, not for the handshake.
            if let Link::Quic(dial) = &mut link {
                dial.wait_for(Option::is_some).await.unwrap();
            }
            accepts.push(accept.abort_handle());
            outgoing.entry(from).or_default().push((peer(to), link));
            listeners.push((to, accept));
        }
        routes.push((open, outgoing.remove(&1).unwrap()));
        open.header.path += 1;
        for (node, accept) in listeners {
            let next = outgoing.remove(&node).unwrap_or_default();
            let local = actors.get(&node).cloned();
            let fails = dead.contains(&node);
            let tasks = if fails { &mut victims } else { &mut survivors };
            tasks.spawn(async move {
                let Ok(mut socket) = accept.await else { return };
                let Ok(got) = Opening::read(&mut socket.0, opts.handshake).await else {
                    return;
                };
                if early && fails {
                    return;
                }
                let links = transfer::dial(next, opts);
                let _ = transfer::forward(node, got, socket, links, opts, local).await;
            });
        }
    }
    let data = BlockSource::new(src.clone(), open.total);
    let targets = names.to_vec();
    let send = tokio::spawn(async move {
        transfer::striped::send(
            routes,
            &targets,
            opts,
            data,
            &[],
            None,
            std::future::pending::<()>(),
        )
        .await
    });
    let mut prefix = vec![];
    if !early {
        // No receiver can have completed yet. Each sink holds half a block.
        let first = readers
            .get_mut(&names[0])
            .unwrap()
            .0
            .read_u8()
            .await
            .unwrap();
        assert_eq!(first, src[0]);
        prefix.push(first);
        victims.shutdown().await;
    }
    let mut checks = JoinSet::new();
    for (node, (mut file, done)) in readers {
        if dead.contains(&node) {
            continue;
        }
        let mut bytes = if node == names[0] {
            std::mem::take(&mut prefix)
        } else {
            vec![]
        };
        let src = src.clone();
        checks.spawn(async move {
            file.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(done.await.unwrap().unwrap(), open.header.label);
            assert_eq!(bytes.len(), src.len());
            assert!(bytes == src, "incorrect bytes at {node}");
        });
    }
    let (missing, delivered): (Vec<_>, Vec<_>) =
        names.iter().copied().partition(|n| dead.contains(n));
    let result = send.await.unwrap().unwrap();
    assert_eq!(
        result,
        outcome(&delivered, &missing),
        "quic={quic}, early={early}, dead={dead:?}"
    );
    checks.join_all().await;
    for accept in accepts {
        accept.abort();
    }
    survivors.shutdown().await;
    victims.shutdown().await;
}

async fn failures(trees: Vec<Vec<(u32, u32)>>, names: &[u32], losses: [u32; 2]) {
    for quic in [false, true] {
        for early in [true, false] {
            for n in 1..=2 {
                let dead = &losses[..n];
                timeout(12 * SECOND, exercise(&trees, names, dead, early, quic))
                    .await
                    .unwrap_or_else(|_| {
                        panic!("timed out: quic={quic}, early={early}, dead={dead:?}")
                    });
            }
        }
    }
}

#[tokio::test]
async fn two_reversed_chains_survive_relay_losses() {
    failures(
        vec![vec![(1, 2), (2, 3)], vec![(1, 3), (3, 2)]],
        &[2, 3],
        [2, 3],
    )
    .await;
}

#[tokio::test]
async fn complementary_branches_after_the_common_relay_dies() {
    failures(
        vec![vec![(1, 4), (4, 2), (1, 3)], vec![(1, 4), (4, 3), (1, 2)]],
        &[2, 3],
        [4, 2],
    )
    .await;
}

const MEMBERS: [u32; 7] = [2, 3, 4, 5, 6, 7, 8];

#[tokio::test]
async fn seven_trees_with_different_receiving_relays_survive_losses() {
    let trees = MEMBERS
        .into_iter()
        .map(|n| {
            let mut tree = vec![(1, n)];
            tree.extend(MEMBERS.into_iter().filter(|&m| m != n).map(|m| (n, m)));
            tree
        })
        .collect();
    failures(trees, &MEMBERS, [2, 5]).await;
}

#[tokio::test]
async fn seven_rotated_chains_survive_losses() {
    let mut receivers = MEMBERS;
    let trees = (0..receivers.len())
        .map(|_| {
            let mut tree = vec![(1, receivers[0])];
            tree.extend(receivers.windows(2).map(|p| (p[0], p[1])));
            receivers.rotate_left(1);
            tree
        })
        .collect();
    failures(trees, &MEMBERS, [2, 5]).await;
}
