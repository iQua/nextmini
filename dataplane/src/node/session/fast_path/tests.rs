use std::sync::Barrier;
use std::thread;
use std::time::Duration;

use super::*;
use crate::node::session::tbp_test_support::{ManifestSpec, TestEdges, framed_symbol};

const SID: SessionId = 0x7B9_0001;
/// Data socket every test symbol arrives on.
const SOCKET: u64 = 77;

/// A descriptor that arrived from neighbor `node` on [`SOCKET`].
fn via(node: NodeId) -> Option<InboundSocket> {
    Some(InboundSocket {
        node,
        socket_id: SOCKET,
    })
}

/// Family fast path for local node 2 (children 3 and 4 on tree 0), K = 4, 16-byte symbols,
/// 4 blocks.
fn family_fast_path(
    is_receiver: bool,
) -> (
    SessionFastPath,
    Option<mpsc::UnboundedReceiver<DecodeWorkItem>>,
) {
    let manifest = ManifestSpec::family(256, 64, 4).build();
    let (tx, rx) = mpsc::unbounded_channel();
    let fast_path = SessionFastPath::from_manifest(SID, 2, is_receiver, &manifest, 8, Some(tx))
        .expect("fast path");
    (fast_path, is_receiver.then_some(rx))
}

fn generated_fast_path() -> SessionFastPath {
    let mut spec = ManifestSpec::family(256, 64, 4);
    spec.tree_mode = TbpTreeMode::Generated;
    spec.tree_ids = vec![0, 1, 2, 3];
    spec.family_trees.clear();
    SessionFastPath::from_manifest(SID, 2, true, &spec.build(), 8, None).expect("fast path")
}

fn feed(
    fast_path: &SessionFastPath,
    edges: &TestEdges,
    block_id: u64,
    symbol_id: u32,
    tree_id: u16,
    generation: u16,
    payload_len: usize,
) -> SymbolOutcome {
    let symbol = framed_symbol(
        SID,
        block_id,
        symbol_id,
        tree_id,
        generation,
        &vec![symbol_id as u8; payload_len],
    );
    fast_path.handle_block_symbol(
        &symbol.framed,
        symbol.payload_range,
        &symbol.symbol,
        edges,
        Some(SOCKET),
    )
}

#[test]
fn family_fast_path_enqueues_decode_counts_and_forwards_in_order() {
    let (fast_path, rx) = family_fast_path(true);
    let mut rx = rx.expect("receiver decode channel");
    let edges = TestEdges::new(&[1, 3, 4, 5]);
    assert_eq!(fast_path.symbol_size, 16);
    assert_eq!(fast_path.tree_slot_count(), 1);
    assert_eq!(
        fast_path
            .tree_plan(0)
            .expect("family plan")
            .children
            .as_slice(),
        &[3, 4]
    );

    let outcome = feed(&fast_path, &edges, 1, 2, 0, 0, 16);
    assert_eq!(
        outcome,
        SymbolOutcome::Forwarded {
            capped_children: SmallVec::new()
        }
    );
    assert_eq!(edges.pushed(3), 1);
    assert_eq!(edges.pushed(4), 1);
    assert_eq!(edges.pushed(5), 0, "node 5 is not a tree child");
    assert_eq!(fast_path.rx_tree_count(0), 1);
    assert_eq!(fast_path.rx_total_symbols.load(Ordering::Relaxed), 1);
    assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 16);
    match rx.try_recv().expect("symbol queued for decode") {
        DecodeWorkItem::Symbol(raw) => {
            assert_eq!((raw.block_id, raw.symbol_id), (1, 2));
            assert_eq!(raw.payload.as_ref(), &[2u8; 16]);
        }
        other => panic!("unexpected decode item {other:?}"),
    }
    assert!(!fast_path.is_faulted());
}

#[test]
fn completed_blocks_skip_decode_but_still_count_and_forward() {
    let (fast_path, rx) = family_fast_path(true);
    let mut rx = rx.expect("receiver decode channel");
    let edges = TestEdges::new(&[3, 4]);
    assert!(fast_path.mark_block_complete(0));
    assert!(!fast_path.mark_block_complete(0));
    assert!(fast_path.is_block_complete(0));

    feed(&fast_path, &edges, 0, 1, 0, 0, 16);
    assert!(rx.try_recv().is_err(), "complete block must not be queued");
    assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(fast_path.rx_tree_count(0), 1);
    assert_eq!(edges.pushed(3), 1);
}

#[test]
fn relay_fast_path_forwards_without_decoding() {
    let (fast_path, rx) = family_fast_path(false);
    assert!(rx.is_none());
    let edges = TestEdges::new(&[3, 4]);
    assert!(matches!(
        feed(&fast_path, &edges, 0, 0, 0, 0, 16),
        SymbolOutcome::Forwarded { .. }
    ));
    assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
    assert!(
        fast_path
            .send_decode(DecodeWorkItem::EvaluateSourceDone { round_id: 0 })
            .is_err()
    );
    assert_eq!(edges.pushed(4), 1);
}

#[test]
fn invalid_symbols_are_rejected_and_fault_the_session() {
    struct Case {
        name: &'static str,
        block_id: u64,
        tree_id: u16,
        generation: u16,
        payload_len: usize,
        expected: TbpFaultReason,
    }
    let cases = [
        Case {
            name: "block out of range",
            block_id: 4,
            tree_id: 0,
            generation: 0,
            payload_len: 16,
            expected: TbpFaultReason::BlockIdOutOfRange,
        },
        Case {
            name: "wrong payload length",
            block_id: 0,
            tree_id: 0,
            generation: 0,
            payload_len: 15,
            expected: TbpFaultReason::PayloadLengthMismatch,
        },
        Case {
            name: "tree beyond slots",
            block_id: 0,
            tree_id: 900,
            generation: 0,
            payload_len: 16,
            expected: TbpFaultReason::TreeNotAdvertised,
        },
        Case {
            name: "family generation must be zero",
            block_id: 0,
            tree_id: 0,
            generation: 1,
            payload_len: 16,
            expected: TbpFaultReason::GenerationMismatch,
        },
    ];
    for case in cases {
        let (fast_path, rx) = family_fast_path(true);
        let mut rx = rx.expect("receiver decode channel");
        let edges = TestEdges::new(&[3, 4]);
        let outcome = feed(
            &fast_path,
            &edges,
            case.block_id,
            0,
            case.tree_id,
            case.generation,
            case.payload_len,
        );
        assert_eq!(
            outcome,
            SymbolOutcome::Rejected(case.expected),
            "{}",
            case.name
        );
        assert!(fast_path.is_faulted(), "{}", case.name);
        assert_eq!(
            fast_path.fault_reason(),
            Some(case.expected),
            "{}",
            case.name
        );
        assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 1);
        assert_eq!(fast_path.rx_total_symbols.load(Ordering::Relaxed), 0);
        assert!(rx.try_recv().is_err(), "{}: no decode enqueue", case.name);
        assert_eq!(edges.pushed(3), 0, "{}: no forwarding", case.name);
    }
}

#[test]
fn generated_mode_requires_matching_installed_generation() {
    let fast_path = generated_fast_path();
    let edges = TestEdges::new(&[3, 4, 5]);
    assert_eq!(
        feed(&fast_path, &edges, 0, 0, 1, 1, 16),
        SymbolOutcome::Rejected(TbpFaultReason::MissingTreePlan),
        "Generated mode never falls back to a routing table"
    );

    let fast_path = generated_fast_path();
    fast_path
        .install_tree_plan(1, TreePlan::from_edges(2, 3, vec![(1, 2), (2, 5)]))
        .expect("install generation 3");
    assert_eq!(
        feed(&fast_path, &edges, 0, 0, 1, 2, 16),
        SymbolOutcome::Rejected(TbpFaultReason::GenerationMismatch)
    );
    assert!(fast_path.is_faulted());
    assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 1);

    assert!(matches!(
        feed(&fast_path, &edges, 0, 1, 1, 3, 16),
        SymbolOutcome::Forwarded { .. }
    ));
    assert_eq!(edges.pushed(5), 1);
    assert_eq!(edges.pushed(3), 0);
}

#[test]
fn tree_plan_install_rules_and_descriptor_validation() {
    let (family, _) = family_fast_path(true);
    assert_eq!(
        family.install_tree_plan(0, TreePlan::from_edges(2, 1, vec![])),
        Err(TreePlanError::FamilyModeIsStatic)
    );

    let fast_path = generated_fast_path();
    assert_eq!(
        fast_path.install_tree_plan(0, TreePlan::from_edges(2, 0, vec![])),
        Err(TreePlanError::ZeroGeneration)
    );
    assert_eq!(
        fast_path.install_tree_plan(9, TreePlan::from_edges(2, 1, vec![])),
        Err(TreePlanError::TreeNotAdvertised { tree_id: 9 })
    );
    let plan = TreePlan::from_edges(2, 4, vec![(1, 2), (2, 3), (2, 3), (3, 4)]);
    assert_eq!(plan.children.as_slice(), &[3]);
    fast_path
        .install_tree_plan(2, plan.clone())
        .expect("install");
    let first = fast_path.tree_plan(2).expect("installed");
    fast_path
        .install_tree_plan(2, plan)
        .expect("idempotent install");
    assert!(
        Arc::ptr_eq(&first, &fast_path.tree_plan(2).expect("installed")),
        "identical re-install keeps the existing plan"
    );

    let edges = TestEdges::new(&[3, 4]);
    let installed = fast_path
        .install_descriptor(3, 7, vec![(1, 2), (2, 3), (2, 4)], via(1), edges.as_ref())
        .expect("descriptor with live child edges");
    assert_eq!(installed.generation, 7);
    assert_eq!(installed.children.as_slice(), &[3, 4]);
    assert!(!fast_path.is_faulted());
    assert_eq!(
        fast_path.install_descriptor(
            3,
            8,
            vec![(1, 2), (2, 5), (5, 3), (2, 4)],
            via(1),
            edges.as_ref()
        ),
        Err(TreePlanError::MissingChildEdge { child: 5 })
    );
    assert!(fast_path.is_faulted());
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::InvalidTreeDescriptor)
    );
    assert_eq!(fast_path.tree_plan(3).expect("old plan kept").generation, 7);
}

/// Every malformed or inconsistent descriptor is refused, faults the session
/// (`InvalidTreeDescriptor`, reported to the source as Abort) and leaves the slot untouched.
#[test]
fn bad_descriptors_fault_the_session_and_install_nothing() {
    // local node 2; receivers 2, 3, 4; overlay edges (1,2) (2,3) (2,4) (2,5) (5,3); source 1
    let good = vec![(1, 2), (2, 3), (2, 4)];
    struct Case {
        name: &'static str,
        tree_id: u16,
        generation: u16,
        edges: Vec<(u32, u32)>,
        from: Option<InboundSocket>,
        expected: TreePlanError,
    }
    let cases = [
        Case {
            name: "empty",
            tree_id: 1,
            generation: 1,
            edges: vec![],
            from: via(1),
            expected: TreePlanError::NotAnArborescence,
        },
        Case {
            name: "two parents",
            tree_id: 1,
            generation: 1,
            edges: vec![(1, 2), (2, 3), (2, 4), (5, 3), (2, 5)],
            from: via(1),
            expected: TreePlanError::NotAnArborescence,
        },
        Case {
            name: "cycle besides the root",
            tree_id: 1,
            generation: 1,
            edges: vec![(1, 2), (2, 4), (3, 5), (5, 3)],
            from: via(1),
            expected: TreePlanError::NotAnArborescence,
        },
        Case {
            name: "root is not the source",
            tree_id: 1,
            generation: 1,
            edges: vec![(5, 2), (2, 3), (2, 4)],
            from: via(5),
            expected: TreePlanError::RootMismatch { root: 5, source: 1 },
        },
        Case {
            name: "edge outside the overlay",
            tree_id: 1,
            generation: 1,
            edges: vec![(1, 2), (2, 3), (3, 4)],
            from: via(1),
            expected: TreePlanError::EdgeNotInOverlay { src: 3, dst: 4 },
        },
        Case {
            name: "receiver not spanned",
            tree_id: 1,
            generation: 1,
            edges: vec![(1, 2), (2, 3)],
            from: via(1),
            expected: TreePlanError::ReceiverNotSpanned { receiver: 4 },
        },
        Case {
            name: "arrived from a neighbor that is not the parent",
            tree_id: 1,
            generation: 1,
            edges: good.clone(),
            from: via(5),
            expected: TreePlanError::WrongParent {
                expected: Some(5),
                actual: Some(1),
            },
        },
        Case {
            name: "zero generation",
            tree_id: 1,
            generation: 0,
            edges: good.clone(),
            from: via(1),
            expected: TreePlanError::ZeroGeneration,
        },
        Case {
            name: "slot not advertised",
            tree_id: 9,
            generation: 1,
            edges: good.clone(),
            from: via(1),
            expected: TreePlanError::TreeNotAdvertised { tree_id: 9 },
        },
    ];
    for case in cases {
        let fast_path = generated_fast_path().with_source_node(1);
        let edges = TestEdges::new(&[1, 3, 4, 5]);
        assert_eq!(
            fast_path.install_descriptor(
                case.tree_id,
                case.generation,
                case.edges,
                case.from,
                edges.as_ref()
            ),
            Err(case.expected),
            "{}",
            case.name
        );
        assert_eq!(
            fast_path.fault_reason(),
            Some(TbpFaultReason::InvalidTreeDescriptor),
            "{}",
            case.name
        );
        assert!(
            (0..4).all(|tree| fast_path.tree_plan(tree).is_none()),
            "{}: nothing installed",
            case.name
        );
    }

    // the local node must be on the tree: a descriptor that does not reach node 2
    let fast_path = SessionFastPath::from_manifest(
        SID,
        5,
        false,
        &{
            let mut spec = ManifestSpec::family(256, 64, 4);
            spec.tree_mode = TbpTreeMode::Generated;
            spec.tree_ids = vec![0, 1, 2, 3];
            spec.family_trees.clear();
            spec.build()
        },
        8,
        None,
    )
    .expect("relay fast path")
    .with_source_node(1);
    assert_eq!(
        fast_path.install_descriptor(0, 1, good.clone(), None, TestEdges::new(&[3]).as_ref()),
        Err(TreePlanError::WrongParent {
            expected: None,
            actual: None
        })
    );
    assert!(fast_path.is_faulted());

    // a closed session refuses quietly (no fault)
    let fast_path = generated_fast_path();
    fast_path.close();
    assert_eq!(
        fast_path.install_descriptor(0, 1, good, via(1), TestEdges::new(&[3, 4]).as_ref()),
        Err(TreePlanError::Closed)
    );
    assert!(!fast_path.is_faulted());
}

/// Slot recycling: a newer generation replaces the slot plan, forwarding follows
/// only the new plan, `rx_tree_counts[k]` stays cumulative across generations, and a late
/// frame or descriptor of an older generation is rejected and faults the session instead of
/// being forwarded on the wrong children.
#[test]
fn slot_recycling_replaces_the_plan_and_rejects_older_generations() {
    let fast_path = generated_fast_path().with_source_node(1);
    let edges = TestEdges::new(&[3, 4, 5]);
    let first = vec![(1, 2), (2, 3), (2, 4)];
    let second = vec![(1, 2), (2, 5), (5, 3), (2, 4)];

    let plan = fast_path
        .install_descriptor(2, 1, first.clone(), via(1), edges.as_ref())
        .expect("generation 1");
    assert_eq!(plan.children.as_slice(), &[3, 4]);
    for esi in 0..3 {
        assert!(matches!(
            feed(&fast_path, &edges, 0, esi, 2, 1, 16),
            SymbolOutcome::Forwarded { .. }
        ));
    }
    assert_eq!(
        (edges.pushed(3), edges.pushed(4), edges.pushed(5)),
        (3, 3, 0)
    );

    // re-announcing the same (tree, generation, edges) is idempotent (re-activation)
    let again = fast_path
        .install_descriptor(2, 1, first.clone(), via(1), edges.as_ref())
        .expect("re-activation");
    assert!(Arc::ptr_eq(&plan, &again));
    // a different edge set under the same generation is a conflict
    let conflicting = generated_fast_path().with_source_node(1);
    conflicting
        .install_descriptor(2, 1, first.clone(), via(1), edges.as_ref())
        .expect("generation 1");
    assert_eq!(
        conflicting.install_descriptor(2, 1, second.clone(), via(1), edges.as_ref()),
        Err(TreePlanError::GenerationConflict { generation: 1 })
    );
    assert!(conflicting.is_faulted());

    // the slot is recycled under generation 2 for a new edge set
    let plan = fast_path
        .install_descriptor(2, 2, second.clone(), via(1), edges.as_ref())
        .expect("generation 2");
    assert_eq!(plan.generation, 2);
    assert_eq!(plan.children.as_slice(), &[5, 4]);
    for esi in 3..5 {
        assert!(matches!(
            feed(&fast_path, &edges, 0, esi, 2, 2, 16),
            SymbolOutcome::Forwarded { .. }
        ));
    }
    assert_eq!(
        (edges.pushed(3), edges.pushed(4), edges.pushed(5)),
        (3, 5, 2)
    );
    assert_eq!(
        fast_path.rx_tree_count(2),
        5,
        "rx_tree_counts[k] is cumulative across generations (monotone S_k)"
    );
    assert!(!fast_path.is_faulted());

    // a late frame of generation 1 is rejected and faults; it is not forwarded or counted
    assert_eq!(
        feed(&fast_path, &edges, 0, 9, 2, 1, 16),
        SymbolOutcome::Rejected(TbpFaultReason::GenerationMismatch)
    );
    assert_eq!(
        (edges.pushed(3), edges.pushed(4), edges.pushed(5)),
        (3, 5, 2)
    );
    assert_eq!(fast_path.rx_tree_count(2), 5);
    assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 1);
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::GenerationMismatch)
    );

    // generations are not ordered: any other generation replaces the slot (a node off the
    // newer trees may skip generations; F-hat = 0 at recycling rules out stale descriptors)
    let fresh = generated_fast_path().with_source_node(1);
    fresh
        .install_descriptor(2, 5, second, via(1), edges.as_ref())
        .expect("generation 5");
    fresh
        .install_descriptor(2, 2, first, via(1), edges.as_ref())
        .expect("generation 2 after 5");
    assert_eq!(fresh.tree_plan(2).expect("installed").generation, 2);
    assert!(!fresh.is_faulted());
}

/// The barrier holds per data socket: a symbol arriving on another socket than its plan's
/// descriptor (a reconnect) is rejected, and a replaced or closed child edge of an installed
/// plan is reported as stale (the session task faults), so nothing is silently lost.
#[test]
fn symbols_must_follow_their_descriptor_socket_and_child_edges_are_watched() {
    let fast_path = generated_fast_path().with_source_node(1);
    let edges = TestEdges::new(&[3, 4, 5]);
    let plan = fast_path
        .install_descriptor(1, 1, vec![(1, 2), (2, 3), (2, 4)], via(1), edges.as_ref())
        .expect("installed");
    assert_eq!(plan.inbound_socket, Some(SOCKET));
    assert_eq!(plan.child_epochs.as_slice(), &[(3, 1), (4, 1)]);
    assert_eq!(fast_path.stale_child_edge(edges.as_ref()), None);
    assert!(matches!(
        feed(&fast_path, &edges, 0, 0, 1, 1, 16),
        SymbolOutcome::Forwarded { .. }
    ));

    // the child edge to 4 is replaced (reconnect): its queued frames are gone
    edges.replace_edge(4);
    assert_eq!(fast_path.stale_child_edge(edges.as_ref()), Some(4));
    // an unused edge (5) being replaced is not a concern of this plan
    let other = generated_fast_path().with_source_node(1);
    let other_edges = TestEdges::new(&[3, 4, 5]);
    other
        .install_descriptor(
            1,
            1,
            vec![(1, 2), (2, 3), (2, 4)],
            via(1),
            other_edges.as_ref(),
        )
        .expect("installed");
    other_edges.replace_edge(5);
    assert_eq!(other.stale_child_edge(other_edges.as_ref()), None);

    // a symbol of the plan on a new socket from the same parent is rejected and faults
    let symbol = framed_symbol(SID, 0, 1, 1, 1, &[1u8; 16]);
    assert_eq!(
        fast_path.handle_block_symbol(
            &symbol.framed,
            symbol.payload_range.clone(),
            &symbol.symbol,
            edges.as_ref(),
            Some(SOCKET + 1),
        ),
        SymbolOutcome::Rejected(TbpFaultReason::InboundSocketMismatch)
    );
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::InboundSocketMismatch)
    );
    assert_eq!(fast_path.rx_tree_count(1), 1, "the frame was not counted");
}

#[test]
fn missing_child_edge_faults_but_forwards_to_live_children() {
    let (fast_path, _rx) = family_fast_path(true);
    let edges = TestEdges::new(&[3]);
    assert!(matches!(
        feed(&fast_path, &edges, 0, 0, 0, 0, 16),
        SymbolOutcome::Forwarded { .. }
    ));
    assert_eq!(edges.pushed(3), 1);
    assert!(fast_path.is_faulted());
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::MissingChildEdge)
    );
    assert_eq!(fast_path.forward_failures.load(Ordering::Relaxed), 1);
    assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 0);
    assert_eq!(
        fast_path.rx_tree_count(0),
        1,
        "the frame itself was accepted"
    );
}

#[test]
fn capped_children_are_reported_for_the_l2_wait() {
    let (fast_path, _rx) = family_fast_path(true);
    let edges = TestEdges::new(&[3, 4]);
    edges.set_cap(2);
    assert_eq!(
        feed(&fast_path, &edges, 0, 0, 0, 0, 16),
        SymbolOutcome::Forwarded {
            capped_children: SmallVec::new()
        }
    );
    let SymbolOutcome::Forwarded { capped_children } = feed(&fast_path, &edges, 0, 1, 0, 0, 16)
    else {
        panic!("expected forwarded outcome");
    };
    assert_eq!(capped_children.as_slice(), &[3, 4]);
}

#[tokio::test]
async fn barrier_and_report_wakeups_follow_h2_rules() {
    let (fast_path, _rx) = family_fast_path(true);
    let edges = TestEdges::new(&[3, 4]);

    // No barrier pending: symbols must not leave a barrier permit behind.
    feed(&fast_path, &edges, 0, 0, 0, 0, 16);
    {
        let idle = fast_path.barrier_wakeup.notified();
        tokio::pin!(idle);
        idle.as_mut().enable();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut idle)
                .await
                .is_err(),
            "barrier_wakeup fires only while a barrier is pending"
        );
    }

    // Barrier pending: every single symbol wakes it (not just multiples of report_m).
    fast_path.barrier_pending.store(true, Ordering::SeqCst);
    for symbol_id in 1..4 {
        let woken = fast_path.barrier_wakeup.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        feed(&fast_path, &edges, 0, symbol_id, 0, 0, 16);
        tokio::time::timeout(Duration::from_millis(200), woken)
            .await
            .expect("barrier woken by every symbol");
    }

    // report_wakeup fires once the per-tree count reaches a multiple of report_m (8).
    for symbol_id in 0..4 {
        feed(&fast_path, &edges, 1, symbol_id, 0, 0, 16);
    }
    assert_eq!(fast_path.rx_tree_count(0), 8);
    tokio::time::timeout(
        Duration::from_millis(200),
        fast_path.report_wakeup.notified(),
    )
    .await
    .expect("report wakeup at count 8");
}

#[test]
fn registry_register_once_is_idempotent_and_builds_once() {
    let registry = LosslessFastPathRegistry::new();
    assert!(registry.is_empty());
    let (first, created) = registry.register_once(SID, || family_fast_path(true).0);
    assert!(created);
    let (second, created_again) = registry.register_once(SID, || {
        panic!("build must not run for a registered session")
    });
    assert!(!created_again);
    assert!(Arc::ptr_eq(&first, &second));
    assert!(!registry.is_empty());
    assert!(Arc::ptr_eq(&first, &registry.get(SID).expect("registered")));
}

#[test]
fn registry_concurrent_register_once_has_a_single_winner() {
    let registry = Arc::new(LosslessFastPathRegistry::new());
    let start = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let registry = Arc::clone(&registry);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                registry.register_once(SID, || family_fast_path(true).0)
            })
        })
        .collect();
    let results: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().expect("thread"))
        .collect();
    assert_eq!(results.iter().filter(|(_, created)| *created).count(), 1);
    let winner = registry.get(SID).expect("registered");
    assert!(results.iter().all(|(fp, _)| Arc::ptr_eq(fp, &winner)));
}

#[test]
fn registry_unregister_tombstones_closes_and_bounds_tombstones() {
    let registry = LosslessFastPathRegistry::with_tombstone_capacity(2);
    let (fast_path, _) = registry.register_once(SID, || family_fast_path(true).0);
    let removed = registry.unregister(SID).expect("removed");
    assert!(Arc::ptr_eq(&removed, &fast_path));
    assert!(registry.get(SID).is_none());
    assert!(registry.is_empty());
    assert!(registry.is_tombstoned(SID));
    assert!(fast_path.is_closed());

    let edges = TestEdges::new(&[3, 4]);
    assert_eq!(
        feed(&fast_path, &edges, 0, 0, 0, 0, 16),
        SymbolOutcome::Closed
    );
    assert_eq!(edges.pushed(3), 0);

    assert!(registry.drop_if_tombstoned(SID));
    assert!(!registry.drop_if_tombstoned(SID + 99));
    assert_eq!(registry.tombstone_drops(), 1);

    registry.unregister(SID + 1);
    registry.unregister(SID + 2);
    assert!(!registry.is_tombstoned(SID), "oldest tombstone evicted");
    assert!(registry.is_tombstoned(SID + 1));
    assert!(registry.is_tombstoned(SID + 2));

    let (_, created) = registry.register_once(SID + 2, || family_fast_path(true).0);
    assert!(created);
    assert!(
        !registry.is_tombstoned(SID + 2),
        "re-registering a session id clears its tombstone"
    );
}
