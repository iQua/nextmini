//! Oracle regression fixtures for overlays with zero to five relays.
//!
//! The expected `(edges, cost, depth_sum)` triples were produced by the reference oracle on
//! these overlays for the three deterministic cost vectors of [`fixture_costs`] and
//! `eps_d` 0 and 1. Topologies use the scenarios' node indices: index `i` is node id `i + 1`,
//! the source is node 1 and the receivers are nodes 2..=8 (the relays are nodes
//! 9..=13). The reference answers are hard-coded and compared bit for bit
//! (`cost.to_bits()`).

use super::arborescence::TreeOracle;

struct Expected {
    vector: usize,
    eps_d: f64,
    edges: &'static [usize],
    cost: f64,
    depth_sum: usize,
}

struct ScenarioFixture {
    name: &'static str,
    nodes: usize,
    source: usize,
    receivers: &'static [usize],
    expected: &'static [Expected],
}

/// The three deterministic cost vectors used to generate the reference answers.
fn fixture_costs(vector: usize, edges: usize) -> Vec<f64> {
    (0..edges)
        .map(|e| match vector {
            // empty network: eps_h only
            0 => 1.0,
            // integer queue-like prices
            1 => 1.0 + ((e * 7919 + 13) % 101) as f64,
            // quarter-step prices with a heavy spread
            _ => 1.0 + ((e * e * 31 + e * 17 + 5) % 997) as f64 / 4.0,
        })
        .collect()
}

const RECEIVERS: &[usize] = &[1, 2, 3, 4, 5, 6, 7];

/// Receiver-to-receiver edges shared by every scenario (all ordered pairs of 1..=7).
const MESH: &[(usize, usize)] = &[
    (1, 2),
    (1, 3),
    (1, 4),
    (1, 5),
    (1, 6),
    (1, 7),
    (2, 1),
    (2, 3),
    (2, 4),
    (2, 5),
    (2, 6),
    (2, 7),
    (3, 1),
    (3, 2),
    (3, 4),
    (3, 5),
    (3, 6),
    (3, 7),
    (4, 1),
    (4, 2),
    (4, 3),
    (4, 5),
    (4, 6),
    (4, 7),
    (5, 1),
    (5, 2),
    (5, 3),
    (5, 4),
    (5, 6),
    (5, 7),
    (6, 1),
    (6, 2),
    (6, 3),
    (6, 4),
    (6, 5),
    (6, 7),
    (7, 1),
    (7, 2),
    (7, 3),
    (7, 4),
    (7, 5),
    (7, 6),
];

/// The scenario edge list: without relays the source feeds every receiver; with `relays > 0` the source
/// feeds the helper relays `8..8 + relays`, each of which feeds every receiver. The receiver
/// mesh follows. This reproduces the scenario files' edge lists exactly (sampled below).
pub(super) fn scenario_edges(relays: usize) -> Vec<(usize, usize)> {
    let mut edges = Vec::new();
    if relays == 0 {
        edges.extend(RECEIVERS.iter().map(|&r| (0, r)));
    } else {
        edges.extend((8..8 + relays).map(|h| (0, h)));
        for h in 8..8 + relays {
            edges.extend(RECEIVERS.iter().map(|&r| (h, r)));
        }
    }
    edges.extend_from_slice(MESH);
    edges
}

macro_rules! expected {
    ($vector:expr, $eps_d:expr, [$($e:expr),*], $cost:expr, $depth:expr) => {
        Expected {
            vector: $vector,
            eps_d: $eps_d,
            edges: &[$($e),*],
            cost: $cost,
            depth_sum: $depth,
        }
    };
}

const FIXTURES: &[ScenarioFixture] = &[
    ScenarioFixture {
        name: "0 relays",
        nodes: 8,
        source: 0,
        receivers: RECEIVERS,
        expected: &[
            expected!(0, 0.0, [0, 1, 2, 3, 4, 5, 6], 7.0, 7),
            expected!(0, 1.0, [0, 1, 2, 3, 4, 5, 6], 14.0, 7),
            expected!(1, 0.0, [0, 3, 12, 17, 22, 27, 32], 85.0, 18),
            expected!(1, 1.0, [0, 3, 12, 17, 22, 27, 32], 103.0, 18),
            expected!(2, 0.0, [0, 1, 6, 8, 16, 17, 21], 258.75, 12),
            expected!(2, 1.0, [0, 1, 6, 8, 16, 17, 21], 270.75, 12),
        ],
    },
    ScenarioFixture {
        name: "1 relays",
        nodes: 9,
        source: 0,
        receivers: RECEIVERS,
        expected: &[
            expected!(0, 0.0, [0, 1, 2, 3, 4, 5, 6, 7], 8.0, 14),
            expected!(0, 1.0, [0, 1, 2, 3, 4, 5, 6, 7], 22.0, 14),
            expected!(1, 0.0, [0, 3, 12, 17, 22, 27, 32, 37], 101.0, 33),
            expected!(1, 1.0, [0, 3, 12, 17, 22, 27, 32, 37], 134.0, 33),
            expected!(2, 0.0, [0, 1, 6, 8, 15, 16, 17, 37], 355.5, 24),
            expected!(2, 1.0, [0, 1, 6, 8, 15, 16, 17, 37], 379.5, 24),
        ],
    },
    ScenarioFixture {
        name: "2 relays",
        nodes: 10,
        source: 0,
        receivers: RECEIVERS,
        expected: &[
            expected!(0, 0.0, [0, 2, 3, 4, 5, 6, 7, 8], 8.0, 14),
            expected!(0, 1.0, [0, 2, 3, 4, 5, 6, 7, 8], 22.0, 14),
            expected!(1, 0.0, [0, 3, 17, 22, 27, 32, 37, 49], 103.0, 30),
            expected!(1, 1.0, [0, 3, 17, 22, 27, 32, 37, 49], 133.0, 30),
            expected!(2, 0.0, [0, 2, 16, 17, 21, 32, 37, 55], 345.75, 24),
            expected!(2, 1.0, [0, 1, 2, 14, 16, 17, 21, 37, 55], 369.0, 22),
        ],
    },
    ScenarioFixture {
        name: "3 relays",
        nodes: 11,
        source: 0,
        receivers: RECEIVERS,
        expected: &[
            expected!(0, 0.0, [0, 3, 4, 5, 6, 7, 8, 9], 8.0, 14),
            expected!(0, 1.0, [0, 3, 4, 5, 6, 7, 8, 9], 22.0, 14),
            expected!(1, 0.0, [0, 5, 27, 32, 40, 49, 54, 59], 110.0, 31),
            expected!(1, 1.0, [0, 5, 8, 27, 32, 49, 54, 59], 136.0, 25),
            expected!(2, 0.0, [0, 1, 6, 8, 10, 16, 27, 31, 55], 379.25, 18),
            expected!(2, 1.0, [0, 1, 6, 8, 10, 16, 27, 31, 55], 397.25, 18),
        ],
    },
    ScenarioFixture {
        name: "4 relays",
        nodes: 12,
        source: 0,
        receivers: RECEIVERS,
        expected: &[
            expected!(0, 0.0, [0, 4, 5, 6, 7, 8, 9, 10], 8.0, 14),
            expected!(0, 1.0, [0, 4, 5, 6, 7, 8, 9, 10], 22.0, 14),
            expected!(1, 0.0, [0, 8, 32, 49, 54, 59, 62, 64], 127.0, 31),
            expected!(1, 1.0, [3, 25, 27, 32, 47, 49, 54, 59], 150.0, 22),
            expected!(2, 0.0, [0, 1, 2, 6, 8, 16, 18, 21, 55, 69], 382.75, 17),
            expected!(2, 1.0, [0, 1, 2, 6, 8, 16, 18, 21, 55, 69], 399.75, 17),
        ],
    },
    ScenarioFixture {
        name: "5 relays",
        nodes: 13,
        source: 0,
        receivers: RECEIVERS,
        expected: &[
            expected!(0, 0.0, [0, 5, 6, 7, 8, 9, 10, 11], 8.0, 14),
            expected!(0, 1.0, [0, 5, 6, 7, 8, 9, 10, 11], 22.0, 14),
            expected!(1, 0.0, [0, 5, 42, 47, 49, 59, 69, 81], 101.0, 32),
            expected!(1, 1.0, [3, 27, 32, 47, 49, 54, 64, 81], 125.0, 21),
            expected!(2, 0.0, [0, 2, 6, 8, 10, 21, 55, 64, 75], 389.0, 18),
            expected!(2, 1.0, [0, 2, 6, 8, 10, 21, 55, 64, 75], 407.0, 18),
        ],
    },
];

/// Samples of the scenario files' literal edge lists (first and last edges, sizes), so a
/// change of [`scenario_edges`] cannot silently reorder edge indices.
#[test]
fn scenario_edge_lists_match_the_scenario_files() {
    let k0 = scenario_edges(0);
    assert_eq!(k0.len(), 49);
    assert_eq!(
        &k0[..8],
        &[
            (0, 1),
            (0, 2),
            (0, 3),
            (0, 4),
            (0, 5),
            (0, 6),
            (0, 7),
            (1, 2)
        ]
    );
    let k1 = scenario_edges(1);
    assert_eq!(k1.len(), 50);
    assert_eq!(
        &k1[..9],
        &[
            (0, 8),
            (8, 1),
            (8, 2),
            (8, 3),
            (8, 4),
            (8, 5),
            (8, 6),
            (8, 7),
            (1, 2)
        ]
    );
    let k3 = scenario_edges(3);
    assert_eq!(k3.len(), 66);
    assert_eq!(&k3[..4], &[(0, 8), (0, 9), (0, 10), (8, 1)]);
    assert_eq!(k3[17], (10, 1));
    assert_eq!(k3[24], (1, 2));
    let k5 = scenario_edges(5);
    assert_eq!(k5.len(), 82);
    assert_eq!(k5[4], (0, 12));
    assert_eq!(k5[33], (12, 1));
    assert_eq!(k5[40], (1, 2));
    assert_eq!(k5[81], (7, 6));
    for (k, fixture) in FIXTURES.iter().enumerate() {
        assert_eq!(fixture.nodes, 8 + k, "{}", fixture.name);
    }
}

#[test]
fn oracle_matches_treebp_on_the_k0_to_k5_scenarios() {
    let mut checked = 0;
    for (k, fixture) in FIXTURES.iter().enumerate() {
        let edges = scenario_edges(k);
        let oracle = TreeOracle::new(
            fixture.nodes,
            fixture.source,
            fixture.receivers.to_vec(),
            edges.clone(),
            false,
            false,
        )
        .expect("scenario topology");
        assert!(
            oracle.uses_dw(),
            "{}: 7 receivers use Dreyfus-Wagner",
            fixture.name
        );
        for expected in fixture.expected {
            let costs = fixture_costs(expected.vector, edges.len());
            let answer = oracle
                .price(&costs, expected.eps_d)
                .unwrap_or_else(|err| panic!("{}: {err}", fixture.name));
            let what = format!(
                "{} vector {} eps_d {}",
                fixture.name, expected.vector, expected.eps_d
            );
            assert_eq!(answer.edges, expected.edges, "{what}: edges");
            assert_eq!(
                answer.cost.to_bits(),
                expected.cost.to_bits(),
                "{what}: cost {} vs {}",
                answer.cost,
                expected.cost
            );
            assert_eq!(answer.depth_sum, expected.depth_sum, "{what}: depth sum");
            // the answer is an out-arborescence from the source spanning every receiver
            let mut parent = vec![None; fixture.nodes];
            for &e in &answer.edges {
                let (u, v) = edges[e];
                assert!(
                    parent[v].replace(u).is_none(),
                    "{what}: node {v} has two parents"
                );
            }
            for &r in fixture.receivers {
                let mut node = r;
                let mut hops = 0;
                while node != fixture.source {
                    node = parent[node].unwrap_or_else(|| panic!("{what}: {r} unreachable"));
                    hops += 1;
                    assert!(hops <= fixture.nodes, "{what}: cycle");
                }
            }
            checked += 1;
        }
    }
    assert_eq!(checked, 36);
}
