"""Small, deterministic planner checks. The 200-case replay is separate."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from cflow_steiner_decompose import (
    SteinerTree,
    solve_and_decompose,
    verify_decomposition,
)
from plan import main, plan_routes, read_network, read_plan
from study import Case, _solve, load_cases, run_study

EXAMPLE = Path(__file__).with_name("network.json")


class PlannerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.network = read_network(EXAMPLE)
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "plan.json"

    def command(self, *options: str) -> str:
        output = io.StringIO()
        with redirect_stdout(output):
            main([str(EXAMPLE), "--output", str(self.path), *options])
        return output.getvalue()

    def test_limit_pack_and_baselines(self) -> None:
        network = self.network
        self.assertEqual(network.names, {1: "T", 2: "A", 3: "B"})
        result = solve_and_decompose(
            network.capacities, network.source, network.workers
        )
        self.assertTrue(result.realized)
        self.assertEqual(result.rho_cf, 8)
        self.assertEqual(result.rho_pack, 8)
        self.assertCountEqual(
            result.trees,
            [SteinerTree(5, ((1, 2), (2, 3))), SteinerTree(3, ((1, 3), (3, 2)))],
        )
        self.assertEqual(network.star(), SteinerTree(3, ((1, 2), (1, 3))))
        self.assertEqual(network.best_single_tree(), SteinerTree(5, ((1, 2), (2, 3))))

    def test_plan_round_trip_contains_only_tree_ids_and_edges(self) -> None:
        output = self.command()
        trees = read_plan(self.network, self.path)
        self.assertCountEqual([tree.weight for tree in trees], [3, 5])
        self.assertIn("8 Mbps", output)
        self.assertEqual(
            json.loads(self.path.read_text()),
            json.loads(json.dumps(plan_routes(trees))),
        )
        self.assertEqual([tree_id for tree_id, _ in plan_routes(trees)], [0, 1])

    def test_hop_limit_is_strict_and_shortfall_is_a_lower_bound(self) -> None:
        output = self.command("--max-hops", "1")
        self.assertIn("lower bound", output)
        self.assertEqual(read_plan(self.network, self.path), [self.network.star()])

    def test_prune_only_after_verification_and_renumber(self) -> None:
        self.command("--prune-mbps", "5")
        self.assertEqual(json.loads(self.path.read_text()), [[0, [[1, 2], [2, 3]]]])
        self.command("--prune-mbps", "3")
        self.assertEqual(len(read_plan(self.network, self.path)), 2)

    def test_column_generation_keeps_small_positive_rates(self) -> None:
        result = solve_and_decompose({(1, 2): 5e-7}, 1, (2,))
        self.assertEqual(result.rho_pack, 5e-7)

    def test_repacking_omits_zero_rate_routes_and_renumbers_the_rest(self) -> None:
        data = json.loads(EXAMPLE.read_text())
        data["nodes"].append({"name": "C", "role": "worker"})
        data["links_mbps"] = [
            ["T", "A", 1],
            ["T", "B", 5],
            ["T", "C", 6],
            ["A", "B", 9],
            ["A", "C", 8],
            ["C", "A", 8],
        ]
        network = self.path.with_name("network.json")
        network.write_text(json.dumps(data))
        with redirect_stdout(io.StringIO()):
            main([str(network), "--output", str(self.path), "--prune-mbps", "2"])
        trees = read_plan(read_network(network), self.path)
        self.assertTrue(all(tree.weight > 0 for tree in trees))
        self.assertEqual(sum(tree.weight for tree in trees), 6)

    def test_pruned_summary_matches_the_rate_of_the_exported_routes(self) -> None:
        data = json.loads(EXAMPLE.read_text())
        for link, rate in zip(data["links_mbps"], (6, 7, 1, 2)):
            link[2] = rate
        network = self.path.with_name("network.json")
        network.write_text(json.dumps(data))
        output = io.StringIO()
        with redirect_stdout(output):
            main([str(network), "--output", str(self.path), "--prune-mbps", "3"])
        self.assertIn("Planned rate 6 Mbps", output.getvalue())
        self.assertEqual(
            read_plan(read_network(network), self.path),
            [SteinerTree(6, ((1, 2), (1, 3)))],
        )

    def test_rejects_more_trees_than_the_wire_manifest_holds(self) -> None:
        single = self.network.best_single_tree()
        with self.assertRaisesRegex(ValueError, "255"):
            plan_routes([single] * 256)

    def test_relay_and_leaf_roles(self) -> None:
        self.path.write_text(
            json.dumps(
                {
                    "nodes": [
                        {"name": "A", "role": "receiver"},
                        {"name": "R", "role": "relay"},
                        {"name": "S", "role": "trainer"},
                        {"name": "B", "role": "worker"},
                    ],
                    "links_mbps": [
                        ["S", "A", 10],
                        ["S", "R", 2.5],
                        ["R", "B", 4],
                        ["A", "B", 10],
                    ],
                }
            )
        )
        net = read_network(self.path)
        self.assertEqual(net.source, 3)
        self.assertEqual(net.workers, (1, 4))
        self.assertNotIn((1, 4), net.capacities)
        self.assertIsNone(net.star())
        self.assertEqual(net.best_single_tree().weight, 2.5)
        self.assertEqual(
            solve_and_decompose(net.capacities, 3, net.workers).rho_cf, 2.5
        )

    def test_reject_invalid_network(self) -> None:
        for bad in (
            ["T", "A", 1],
            ["A", "A", 1],
            ["A", "X", 1],
            ["A", "T", -1],
            ["A", "T", float("inf")],
            ["A", "T", True],
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                network = json.loads(EXAMPLE.read_text())
                network["links_mbps"].append(bad)
                self.path.write_text(json.dumps(network))
                read_network(self.path)
        for role in ("trainer", "missing", "relay"):
            with self.subTest(role=role), self.assertRaises(ValueError):
                network = json.loads(EXAMPLE.read_text())
                network["nodes"][1]["role"] = role
                network["nodes"][2]["role"] = role
                self.path.write_text(json.dumps(network))
                read_network(self.path)

    def test_reject_unreachable_workers(self) -> None:
        with self.assertRaises(ValueError):
            solve_and_decompose({(1, 2): 5}, 1, (2, 3))

    def test_reject_malformed_routes(self) -> None:
        for routes in (
            [],
            [[2, [[1, 2], [2, 3]]]],
            [[0, [[1, 2]]]],
            [[0, [[1, 2], [1, 3], [2, 3]]]],
            [[0, [[1, 2], [2, 3], [3, 1]]]],
            [[0, [[2, 3], [3, 2]]]],
            [[0, [[1, 2], [1, 3], [3, 9]]]],
            [[0, [[True, 2], [1, 3]]]],
        ):
            with self.subTest(routes=routes), self.assertRaises(ValueError):
                self.path.write_text(json.dumps(routes))
                read_plan(self.network, self.path)

    def test_verify_checks_load_across_trees_and_coverage(self) -> None:
        net = self.network
        star = SteinerTree(3, ((1, 2), (1, 3)))
        single = net.best_single_tree()
        for trees in (
            [],
            [single, star],
            [SteinerTree(5, ((1, 2),))],
            [SteinerTree(-1, single.edges)],
        ):
            with self.subTest(trees=trees), self.assertRaises(ValueError):
                verify_decomposition(trees, net.capacities, 1, net.workers, 8)
        self.assertFalse(
            verify_decomposition([star], net.capacities, 1, net.workers, 8)
        )

    def test_invalid_options_do_not_write_routes(self) -> None:
        for option in (
            ("--max-hops", "0"),
            ("--prune-mbps", "-1"),
            ("--prune-mbps", "9"),
        ):
            with (
                self.subTest(option=option),
                self.assertRaises(SystemExit),
                redirect_stderr(io.StringIO()),
            ):
                self.command(*option)
            self.assertFalse(self.path.exists())


class StudyTests(unittest.TestCase):
    def test_study_compares_both_rates_on_the_small_example(self) -> None:
        links = read_network(EXAMPLE).capacities
        elapsed, cf_error, pack_error, gap = _solve(Case(2, 1, "both", links, 8, 8))
        self.assertGreater(elapsed, 0)
        self.assertEqual((cf_error, pack_error, gap), (0, 0, 0))
        for cf, pack in ((7, 8), (8, 7)):
            with self.subTest(cf=cf, pack=pack), self.assertRaises(RuntimeError):
                _solve(Case(2, 1, "both", links, cf, pack))

    def test_matrix_of_paired_capacities(self) -> None:
        cases = load_cases()
        self.assertEqual(len(cases), 200)
        for n in range(4, 13, 2):
            for pair in range(1, 11):
                group = {
                    case.family: case.capacities
                    for case in cases
                    if case.workers == n and case.pair == pair
                }
                self.assertEqual(len(group["source_only"]), n)
                self.assertEqual(
                    len(group["source_side_egress_relays"]), n + 4 * (n + 1)
                )
                self.assertEqual(len(group["receiver_forwarding"]), n**2)
                both = group["both"]
                self.assertEqual(len(both), n**2 + 4 * (n + 1))
                for links in group.values():
                    self.assertLessEqual(links.items(), both.items())
                for relay in range(n + 2, n + 6):
                    self.assertAlmostEqual(
                        both[1, relay], sum(both[relay, w] for w in range(2, n + 2))
                    )

    def test_reject_excess_study_processes(self) -> None:
        for jobs in (0, 25):
            with self.subTest(jobs=jobs), self.assertRaises(ValueError):
                run_study(jobs)


if __name__ == "__main__":
    unittest.main()
