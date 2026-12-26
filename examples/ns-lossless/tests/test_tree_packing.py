from __future__ import annotations

import importlib.util
import json
import pathlib
import sys
import tempfile
import unittest


TOOLS_DIR = pathlib.Path(__file__).parents[1] / "tools"
sys.path.insert(0, str(TOOLS_DIR))
SPEC = importlib.util.spec_from_file_location("tree_packing", TOOLS_DIR / "tree_packing.py")
assert SPEC is not None and SPEC.loader is not None
tree_packing = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(tree_packing)

try:
    import scipy.optimize  # noqa: F401

    HAVE_SCIPY = True
except Exception:  # noqa: BLE001 - a broken scipy install counts as missing
    HAVE_SCIPY = False


def butterfly(budget: float | None = None) -> dict:
    """Source 1, relays 2 and 3 (relay 3 is no receiver), receivers 4 and 5: min-cut 20."""
    scenario = {
        "source": 1,
        "receivers": [4, 5],
        "edges": [
            {"src": 1, "dst": 2, "bw": 10.0},
            {"src": 1, "dst": 3, "bw": 10.0},
            {"src": 2, "dst": 4, "bw": 10.0},
            {"src": 2, "dst": 5, "bw": 10.0},
            {"src": 3, "dst": 4, "bw": 10.0},
            {"src": 3, "dst": 5, "bw": 10.0},
        ],
    }
    if budget is not None:
        scenario["node_caps"] = {"egress": {"2": budget}, "ingress": {}}
    return {"scenario": scenario}


class TreePackingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.dir = pathlib.Path(self.directory.name)

    def tearDown(self) -> None:
        self.directory.cleanup()

    def write(self, name: str, data: dict) -> pathlib.Path:
        path = self.dir / name
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    def test_mincut_bound_is_the_smallest_receiver_max_flow(self) -> None:
        sc = tree_packing.load(self.write("b.json", butterfly()))
        caps = [c for _, _, c in sc["edges"]]
        self.assertAlmostEqual(tree_packing.mincut_bound(sc, caps), 20.0)
        caps[2] = 1.0  # 2 -> 4
        self.assertAlmostEqual(tree_packing.mincut_bound(sc, caps), 11.0)

    def test_exact_and_heuristic_steiner_agree_on_a_small_instance(self) -> None:
        arcs = [(0, 1), (0, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4)]
        cost = [1.0, 1.0, 1.0, 5.0, 5.0, 5.0, 1.0]
        best, edges = tree_packing.steiner_exact(5, arcs, cost, 0, [3, 4])
        self.assertAlmostEqual(best, 3.0)
        self.assertEqual(edges, [0, 2, 6])
        heuristic, h_edges = tree_packing.steiner_heuristic(5, arcs, cost, 0, [3, 4])
        self.assertAlmostEqual(heuristic, 3.0)
        self.assertEqual(h_edges, [0, 2, 6])

    def test_budget_selection_matches_the_emulation(self) -> None:
        path = self.write("b.json", butterfly(budget=5.0))
        self.assertEqual(tree_packing.load(path)["egress"], {2: 5.0})
        self.assertEqual(tree_packing.load(path, "none")["egress"], {})

    def test_mismatch_plans_are_seeded_and_bounded(self) -> None:
        path = self.write("b.json", butterfly())
        out = self.dir / "m1d" / "plan.json"
        tree_packing.main(["plan-mismatch", str(path), "--seed", "3", "--out", str(out)])
        plan = json.loads(out.read_text(encoding="utf-8"))
        again = self.dir / "again" / "plan.json"
        tree_packing.main(["plan-mismatch", str(path), "--seed", "3", "--out", str(again)])
        self.assertEqual(plan["initial_mbps"], json.loads(again.read_text())["initial_mbps"])
        self.assertTrue(all(5.0 <= c <= 15.0 for c in plan["initial_mbps"]))
        self.assertEqual(plan["capacity_schedule"], [])
        sc = tree_packing.load(path)
        self.assertAlmostEqual(
            plan["reference_mbps"], tree_packing.mincut_bound(sc, plan["initial_mbps"])
        )

    def test_switching_plans_alternate_two_levels_in_time_order(self) -> None:
        path = self.write("b.json", butterfly())
        out = self.dir / "s" / "plan.json"
        tree_packing.main(
            ["plan-switching", str(path), "--seed", "1", "--dwell-s", "2", "--duration-s", "60",
             "--out", str(out)]
        )
        plan = json.loads(out.read_text(encoding="utf-8"))
        times = [x["at_s"] for x in plan["capacity_schedule"]]
        self.assertEqual(times, sorted(times))
        self.assertTrue(all(0 < t < 60 for t in times))
        for x in plan["capacity_schedule"]:
            self.assertIn(round(x["mbps"], 6), (4.0, 16.0))
        for edge, first in enumerate(plan["initial_mbps"]):
            levels = [first] + [x["mbps"] for x in plan["capacity_schedule"] if x["edge"] == edge]
            self.assertTrue(all(a != b for a, b in zip(levels, levels[1:])), "every event flips")

    @unittest.skipUnless(HAVE_SCIPY, "scipy is required for the LP")
    def test_lp_packing_reaches_the_min_cut_and_respects_budgets(self) -> None:
        sc = tree_packing.load(self.write("b.json", butterfly()))
        caps = [c for _, _, c in sc["edges"]]
        value, trees, exact = tree_packing.pack(sc, caps)
        self.assertTrue(exact)
        self.assertAlmostEqual(value, 20.0, places=6)
        self.assertAlmostEqual(sum(w for w, _ in trees), 20.0, places=6)
        # relay 2 may send at most 5 in total: every tree through it costs two units of budget
        sc = tree_packing.load(self.write("c.json", butterfly(budget=5.0)))
        value, _, _ = tree_packing.pack(sc, caps)
        self.assertAlmostEqual(value, 12.5, places=6)


if __name__ == "__main__":
    unittest.main()
