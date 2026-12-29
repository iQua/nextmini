from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile
import unittest

NS_DIR = pathlib.Path(__file__).parents[1]


def load_module(name: str, path: pathlib.Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


tc_testbed = load_module("tc_testbed_cap", NS_DIR / "tools" / "tc_testbed.py")
player_mod = load_module("capacity_player", NS_DIR / "tools" / "capacity_player.py")


def solution(budget: bool = True) -> dict:
    """3 nodes: edges 1->2, 1->3, 2->3 (index order), optional 1000 Mbit egress budget at node 1."""
    edges = [
        {"src": 1, "dst": 2, "bw": 500.0, "delay_ms": 20.0},
        {"src": 1, "dst": 3, "bw": 400.0, "delay_ms": 20.0},
        {"src": 2, "dst": 3, "bw": 300.0, "delay_ms": 20.0},
    ]
    sc = {"edges": edges}
    if budget:
        sc["node_caps"] = {"egress": {"1": 600.0}, "ingress": {}}
    return {"scenario": sc, "trees": [{"tree_id": 0, "edges": [[1, 2]]}]}


def plan(sol: dict, **kw):
    args = dict(n_nodes=3, comp=1.0, link_delay_ms=20.0, buffer_bdp=1.0, data_loss_pct=0.0,
                control_loss_pct=0.0, keep_offloads=True, shaping_side="egress", link_prefix="veth")
    args.update(kw)
    return tc_testbed.build_plan(sol, **args)


def class_lines(cmds, dev):
    return [" ".join(c.argv) for c in cmds if c.argv[:3] == ["tc", "class", "add"] and dev in c.argv]


def netem_limit_of(meta, edge):
    return next(m["limit"] for m in meta["netem_limits"] if m.get("edge") == edge)


class CapacityOverrideTests(unittest.TestCase):
    def test_override_maps_by_edge_index_and_applies_to_rate_and_limit(self):
        cmds, meta = plan(solution(budget=False), edge_capacities=[100.0, 200.0, 50.0])
        by_edge = {m["edge"]: m for m in meta["netem_limits"] if "edge" in m}
        self.assertEqual(by_edge["1->2"]["capacity_mbit"], 100.0)
        self.assertEqual(by_edge["1->3"]["rate_kbit"], 200000)
        self.assertEqual(by_edge["2->3"]["ceil_kbit"], 50000)
        # 100 Mbit, 20 ms: bdp=ceil(1e8*0.02/12000)=167, limit=ceil(167*2)=334
        self.assertEqual(by_edge["1->2"]["limit"], 334)
        self.assertIn("htb rate 200000kbit ceil 200000kbit", " ".join(class_lines(cmds, "veth0b")))

    def test_override_scales_by_wire_overhead_comp(self):
        cmds, _ = plan(solution(budget=False), comp=1.0456, edge_capacities=[100.0, 200.0, 50.0])
        self.assertIn("rate 104560kbit ceil 104560kbit", " ".join(class_lines(cmds, "veth0b")))

    def test_input_solution_not_mutated(self):
        sol = solution()
        plan(sol, edge_capacities=[1.0, 2.0, 3.0])
        self.assertEqual(sol["scenario"]["edges"][0]["bw"], 500.0)

    def test_budgeted_leaves_use_overridden_capacity(self):
        cmds, meta = plan(solution(), edge_capacities=[100.0, 900.0, 50.0])
        by_edge = {m["edge"]: m for m in meta["netem_limits"] if "edge" in m}
        # budget 600000 kbit, 2 leaves -> fair share 300000
        self.assertEqual((by_edge["1->2"]["rate_kbit"], by_edge["1->2"]["ceil_kbit"]), (100000, 100000))
        self.assertEqual((by_edge["1->3"]["rate_kbit"], by_edge["1->3"]["ceil_kbit"]), (300000, 600000))

    def test_validation(self):
        sol = solution()
        for bad in ([1.0, 2.0], [1.0, 2.0, 3.0, 4.0], [1.0, 0.0, 3.0], [1.0, -2.0, 3.0],
                    [1.0, float("nan"), 3.0], [1.0, float("inf"), 3.0], [1.0, "x", 3.0], [True, 1.0, 1.0]):
            with self.assertRaises(ValueError, msg=str(bad)):
                plan(sol, edge_capacities=bad)

    def test_schedule_without_initial_capacities_rejected(self):
        with self.assertRaises(ValueError):
            plan(solution(), capacity_schedule=[{"at_s": 1, "edge": 0, "mbps": 10}])

    def test_schedule_validation(self):
        for bad in ([{"at_s": 1, "edge": 3, "mbps": 10}], [{"at_s": 1, "edge": -1, "mbps": 10}],
                    [{"at_s": -1, "edge": 0, "mbps": 10}], [{"at_s": 1, "edge": 0, "mbps": 0}],
                    [{"at_s": 1, "edge": 0}], [{"at_s": 1, "edge": 0.5, "mbps": 3}]):
            with self.assertRaises(ValueError, msg=str(bad)):
                plan(solution(), edge_capacities=[1.0, 2.0, 3.0], capacity_schedule=bad)

    def test_no_flags_is_unchanged(self):
        base_cmds, base_meta = plan(solution())
        self.assertNotIn("capacity_override", base_meta)
        self.assertTrue(all("limit_sized_for_mbit" not in m for m in base_meta["netem_limits"]))


class PeakLimitTests(unittest.TestCase):
    def test_limits_sized_for_peak(self):
        steps = [{"at_s": 5, "edge": 0, "mbps": 400.0}, {"at_s": 9, "edge": 0, "mbps": 10.0},
                 {"at_s": 6, "edge": 2, "mbps": 20.0}]
        _, meta = plan(solution(budget=False), edge_capacities=[100.0, 200.0, 50.0], capacity_schedule=steps)
        _, static = plan(solution(budget=False), edge_capacities=[400.0, 200.0, 50.0])
        self.assertEqual(netem_limit_of(meta, "1->2"), netem_limit_of(static, "1->2"))
        self.assertEqual(netem_limit_of(meta, "1->3"), netem_limit_of(static, "1->3"))
        self.assertEqual(netem_limit_of(meta, "2->3"), netem_limit_of(static, "2->3"))  # peak = initial 50
        # initial rate untouched, limit larger than the one for the initial rate
        e12 = next(m for m in meta["netem_limits"] if m.get("edge") == "1->2")
        self.assertEqual(e12["rate_kbit"], 100000)
        self.assertEqual(e12["limit_sized_for_mbit"], 400.0)
        _, plain = plan(solution(budget=False), edge_capacities=[100.0, 200.0, 50.0])
        self.assertGreater(netem_limit_of(meta, "1->2"), netem_limit_of(plain, "1->2"))

    def test_peak_capacities_helper(self):
        self.assertEqual(tc_testbed.peak_capacities([1.0, 2.0], [{"edge": 1, "mbps": 5.0}, {"edge": 1, "mbps": 3.0}]),
                         [1.0, 5.0])

    def test_edge_classes_mapping(self):
        _, meta = plan(solution(), edge_capacities=[1.0, 2.0, 3.0], capacity_schedule=[])
        ec = {e["edge_index"]: e for e in meta["edge_classes"]}
        self.assertEqual(len(ec), 3)
        self.assertEqual((ec[0]["dev"], ec[0]["node"], ec[0]["scope"], ec[0]["parent"]), ("veth0b", 1, "node", "1:1"))
        self.assertEqual(ec[0]["budget_raw_kbit"], 600000)
        self.assertEqual(ec[0]["fair_share_kbit"], 300000)
        self.assertEqual((ec[2]["dev"], ec[2]["node"], ec[2]["parent"], ec[2]["budget_raw_kbit"]),
                         ("veth1b", 2, "1:", None))
        self.assertEqual(len({(e["dev"], e["classid"]) for e in ec.values()}), 3)


class DryRunCliTests(unittest.TestCase):
    def run_cli(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            old = sys.argv
            sys.argv = ["tc_testbed.py", *argv]
            try:
                rc = tc_testbed.main()
            finally:
                sys.argv = old
        return rc, out.getvalue()

    def test_dry_run_shows_overridden_rates_and_metadata(self):
        with tempfile.TemporaryDirectory() as td:
            td = pathlib.Path(td)
            (td / "sol.json").write_text(json.dumps(solution(budget=False)))
            (td / "plan.json").write_text(json.dumps({
                "initial_mbps": [100, 200, 50], "capacity_schedule": [{"at_s": 1, "edge": 0, "mbps": 300}],
                "reference_mbps": 123.5, "case": "unit"}))
            rc, out = self.run_cli("plan", str(td / "sol.json"), "--link-prefix", "nm1f-", "--n-nodes", "3", "--wire-overhead-comp", "1.0",
                                   "--keep-offloads", "--dry-run", "--capacity-schedule-json", str(td / "plan.json"),
                                   "--metadata-output", str(td / "meta.json"),
                                   "--edge-classes-output", str(td / "ec.json"))
            self.assertEqual(rc, 0)
            self.assertIn("classid 1:a htb rate 100000kbit ceil 100000kbit", out)
            meta = json.loads((td / "meta.json").read_text())
            self.assertEqual(meta["capacity_override"]["reference_mbps"], 123.5)
            self.assertEqual(meta["capacity_override"]["case"], "unit")
            self.assertEqual(meta["capacity_override"]["schedule_steps"], 1)
            self.assertNotIn("edge_classes", meta)
            self.assertEqual(len(json.loads((td / "ec.json").read_text())), 3)

    def test_edge_count_mismatch_is_an_error(self):
        with tempfile.TemporaryDirectory() as td:
            td = pathlib.Path(td)
            (td / "sol.json").write_text(json.dumps(solution()))
            (td / "plan.json").write_text(json.dumps({"initial_mbps": [1, 2]}))
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc, _ = self.run_cli("plan", str(td / "sol.json"), "--link-prefix", "nm1f-", "--dry-run",
                                     "--edge-capacities-json", str(td / "plan.json"))
            self.assertEqual(rc, 2)
            self.assertIn("2 entries", err.getvalue())


# ---- player ----

class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t
        self.sleeps = []

    def time(self):
        return self.t

    def sleep(self, dt):
        self.sleeps.append(dt)
        self.t += dt


class FakeStdin:
    def __init__(self, proc):
        self.proc = proc

    def write(self, data):
        if self.proc.broken_after is not None and len(self.proc.lines) >= self.proc.broken_after:
            self.proc.dead = True
            raise BrokenPipeError("broken pipe")
        self.proc.lines.append(data.decode().rstrip("\n"))

    def flush(self):
        pass

    def close(self):
        self.proc.closed = True


class FakeProc:
    def __init__(self, ns, broken_after=None):
        self.ns, self.lines, self.closed, self.dead, self.broken_after = ns, [], False, False, broken_after
        self.stdin = FakeStdin(self)
        self.status = 0

    def poll(self):
        return 1 if self.dead else None

    def kill(self):
        self.dead = True

    def wait(self, timeout=None):
        return self.status


class FakeSpawner:
    def __init__(self, broken_first=None):
        self.procs: list[FakeProc] = []
        self.broken_first = broken_first

    def __call__(self, ns):
        broken = self.broken_first if not any(p.ns == ns for p in self.procs) else None
        p = FakeProc(ns, broken)
        self.procs.append(p)
        return p

    def lines(self, ns):
        return [line for p in self.procs if p.ns == ns for line in p.lines]


CLASSES = [
    {"edge_index": 0, "edge": "1->2", "dev": "veth0b", "scope": "node", "node": 1, "parent": "1:1",
     "classid": "1:a", "budget_raw_kbit": 600000, "fair_share_kbit": 300000, "wire_overhead_comp": 1.0456},
    {"edge_index": 1, "edge": "1->3", "dev": "veth0b", "scope": "node", "node": 1, "parent": "1:1",
     "classid": "1:b", "budget_raw_kbit": 600000, "fair_share_kbit": 300000, "wire_overhead_comp": 1.0456},
    {"edge_index": 2, "edge": "2->3", "dev": "veth1b", "scope": "node", "node": 2, "parent": "1:",
     "classid": "1:a", "budget_raw_kbit": None, "fair_share_kbit": None, "wire_overhead_comp": 1.0456},
]


class PlayerTests(unittest.TestCase):
    def test_command_lines(self):
        # budget-less: rate = ceil = round(mbps*1000*comp)
        self.assertEqual(player_mod.class_change_line(CLASSES[2], 100.0),
                         "class change dev veth1b parent 1: classid 1:a htb rate 104560kbit ceil 104560kbit")
        # budgeted: guaranteed capped by fair share, ceil by the node budget
        self.assertEqual(player_mod.class_change_line(CLASSES[0], 900.0),
                         "class change dev veth0b parent 1:1 classid 1:a htb rate 313680kbit ceil 627360kbit")
        self.assertEqual(player_mod.class_change_line(CLASSES[0], 100.0),
                         "class change dev veth0b parent 1:1 classid 1:a htb rate 104560kbit ceil 104560kbit")

    def test_steps_sorted_and_routed_per_namespace(self):
        sched = [{"at_s": 2.0, "edge": 2, "mbps": 10.0}, {"at_s": 1.0, "edge": 0, "mbps": 100.0},
                 {"at_s": 1.5, "edge": 1, "mbps": 50.0}]
        steps = player_mod.build_steps(sched, CLASSES)
        self.assertEqual([s["at_s"] for s in steps], [1.0, 1.5, 2.0])
        self.assertEqual([s["ns"] for s in steps], ["1", "1", "2"])
        with self.assertRaises(ValueError):
            player_mod.build_steps([{"at_s": 1, "edge": 9, "mbps": 1}], CLASSES)

    def test_scheduling_order_waits_and_lateness(self):
        clock, spawn, log = FakeClock(), FakeSpawner(), []
        sched = [{"at_s": 1.0, "edge": 0, "mbps": 100.0}, {"at_s": 1.0, "edge": 2, "mbps": 10.0},
                 {"at_s": 3.0, "edge": 1, "mbps": 50.0}]
        steps = player_mod.build_steps(sched, CLASSES)
        p = player_mod.Player(steps, spawn, clock, start_unix=1000.0, log=log.append)
        summary = p.run()
        self.assertEqual(summary["steps_sent"], 3)
        self.assertEqual(len(spawn.procs), 2)  # one persistent process per namespace
        self.assertEqual(spawn.lines("1")[0], player_mod.class_change_line(CLASSES[0], 100.0))
        self.assertEqual(len(spawn.lines("1")), 2)
        self.assertEqual(len(spawn.lines("2")), 1)
        self.assertTrue(all(pr.closed for pr in spawn.procs))
        self.assertAlmostEqual(clock.t, 1003.0, places=6)
        self.assertLess(summary["max_lateness_s"], 1e-6)
        self.assertEqual(len(log), 3)
        self.assertIn("late_s=", log[0])

    def test_late_start_accounts_lateness(self):
        clock = FakeClock(1010.0)  # player is 10 s behind the schedule origin
        spawn = FakeSpawner()
        steps = player_mod.build_steps([{"at_s": 1.0, "edge": 0, "mbps": 100.0},
                                        {"at_s": 12.0, "edge": 0, "mbps": 90.0}], CLASSES)
        summary = player_mod.Player(steps, spawn, clock, start_unix=1000.0).run()
        self.assertAlmostEqual(summary["max_lateness_s"], 9.0)
        self.assertAlmostEqual(summary["mean_lateness_s"], (9.0 + 0.0) / 2)
        self.assertEqual(clock.t, 1012.0)  # first step applied immediately, no sleep before it

    def test_restart_on_broken_pipe_retries_same_step(self):
        clock, spawn = FakeClock(), FakeSpawner(broken_first=1)
        sched = [{"at_s": 1.0, "edge": 0, "mbps": 100.0}, {"at_s": 2.0, "edge": 0, "mbps": 200.0},
                 {"at_s": 3.0, "edge": 0, "mbps": 300.0}]
        summary = player_mod.Player(player_mod.build_steps(sched, CLASSES), spawn, clock, start_unix=1000.0).run()
        self.assertEqual(summary["steps_sent"], 3)
        self.assertEqual(summary["failures"], 0)
        self.assertGreaterEqual(summary["restarts"], 1)
        self.assertEqual(len(spawn.procs), 2)
        self.assertEqual(len(spawn.procs[0].lines), 1)
        self.assertEqual([ln.split("rate ")[1].split("kbit")[0] for ln in spawn.lines("1")],
                         ["104560", "209120", "313680"])

    def test_spawn_failure_is_counted_not_fatal(self):
        def spawn(ns):
            raise OSError("no such pid")
        clock = FakeClock()
        steps = player_mod.build_steps([{"at_s": 1.0, "edge": 0, "mbps": 1.0}], CLASSES)
        summary = player_mod.Player(steps, spawn, clock, start_unix=1000.0).run()
        self.assertEqual((summary["steps_sent"], summary["failures"]), (0, 1))
        self.assertIsNone(summary["max_lateness_s"])

    def test_a_change_that_tc_rejects_is_a_failure(self):
        spawn = FakeSpawner()

        def rejecting(ns):
            proc = spawn(ns)
            proc.status = 1
            return proc

        steps = player_mod.build_steps([{"at_s": 1.0, "edge": 0, "mbps": 1.0}], CLASSES)
        summary = player_mod.Player(steps, rejecting, FakeClock(), start_unix=1000.0).run()
        self.assertEqual((summary["steps_sent"], summary["failures"]), (1, 1))

    def test_stop_signal_ends_player_early(self):
        clock, spawn = FakeClock(), FakeSpawner()
        flag = {"stop": False}

        def should_stop():
            return flag["stop"] or clock.t >= 1002.0

        steps = player_mod.build_steps([{"at_s": 1.0, "edge": 0, "mbps": 1.0},
                                        {"at_s": 50.0, "edge": 0, "mbps": 2.0}], CLASSES)
        summary = player_mod.Player(steps, spawn, clock, start_unix=1000.0, should_stop=should_stop).run()
        self.assertEqual(summary["steps_sent"], 1)
        self.assertTrue(summary["stopped_early"])
        self.assertLess(clock.t, 1003.0)
        self.assertTrue(all(pr.closed for pr in spawn.procs))


if __name__ == "__main__":
    unittest.main()
