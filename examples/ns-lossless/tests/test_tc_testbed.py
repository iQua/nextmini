from __future__ import annotations

import importlib.util
import json
import math
import os
import pathlib
import re
import unittest


NS_DIR = pathlib.Path(__file__).parents[1]
# The K0 scenario JSON (n7-k0-may-prune5.json); the test that needs it is skipped without it.
K0 = pathlib.Path(os.environ.get("NS_LOSSLESS_K0_SCENARIO", "n7-k0-may-prune5.json.missing"))


def load_module(name: str, path: pathlib.Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


solution_edges = load_module("solution_edges_t", NS_DIR / "tools" / "solution_edges.py")
tc_testbed = load_module("tc_testbed", NS_DIR / "tools" / "tc_testbed.py")


def synthetic_k0_like() -> dict:
    """8 nodes, every ordered pair except into node 1 (7 * 8 - ... edges)."""
    edges = [
        {"src": s, "dst": d, "bw": 100.0 + 10 * s + d}
        for s in range(1, 9)
        for d in range(2, 9)
        if s != d
    ]
    caps = {str(n): 1000.0 for n in range(1, 9)}
    return {
        "scenario": {
            "edges": edges,
            "node_caps": {"egress": caps, "ingress": {k: v for k, v in caps.items() if k != "1"}},
        },
        "trees": [{"tree_id": 0, "edges": [[1, 2]]}],
    }


def plan(solution: dict, **kw):
    args = dict(
        n_nodes=8, comp=1.0456, link_delay_ms=20.0, buffer_bdp=1.0,
        data_loss_pct=0.0, control_loss_pct=0.0, keep_offloads=False,
    )
    args.update(kw)
    return tc_testbed.build_plan(solution, **args)


def lines(cmds, dev: str, scope_kind: str | None = None) -> list[str]:
    return [" ".join(c.argv) for c in cmds if dev in c.argv]


class NetemLimitTests(unittest.TestCase):
    def test_matches_tbpnet_formula(self) -> None:
        # bdp=ceil(100e6*0.02/12000)=167 ; limit=ceil(167*2)=334
        self.assertEqual(tc_testbed.netem_limit(100.0, 0.02, 1.0), 334)
        self.assertEqual(tc_testbed.netem_limit(100.0, 0.02, 0.0), 167)
        self.assertEqual(tc_testbed.netem_limit(100.0, 0.0, 1.0), 2)
        self.assertEqual(tc_testbed.edge_limit(100.0, 0.0, 1.0, 1.0), tc_testbed.MIN_LIMIT_NO_DELAY)


class AllEdgesShapedTests(unittest.TestCase):
    def check_all_edges(self, solution: dict) -> None:
        sc_edges = solution["scenario"]["edges"]
        # Static trees cover only a subset; every scenario edge must still be shaped.
        budgets, leaves = solution_edges.select_node_budget_plan(solution, 1.0456)
        egress = {(l["src"], l["dst"]) for l in leaves if l["budget_id"].endswith("egress")}
        ingress = {(l["src"], l["dst"]) for l in leaves if l["budget_id"].endswith("ingress")}
        want = {(e["src"], e["dst"]) for e in sc_edges}
        self.assertEqual(egress, want)
        self.assertEqual(ingress, {e for e in want if e[1] != 1})
        rows = solution_edges.select_edges(solution, "solution-edge-rates", 0.0, 1.0456)
        self.assertEqual({(r["src"], r["dst"]) for r in rows}, want)

        cmds, _ = plan(solution)
        for e in sc_edges:
            src, dst = e["src"], e["dst"]
            kbit = round(e["bw"] * 1000 * 1.0456)
            match = f"match ip src 172.16.8.{src + 1}/32 match ip dst 172.16.8.{dst + 1}/32"
            for dev in (f"veth{src - 1}b", f"veth{dst - 1}a"):
                self.assertTrue(
                    any(match in l and "filter add" in l for l in lines(cmds, dev)),
                    f"edge {src}->{dst} not filtered on {dev}",
                )
            # ceil on the leaf never exceeds the compensated edge capacity
            for dev in (f"veth{src - 1}b", f"veth{dst - 1}a"):
                ceils = [
                    int(m.group(1))
                    for l in lines(cmds, dev)
                    for m in [re.search(r"classid 1:[0-9a-f]+ htb rate \d+kbit ceil (\d+)kbit", l)]
                    if m and "parent 1:1" in l and "1:ffff" not in l
                ]
                self.assertTrue(ceils and max(ceils) <= 1000 * 1.0456 * 1000 + 1)
            self.assertTrue(kbit > 0)

    def test_synthetic_all_edges_shaped(self) -> None:
        self.check_all_edges(synthetic_k0_like())

    @unittest.skipUnless(K0.exists(), "K0 scenario not available")
    def test_k0_all_49_edges_shaped(self) -> None:
        solution = json.loads(K0.read_text(encoding="utf-8"))
        self.assertEqual(len(solution["scenario"]["edges"]), 49)
        self.check_all_edges(solution)
        cmds, meta = plan(solution)
        self.assertEqual(meta["scenario_edges_shaped"], 49)
        edge_filters = [
            c for c in cmds
            if "filter" in c.argv and "add" in c.argv and "u32" in c.argv
            and "src" in c.argv and int(c.argv[c.argv.index("prio") + 1]) >= 10
        ]
        self.assertEqual(len(edge_filters), 2 * 49)  # egress side + ingress side
        for nontree in ((6, 7), (6, 8), (7, 2), (8, 4)):
            self.assertIn(nontree, {(e["src"], e["dst"]) for e in solution["scenario"]["edges"]})


class ParityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.solution = synthetic_k0_like()
        self.cmds, self.meta = plan(self.solution)

    def test_budget_and_leaf_rates_are_compensated_and_default_under_budget(self) -> None:
        l = lines(self.cmds, "veth2a")
        self.assertIn("tc class add dev veth2a parent 1: classid 1:1 htb rate 1045600kbit ceil 1045600kbit", l)
        ff = [x for x in l if "classid 1:ffff" in x]
        self.assertEqual(len(ff), 1)
        self.assertIn("parent 1:1", ff[0])
        self.assertNotIn("100000mbit", " ".join(l))

    def test_netem_only_on_host_side(self) -> None:
        for c in self.cmds:
            if "netem" in c.argv:
                self.assertEqual(c.scope, "host")
                self.assertTrue(re.fullmatch(r"veth\d+a", c.argv[c.argv.index("dev") + 1]))
        egress_leaf = [l for l in lines(self.cmds, "veth2b") if "pfifo" in l]
        self.assertTrue(egress_leaf)

    def test_every_a_device_has_delay_and_veth0a_has_aux_classes(self) -> None:
        for n in range(8):
            l = lines(self.cmds, f"veth{n}a")
            self.assertTrue(any("fffd: netem delay 20ms" in x for x in l), n)
            self.assertTrue(any("fffe: netem delay 20ms" in x for x in l), n)
        l = lines(self.cmds, "veth0a")
        self.assertTrue(any("root handle 1: htb default fffe" in x for x in l))
        self.assertTrue(any("dsfield 0xc0 0xfc flowid 1:fffd" in x for x in l))

    def test_ack_filters_precede_edge_filters_and_cover_all_data_offsets(self) -> None:
        l = [x for x in lines(self.cmds, "veth2b") if "filter add" in x]
        prios = [int(re.search(r"prio (\d+)", x).group(1)) for x in l]
        self.assertEqual(prios, sorted(prios))
        self.assertEqual(prios[0], 1)
        self.assertEqual(prios.count(2), 11)
        self.assertTrue(all(p >= 10 for p in prios[12:]))

    def test_loss_flags_split_data_and_control(self) -> None:
        cmds, _ = plan(self.solution, data_loss_pct=0.5, control_loss_pct=0.1)
        l = lines(cmds, "veth2a")
        self.assertTrue(any("fffd: netem delay 20ms loss 0.1% limit 100000" in x for x in l))
        self.assertTrue(any("fffe: netem delay 20ms loss 0.5% limit 100000" in x for x in l))
        self.assertTrue(any("netem delay 20ms loss 0.5% limit" in x and "handle a:" in x for x in l))

    def test_offloads_default_off_and_keep_flag(self) -> None:
        offs = [c for c in self.cmds if "ethtool" in c.argv and "-K" in c.argv]
        self.assertEqual(len(offs), 16 * 3)
        self.assertTrue(any("gso_max_segs" in c.argv for c in self.cmds))
        cmds, meta = plan(self.solution, keep_offloads=True)
        self.assertFalse([c for c in cmds if "-K" in c.argv])
        self.assertFalse(meta["offloads_disabled"])

    def test_limits_recorded_and_use_tbpnet_formula(self) -> None:
        entry = next(m for m in self.meta["netem_limits"] if m.get("edge") == "1->3" and m["dev"] == "veth2a")
        bw = 100.0 + 10 * 1 + 3
        bdp = max(1, math.ceil(bw * 1.0456 * 1e6 * 0.02 / 12000))
        self.assertEqual(entry["limit"], math.ceil(bdp * 2))
        self.assertEqual(len(self.meta["residual_differences_vs_tbpnet"]), 3)

    def test_scenario_delay_used_without_override(self) -> None:
        sol = synthetic_k0_like()
        for e in sol["scenario"]["edges"]:
            e["delay_ms"] = 7.0
        cmds, _ = plan(sol, link_delay_ms=None)
        self.assertTrue(any("netem delay 7ms limit" in " ".join(c.argv) for c in cmds))



class EgressShapingTests(unittest.TestCase):
    """Egress-only layout (run.sh default): HTB + netem on the sender's netns egress only."""

    def setUp(self) -> None:
        self.solution = synthetic_k0_like()
        self.cmds, self.meta = plan(self.solution, shaping_side="egress")

    def test_netem_only_on_netns_egress_and_host_side_unshaped(self) -> None:
        for c in self.cmds:
            if "netem" in c.argv:
                self.assertEqual(c.scope, "node")
                self.assertTrue(re.fullmatch(r"veth\d+b", c.argv[c.argv.index("dev") + 1]))
        for n in range(8):
            adds = [x for x in lines(self.cmds, f"veth{n}a") if x.startswith("tc ") and " add " in x]
            self.assertEqual(adds, [], n)
        self.assertFalse([c for c in self.cmds if "pfifo" in c.argv])
        self.assertEqual(self.meta["shaping_side"], "egress")

    def test_every_b_device_delays_acks_and_control(self) -> None:
        for n in range(8):
            l = lines(self.cmds, f"veth{n}b")
            self.assertTrue(any("fffd: netem delay 20ms" in x for x in l), n)
            self.assertTrue(any("fffe: netem delay 20ms" in x for x in l), n)

    def test_egress_leaves_use_the_tbpnet_netem_limit(self) -> None:
        entry = next(m for m in self.meta["netem_limits"] if m.get("edge") == "1->3")
        self.assertEqual(entry["dev"], "veth0b")
        bw = 100.0 + 10 * 1 + 3
        bdp = max(1, math.ceil(bw * 1.0456 * 1e6 * 0.02 / 12000))
        self.assertEqual(entry["limit"], math.ceil(bdp * 2))
        self.assertEqual(entry["qdisc"], "netem")

    def test_rps_groups_keep_each_node_on_its_own_cpus(self) -> None:
        rps = [c.argv for c in self.cmds if any(a.endswith("set_rps.sh") for a in c.argv)]
        self.assertEqual(len(rps), 16)
        for argv in rps:
            dev = argv[2]
            node = int(dev[4:-1]) + 1
            self.assertEqual(argv[-1], f"group:{4 * (node - 1)}:4")
            self.assertEqual(argv[3], "netns" if dev.endswith("b") else "host")


def synthetic_full_mesh(n: int) -> dict:
    """n nodes, every ordered pair, node budgets on every node."""
    edges = [{"src": s, "dst": d, "bw": 100.0} for s in range(1, n + 1) for d in range(1, n + 1) if s != d]
    caps = {str(i): 1000.0 for i in range(1, n + 1)}
    return {
        "scenario": {"edges": edges, "node_caps": {"egress": caps, "ingress": dict(caps)}},
        "trees": [{"tree_id": 0, "edges": [[1, 2]]}],
    }


class CpuGroupTests(unittest.TestCase):
    """Per-node RPS/taskset CPU groups are disjoint whenever n_nodes <= n_cpus."""

    def rps_groups(self, cmds) -> dict[int, str]:
        out: dict[int, str] = {}
        for argv in (c.argv for c in cmds if any(a.endswith("set_rps.sh") for a in c.argv)):
            node = int(argv[2][4:-1]) + 1
            out.setdefault(node, argv[-1])
            self.assertEqual(out[node], argv[-1], "both veth ends of a node share one group")
        return out

    @staticmethod
    def cpus(spec: str) -> set[int]:
        first, count = (int(x) for x in spec.removeprefix("group:").split(":"))
        return set(range(first, first + count))

    def test_eight_nodes_on_32_cpus_keep_4_wide_groups(self) -> None:
        cmds, meta = plan(synthetic_k0_like(), n_cpus=32)
        groups = self.rps_groups(cmds)
        self.assertEqual(groups, {n: f"group:{4 * (n - 1)}:4" for n in range(1, 9)})
        self.assertEqual(meta["rps_group_width"], 4)
        self.assertEqual(meta["n_cpus"], 32)
        self.assertEqual(meta["cpu_groups"]["1"], "0-3")
        self.assertEqual(meta["cpu_groups"]["8"], "28-31")

    def test_nine_nodes_on_32_cpus_get_disjoint_3_wide_groups(self) -> None:
        cmds, meta = plan(synthetic_full_mesh(9), n_nodes=9, n_cpus=32)
        groups = self.rps_groups(cmds)
        self.assertEqual(len(groups), 9)
        self.assertEqual(groups[1], "group:0:3")
        self.assertEqual(groups[9], "group:24:3")
        sets = [self.cpus(groups[n]) for n in range(1, 10)]
        for i, a in enumerate(sets):
            self.assertEqual(len(a), 3)
            self.assertTrue(a <= set(range(32)))
            for b in sets[i + 1:]:
                self.assertFalse(a & b, (a, b))
        self.assertEqual(meta["rps_group_width"], 3)
        self.assertEqual(meta["cpu_groups"]["1"], "0-2")
        self.assertEqual(meta["cpu_groups"]["9"], "24-26")

    def test_more_nodes_than_cpus_degrades_to_single_cpus(self) -> None:
        cmds, meta = plan(synthetic_full_mesh(40), n_nodes=40, n_cpus=32)
        groups = self.rps_groups(cmds)
        self.assertEqual(len(groups), 40)
        self.assertEqual(meta["rps_group_width"], 1)
        for n, spec in groups.items():
            self.assertEqual(spec, f"group:{(n - 1) % 32}:1")

    def test_without_cpu_count_groups_stay_host_independent(self) -> None:
        self.assertEqual(tc_testbed.cpu_group_for_node(9, 9, None), (32, 4))
        self.assertEqual(tc_testbed.cpu_group_for_node(9, 9, 0), (32, 4))
        self.assertEqual(tc_testbed.cpu_group_for_node(9, 9, 32), (24, 3))
        self.assertEqual(tc_testbed.cpu_group_for_node(1, 1, 2), (0, 2))


class TcpBufferTests(unittest.TestCase):
    """Per-node-netns TCP autotuning ceilings: node-scoped, fail-fast, never on the host."""

    @staticmethod
    def buffer_cmds(cmds):
        return [c for c in cmds if any(a.endswith("set_tcp_buffers.sh") for a in c.argv)]

    def test_default_emits_one_run_command_per_node_and_none_on_the_host(self) -> None:
        cmds, meta = plan(synthetic_full_mesh(9), n_nodes=9, n_cpus=32)
        buf = self.buffer_cmds(cmds)
        self.assertEqual([(c.kind, c.scope, c.node) for c in buf], [("run", "node", n) for n in range(1, 10)])
        for c in buf:
            self.assertEqual(c.argv[0], "bash")
            self.assertEqual(c.argv[-1], "33554432")
            self.assertTrue(pathlib.Path(c.argv[1]).is_file())
        self.assertFalse([c for c in buf if c.scope == "host"])
        self.assertFalse([c for c in cmds if c.scope == "host" and "sysctl" in " ".join(c.argv)])
        # before any qdisc work (and before the controller, which run.sh starts after the plan)
        first_tc = min(i for i, c in enumerate(cmds) if c.argv[0] == "tc")
        self.assertLess(max(cmds.index(c) for c in buf), first_tc)
        self.assertEqual(meta["tcp_buf_max"], 33554432)
        self.assertEqual(tc_testbed.TCP_BUF_MAX_DEFAULT, 33554432)

    def test_default_covers_every_k0_node(self) -> None:
        cmds, meta = plan(synthetic_k0_like())
        self.assertEqual([c.node for c in self.buffer_cmds(cmds)], list(range(1, 9)))
        self.assertEqual(meta["tcp_buf_max"], 33554432)

    def test_zero_keeps_kernel_defaults(self) -> None:
        cmds, meta = plan(synthetic_full_mesh(9), n_nodes=9, n_cpus=32, tcp_buf_max=0)
        self.assertEqual(self.buffer_cmds(cmds), [])
        self.assertEqual(meta["tcp_buf_max"], 0)
        self.assertEqual(meta["tcp_buffers"], "kernel defaults")

    def test_invalid_ceilings_are_rejected(self) -> None:
        for bad in (-1, 1, 131071, True, 1.5):
            with self.assertRaises(ValueError, msg=repr(bad)):
                plan(synthetic_k0_like(), tcp_buf_max=bad)
        cmds, _ = plan(synthetic_k0_like(), tcp_buf_max=131072)
        self.assertEqual({c.argv[-1] for c in self.buffer_cmds(cmds)}, {"131072"})

    def test_cli_rejects_negative_ceiling(self) -> None:
        import contextlib
        import io
        import sys
        old = sys.argv
        sys.argv = ["tc_testbed.py", "plan", "/nonexistent.json", "--tcp-buf-max", "-1", "--dry-run"]
        try:
            with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit) as ctx:
                tc_testbed.main()
        finally:
            sys.argv = old
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("--tcp-buf-max", err.getvalue())

    def test_helper_script_is_executable_and_parses(self) -> None:
        import os
        import subprocess
        script = NS_DIR / "tools" / "set_tcp_buffers.sh"
        self.assertTrue(os.access(script, os.X_OK))
        # git records only the executable bit (100755); group/other write bits follow the umask
        self.assertEqual(script.stat().st_mode & 0o111, 0o111)
        subprocess.run(["bash", "-n", str(script)], check=True)
        for bad in ([], ["0"], ["-5"], ["1 2"], ["32M"]):
            res = subprocess.run(["bash", str(script), *bad], capture_output=True, text=True)
            self.assertEqual(res.returncode, 2, bad)


class PlanArgvInvariantTests(unittest.TestCase):
    """run.sh splits every plan command on whitespace (read -r -a argv): no argv element may
    contain whitespace, or one argument silently becomes several."""

    def assert_no_whitespace(self, cmds) -> None:
        self.assertTrue(cmds)
        for c in cmds:
            for arg in c.argv:
                self.assertTrue(arg, f"empty argv element in {c.argv!r}")
                self.assertFalse(any(ch.isspace() for ch in arg), f"{arg!r} in {c.argv!r}")
            fields = c.machine().split("\t")
            self.assertEqual(len(fields), 4)
            self.assertEqual(fields[3].split(), c.argv)

    def test_every_plan_variant_is_whitespace_free(self) -> None:
        sol = synthetic_full_mesh(9)
        caps = [100.0 + i for i in range(len(sol["scenario"]["edges"]))]
        variants = [
            dict(),
            dict(n_nodes=9, n_cpus=32),
            dict(shaping_side="split", data_loss_pct=0.05, control_loss_pct=0.01),
            dict(keep_offloads=True, link_delay_ms=None, tcp_buf_max=0),
            dict(edge_capacities=caps, capacity_schedule=[{"at_s": 1.0, "edge": 0, "mbps": 500.0}]),
        ]
        for kw in variants:
            with self.subTest(**{k: str(v)[:40] for k, v in kw.items()}):
                cmds, _ = plan(sol, **kw)
                self.assert_no_whitespace(cmds)
        cmds, _ = plan(synthetic_k0_like(), n_cpus=32)
        self.assert_no_whitespace(cmds)

    def test_machine_format_refuses_whitespace(self) -> None:
        bad = tc_testbed.Cmd("run", "node", 9, ["sysctl", "-q", "-w", "net.ipv4.tcp_wmem=4096 131072 33554432"])
        with self.assertRaises(ValueError):
            bad.machine()
        with self.assertRaises(ValueError):
            tc_testbed.Cmd("run", "host", None, ["tc", ""]).machine()


if __name__ == "__main__":
    unittest.main()
