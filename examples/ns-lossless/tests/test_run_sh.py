from __future__ import annotations

import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

from run_sh import run_sh_functions


NS_DIR = pathlib.Path(__file__).parents[1]
sys.path.insert(0, str(NS_DIR / "tools"))
import capacity_player  # noqa: E402

BASH = shutil.which("bash")
# Launcher 42 has supervisor 43, whose children 101, 102, ... run nodes 1, 2, ...
LAUNCHER = 42
STUB = """#!/bin/sh
echo "${0##*/} $*" >>"$COMMANDS"
case "${0##*/} $*" in
  "pgrep -P 42") echo 43 ;;
  "pgrep -P 43") printf '101\\n102\\n103\\n' ;;
  nproc*) echo 8 ;;
  "nsenter -t 10"?" -n ip link show dev "*)
    [ "$8" = "nm2a-$(($2 - 101))b" ] ;;
esac
"""


def solution(budgets: bool) -> dict:
    scenario: dict = {
        "source": 1,
        "receivers": [2, 3],
        "edges": [
            {"src": 1, "dst": 2, "bw": 100, "delay_ms": 5},
            {"src": 1, "dst": 3, "bw": 80},
            {"src": 2, "dst": 3, "bw": 60},
        ],
    }
    if budgets:
        scenario["node_caps"] = {"egress": {"1": 150}, "ingress": {"3": 100}}
    return {"scenario": scenario, "trees": [{"tree_id": 0, "edges": [[1, 2], [2, 3]]}]}


@unittest.skipIf(BASH is None, "bash is required")
class LinkNameTests(unittest.TestCase):
    """Links are named after the launcher, so shaping never touches those of another run."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = pathlib.Path(directory.name)
        self.case_dir = self.root / "case"
        self.case_dir.mkdir()
        (self.case_dir / "dataplane.pid").write_text(f"{LAUNCHER}\n")
        (self.case_dir / "dataplane-config.toml").write_text("n_nodes = 3\n")
        self.stubs = self.root / "bin"
        self.stubs.mkdir()
        for name in ("bash", "ethtool", "ip", "nproc", "nsenter", "pgrep", "taskset", "tc"):
            stub = self.stubs / name
            stub.write_text(STUB)
            stub.chmod(0o755)

    def shape(self, assignments: str) -> tuple[subprocess.CompletedProcess, str]:
        """Run apply_tc_profile with logged commands and return them with the result."""
        functions = run_sh_functions(
            "find_node_namespace_pid", "apply_testbed_parity_tc", "apply_tc_profile"
        )
        program = (
            f"set -euo pipefail\n{functions}"
            'wait_for_veth_devices() { echo "wait_for_veth_devices $*" >>"$COMMANDS"; }\n'
            f"script_dir='{NS_DIR}'\n{assignments}\n"
            f"apply_tc_profile '{self.case_dir}' 2 2\n"
        )
        log = self.root / "commands"
        result = subprocess.run(
            [BASH, "-c", program],
            capture_output=True,
            text=True,
            env={**os.environ, "PATH": f"{self.stubs}:{os.environ['PATH']}", "COMMANDS": str(log)},
        )
        return result, log.read_text(encoding="utf-8")

    def assert_no_unqualified_link(self, commands: str) -> None:
        self.assertNotRegex(commands, r"veth\d")
        for path in self.case_dir.iterdir():
            self.assertNotRegex(path.read_text(encoding="utf-8"), r"veth\d", path.name)

    def test_node_budget_profile_uses_the_links_of_its_launcher(self) -> None:
        schedule = [{"at_s": 1, "edge": 0, "mbps": 50}, {"at_s": 2, "edge": 2, "mbps": 30}]
        for side, links in (("egress", {"nm2a-0b", "nm2a-1b"}),
                            ("split", {"nm2a-0b", "nm2a-1b", "nm2a-1a", "nm2a-2a"})):
            with self.subTest(side=side):
                source = self.root / "solution.json"
                source.write_text(json.dumps(solution(budgets=True)))
                plan = self.root / "plan.json"
                plan.write_text(
                    json.dumps({"initial_mbps": [100, 80, 60], "capacity_schedule": schedule})
                )
                result, commands = self.shape(
                    f"tc_profile=solution-edge-rates; solution_json='{source}'; "
                    f"capacity_schedule_json='{plan}'; shaping_side={side}"
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assert_no_unqualified_link(commands)
                self.assertIn("wait_for_veth_devices 3 nm2a- 42\n", commands)
                self.assertIn("nsenter -t 101 -n tc qdisc add dev nm2a-0b root", commands)
                self.assertIn("nsenter -t 103 -n ethtool -K nm2a-2b tso off\n", commands)
                self.assertIn("\ntc qdisc del dev nm2a-2a root\n", commands)

                classes = json.loads((self.case_dir / "tc-edge-classes.json").read_text())
                self.assertEqual({entry["dev"] for entry in classes}, links)
                steps = capacity_player.build_steps(schedule, classes)
                self.assertTrue(all("dev nm2a-" in step["line"] for step in steps))
                pids = json.loads((self.case_dir / "node-namespace-pids.json").read_text())
                self.assertEqual(pids, {"1": 101, "2": 102, "3": 103})

    def test_profiles_without_node_budgets_use_the_links_of_its_launcher(self) -> None:
        source = self.root / "solution.json"
        source.write_text(json.dumps(solution(budgets=False)))
        for profile in ("tree-skew", "solution-edge-rates", "solution-two-edge-rates"):
            with self.subTest(profile=profile):
                result, commands = self.shape(f"tc_profile={profile}; solution_json='{source}'")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assert_no_unqualified_link(commands)
                self.assertRegex(commands, r"\ntc qdisc replace dev nm2a-\da root")

    def test_capacity_plans_need_node_budgets(self) -> None:
        source = self.root / "solution.json"
        source.write_text(json.dumps(solution(budgets=False)))
        for option in ("edge_capacities_json", "capacity_schedule_json"):
            with self.subTest(option=option):
                result, commands = self.shape(
                    f"tc_profile=solution-edge-rates; solution_json='{source}'; {option}=plan.json"
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("node budgets", result.stderr)
                self.assertNotIn("\ntc ", commands)


@unittest.skipIf(BASH is None, "bash is required")
class RunOrderTests(unittest.TestCase):
    def test_links_are_shaped_before_the_controller_starts(self) -> None:
        steps = (
            "generate_case assert_port_available start_cpu_monitor start_dataplane apply_tc_profile "
            "start_controller start_capacity_player wait_for_statuses stop_capacity_player "
            "stop_cpu_monitor "
            "assert_status_ok stop_case"
        ).split()
        stubs = "".join(f"{step}() {{ echo {step}; }}\n" for step in steps)
        with tempfile.TemporaryDirectory() as directory:
            program = (
                "set -euo pipefail\n"
                f"{run_sh_functions('lossless_generate_args', 'run_case')}{stubs}"
                "find() { :; }; python3() { :; }\n"
                f"script_dir='{NS_DIR}'; artifacts_root='{directory}'\n"
                "run_case test fec 1 1 8192 32 65536 1000 1 16 16\n"
            )
            result = subprocess.run([BASH, "-c", program], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([line for line in result.stdout.splitlines() if line in steps], steps)


if __name__ == "__main__":
    unittest.main()
