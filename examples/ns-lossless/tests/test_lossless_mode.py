from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest


NS_DIR = pathlib.Path(__file__).parents[1]


def load_module(name: str, path: pathlib.Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generator = load_module("ns_generate_lossless", NS_DIR / "generate.py")


def solution() -> dict:
    return {
        "scenario": {
            "source": 1,
            "receivers": [4, 5],
            "edges": [
                {"src": 1, "dst": 2, "bw": 100},
                {"src": 1, "dst": 3, "bw": 100},
                {"src": 2, "dst": 4, "bw": 100},
                {"src": 2, "dst": 5, "bw": 100},
                {"src": 3, "dst": 4, "bw": 100},
                {"src": 3, "dst": 5, "bw": 100},
                {"src": 4, "dst": 5, "bw": 50},
            ],
        },
        "trees": [
            {"tree_id": 3, "edges": [[1, 2], [2, 4], [2, 5]]},
            {"tree_id": 8, "edges": [[1, 3], [3, 4], [4, 5]]},
        ],
    }


class LosslessModeGenerateTests(unittest.TestCase):
    def setUp(self) -> None:
        generator.IMPORTED_TOPOLOGY = None
        self.directory = tempfile.TemporaryDirectory()
        self.out = pathlib.Path(self.directory.name)

    def tearDown(self) -> None:
        generator.IMPORTED_TOPOLOGY = None
        self.directory.cleanup()

    def generate(self, *extra: str) -> dict:
        argv = [
            "generate.py",
            "--case-name",
            "t",
            "--mode",
            "fec",
            "--receivers",
            "2",
            "--trees",
            "2",
            "--block-size",
            "8192",
            "--symbols-per-block",
            "16",
            "--payload-size",
            "65536",
            "--synthetic-payload",
            "--out-dir",
            str(self.out),
            *extra,
        ]
        old_argv = sys.argv
        sys.argv = argv
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                generator.main()
        finally:
            sys.argv = old_argv
        text = (self.out / "dataplane-config.toml").read_text(encoding="utf-8")
        return tomllib.loads(text)

    def test_default_fec_mode_emits_no_tbp_tables(self) -> None:
        config = self.generate()
        self.assertNotIn("tbp", config["lossless_runtime_config"])
        self.assertNotIn("tcp_edge_tuning", config)
        self.assertTrue(config["lossless_runtime_config"]["fec_enabled"])

    def test_v5_profile_uses_path_prices_and_cubic(self) -> None:
        config = self.generate("--lossless-mode", "tbp-generated", "--tbp-profile", "v5")
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertEqual(tbp["tree_mode"], "generated")
        self.assertEqual(config["tcp_edge_tuning"]["congestion_control"], "cubic")
        params = tbp["params"]
        self.assertEqual(params, tomllib.loads((NS_DIR / "tbp-v5.toml").read_text()))
        self.assertEqual(len(params), 19)
        self.assertTrue(params["price_path"])
        self.assertFalse(params["inbound_backlog"])
        self.assertEqual(params["m_gen"], 32)
        self.assertEqual(params["gen_period_s"], 0.05)
        self.assertEqual(params["gain_depth"], 2.0)

    def test_v5_profile_allows_overrides_and_static_dispatch(self) -> None:
        config = self.generate(
            "--lossless-mode", "tbp-static-equal", "--tbp-profile", "v5",
            "--congestion-control", "default", "--tbp-param", "gain_depth=1.0",
            "--tbp-param", "gain_depth=0.0",
        )
        params = config["lossless_runtime_config"]["tbp"]["params"]
        self.assertEqual(params["gain_depth"], 0.0)
        self.assertEqual(params["dispatch"], "static-equal")
        self.assertEqual(config["tcp_edge_tuning"]["congestion_control"], "")

    def test_profile_cannot_change_a_legacy_session(self) -> None:
        with self.assertRaisesRegex(SystemExit, "--tbp-profile"):
            self.generate("--tbp-profile", "v5")

    def test_tbp_family_emits_overlay_edges_and_bbr_tuning(self) -> None:
        config = self.generate("--lossless-mode", "tbp-family")
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertTrue(tbp["enabled"])
        self.assertEqual(tbp["tree_mode"], "family")
        self.assertEqual(
            [tuple(edge) for edge in tbp["directed_edges"]],
            generator.topology_edges(2, 2),
        )
        self.assertNotIn("params", tbp)
        self.assertEqual(
            config["tcp_edge_tuning"],
            {"congestion_control": "bbr", "require_congestion_control": True},
        )
        # The family trees stay the integration-test trees with FEC geometry.
        self.assertEqual(len(config["integration_test"]["trees"]), 2)
        self.assertEqual(config["lossless_runtime_config"]["fec_default_symbols_per_block"], 16)

    def test_tbp_generated_with_params_and_kernel_default_cc(self) -> None:
        config = self.generate(
            "--lossless-mode",
            "tbp-generated",
            "--congestion-control",
            "default",
            "--no-require-congestion-control",
            "--tbp-v",
            "512",
            "--tbp-v-bytes",
            str(8 * 1024 * 1024),
        )
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertEqual(tbp["tree_mode"], "generated")
        self.assertEqual(tbp["params"], {"v": 512.0, "v_bytes": 8 * 1024 * 1024})
        self.assertEqual(
            config["tcp_edge_tuning"],
            {"congestion_control": "", "require_congestion_control": False},
        )

    def test_solution_json_uses_every_scenario_edge(self) -> None:
        path = self.out / "solution.json"
        path.write_text(json.dumps(solution()), encoding="utf-8")
        config = self.generate(
            "--solution-json", str(path), "--lossless-mode", "tbp-family", "--congestion-control", "cubic"
        )
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertEqual(
            [tuple(edge) for edge in tbp["directed_edges"]],
            [(1, 2), (1, 3), (2, 4), (2, 5), (3, 4), (3, 5), (4, 5)],
        )
        self.assertEqual(config["tcp_edge_tuning"]["congestion_control"], "cubic")
        self.assertEqual(
            [tree["tree_id"] for tree in config["integration_test"]["trees"]], [0, 1]
        )
        self.assertEqual(config["integration_test"]["receiver_ids"], [4, 5])

    def test_tbp_generated_k1_helper_relay_joins_the_overlay(self) -> None:
        # K1 shape: source 1 reaches receivers 2..8 only through helper relay 9
        receivers = list(range(2, 9))
        edges = [(1, 9)] + [(9, r) for r in receivers]
        edges += [(u, v) for u in receivers for v in receivers if u != v]
        k1 = {
            "scenario": {
                "source": 1,
                "receivers": receivers,
                "edges": [{"src": u, "dst": v, "bw": 100} for u, v in edges],
            },
            "ordered_nodes": list(range(1, 10)),
            "trees": [
                {"tree_id": 4, "edges": [[1, 9]] + [[9, r] for r in receivers]},
                {"tree_id": 7, "edges": [[1, 9], [9, 2]] + [[2, r] for r in receivers[1:]]},
            ],
        }
        path = self.out / "k1.json"
        path.write_text(json.dumps(k1), encoding="utf-8")
        config = self.generate("--solution-json", str(path), "--lossless-mode", "tbp-generated")
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertEqual(tbp["tree_mode"], "generated")
        self.assertEqual(sorted(tuple(edge) for edge in tbp["directed_edges"]), sorted(edges))
        self.assertEqual(config["integration_test"]["receiver_ids"], receivers)
        self.assertEqual(config["n_nodes"], 9)
        controller = tomllib.loads(
            (self.out / "controller-config.toml").read_text(encoding="utf-8")
        )
        self.assertEqual(controller["topology"]["n_nodes"], 9)
        self.assertEqual(
            [tuple(edge) for edge in controller["topology"]["edges"]],
            [tuple(edge) for edge in tbp["directed_edges"]],
        )

    def test_static_baselines_run_family_trees_with_a_static_dispatch(self) -> None:
        path = self.out / "solution.json"
        weighted = solution()
        weighted["trees"][0]["weight"] = 30.0
        weighted["trees"][1]["weight"] = 10.0
        path.write_text(json.dumps(weighted), encoding="utf-8")
        config = self.generate("--solution-json", str(path), "--lossless-mode", "tbp-static-lp")
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertEqual(tbp["tree_mode"], "family")
        self.assertEqual(
            tbp["params"], {"dispatch": "static-weighted", "static_weights": [30.0, 10.0]}
        )
        generator.IMPORTED_TOPOLOGY = None
        config = self.generate(
            "--solution-json",
            str(path),
            "--lossless-mode",
            "tbp-static-equal",
            "--tbp-param",
            "static_window_symbols=2048",
        )
        tbp = config["lossless_runtime_config"]["tbp"]
        self.assertEqual(tbp["tree_mode"], "family")
        self.assertEqual(
            tbp["params"], {"dispatch": "static-equal", "static_window_symbols": 2048}
        )

    def test_tbp_params_pass_through_as_toml_values(self) -> None:
        config = self.generate(
            "--lossless-mode",
            "tbp-generated",
            "--tbp-param",
            "inbound_backlog=false",
            "--tbp-param",
            "gamma=0.25",
        )
        self.assertEqual(
            config["lossless_runtime_config"]["tbp"]["params"],
            {"inbound_backlog": False, "gamma": 0.25},
        )

    def test_invalid_combinations_are_rejected(self) -> None:
        with self.assertRaises(SystemExit):
            self.generate("--congestion-control", "bbr")
        with self.assertRaises(SystemExit):
            self.generate("--tbp-v", "10")
        with self.assertRaises(SystemExit):
            self.generate("--lossless-mode", "tbp-family", "--tbp-v-bytes", "0")
        with self.assertRaises(SystemExit):
            self.generate("--lossless-mode", "tbp-family", "--tbp-v", "-1")
        with self.assertRaises(SystemExit):
            self.generate("--tbp-param", "inbound_backlog=false")
        with self.assertRaises(SystemExit):
            self.generate("--lossless-mode", "tbp-family", "--tbp-param", "Bad Key=1")
        with self.assertRaises(SystemExit):
            # static-lp needs the planner's tree weights
            self.generate("--lossless-mode", "tbp-static-lp")
        args = generator.argparse.Namespace(
            mode="plain",
            lossless_mode="tbp-family",
            congestion_control=None,
            require_congestion_control=None,
            tbp_v=None,
            tbp_v_bytes=None,
        )
        with self.assertRaises(SystemExit):
            generator.validate_tbp_args(args)


@unittest.skipIf(shutil.which("bash") is None, "bash is required")
class RunShLosslessFlagTests(unittest.TestCase):
    FUNCTIONS = (
        "require_positive_int",
        "require_decimal",
        "validate_lossless_options",
        "lossless_generate_args",
        "preflight_congestion_control",
    )

    def run_helpers(self, assignments: str, body: str) -> subprocess.CompletedProcess:
        script = (NS_DIR / "run.sh").read_text(encoding="utf-8")
        functions = []
        for name in self.FUNCTIONS:
            start = script.index(f"\n{name}() {{\n") + 1
            end = script.index("\n}\n", start) + 3
            functions.append(script[start:end])
        program = "set -euo pipefail\n" + "".join(functions) + assignments + "\n" + body
        return subprocess.run(
            ["bash", "-c", program], capture_output=True, text=True, check=False
        )

    def test_v5_reaches_generate_and_defaults_to_cubic(self) -> None:
        result = self.run_helpers(
            'mode=fec; lossless_mode=tbp-generated; tbp_profile=v5; congestion_control=""; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""',
            "validate_lossless_options; lossless_generate_args",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        flags = result.stdout.split()
        self.assertEqual(flags[flags.index("--tbp-profile") + 1], "v5")
        self.assertEqual(flags[flags.index("--congestion-control") + 1], "cubic")

    def test_tbp_flags_reach_generate(self) -> None:
        result = self.run_helpers(
            'mode=fec; lossless_mode=tbp-family; congestion_control=""; '
            'require_congestion_control=false; tbp_v=""; tbp_v_bytes=4096',
            "validate_lossless_options; lossless_generate_args",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            result.stdout.split(),
            [
                "--lossless-mode",
                "tbp-family",
                "--congestion-control",
                "bbr",
                "--no-require-congestion-control",
                "--tbp-v-bytes",
                "4096",
            ],
        )

    def test_static_modes_and_tbp_params_reach_generate(self) -> None:
        result = self.run_helpers(
            'mode=fec; lossless_mode=tbp-static-lp; congestion_control=""; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""; solution_json=s.json; '
            "tbp_params=(inbound_backlog=false static_window_symbols=512)",
            "validate_lossless_options; lossless_generate_args",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            result.stdout.split(),
            [
                "--lossless-mode",
                "tbp-static-lp",
                "--congestion-control",
                "bbr",
                "--require-congestion-control",
                "--tbp-param",
                "inbound_backlog=false",
                "--tbp-param",
                "static_window_symbols=512",
            ],
        )
        no_solution = self.run_helpers(
            'mode=fec; lossless_mode=tbp-static-lp; congestion_control=""; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""; solution_json=""',
            "validate_lossless_options",
        )
        self.assertNotEqual(no_solution.returncode, 0)
        self.assertIn("needs --solution-json", no_solution.stderr)
        legacy = self.run_helpers(
            'mode=fec; lossless_mode=""; congestion_control=""; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""; tbp_params=(gamma=1)',
            "validate_lossless_options",
        )
        self.assertNotEqual(legacy.returncode, 0)
        self.assertIn("--tbp-param", legacy.stderr)

    def test_legacy_mode_adds_nothing_and_rejects_tbp_only_flags(self) -> None:
        legacy = self.run_helpers(
            'mode=fec; lossless_mode=""; congestion_control=""; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""',
            "validate_lossless_options; lossless_generate_args",
        )
        self.assertEqual(legacy.returncode, 0, legacy.stderr)
        self.assertEqual(legacy.stdout, "")
        stray = self.run_helpers(
            'mode=fec; lossless_mode=""; congestion_control=cubic; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""',
            "validate_lossless_options",
        )
        self.assertNotEqual(stray.returncode, 0)
        plain = self.run_helpers(
            'mode=plain; lossless_mode=tbp-family; congestion_control=""; '
            'require_congestion_control=""; tbp_v=""; tbp_v_bytes=""',
            "validate_lossless_options",
        )
        self.assertNotEqual(plain.returncode, 0)

    def test_tbp_v_must_be_positive_like_generate_py(self) -> None:
        for value in ("0", "0.0", ".0", "00"):
            rejected = self.run_helpers(
                'mode=fec; lossless_mode=tbp-family; congestion_control=""; '
                f'require_congestion_control=""; tbp_v={value}; tbp_v_bytes=""',
                "validate_lossless_options",
            )
            self.assertNotEqual(rejected.returncode, 0, value)
            self.assertIn("--tbp-v must be positive", rejected.stderr)
        accepted = self.run_helpers(
            'mode=fec; lossless_mode=tbp-family; congestion_control=""; '
            'require_congestion_control=""; tbp_v=0.5; tbp_v_bytes=""',
            "validate_lossless_options",
        )
        self.assertEqual(accepted.returncode, 0, accepted.stderr)

    def preflight(self, available: str, assignments: str) -> subprocess.CompletedProcess:
        # stub the kernel interfaces: modprobe fails, /proc lists `available`
        stubs = f'modprobe() {{ return 1; }}; cat() {{ echo "{available}"; }}; '
        return self.run_helpers(
            "require_bbr=false; bbr_modprobe_ok=false; bbr_available_cc=''; "
            + stubs
            + assignments,
            "preflight_congestion_control",
        )

    def test_tbp_bbr_preflight_fails_hard_unless_bbr_is_available(self) -> None:
        tbp = 'mode=fec; lossless_mode=tbp-family; tbp_v=""; tbp_v_bytes=""; '
        missing = self.preflight(
            "reno cubic", tbp + 'congestion_control=bbr; require_congestion_control=""'
        )
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("requires TCP congestion control 'bbr'", missing.stderr)
        present = self.preflight(
            "reno cubic bbr", tbp + 'congestion_control=""; require_congestion_control=""'
        )
        self.assertEqual(present.returncode, 0, present.stderr)
        relaxed = self.preflight(
            "reno cubic", tbp + 'congestion_control=bbr; require_congestion_control=false'
        )
        self.assertEqual(relaxed.returncode, 0, relaxed.stderr)
        cubic = self.preflight(
            "reno cubic", tbp + 'congestion_control=cubic; require_congestion_control=""'
        )
        self.assertEqual(cubic.returncode, 0, cubic.stderr)


if __name__ == "__main__":
    unittest.main()
