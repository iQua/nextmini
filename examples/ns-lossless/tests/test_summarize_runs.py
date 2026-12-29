from __future__ import annotations

import importlib.util
import json
import pathlib
import subprocess
import tempfile
import unittest

NS_DIR = pathlib.Path(__file__).parents[1]
SPEC = importlib.util.spec_from_file_location("summarize_runs", NS_DIR / "tools" / "summarize_runs.py")
assert SPEC is not None and SPEC.loader is not None
sr = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sr)

MIB = 1048576
ESC = "\x1b"
QUORUM = f"{ESC}[2m2026-01-01T00:00:10.500000Z{ESC}[0m {ESC}[32m INFO{ESC}[0m nextmini: Lossless TBP sender reached the startup quorum"
SUMMARY = (f"{ESC}[2m2026-01-01T00:00:20.500000Z{ESC}[0m {ESC}[32m INFO{ESC}[0m nextmini: Lossless TBP sender summary "
           f"{ESC}[3mextras{ESC}[0m{ESC}[2m={ESC}[0m7 {ESC}[3mrounds{ESC}[0m{ESC}[2m={ESC}[0m42 outcome=Complete")


def make_run(root, name, payload_mib=100, src_t=10.0, rx_ts=(10.0, 20.0), meta_extra=None, with_log=True):
    d = root / name
    (d / "artifacts").mkdir(parents=True)
    meta = {"run_id": name, "mode": "tbp-generated", "cc": "bbr", "payload": payload_mib * MIB, "rc": 0}
    meta.update(meta_extra or {})
    (d / "run-meta.json").write_text(json.dumps(meta))
    (d / "artifacts" / "source-1.metrics").write_text(f"duration_seconds={src_t}\n")
    for i, t in enumerate(rx_ts):
        (d / "artifacts" / f"receiver-{i + 2}.metrics").write_text(f"duration_seconds={t}\n")
    (d / "cpu-validity.json").write_text(json.dumps(
        {"mean_utilization_pct": 12.34, "peak_utilization_pct": 50.0, "valid": True}))
    (d / "harness-stdout.tail.log").write_text("ok\nVERIFICATION PASSED\n")
    if with_log:
        (d / "dataplane-key.log").write_text(QUORUM + "\n" + SUMMARY + "\nSourceDone\n")
    return d


class SummarizeTests(unittest.TestCase):
    def test_strip_and_transfer_extraction(self):
        text = sr.strip_ansi(QUORUM + "\n" + SUMMARY)
        self.assertNotIn(ESC, text)
        rec = sr.parse_sender_log(text)
        self.assertAlmostEqual(rec["transfer_s"], 10.0)
        self.assertEqual(rec["extras"], 7)
        self.assertEqual(rec["rounds"], 42)

    def test_run_metrics(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            make_run(root, "tbp_nom500_generated_bbr_r1", payload_mib=100)
            r = sr.summarize_run(root / "tbp_nom500_generated_bbr_r1")
            mbit = 100 * MIB * 8 / 1e6
            self.assertAlmostEqual(r["source_mbps"], mbit / 10.0)
            self.assertAlmostEqual(r["slowest_mbps"], mbit / 20.0)
            self.assertAlmostEqual(r["fastest_mbps"], mbit / 10.0)
            self.assertAlmostEqual(r["transfer_mbps"], mbit / 10.0)
            self.assertEqual(r["verify"], "pass")
            self.assertTrue(r["cpu_valid"])
            self.assertEqual(r["suite"], "nominal")

    def test_grouping_and_percent_of_reference(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            ref = 100 * MIB * 8 / 1e6 / 20.0 * 2  # slowest is 50% of ref
            make_run(root, "tbp_mis_m1d_generated_bbr", meta_extra={"reference_mbps": ref})
            make_run(root, "tbp_sw_s10d2_family_cubic", meta_extra={"suite": "switching", "reference_mbps": ref})
            make_run(root, "tbp_loss0.01_gen_bbr")
            make_run(root, "tbp_k1_gen_bbr_r1")
            make_run(root, "tbp_base_mis_m1d", meta_extra={"mode": "fec", "cc": "default"})
            make_run(root, "tbp_nom4096_gen_bbr_1bdp", payload_mib=4096)
            make_run(root, "tbp_nom500_family_bbr_r1")
            make_run(root, "tbp_nom500_family_cubic_r1")
            s = sr.summarize(root)
            self.assertEqual(set(s["suites"]), {"mismatch", "switching", "loss", "k1", "baseline", "big", "nominal"})
            row = s["suites"]["mismatch"]["runs"][0]
            self.assertAlmostEqual(row["slowest_pct_ref"], 50.0)
            self.assertAlmostEqual(s["suites"]["switching"]["means"]["slowest_pct_ref"], 50.0)
            self.assertEqual(len(s["suites"]["nominal"]["runs"]), 2)
            md = sr.render_index(s)
            for h in ("## nominal", "## big", "## mismatch", "## switching", "## loss", "## k1", "## baseline"):
                self.assertIn(h, md)
            self.assertIn("slowest % ref", md)
            self.assertLess(md.index("## big"), md.index("## mismatch"))

    def test_rtt_extras_cpu_groups_and_suite_reference(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            d = make_run(root, "pa_k1_500_family_bbr_r1", meta_extra={"suite": "k1"})
            make_run(root, "pa_k1_4096_generated_bbr", payload_mib=200, meta_extra={"suite": "k1big"})
            (d / "dataplane-key.log").write_text(
                QUORUM + "\n" + SUMMARY + " source_symbols=1400 max_rtt_ms=327.25\n")
            (d / "testbed-parity.json").write_text(json.dumps(
                {"rps_group_width": 3, "cpu_groups": {"1": "0-2", "9": "24-26"}, "tcp_buf_max": 33554432}))
            ref = 100 * MIB * 8 / 1e6 / 20.0 * 4  # slowest is 25% of ref
            s = sr.summarize(root, {"k1": ref})
            self.assertEqual(set(s["suites"]), {"k1", "k1big"})
            row = s["suites"]["k1"]["runs"][0]
            self.assertAlmostEqual(row["max_rtt_ms"], 327.25)
            self.assertAlmostEqual(row["extras_pct"], 0.5)
            self.assertEqual(row["rps_group_width"], 3)
            self.assertEqual(row["tcp_buf_max"], 33554432)
            self.assertNotIn("tcp_buf_max", s["suites"]["k1big"]["runs"][0])
            self.assertAlmostEqual(row["slowest_pct_ref"], 25.0)
            self.assertNotIn("slowest_pct_ref", s["suites"]["k1big"]["runs"][0])
            md = sr.render_index(s)
            self.assertIn("w=3 n1=0-2 n9=24-26 buf=32MiB", md)
            self.assertIn("## k1big", md)
            self.assertEqual(sr.main([str(root), "--ref", f"k1={ref}"]), 0)
            with self.assertRaises(SystemExit):
                sr.main([str(root), "--ref", "k1"])

    def test_ref_rejects_non_finite_and_non_positive_values(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as t:
            for bad in ("k1=nan", "k1=inf", "k1=-inf", "k1=NaN", "k1=0", "k1=-3", "k1=x", "k1"):
                with self.subTest(bad=bad), contextlib.redirect_stderr(io.StringIO()), \
                        self.assertRaises(SystemExit) as ctx:
                    sr.main([t, "--ref", bad])
                self.assertEqual(ctx.exception.code, 2)
            self.assertFalse((pathlib.Path(t) / "INDEX.md").exists())
            self.assertEqual(sr.main([t, "--ref", "k1=778.384489", "--ref", "k1big=778.384489"]), 0)

    def test_tcp_buffer_ceiling_cell(self):
        self.assertEqual(sr.tcp_buf_str(33554432), "buf=32MiB")
        self.assertEqual(sr.tcp_buf_str(0), "buf=kernel")
        self.assertEqual(sr.tcp_buf_str(131072 + 1), "buf=131073B")
        self.assertEqual(sr.tcp_buf_str(None), "")
        self.assertEqual(sr.tcp_buf_str(True), "")

    def test_missing_files_robust(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            (root / "tbp_nom500_x").mkdir()
            make_run(root, "tbp_nom500_nolog", with_log=False)
            (root / "tbp_nom500_nolog" / "cpu-validity.json").unlink()
            (root / "tbp_nom500_nolog" / "run-meta.json").write_text("{not json")
            s = sr.summarize(root)
            self.assertEqual(s["n_runs"], 2)
            md = sr.render_index(s)
            self.assertIn("tbp_nom500_x", md)
            self.assertEqual(sr.main([str(root)]), 0)
            self.assertTrue((root / "summary.json").exists())
            self.assertTrue((root / "INDEX.md").exists())
            self.assertEqual(sr.summarize(root / "nope")["n_runs"], 0)


class MatrixScriptTests(unittest.TestCase):
    script = NS_DIR / "tbp_matrix.sh"

    def test_syntax(self):
        subprocess.run(["bash", "-n", str(self.script)], check=True)

    def test_matrix_collects_only_the_current_run(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            script = root / self.script.name
            script.write_bytes(self.script.read_bytes())
            # A manual run already has the same case name as this batch.
            manual = root / "artifacts" / "test-case"
            manual.mkdir(parents=True)
            (manual / "keep").write_text("manual")
            (root / "run.sh").write_text(
                'set -eu\n'
                'case_dir="$ARTIFACTS_ROOT/test-case"\n'
                'mkdir -p "$case_dir/artifacts"\n'
                'echo ok > "$case_dir/artifacts/receiver-2.status"\n'
                'echo body > "$case_dir/artifacts/payload.bin"\n'
            )
            sol = root / "plan.json"
            sol.write_text(json.dumps({"scenario": {"receivers": [2]}, "trees": [1]}))
            out = root / "collected results"
            args = [
                "bash", str(script), "--solution-json", str(sol), "--out-dir", str(out),
                "--suites", "nominal", "--reps", "1", "--modes", "tbp-generated",
                "--ccs", "cubic", "--tbp-profile", "tuned",
            ]
            rejected = subprocess.run(args + ["--prefix", "../invalid"], capture_output=True)
            self.assertNotEqual(rejected.returncode, 0)
            subprocess.run(args + ["--prefix", "trial"], check=True, capture_output=True)
            run = out / "trial_nom500_generated_cubic_r1"
            self.assertEqual((run / "artifacts/receiver-2.status").read_text().strip(), "ok")
            self.assertFalse((run / "artifacts/payload.bin").exists())
            self.assertFalse(list(run.glob(".case.*")))
            self.assertEqual((manual / "keep").read_text(), "manual")

    def test_dry_run(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            sol = root / "solution.json"
            sol.write_text(json.dumps({"scenario": {"receivers": [1, 2, 3]}, "trees": [1, 2]}))
            plans = root / "plans"
            for n in ("m1d", "m2d", "m3d", "s10d2", "s100d2"):
                (plans / n).mkdir(parents=True)
                (plans / n / "plan.json").write_text("{}")
            out = root / "out"
            res = subprocess.run(
                ["bash", str(self.script), "--solution-json", str(sol), "--plans-dir", str(plans),
                 "--baseline-bin", "/x/nextmini", "--out-dir", str(out), "--reps", "1",
                 "--tbp-profile", "tuned", "--dry-run"],
                check=True, capture_output=True, text=True)
            cmds = [l for l in res.stdout.splitlines() if l.startswith("[dry-run]")]
            # nominal 4 + mismatch 12 + switching 8 + loss 10 + baseline 3+2+4+1 + big 4
            self.assertEqual(len(cmds), 4 + 12 + 8 + 10 + 10 + 4)
            self.assertFalse(out.exists())
            self.assertTrue(all("run.sh" in c and "--no-build" in c for c in cmds))
            self.assertTrue(any("--edge-capacities-json" in c and "m2d" in c for c in cmds))
            self.assertTrue(any("--capacity-schedule-json" in c and "s100d2" in c for c in cmds))
            self.assertTrue(any("--data-loss-pct 0.05 --control-loss-pct 0.05" in c for c in cmds))
            self.assertTrue(any("NEXTMINI_BIN=/x/nextmini" in c and "--packet-processors 55" in c for c in cmds))
            self.assertFalse(any("--lossless-mode" in c for c in cmds if "base_" in c))
            for cmd in cmds:
                self.assertEqual("--tbp-profile tuned" in cmd, "--lossless-mode tbp-" in cmd)
            self.assertTrue(any("--buffer-bdp 3" in c for c in cmds))

    def test_k1_suites_cover_both_modes_and_ccs(self):
        with tempfile.TemporaryDirectory() as t:
            sol = pathlib.Path(t) / "relay.json"
            sol.write_text(json.dumps({"scenario": {"receivers": [1, 2]}, "trees": [1]}))
            res = subprocess.run(
                ["bash", str(self.script), "--solution-json", str(sol), "--k1-solution-json", str(sol),
                 "--out-dir", t + "/o", "--suites", "k1,k1big", "--prefix", "pa", "--dry-run"],
                check=True, capture_output=True, text=True)
            ids = [l.split()[1] for l in res.stdout.splitlines() if l.startswith("[dry-run]")]
            self.assertEqual(ids, [
                "pa_k1_500_generated_bbr_r1", "pa_k1_500_generated_bbr_r2", "pa_k1_500_generated_cubic_r1",
                "pa_k1_500_family_bbr_r1", "pa_k1_500_family_bbr_r2", "pa_k1_500_family_cubic_r1",
                "pa_k1_4096_generated_bbr", "pa_k1_4096_family_bbr"])
            self.assertIn(f"--payload-size {4096 * MIB}", res.stdout)

    def test_only_selects_single_cases(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            sol = root / "solution.json"
            sol.write_text(json.dumps({"scenario": {"receivers": [1, 2, 3]}, "trees": [1, 2]}))
            plans = root / "plans"
            for n in ("m1d", "m2d", "m3d"):
                (plans / n).mkdir(parents=True)
                (plans / n / "plan.json").write_text("{}")
            base = ["bash", str(self.script), "--solution-json", str(sol), "--plans-dir", str(plans),
                    "--out-dir", t + "/o", "--prefix", "pa", "--dry-run"]
            res = subprocess.run(base + ["--suites", "mismatch nominal", "--reps", "1", "--mismatch-mib", "4096",
                                         "--only", "pa_mis_m1d_family_bbr"],
                                 check=True, capture_output=True, text=True)
            ids = [l.split()[1] for l in res.stdout.splitlines() if l.startswith("[dry-run]")]
            self.assertEqual(ids, ["pa_mis_m1d_family_bbr"])
            self.assertIn(f"--payload-size {4096 * MIB}", res.stdout)
            res = subprocess.run(base + ["--suites", "nominal", "--reps", "2", "--only", "pa_nom500_*_r1,nope"],
                                 check=True, capture_output=True, text=True)
            ids = [l.split()[1] for l in res.stdout.splitlines() if l.startswith("[dry-run]")]
            self.assertEqual(ids, ["pa_nom500_family_bbr_r1", "pa_nom500_family_cubic_r1",
                                   "pa_nom500_generated_bbr_r1", "pa_nom500_generated_cubic_r1"])

    def test_baseline_skipped_without_bin(self):
        with tempfile.TemporaryDirectory() as t:
            sol = pathlib.Path(t) / "solution.json"
            sol.write_text(json.dumps({"scenario": {"receivers": [1]}, "trees": [1]}))
            res = subprocess.run(
                ["bash", str(self.script), "--solution-json", str(sol), "--out-dir", t + "/o",
                 "--suites", "baseline k1 mismatch", "--dry-run"],
                check=True, capture_output=True, text=True)
            self.assertNotIn("[dry-run]", res.stdout)
            self.assertEqual(res.stdout.count("SKIP"), 3)

    def test_shellcheck_if_available(self):
        import shutil
        if not shutil.which("shellcheck"):
            self.skipTest("shellcheck not installed")
        subprocess.run(["shellcheck", str(self.script)], check=True)


if __name__ == "__main__":
    unittest.main()
