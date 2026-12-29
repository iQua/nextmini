#!/usr/bin/env python3
"""Summarize tbp_matrix.sh results: summarize_runs.py OUT_DIR [--ref SUITE=MBPS ...] -> OUT_DIR/summary.json + INDEX.md.

Goodput is decimal Mbit/s = payload * 8 / 1e6 / T. All inputs are optional; missing files yield
empty cells rather than errors. `--ref k1=778.38` sets the reference rate of a suite whose runs
have no capacity plan, which adds the percent-of-reference columns.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
TS_RE = re.compile(r"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?)(Z|[+-]\d{2}:?\d{2})?")
KV_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)=(\S+)")
SUITES = ["nominal", "big", "mismatch", "switching", "loss", "k1", "k1big", "baseline"]
MIB = 1024 * 1024


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def parse_ts(line: str) -> float | None:
    m = TS_RE.search(line)
    if not m:
        return None
    base = m.group(1).replace(" ", "T")
    frac = ""
    if "." in base:
        base, frac = base.split(".", 1)
        frac = "." + frac[:6]
    try:
        dt = datetime.strptime(base, "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return None
    return dt.replace(tzinfo=None).timestamp() + (float(frac) if frac else 0.0)


def read_text(path: Path) -> str:
    try:
        return strip_ansi(path.read_text(errors="replace"))
    except OSError:
        return ""


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def read_metrics(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    try:
        for line in path.read_text(errors="replace").splitlines():
            if "=" in line:
                k, v = line.strip().split("=", 1)
                out[k] = v
    except OSError:
        pass
    return out


def parse_sender_log(text: str) -> dict[str, Any]:
    """Extract the TBP sender summary fields and quorum->summary transfer window from log text."""
    rec: dict[str, Any] = {}
    quorum_ts = None
    summary_line = None
    summary_ts = None
    for line in text.splitlines():
        if "reached the startup quorum" in line and quorum_ts is None:
            quorum_ts = parse_ts(line)
        if "Lossless TBP sender summary" in line:
            summary_line = line
            summary_ts = parse_ts(line)
    if summary_line is not None:
        kv = dict(KV_RE.findall(summary_line))
        for key in ("extras", "rounds", "outcome", "elapsed_ms", "source_symbols", "max_rtt_ms"):
            if key in kv:
                rec[key] = kv[key]
        for key, conv in (("extras", int), ("rounds", int), ("source_symbols", int), ("max_rtt_ms", float)):
            if key in rec:
                try:
                    rec[key] = conv(rec[key])
                except ValueError:
                    pass
        if isinstance(rec.get("extras"), int) and isinstance(rec.get("source_symbols"), int) \
                and rec["source_symbols"] > 0:
            rec["extras_pct"] = 100.0 * rec["extras"] / rec["source_symbols"]
        rec["sender_summary"] = summary_line.strip()[:600]
    if quorum_ts is not None and summary_ts is not None and summary_ts > quorum_ts:
        rec["transfer_s"] = summary_ts - quorum_ts
    rec["n_source_done"] = len(re.findall(r"SourceDone", text))
    rec["n_session_end"] = len(re.findall(r"SessionEnd", text))
    return rec


def classify_suite(run_id: str, meta: dict[str, Any]) -> str:
    s = meta.get("suite")
    if s in SUITES:
        return s
    if "_base_" in run_id or run_id.startswith("base_"):
        return "baseline"
    for tag, suite in (("_mis_", "mismatch"), ("_sw_", "switching"), ("_loss", "loss"), ("_k1_", "k1")):
        if tag in run_id:
            return suite
    m = re.search(r"nom(\d+)", run_id)
    if m and int(m.group(1)) >= 2048:
        return "big"
    return "nominal"


def summarize_run(d: Path, refs: dict[str, float] | None = None) -> dict[str, Any]:
    meta = read_json(d / "run-meta.json")
    meta = meta if isinstance(meta, dict) else {}
    rec: dict[str, Any] = {"run": d.name}
    rec["suite"] = classify_suite(d.name, meta)
    for k in ("mode", "cc", "payload", "rc", "extra", "buffer_bdp"):
        rec[k] = meta.get(k)
    payload = meta.get("payload")
    try:
        payload = int(payload) if payload is not None else None
    except (TypeError, ValueError):
        payload = None
    rec["payload"] = payload
    mbit = payload * 8 / 1e6 if payload else None

    src = read_metrics(d / "artifacts" / "source-1.metrics")
    if not src:
        for f in sorted((d / "artifacts").glob("source-*.metrics")):
            src = read_metrics(f)
            break
    if mbit and src.get("duration_seconds"):
        try:
            t = float(src["duration_seconds"])
            rec["T_source"] = t
            rec["source_mbps"] = mbit / t
        except (ValueError, ZeroDivisionError):
            pass
    durations = []
    for f in sorted((d / "artifacts").glob("receiver-*.metrics")):
        m = read_metrics(f)
        try:
            durations.append((float(m["duration_seconds"]), f.name))
        except (KeyError, ValueError):
            continue
    if durations and mbit:
        slow, fast = max(durations), min(durations)
        rec.update(receivers=len(durations), T_slowest=slow[0], slowest_mbps=mbit / slow[0],
                   T_fastest=fast[0], fastest_mbps=mbit / fast[0])

    log_text = read_text(d / "dataplane-key.log") or read_text(d / "dataplane.log")
    if log_text:
        sl = parse_sender_log(log_text)
        rec.update({k: v for k, v in sl.items() if k != "sender_summary"})
        if "sender_summary" in sl:
            rec["sender_summary"] = sl["sender_summary"]
        if mbit and sl.get("transfer_s"):
            rec["transfer_mbps"] = mbit / sl["transfer_s"]

    cpu = read_json(d / "cpu-validity.json")
    if isinstance(cpu, dict):
        rec.update(cpu_mean=cpu.get("mean_utilization_pct"), cpu_peak=cpu.get("peak_utilization_pct"),
                   cpu_valid=cpu.get("valid"))

    tail = read_text(d / "harness-stdout.tail.log") or read_text(d / "harness-stdout.log")
    if tail:
        rec["verify"] = "pass" if "VERIFICATION PASSED" in tail else ("fail" if re.search(r"VERIFICATION FAILED|FAILED", tail) else "?")
    parity = read_json(d / "testbed-parity.json")
    parity = parity if isinstance(parity, dict) else {}
    if parity.get("rps_group_width") is not None:
        rec["rps_group_width"] = parity["rps_group_width"]
    if isinstance(parity.get("cpu_groups"), dict):
        rec["cpu_groups"] = parity["cpu_groups"]
    if isinstance(parity.get("tcp_buf_max"), int) and not isinstance(parity["tcp_buf_max"], bool):
        rec["tcp_buf_max"] = parity["tcp_buf_max"]
    ref = meta.get("reference_mbps")
    if ref is None:
        ref = (parity.get("capacity_override") or {}).get("reference_mbps")
    if ref is None and refs:
        ref = refs.get(rec["suite"])
    if isinstance(ref, (int, float)) and ref > 0:
        rec["reference_mbps"] = float(ref)
        for src_key, out_key in (("slowest_mbps", "slowest_pct_ref"), ("source_mbps", "source_pct_ref"),
                                 ("transfer_mbps", "transfer_pct_ref")):
            if src_key in rec:
                rec[out_key] = 100.0 * rec[src_key] / ref
    return rec


def mean(vals: list[float]) -> float | None:
    return sum(vals) / len(vals) if vals else None


def suite_means(rows: list[dict[str, Any]]) -> dict[str, float | None]:
    out: dict[str, float | None] = {}
    for key in ("source_mbps", "slowest_mbps", "transfer_mbps", "slowest_pct_ref", "transfer_pct_ref"):
        vals = [r[key] for r in rows if isinstance(r.get(key), (int, float))]
        if vals:
            out[key] = mean(vals)
    return out


def summarize(out_dir: Path, refs: dict[str, float] | None = None) -> dict[str, Any]:
    runs = [summarize_run(d, refs) for d in sorted(out_dir.iterdir()) if d.is_dir()] if out_dir.is_dir() else []
    suites: dict[str, Any] = {}
    for s in SUITES:
        rows = [r for r in runs if r["suite"] == s]
        if rows:
            suites[s] = {"runs": rows, "means": suite_means(rows)}
    return {"out_dir": str(out_dir), "n_runs": len(runs), "suites": suites}


def fmt(v: Any, nd: int = 1) -> str:
    if v is None or v == "":
        return ""
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, float):
        return f"{v:.{nd}f}"
    return str(v)


def payload_str(p: Any) -> str:
    if not isinstance(p, int):
        return ""
    return f"{p // MIB} MiB" if p % MIB == 0 else f"{p} B"


def tcp_buf_str(v: Any) -> str:
    """Per-node-netns TCP buffer ceiling (testbed-parity.json tcp_buf_max) for the CPU group cell."""
    if not isinstance(v, int) or isinstance(v, bool):
        return ""
    if v == 0:
        return "buf=kernel"
    return f"buf={v // MIB}MiB" if v % MIB == 0 else f"buf={v}B"


def render_index(summary: dict[str, Any]) -> str:
    lines = ["# TBP matrix results", "", f"Runs: {summary['n_runs']}", "",
             "Rates are decimal Mbit/s = payload*8/1e6/T. `transfer` = startup quorum -> TBP sender summary.", ""]
    for s in SUITES:
        block = summary["suites"].get(s)
        if not block:
            continue
        pct = s in ("mismatch", "switching") or any("reference_mbps" in r for r in block["runs"])
        head = ["run id", "mode", "cc", "payload", "source Mbit/s", "slowest-rx Mbit/s", "transfer Mbit/s"]
        if pct:
            head += ["ref Mbit/s", "slowest % ref", "transfer % ref"]
        head += ["extras", "extras %", "rounds", "max RTT ms", "CPU group / TCP buf", "CPU mean/peak %", "CPU valid",
                 "verify"]
        lines += [f"## {s}", "", "| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
        for r in block["runs"]:
            cpu = ""
            if r.get("cpu_mean") is not None or r.get("cpu_peak") is not None:
                cpu = f"{fmt(r.get('cpu_mean'))}/{fmt(r.get('cpu_peak'))}"
            cells = [r["run"], fmt(r.get("mode")), fmt(r.get("cc")), payload_str(r.get("payload")),
                     fmt(r.get("source_mbps")), fmt(r.get("slowest_mbps")), fmt(r.get("transfer_mbps"))]
            if pct:
                cells += [fmt(r.get("reference_mbps")), fmt(r.get("slowest_pct_ref")), fmt(r.get("transfer_pct_ref"))]
            group = ""
            if r.get("rps_group_width") is not None:
                groups = r.get("cpu_groups") or {}
                last = str(max((int(k) for k in groups), default=0))
                group = f"w={r['rps_group_width']}" + (f" n1={groups.get('1')} n{last}={groups.get(last)}" if groups else "")
            group = " ".join(x for x in (group, tcp_buf_str(r.get("tcp_buf_max"))) if x)
            cells += [fmt(r.get("extras")), fmt(r.get("extras_pct"), 3), fmt(r.get("rounds")),
                      fmt(r.get("max_rtt_ms")), group, cpu, fmt(r.get("cpu_valid")), fmt(r.get("verify"))]
            lines.append("| " + " | ".join(cells) + " |")
        m = block["means"]
        if m:
            lines += ["", "Mean: " + ", ".join(f"{k}={v:.1f}" for k, v in m.items() if v is not None)]
        lines.append("")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out_dir", type=Path)
    ap.add_argument("--ref", action="append", default=[], metavar="SUITE=MBPS",
                    help="reference Mbit/s for runs of SUITE without a plan reference (repeatable)")
    args = ap.parse_args(argv)
    refs: dict[str, float] = {}
    for item in args.ref:
        suite, sep, value = item.partition("=")
        try:
            refs[suite] = float(value)
        except ValueError:
            sep = ""
        ref = refs.get(suite, 0.0)
        if not sep or not math.isfinite(ref) or ref <= 0.0:
            ap.error(f"--ref expects SUITE=MBPS with a finite MBPS > 0, got {item!r}")
    summary = summarize(args.out_dir, refs)
    if not args.out_dir.is_dir():
        print(f"not a directory: {args.out_dir}", file=sys.stderr)
        return 2
    (args.out_dir / "summary.json").write_text(json.dumps(summary, indent=1))
    (args.out_dir / "INDEX.md").write_text(render_index(summary))
    print(f"wrote {args.out_dir}/summary.json and INDEX.md ({summary['n_runs']} runs)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
