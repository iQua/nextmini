#!/usr/bin/env python3
"""Replay a capacity schedule onto the ns-lossless HTB leaves.

Inputs (all produced by run.sh / tools/tc_testbed.py plan):
  --plan             capacity plan.json (capacity_schedule: [{at_s, edge (index), mbps}])
  --edge-classes     tc-edge-classes.json: edge index -> scope/node/dev/parent/classid (+ budget info)
  --ns-pids          JSON {"<node>": <pid of a process inside that node's netns>}

t=0 is the player start (or --start-unix); step i is applied at start + at_s through ONE persistent
`nsenter -t <pid> -n tc -force -batch -` process per node netns (host-scope leaves, split shaping only,
use a plain `tc -force -batch -`).  -force keeps the batch alive when one line is rejected,
and tc then exits with a failure. Any failure makes the player exit with status 1.
Each step is logged with wall time and lateness to capacity-player.log; the summary is
capacity-player.json.  The player exits on SIGTERM/SIGINT, when --watch-pid disappears, or after
the schedule is done.

Rates written per step (comp = wire-overhead-comp recorded in the edge class):
  budget-less leaf:  rate = ceil = max(1, round(mbps*1000*comp)) kbit
  budgeted leaf:     rate = max(1, round(min(mbps*1000, fair_share_kbit)*comp)) kbit   (guaranteed)
                     ceil = max(1, round(min(mbps*1000, budget_raw_kbit)*comp)) kbit
  i.e. exactly solution_edges.select_node_budget_plan with the edge capacity replaced; the node
  budget class (1:1) is never touched.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import signal
import subprocess
import sys
import time
from typing import Any, Callable

SLICE_S = 0.2


def leaf_rates_kbit(entry: dict[str, Any], mbps: float) -> tuple[int, int]:
    comp = float(entry.get("wire_overhead_comp", 1.0))
    kbit = mbps * 1000.0
    budget, fair = entry.get("budget_raw_kbit"), entry.get("fair_share_kbit")

    def comp_kbit(v: float) -> int:
        return max(1, int(round(v * comp)))

    if budget is None:
        r = comp_kbit(kbit)
        return r, r
    return comp_kbit(min(kbit, float(fair))), comp_kbit(min(kbit, float(budget)))


def class_change_line(entry: dict[str, Any], mbps: float) -> str:
    rate, ceil = leaf_rates_kbit(entry, mbps)
    return (f"class change dev {entry['dev']} parent {entry['parent']} classid {entry['classid']} "
            f"htb rate {rate}kbit ceil {ceil}kbit")


def ns_key(entry: dict[str, Any]) -> str:
    return "host" if entry.get("scope") == "host" else str(entry["node"])


def build_steps(schedule: list[dict[str, Any]], classes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Steps in time order (stable): {at_s, edge, ns, line}.  Raises on an unmapped edge index."""
    by_edge: dict[int, list[dict[str, Any]]] = {}
    for c in classes:
        by_edge.setdefault(int(c["edge_index"]), []).append(c)
    steps = []
    for st in sorted(schedule, key=lambda s: float(s["at_s"])):
        entries = by_edge.get(int(st["edge"]))
        if not entries:
            raise ValueError(f"schedule edge {st['edge']} has no shaped class")
        for e in entries:
            steps.append({"at_s": float(st["at_s"]), "edge": int(st["edge"]), "edge_name": e.get("edge"),
                          "ns": ns_key(e), "line": class_change_line(e, float(st["mbps"]))})
    return steps


class RealClock:
    @staticmethod
    def time() -> float:
        return time.time()

    @staticmethod
    def sleep(dt: float) -> None:
        time.sleep(dt)


class Player:
    """Applies steps through persistent batch processes.

    spawn(ns) -> object with .stdin (write/flush/close), .poll(), .kill(), .wait().
    clock has time() and sleep(dt).  should_stop() is polled between sleep slices."""

    def __init__(self, steps, spawn: Callable[[str], Any], clock=RealClock, start_unix: float | None = None,
                 log: Callable[[str], None] = lambda line: None,
                 should_stop: Callable[[], bool] = lambda: False):
        self.steps, self.spawn, self.clock, self.log, self.should_stop = steps, spawn, clock, log, should_stop
        self.start_unix = clock.time() if start_unix is None else start_unix
        self.procs: dict[str, Any] = {}
        self.lateness: list[float] = []
        self.restarts = 0
        self.errors: list[dict[str, Any]] = []
        self.stopped_early = False

    def _proc(self, ns: str):
        p = self.procs.get(ns)
        if p is None or p.poll() is not None:
            if p is not None:
                self.restarts += 1
                self._check_exit(ns, p.poll())
            p = self.procs[ns] = self.spawn(ns)
        return p

    def _check_exit(self, ns: str, status: int | None) -> None:
        """tc reads on after a rejected command and reports it only in its exit status."""
        if status:
            self.errors.append({"ns": ns, "error": f"tc batch exited with status {status}"})
            self.log(f"{self.clock.time():.6f} ns={ns} ERROR tc batch exited with status {status}")

    def _write(self, ns: str, line: str) -> None:
        last: Exception | None = None
        for attempt in range(2):  # second attempt uses a freshly restarted process
            try:
                p = self._proc(ns)
                p.stdin.write((line + "\n").encode())
                p.stdin.flush()
                return
            except (OSError, ValueError) as e:  # BrokenPipeError is an OSError; ValueError = closed file
                last = e
                dead = self.procs.pop(ns, None)
                if dead is not None:
                    self.restarts += 1
                    try:
                        dead.kill()
                    except OSError:
                        pass
        raise OSError(str(last))

    def _wait_until(self, due: float) -> bool:
        while True:
            if self.should_stop():
                return False
            remaining = due - self.clock.time()
            if remaining <= 0:
                return True
            self.clock.sleep(min(remaining, SLICE_S))

    def run(self) -> dict[str, Any]:
        for step in self.steps:
            due = self.start_unix + step["at_s"]
            if not self._wait_until(due):
                self.stopped_early = True
                break
            try:
                self._write(step["ns"], step["line"])
            except OSError as e:
                self.errors.append({"at_s": step["at_s"], "ns": step["ns"], "error": str(e)})
                self.log(f"{self.clock.time():.6f} at_s={step['at_s']:.6f} ns={step['ns']} ERROR {e}")
                continue
            now = self.clock.time()
            late = now - due
            self.lateness.append(late)
            self.log(f"{now:.6f} at_s={step['at_s']:.6f} late_s={late:.6f} ns={step['ns']} "
                     f"edge={step['edge']}({step['edge_name']}) {step['line']}")
        return self.finish()

    def finish(self) -> dict[str, Any]:
        for p in self.procs.values():
            try:
                p.stdin.close()
            except (OSError, ValueError):
                pass
        for ns, p in self.procs.items():
            try:
                self._check_exit(ns, p.wait(timeout=5))
            except subprocess.TimeoutExpired:
                self.errors.append({"ns": ns, "error": "tc batch did not exit"})
                p.kill()
        late = self.lateness
        return {
            "start_unix": self.start_unix,
            "steps_total": len(self.steps),
            "steps_sent": len(late),
            "failures": len(self.errors),
            "restarts": self.restarts,
            "stopped_early": self.stopped_early,
            "max_lateness_s": max(late) if late else None,
            "mean_lateness_s": sum(late) / len(late) if late else None,
            "errors": self.errors[:50],
        }


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", type=pathlib.Path, required=True)
    ap.add_argument("--edge-classes", type=pathlib.Path, required=True)
    ap.add_argument("--ns-pids", type=pathlib.Path, required=True)
    ap.add_argument("--out-dir", type=pathlib.Path, required=True)
    ap.add_argument("--start-unix", type=float, default=None)
    ap.add_argument("--watch-pid", type=int, default=None, help="exit when this pid disappears")
    ap.add_argument("--tc-bin", default="tc")
    ap.add_argument("--nsenter-bin", default="nsenter")
    args = ap.parse_args()

    schedule = json.loads(args.plan.read_text(encoding="utf-8")).get("capacity_schedule", [])
    classes = json.loads(args.edge_classes.read_text(encoding="utf-8"))
    pids = {str(k): int(v) for k, v in json.loads(args.ns_pids.read_text(encoding="utf-8")).items()}
    steps = build_steps(schedule, classes)
    args.out_dir.mkdir(parents=True, exist_ok=True)

    stop = {"flag": False}

    def on_signal(signum, frame):  # noqa: ARG001
        stop["flag"] = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    def spawn(ns: str):
        if ns == "host":
            cmd = [args.tc_bin, "-force", "-batch", "-"]
        else:
            if ns not in pids:
                raise OSError(f"no namespace pid for node {ns}")
            cmd = [args.nsenter_bin, "-t", str(pids[ns]), "-n", args.tc_bin, "-force", "-batch", "-"]
        return subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=tcout, stderr=subprocess.STDOUT)

    def should_stop() -> bool:
        return stop["flag"] or (args.watch_pid is not None and not pid_alive(args.watch_pid))

    with open(args.out_dir / "capacity-player.log", "w", buffering=1) as logf, \
            open(args.out_dir / "capacity-player-tc.out", "w") as tcout:
        start = args.start_unix if args.start_unix is not None else time.time()
        logf.write(f"# start_unix={start:.6f} steps={len(steps)} pid={os.getpid()}\n")
        player = Player(steps, spawn, RealClock, start, lambda line: logf.write(line + "\n"), should_stop)
        summary = player.run()
        logf.write(f"# done {json.dumps(summary)}\n")
    (args.out_dir / "capacity-player.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return 1 if summary["failures"] else 0


if __name__ == "__main__":
    sys.exit(main())
