#!/usr/bin/env python3
"""Read-only 1 Hz sampler of chosen overlay nodes during one tbp_matrix.sh case (run as root).

Waits for `START <run_id>` in the matrix log and for the startup quorum in the newest case dir,
then samples once per second until `END <run_id>` appears or the node processes exit:

- every established TCP socket of the node (`ss -tinH` inside its network namespace, entered
  with `nsenter -t <pid> -n`): Recv-Q (bytes received and not yet read), Send-Q, and the
  cumulative `bytes_acked` / `bytes_received`;
- the busy, softirq, system and user share of every CPU the node process may run on
  (`/proc/stat`);
- the CPU share of every thread of the node process (`/proc/<pid>/task/*/stat`).

Writes one JSON object per sample to `<out>.jsonl` and a summary to `<out>.summary.json`,
including each node's egress/ingress byte ratio (its fan-out when it delivers nothing locally).
It only reads `/proc` and runs `nsenter ... ss`; it changes nothing on the host.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import subprocess
import sys
import time

CLK_TCK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
COUNTER_RE = re.compile(r"\b(bytes_acked|bytes_received):(\d+)")


def node_ip(node: int) -> str:
    """Namespace address of overlay node `node` (the harness numbers 172.16.8.<node + 1>)."""
    return f"172.16.8.{node + 1}"


def parse_ss(text: str) -> dict[str, dict[str, int]]:
    """Parse `ss -tinH state established`: socket lines, each followed by an indented info line."""
    sockets: dict[str, dict[str, int]] = {}
    current: dict[str, int] | None = None
    for line in text.splitlines():
        if not line.strip():
            continue
        if not line[0].isspace():
            fields = line.split()
            current = None
            if len(fields) < 4:
                continue
            try:
                recvq, sendq = int(fields[0]), int(fields[1])
            except ValueError:
                continue
            current = {"recvq": recvq, "sendq": sendq, "bytes_acked": 0, "bytes_received": 0}
            sockets[f"{fields[2]}>{fields[3]}"] = current
        elif current is not None:
            for name, value in COUNTER_RE.findall(line):
                current[name] = int(value)
    return sockets


def find_node_pid(node: int) -> int | None:
    ip = node_ip(node)
    pids = subprocess.run(["pgrep", "-x", "nextmini"], capture_output=True, text=True).stdout
    for pid in pids.split():
        out = subprocess.run(
            ["nsenter", "-t", pid, "-n", "ip", "-o", "-4", "addr", "show"],
            capture_output=True,
            text=True,
        ).stdout
        if f" {ip}/" in out:
            return int(pid)
    return None


def cpus_of(pid: int) -> list[int]:
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as f:
            for line in f:
                if line.startswith("Cpus_allowed_list:"):
                    cpus: list[int] = []
                    for part in line.split(":", 1)[1].strip().split(","):
                        if "-" in part:
                            lo, hi = part.split("-")
                            cpus.extend(range(int(lo), int(hi) + 1))
                        elif part:
                            cpus.append(int(part))
                    return cpus
    except OSError:
        pass
    return []


def proc_stat() -> dict[int, list[int]]:
    out: dict[int, list[int]] = {}
    with open("/proc/stat", encoding="utf-8") as f:
        for line in f:
            if line.startswith("cpu") and line[3].isdigit():
                parts = line.split()
                out[int(parts[0][3:])] = [int(x) for x in parts[1:9]]
    return out


def cpu_shares(before: list[int], after: list[int]) -> dict[str, float]:
    """Busy/softirq/sys/user percent between two /proc/stat cpu rows."""
    delta = [b - a for a, b in zip(before, after)]
    total = sum(delta) or 1
    # user nice system idle iowait irq softirq steal
    return {
        "busy": round(100 * (total - delta[3] - delta[4]) / total, 1),
        "soft": round(100 * delta[6] / total, 1),
        "sys": round(100 * delta[2] / total, 1),
        "user": round(100 * (delta[0] + delta[1]) / total, 1),
    }


def thread_times(pid: int) -> dict[int, tuple[str, int]]:
    out: dict[int, tuple[str, int]] = {}
    for path in glob.glob(f"/proc/{pid}/task/*/stat"):
        try:
            with open(path, encoding="utf-8") as f:
                stat = f.read()
        except OSError:
            continue
        comm = stat[stat.index("(") + 1 : stat.rindex(")")]
        rest = stat[stat.rindex(")") + 2 :].split()
        out[int(path.split("/")[4])] = (comm, int(rest[11]) + int(rest[12]))
    return out


def node_sockets(pid: int) -> dict[str, dict[str, int]]:
    result = subprocess.run(
        ["nsenter", "-t", str(pid), "-n", "ss", "-tinH", "state", "established"],
        capture_output=True,
        text=True,
    )
    return parse_ss(result.stdout)


def summarize(samples: list[dict], nodes: list[int]) -> dict:
    summary: dict = {}
    for node in nodes:
        rows = [s["nodes"][str(node)] for s in samples if str(node) in s["nodes"]]
        if not rows:
            continue

        def group_mean(row: dict, key: str) -> float:
            cpus = row["cpu"].values()
            return sum(c[key] for c in cpus) / max(len(row["cpu"]), 1)

        busy = sorted(group_mean(r, "busy") for r in rows)
        soft = [group_mean(r, "soft") for r in rows]
        per_socket: dict[str, list[dict[str, int]]] = {}
        for row in rows:
            for key, sock in row["sockets"].items():
                per_socket.setdefault(key, []).append(sock)
        sockets = {}
        egress = ingress = 0
        for key, seq in per_socket.items():
            acked = seq[-1]["bytes_acked"] - seq[0]["bytes_acked"]
            received = seq[-1]["bytes_received"] - seq[0]["bytes_received"]
            egress += max(acked, 0)
            ingress += max(received, 0)
            if max(max(s["recvq"], s["sendq"]) for s in seq) > 0 or acked or received:
                sockets[key] = {
                    "recvq_mean": round(sum(s["recvq"] for s in seq) / len(seq)),
                    "recvq_max": max(s["recvq"] for s in seq),
                    "sendq_mean": round(sum(s["sendq"] for s in seq) / len(seq)),
                    "sendq_max": max(s["sendq"] for s in seq),
                    "acked_bytes": acked,
                    "received_bytes": received,
                }
        threads: dict[str, float] = {}
        for row in rows:
            for comm, tid, pct in row["threads"]:
                threads[f"{comm}/{tid}"] = threads.get(f"{comm}/{tid}", 0.0) + pct
        summary[f"node{node}"] = {
            "samples": len(rows),
            "group_busy_mean": round(sum(busy) / len(busy), 1),
            "group_busy_p90": round(busy[int(0.9 * (len(busy) - 1))], 1),
            "group_soft_mean": round(sum(soft) / len(soft), 1),
            "egress_bytes": egress,
            "ingress_bytes": ingress,
            "egress_over_ingress": round(egress / ingress, 3) if ingress else None,
            "sockets": sockets,
            "threads_mean_pct": dict(
                sorted(
                    ((k, round(v / len(rows), 1)) for k, v in threads.items()),
                    key=lambda kv: -kv[1],
                )[:10]
            ),
        }
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--log", required=True, help="tbp_matrix.sh matrix.log")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--artifacts", required=True, help="examples/ns-lossless/artifacts")
    parser.add_argument("--nodes", default="1,9", help="comma-separated overlay node ids")
    parser.add_argument("--out", required=True, help="output prefix")
    parser.add_argument("--timeout", type=float, default=2400.0)
    args = parser.parse_args()
    nodes = [int(x) for x in args.nodes.split(",") if x]
    started = time.time()

    def expired() -> bool:
        return time.time() - started > args.timeout

    def log_has(pattern: str) -> bool:
        try:
            with open(args.log, errors="replace", encoding="utf-8") as f:
                return pattern in f.read()
        except OSError:
            return False

    while not log_has(f"START {args.run_id}"):
        if expired():
            print("timed out waiting for the case start", file=sys.stderr)
            return 1
        time.sleep(0.5)
    case_dir = None
    while True:
        dirs = sorted(glob.glob(os.path.join(args.artifacts, "*/")), key=os.path.getmtime)
        if dirs:
            case_dir = dirs[-1]
            try:
                with open(os.path.join(case_dir, "dataplane.log"), errors="replace", encoding="utf-8") as f:
                    if "reached the startup quorum" in f.read():
                        break
            except OSError:
                pass
        if expired() or log_has(f"END {args.run_id}"):
            print("no startup quorum seen", file=sys.stderr)
            return 1
        time.sleep(0.5)

    pids = {n: find_node_pid(n) for n in nodes}
    cpus = {n: cpus_of(p) for n, p in pids.items() if p}
    prev_stat = proc_stat()
    prev_threads = {n: thread_times(p) for n, p in pids.items() if p}
    prev_t = time.time()
    samples: list[dict] = []
    with open(args.out + ".jsonl", "w", encoding="utf-8") as jsonl:
        while not log_has(f"END {args.run_id}") and not expired():
            time.sleep(1.0)
            now = time.time()
            stat = proc_stat()
            record: dict = {"t": round(now - started, 2), "nodes": {}}
            alive = False
            for node, pid in pids.items():
                if not pid or not os.path.exists(f"/proc/{pid}"):
                    continue
                alive = True
                cpu = {
                    str(c): cpu_shares(prev_stat[c], stat[c])
                    for c in cpus.get(node, [])
                    if c in prev_stat and c in stat
                }
                current = thread_times(pid)
                dt = max(now - prev_t, 1e-3)
                threads = []
                for tid, (comm, ticks) in current.items():
                    before = prev_threads.get(node, {}).get(tid)
                    if before:
                        pct = 100 * (ticks - before[1]) / CLK_TCK / dt
                        if pct >= 1:
                            threads.append([comm, tid, round(pct, 1)])
                threads.sort(key=lambda t: -t[2])
                prev_threads[node] = current
                record["nodes"][str(node)] = {
                    "cpu": cpu,
                    "threads": threads[:12],
                    "sockets": node_sockets(pid),
                }
            prev_stat, prev_t = stat, now
            if not alive:
                break
            jsonl.write(json.dumps(record) + "\n")
            jsonl.flush()
            samples.append(record)
    summary = {
        "run_id": args.run_id,
        "case_dir": case_dir,
        "pids": pids,
        "cpus": cpus,
        "samples": len(samples),
        **summarize(samples, nodes),
    }
    with open(args.out + ".summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
