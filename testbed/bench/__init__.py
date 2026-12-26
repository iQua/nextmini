"""Interleaved, two-endpoint release measurements."""

from collections import defaultdict
from statistics import median

from .measure import SCENARIOS as SCENARIOS

ADAPTERS = ("direct", "wireguard", "tailscale", "nextmini-tcp", "nextmini-udp", "nextmini-quic")


def matrix(adapters, scenarios, repeats):
    if repeats < 5:
        raise ValueError("At least five repetitions are required")
    for repeat in range(repeats):
        # Rotate the first scenario and each scenario's first adapter across rounds.
        for i in range(len(scenarios)):
            index = (i + repeat) % len(scenarios)
            for j in range(len(adapters)):
                yield repeat, adapters[(index + repeat + j) % len(adapters)], scenarios[index]


def _summary(values):
    if not values:
        return "-"
    return f"{median(values):.4g} [{min(values):.4g}..{max(values):.4g}]"


def table(rows):
    groups = defaultdict(list)
    for row in rows:
        if row["status"] == "ok":
            groups[row["adapter"], row["scenario"]].append(row)
    network = ["Adapter        Scenario  N  Metric         Median [min..max]"]
    costs = ["Adapter        Scenario  N  Process          CPU s/GB                   RSS MiB"]
    for (name, scenario), trials in sorted(groups.items()):
        prefix = f"{name:<14} {scenario:<8} {len(trials):>2}"
        for metric in trials[0]["metrics"]:
            values = [t["metrics"][metric] for t in trials]
            network.append(f"{prefix}  {metric:<14} {_summary(values)}")

        roles = sorted({p["name"] for t in trials for p in t["processes"]})
        for role in roles:
            cpu, rss = [], []
            for trial in trials:
                procs = [p for p in trial["processes"] if p["name"] == role]
                if procs[0]["cpu_s_per_gb"] is not None:
                    cpu.append(sum(p["cpu_s_per_gb"] for p in procs))
                rss.append(sum(p["rss_mib"] for p in procs))
            costs.append(f"{prefix}  {role:<16} {_summary(cpu):<26} {_summary(rss)}")
    costs.append(
        "Postgres rows sum all workers, including shared pages. JSON lists individual PIDs."
    )
    return "\n".join([*network, "", *costs])
