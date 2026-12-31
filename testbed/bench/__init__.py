"""Interleaved, two-endpoint release measurements."""

from collections import Counter, defaultdict
from statistics import median

from .measure import SCENARIOS as SCENARIOS

# Underlay encryption and the interface whose measured MTU belongs in the table.
TUNNELS = {
    "direct": ("no", None),
    "wireguard": ("yes", "wg0"),
    "tailscale": ("yes", "tailscale0"),
    "nextmini-tcp": ("no", "nm0"),
    "nextmini-udp": ("no", "nm0"),
    "nextmini-quic": ("yes", "nm0"),
    "nextmini-wireguard": ("yes", "nm0"),
}
ADAPTERS = tuple(TUNNELS)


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
    mtus = defaultdict(set)
    counts = Counter(row["status"] for row in rows)
    for row in rows:
        if row["status"] == "ok":
            name = row["adapter"]
            groups[name, row["scenario"]].append(row)
            device = TUNNELS[name][1]
            mtu = row["interfaces"][f"src/{device}"]["mtu"] if device else "-"
            mtus[name].add(str(mtu))

    links = ["Adapter            Encrypted  Tunnel MTU"]
    for name, values in sorted(mtus.items()):
        links.append(f"{name:<18} {TUNNELS[name][0]:<10} {', '.join(sorted(values))}")
    network = ["Adapter            Scenario  N  Metric         Median [min..max]"]
    costs = ["Adapter            Scenario  N  Process          CPU s/GB                   RSS MiB"]
    for (name, scenario), trials in sorted(groups.items()):
        prefix = f"{name:<18} {scenario:<8} {len(trials):>2}"
        for metric in trials[0]["metrics"]:
            values = [t["metrics"][metric] for t in trials]
            network.append(f"{prefix}  {metric:<14} {_summary(values)}")

        # Include kernel workers and softirqs, especially for WireGuard.
        vm = []
        for trial in trials:
            during = trial["load"]["during"]
            if delivered := trial["delivered_bytes"]:
                vm.append(during["busy_cores"] * during["seconds"] * 1e9 / delivered)
        costs.append(f"{prefix}  {'whole VM':<16} {_summary(vm):<26} -")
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
    totals = f"{counts['ok']} accepted, {counts['failed']} failed, {counts['disturbed']} disturbed"
    return "\n".join([*links, "", *network, "", *costs, totals])
