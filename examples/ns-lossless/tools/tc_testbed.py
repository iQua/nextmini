#!/usr/bin/env python3
"""Plan the traffic control that makes the ns-lossless namespaces behave like a network of
separate machines with limited links.

Subcommands:
  plan      Read a solver solution.json and emit every ethtool/tc command that run.sh
            must execute (machine format) or print them (--dry-run, no root needed).
  readback  Merge an `ethtool -k` readback log into testbed-parity.json.

Links: node i has <prefix>{i-1}b in its namespace and <prefix>{i-1}a on the host.
A packet u->v leaves the namespace of u through <prefix>{u-1}b (egress), crosses the host
bridge and enters the namespace of v through <prefix>{v-1}a (ingress).  One end of each
direction carries the netem delay, loss and queue limit, so they apply exactly once:
  egress side (default)  HTB and netem at the sender's b end; the a end is not shaped.
  split                  HTB at both ends; netem at the a end, a plain pfifo at the b end.

Per device the HTB tree is:
  1:      root, default 1:ffff (budgeted devices) or 1:fffe (everything else)
  1:1     node budget (rate = ceil = budget * wire-overhead-comp)           [if any]
  1:ffff  fallback under 1:1 (rate 1mbit, ceil = budget)                    [if 1:1]
  1:<n>   one leaf per scenario edge (rate/ceil * wire-overhead-comp), parent 1:1 or 1:
  1:fffd  control (DSCP CS6), parent 1:, rate = ceil = 1000mbit
  1:fffe  pure zero-payload TCP ACKs, parent 1:, rate = ceil = 1000mbit
The control/ACK classes hang off the root (not 1:1) with a fixed 1000mbit so that they
can never starve behind data or the budget.  The TBP control connection between two nodes
is marked CS6 and falls into 1:fffd; the TBP data connection and the ordinary link share
the leaf of their edge.

Filters: prio 1 CS6 -> fffd; prio 2 exact pure-ACK -> fffe; prio >= 10 edge leaves.

Netem queue limit:
    bdp   = max(1, ceil(mbps * 1e6 * delay_s / (MTU * 8)))        MTU = 1500
    limit = max(1, ceil(bdp * (1 + buffer_bdp)))
  with mbps = edge capacity in Mbit/s * wire-overhead-comp (for a capacity schedule, the edge's peak capacity).
  When delay is 0 the formula degenerates to 2 packets, so a floor of
  MIN_LIMIT_NO_DELAY packets is applied in that case only.
  With split shaping, edge leaves at the b end get `pfifo limit <egress limit>`, where
    egress limit = max(1, ceil(bdp * buffer_bdp))
  because that leaf holds only queued packets (no delay line): with both shapers at the same
  edge rate the standing queue forms at the b end, so its buffer must be buffer_bdp BDPs:
  the netem limit minus the in-flight delay line.
"""
from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import math
import pathlib
import re
import sys
from typing import Any

MTU = 1500
MIN_LIMIT_NO_DELAY = 100
CONTROL_NETEM_LIMIT = 100000
AUX_CLASS_RATE = "1000mbit"
OFFLOAD_FEATURES = ("tso", "gso", "gro")
RPS_GROUP = 4
# Per-node-netns TCP autotuning ceiling (tcp_wmem[2] = tcp_rmem[2]); 0 keeps the kernel defaults.
TCP_BUF_MAX_DEFAULT = 32 * 1024 * 1024
# The ceiling must not be below the default buffer size (tcp_{w,r}mem[1]) set with it.
TCP_BUF_DEFAULT_SIZE = 131072


def _load_solution_edges():
    path = pathlib.Path(__file__).with_name("solution_edges.py")
    spec = importlib.util.spec_from_file_location("solution_edges", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


solution_edges = _load_solution_edges()
fmt = solution_edges.format_number


def validate_tcp_buf_max(value: Any) -> int:
    """0 (kernel defaults) or a ceiling of at least TCP_BUF_DEFAULT_SIZE bytes."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"tcp_buf_max must be a non-negative integer, got {value!r}")
    if 0 < value < TCP_BUF_DEFAULT_SIZE:
        raise ValueError(f"tcp_buf_max must be 0 or >= {TCP_BUF_DEFAULT_SIZE}, got {value}")
    return value


def cpu_group_for_node(node: int, n_nodes: int, n_cpus: int | None) -> tuple[int, int]:
    """(first CPU, width) of node `node`'s (1-based) CPU group for receive steering and taskset.

    Without a host CPU count the groups are RPS_GROUP wide at RPS_GROUP * (node - 1).
    With one, every node gets min(RPS_GROUP, n_cpus // n_nodes) CPUs (at least 1),
    so the groups never wrap onto another node's CPUs while n_nodes <= n_cpus."""
    if n_cpus is None or n_cpus <= 0:
        return RPS_GROUP * (node - 1), RPS_GROUP
    width = max(1, min(RPS_GROUP, n_cpus // max(1, n_nodes)))
    return (width * (node - 1)) % n_cpus, width


def load_capacity_plan(path: pathlib.Path) -> dict[str, Any]:
    """Read a capacity plan.json (only initial_mbps, capacity_schedule, reference_mbps, case used)."""
    plan = json.loads(pathlib.Path(path).read_text(encoding="utf-8"))
    if not isinstance(plan, dict):
        raise ValueError(f"{path}: capacity plan must be a JSON object")
    return plan


def validate_capacities(initial: Any, n_edges: int, what: str = "initial_mbps") -> list[float]:
    if not isinstance(initial, list) or len(initial) != n_edges:
        got = len(initial) if isinstance(initial, list) else type(initial).__name__
        raise ValueError(f"{what} has {got} entries but the scenario has {n_edges} edges")
    out = []
    for i, v in enumerate(initial):
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v <= 0.0:
            raise ValueError(f"{what}[{i}] must be a positive finite number, got {v!r}")
        out.append(float(v))
    return out


def validate_schedule(schedule: Any, n_edges: int) -> list[dict[str, Any]]:
    """Validated steps sorted by at_s (stable): {at_s, edge (index), mbps}."""
    if not isinstance(schedule, list):
        raise ValueError("capacity_schedule must be a list")
    out = []
    for i, st in enumerate(schedule):
        try:
            at_s, edge, mbps = float(st["at_s"]), st["edge"], float(st["mbps"])
        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"capacity_schedule[{i}] is malformed: {e}") from e
        if isinstance(edge, bool) or not isinstance(edge, int) or not 0 <= edge < n_edges:
            raise ValueError(f"capacity_schedule[{i}].edge {edge!r} is not an edge index in [0, {n_edges})")
        if not (math.isfinite(at_s) and at_s >= 0.0):
            raise ValueError(f"capacity_schedule[{i}].at_s must be finite and >= 0")
        if not (math.isfinite(mbps) and mbps > 0.0):
            raise ValueError(f"capacity_schedule[{i}].mbps must be positive and finite")
        out.append({"at_s": at_s, "edge": edge, "mbps": mbps})
    out.sort(key=lambda st: st["at_s"])
    return out


def peak_capacities(initial: list[float], schedule: list[dict[str, Any]]) -> list[float]:
    """Per-edge peak over the initial value and every scheduled step (limits are sized for the peak)."""
    peak = list(initial)
    for st in schedule:
        peak[st["edge"]] = max(peak[st["edge"]], st["mbps"])
    return peak


def netem_limit(mbps: float, delay_s: float, buffer_bdp: float) -> int:
    bdp = max(1, math.ceil(mbps * 1e6 * delay_s / (MTU * 8)))
    return max(1, math.ceil(bdp * (1.0 + buffer_bdp)))


def edge_limit(mbps: float, delay_ms: float, buffer_bdp: float, comp: float) -> int:
    limit = netem_limit(mbps * comp, delay_ms / 1000.0, buffer_bdp)
    if delay_ms <= 0.0:
        limit = max(limit, MIN_LIMIT_NO_DELAY)
    return limit


def egress_queue_limit(mbps: float, delay_ms: float, buffer_bdp: float, comp: float) -> int:
    """Queue-only pfifo limit for netns-egress leaves (no netem delay line there)."""
    bdp = max(1, math.ceil(mbps * comp * 1e6 * (delay_ms / 1000.0) / (MTU * 8)))
    limit = max(1, math.ceil(bdp * buffer_bdp))
    if delay_ms <= 0.0:
        limit = max(limit, MIN_LIMIT_NO_DELAY)
    return limit


class Cmd:
    """One command: kind in run|soft|readback|log, scope host|node."""

    def __init__(self, kind: str, scope: str, node: int | None, argv: list[str]):
        self.kind, self.scope, self.node, self.argv = kind, scope, node, [str(a) for a in argv]

    def machine(self) -> str:
        # run.sh splits the command on whitespace (read -r -a): an argument with a space in it
        # would silently become several (quotes do not help); build such values in a script
        bad = [a for a in self.argv if not a or any(ch.isspace() for ch in a)]
        if bad:
            raise ValueError(f"plan argv elements must be non-empty and whitespace-free: {bad!r}")
        node = "-" if self.node is None else str(self.node)
        return f"{self.kind}\t{self.scope}\t{node}\t{' '.join(self.argv)}"

    def human(self) -> str:
        where = f"ip netns exec node{self.node} " if self.scope == "node" else ""
        tag = {"run": "", "soft": "  # tolerate failure", "readback": "  # -> offload readback", "log": "  # -> tc log"}[
            self.kind
        ]
        return f"{where}{' '.join(self.argv)}{tag}"


def loss_args(pct: float) -> list[str]:
    return ["loss", f"{fmt(pct)}%"] if pct > 0.0 else []


def netem_args(delay_ms: float, jitter_ms: float, loss_pct: float, limit: int) -> list[str]:
    args = ["netem"]
    if delay_ms > 0.0 or jitter_ms > 0.0:
        args += ["delay", f"{fmt(delay_ms)}ms"]
        if jitter_ms > 0.0:
            args.append(f"{fmt(jitter_ms)}ms")
    return args + loss_args(loss_pct) + ["limit", str(limit)]


def build_plan(
    solution: dict[str, Any],
    n_nodes: int,
    comp: float,
    link_delay_ms: float | None,
    buffer_bdp: float,
    data_loss_pct: float,
    control_loss_pct: float,
    keep_offloads: bool,
    shaping_side: str = "split",
    edge_capacities: list[float] | None = None,
    capacity_schedule: list[dict[str, Any]] | None = None,
    n_cpus: int | None = None,
    tcp_buf_max: int = TCP_BUF_MAX_DEFAULT,
    *,
    link_prefix: str,
) -> tuple[list[Cmd], dict[str, Any]]:
    """edge_capacities: per scenario-edge-index Mbit/s overriding every edge `bw`.
    capacity_schedule: steps ({at_s, edge, mbps}); netem/pfifo limits are sized for each edge's peak.
    n_cpus: host CPU count; sizes the per-node RPS CPU groups (see cpu_group_for_node).
    tcp_buf_max: net.ipv4.tcp_{w,r}mem = "4096 131072 <max>" in every node netns (0: unchanged).
    link_prefix: node i has links <link_prefix><i-1>a (host) and <link_prefix><i-1>b (namespace).
    Edge leaves are listed in meta["edge_classes"] (consumed by tools/capacity_player.py)."""
    if shaping_side not in ("split", "egress"):
        raise ValueError(f"unknown shaping side {shaping_side!r}")
    tcp_buf_max = validate_tcp_buf_max(tcp_buf_max)
    egress_only = shaping_side == "egress"
    if edge_capacities is None and capacity_schedule:
        raise ValueError("a capacity schedule requires the plan's initial capacities")
    solution = copy.deepcopy(solution) if edge_capacities is not None else solution
    scenario = solution.get("scenario", {})
    edge_list = scenario.get("edges", [])
    edge_index = {(int(e["src"]), int(e["dst"])): i for i, e in enumerate(edge_list)}
    peak_mbps: dict[tuple[int, int], float] = {}
    if edge_capacities is not None:
        caps = validate_capacities(edge_capacities, len(edge_list))
        steps = validate_schedule(capacity_schedule or [], len(edge_list))
        for e, c in zip(edge_list, caps):
            e["bw"] = c
        peaks = peak_capacities(caps, steps)
        peak_mbps = {k: peaks[i] for k, i in edge_index.items()}
    sc_edges = {(int(e["src"]), int(e["dst"])): e for e in edge_list}
    n_nodes = max([n_nodes] + [max(k) for k in sc_edges])
    budgets, leaves = solution_edges.select_node_budget_plan(solution, comp, link_prefix=link_prefix)
    budget_by_id = {b["budget_id"]: b for b in budgets}

    def edge_cond(src: int, dst: int) -> tuple[float, float, float, float]:
        e = sc_edges[(src, dst)]
        delay = (
            link_delay_ms
            if link_delay_ms is not None
            else solution_edges.finite_nonnegative((src, dst), "delay_ms", e.get("delay_ms", 0.0))
        )
        jitter = solution_edges.finite_nonnegative((src, dst), "jitter_ms", e.get("jitter_ms", 0.0))
        scen_loss = solution_edges.finite_nonnegative((src, dst), "loss_pct", e.get("loss_pct", 0.0))
        loss = data_loss_pct if data_loss_pct > 0.0 else scen_loss
        return delay, jitter, loss, float(e["bw"])

    # dev -> {"node", "side", "budget_kbit", "leaves": [...]}
    devs: dict[str, dict[str, Any]] = {}
    for node in range(1, n_nodes + 1):
        for side in ("a", "b"):
            devs[f"{link_prefix}{node - 1}{side}"] = {"node": node, "side": side, "budget_kbit": None, "leaves": []}
    node_caps = scenario.get("node_caps") or {}
    for b in budgets:
        devs[b["dev"]]["budget_kbit"] = int(b["rate_kbit"])
        raw = float(node_caps[b["direction"]][str(b["node"])])
        devs[b["dev"]]["budget_raw_kbit"] = max(1, int(round(raw * 1000.0)))
    for leaf in leaves:
        dev = budget_by_id[leaf["budget_id"]]["dev"]
        devs[dev]["leaves"].append(
            (int(leaf["src"]), int(leaf["dst"]), int(leaf["guaranteed_kbit"]), int(leaf["ceil_kbit"]))
        )
    for d in devs.values():
        if d["budget_kbit"] is not None:
            # same split as solution_edges.select_node_budget_plan: guaranteed = min(edge, raw // n_leaves)
            d["fair_share_kbit"] = max(1, d["budget_raw_kbit"] // max(1, len(d["leaves"])))
    # Edges on devices without a node budget get a direct leaf under the root.
    for (src, dst), e in sorted(sc_edges.items()):
        for dev in (f"{link_prefix}{src - 1}b", f"{link_prefix}{dst - 1}a"):
            d = devs[dev]
            if d["budget_kbit"] is None:
                kbit = solution_edges.compensate_kbit(float(e["bw"]) * 1000.0, comp)
                d["leaves"].append((src, dst, kbit, kbit))

    cmds: list[Cmd] = []
    meta_limits: list[dict[str, Any]] = []
    edge_classes: list[dict[str, Any]] = []

    def scope_of(dev: str) -> tuple[str, int | None]:
        d = devs[dev]
        return ("node", d["node"]) if d["side"] == "b" else ("host", None)

    # Per-netns TCP autotuning ceilings first (run.sh applies the plan before the controller
    # starts, so before any overlay socket exists). Kind "run": a failed or partial write fails
    # the case instead of measuring under the old ceiling. The host's sysctls are never touched.
    if tcp_buf_max > 0:
        tcp_buf_script = str(pathlib.Path(__file__).resolve().with_name("set_tcp_buffers.sh"))
        for node in range(1, n_nodes + 1):
            cmds.append(Cmd("run", "node", node, ["bash", tcp_buf_script, str(tcp_buf_max)]))

    # Offloads, at both ends of every link.
    if not keep_offloads:
        for dev in devs:
            scope, node = scope_of(dev)
            for feat in OFFLOAD_FEATURES:
                cmds.append(Cmd("soft", scope, node, ["ethtool", "-K", dev, feat, "off"]))
            cmds.append(
                Cmd("soft", scope, node, ["ip", "link", "set", "dev", dev, "gso_max_size", str(MTU), "gso_max_segs", "1"])
            )
        # Per-flow RPS keeps every flow in order across veth hops once GRO (and with it the
        # veth NAPI path) is off; see tools/set_rps.sh.
        rps_script = str(pathlib.Path(__file__).resolve().with_name("set_rps.sh"))
        for dev in devs:
            scope, node = scope_of(dev)
            # node i's veth pair hashes flows over its own CPU group: per-flow order, some
            # parallelism, and each egress qdisc's enqueues stay on a few CPUs (root-lock contention)
            first, width = cpu_group_for_node(devs[dev]["node"], n_nodes, n_cpus)
            cmds.append(Cmd("log", scope, node,
                            ["bash", rps_script, dev, "netns" if scope == "node" else "host",
                             f"group:{first}:{width}"]))
    for dev in devs:
        scope, node = scope_of(dev)
        cmds.append(Cmd("readback", scope, node, ["ethtool", "-k", dev]))

    # Delay of the ACK/control classes on a-side devices: the largest delay of any edge
    # incident to the node (exactly d for a uniform --link-delay-ms).
    def aux_delay(node: int) -> float:
        ds = [edge_cond(s, d)[0] for (s, d) in sc_edges if node in (s, d)]
        return max(ds) if ds else (link_delay_ms or 0.0)

    for dev, d in devs.items():
        scope, node = scope_of(dev)
        is_a = d["side"] == "a"
        if egress_only and is_a:
            # egress-only: all shaping, delay and loss sit on the sender's netns egress;
            # the host side stays unshaped so no node's ingress converges on one
            # shared HTB root lock. Ingress node budgets are not enforced.
            cmds.append(Cmd("soft", scope, node, ["tc", "qdisc", "del", "dev", dev, "root"]))
            continue
        # netem (delay/loss/BDP limit) sits on exactly one device per direction
        netem_here = is_a or egress_only
        if not netem_here and not d["leaves"]:
            continue  # nothing leaves this netns: no shaping needed
        budget = d["budget_kbit"]

        def tc(kind: str, *argv: Any) -> None:
            cmds.append(Cmd(kind, scope, node, ["tc", *[str(a) for a in argv]]))

        tc("soft", "qdisc", "del", "dev", dev, "root")
        tc("run", "qdisc", "add", "dev", dev, "root", "handle", "1:", "htb", "default",
           "ffff" if budget is not None else "fffe")
        if budget is not None:
            tc("run", "class", "add", "dev", dev, "parent", "1:", "classid", "1:1",
               "htb", "rate", f"{budget}kbit", "ceil", f"{budget}kbit")
            tc("run", "class", "add", "dev", dev, "parent", "1:1", "classid", "1:ffff",
               "htb", "rate", f"{min(1000, budget)}kbit", "ceil", f"{budget}kbit")
        parent = "1:1" if budget is not None else "1:"
        for cls in ("fffd", "fffe"):
            tc("run", "class", "add", "dev", dev, "parent", "1:", "classid", f"1:{cls}",
               "htb", "rate", AUX_CLASS_RATE, "ceil", AUX_CLASS_RATE)
        # control / ACK isolation, before edge filters
        tc("run", "filter", "add", "dev", dev, "parent", "1:", "protocol", "ip", "prio", "1",
           "u32", "match", "ip", "dsfield", "0xc0", "0xfc", "flowid", "1:fffd")
        for dof in range(5, 16):
            tc("run", "filter", "add", "dev", dev, "parent", "1:", "protocol", "ip", "prio", "2",
               "u32", "match", "u8", "0x05", "0x0f", "at", "0",
               "match", "ip", "protocol", "6", "0xff",
               "match", "u16", f"0x{20 + 4 * dof:04x}", "0xffff", "at", "2",
               "match", "u8", f"0x{dof << 4:02x}", "0xf0", "at", "32",
               "flowid", "1:fffe")
        if netem_here:
            ad = aux_delay(d["node"])
            tc("run", "qdisc", "add", "dev", dev, "parent", "1:fffd", "handle", "fffd:",
               *netem_args(ad, 0.0, control_loss_pct, CONTROL_NETEM_LIMIT))
            tc("run", "qdisc", "add", "dev", dev, "parent", "1:fffe", "handle", "fffe:",
               *netem_args(ad, 0.0, data_loss_pct, CONTROL_NETEM_LIMIT))
            meta_limits.append({"dev": dev, "class": "1:fffd", "delay_ms": ad,
                                "loss_pct": control_loss_pct, "limit": CONTROL_NETEM_LIMIT})
            meta_limits.append({"dev": dev, "class": "1:fffe", "delay_ms": ad,
                                "loss_pct": data_loss_pct, "limit": CONTROL_NETEM_LIMIT})
        # edge leaves
        class_id = 10
        for src, dst, guaranteed, ceil in d["leaves"]:
            hexid = f"{class_id:x}"
            delay, jitter, loss, bw = edge_cond(src, dst)
            sized_bw = peak_mbps.get((src, dst), bw)
            limit = (edge_limit(sized_bw, delay, buffer_bdp, comp) if netem_here
                     else egress_queue_limit(sized_bw, delay, buffer_bdp, comp))
            tc("run", "class", "add", "dev", dev, "parent", parent, "classid", f"1:{hexid}",
               "htb", "rate", f"{guaranteed}kbit", "ceil", f"{ceil}kbit")
            if netem_here:
                tc("run", "qdisc", "add", "dev", dev, "parent", f"1:{hexid}", "handle", f"{hexid}:",
                   *netem_args(delay, jitter, loss, limit))
            else:
                tc("run", "qdisc", "add", "dev", dev, "parent", f"1:{hexid}", "handle", f"{hexid}:",
                   "pfifo", "limit", limit)
            tc("run", "filter", "add", "dev", dev, "parent", "1:", "protocol", "ip",
               "prio", class_id, "u32",
               "match", "ip", "src", f"{solution_edges.node_ip(src)}/32",
               "match", "ip", "dst", f"{solution_edges.node_ip(dst)}/32",
               "flowid", f"1:{hexid}")
            meta_limits.append({
                "dev": dev, "class": f"1:{hexid}", "edge": f"{src}->{dst}", "qdisc": "netem" if netem_here else "pfifo",
                "capacity_mbit": bw, "delay_ms": delay if netem_here else 0.0, "loss_pct": loss if netem_here else 0.0,
                "rate_kbit": guaranteed, "ceil_kbit": ceil, "limit": limit,
                **({"limit_sized_for_mbit": sized_bw} if capacity_schedule is not None else {}),
            })
            edge_classes.append({
                "edge_index": edge_index[(src, dst)], "edge": f"{src}->{dst}", "dev": dev,
                "scope": scope, "node": node, "parent": parent, "classid": f"1:{hexid}",
                "budget_raw_kbit": d.get("budget_raw_kbit") if budget is not None else None,
                "fair_share_kbit": d.get("fair_share_kbit") if budget is not None else None,
                "wire_overhead_comp": comp,
            })
            class_id += 1
        for what in ("qdisc", "class"):
            tc("log", what, "show", "dev", dev)
        tc("log", "filter", "show", "dev", dev, "parent", "1:")

    _, rps_width = cpu_group_for_node(1, n_nodes, n_cpus)
    cpu_groups = {}
    for node in range(1, n_nodes + 1):
        first, width = cpu_group_for_node(node, n_nodes, n_cpus)
        cpu_groups[str(node)] = f"{first}-{first + width - 1}"
    meta = {
        "link_delay_ms": link_delay_ms if link_delay_ms is not None else "scenario",
        "buffer_bdp": buffer_bdp,
        "wire_overhead_comp": comp,
        "data_loss_pct": data_loss_pct,
        "control_loss_pct": control_loss_pct,
        "shaping_side": shaping_side,
        "offloads_disabled": not keep_offloads,
        "per_flow_rps": (not keep_offloads)
        and f"node i's veth pair hashes rx flows over CPUs [{rps_width}(i-1), {rps_width}i) "
        f"(width = min({RPS_GROUP}, n_cpus // n_nodes)): keeps flows in order with GRO off and bounds "
        "root-qdisc lock contention (tools/set_rps.sh); run.sh pins node i's threads to the same CPUs",
        "rps_group_width": rps_width,
        "n_cpus": n_cpus,
        "cpu_groups": cpu_groups,
        "n_nodes": n_nodes,
        "tcp_buf_max": tcp_buf_max,
        "tcp_buffers": (f"net.ipv4.tcp_wmem = net.ipv4.tcp_rmem = 4096 {TCP_BUF_DEFAULT_SIZE} {tcp_buf_max} "
                        "in every node netns (tools/set_tcp_buffers.sh, readback in tc-profile.txt); host unchanged"
                        if tcp_buf_max > 0 else "kernel defaults"),
        "scenario_edges_shaped": len(sc_edges),
        "netem_limit_formula": "bdp=max(1,ceil(mbps*comp*1e6*delay_s/(1500*8))); "
        "limit=max(1,ceil(bdp*(1+buffer_bdp))) for netem; split shaping: egress pfifo "
        "limit=max(1,ceil(bdp*buffer_bdp)); delay 0 -> floor "
        f"{MIN_LIMIT_NO_DELAY} pkts",
        "netem_limits": meta_limits,
        "edge_classes": edge_classes,
    }
    return cmds, meta


def cmd_plan(args: argparse.Namespace) -> int:
    solution = json.loads(args.solution.read_text(encoding="utf-8"))
    solution_edges.check_comp(args.wire_overhead_comp)
    edge_caps = schedule = None
    cap_meta: dict[str, Any] | None = None
    n_edges = len(solution.get("scenario", {}).get("edges", []))
    for flag, path in (("--edge-capacities-json", args.edge_capacities_json),
                       ("--capacity-schedule-json", args.capacity_schedule_json)):
        if path is None:
            continue
        try:
            cplan = load_capacity_plan(path)
            edge_caps = validate_capacities(cplan.get("initial_mbps"), n_edges)
            if flag == "--capacity-schedule-json":
                schedule = validate_schedule(cplan.get("capacity_schedule", []), n_edges)
        except (OSError, ValueError) as e:
            print(f"{flag}: {e}", file=sys.stderr)
            return 2
        cap_meta = {
            "source": str(path), "case": cplan.get("case"), "reference_mbps": cplan.get("reference_mbps"),
            "buffer_bdp_in_plan": cplan.get("buffer_bdp"),
            "edge_capacities_override_mbps": edge_caps,
            "schedule_steps": None if schedule is None else len(schedule),
            "schedule_duration_s": None if not schedule else schedule[-1]["at_s"],
            "limits": "sized for per-edge peak capacity" if schedule is not None else "sized for initial capacity",
            "budgeted_leaf_semantics": "guaranteed=comp*min(mbps, budget//n_leaves), ceil=comp*min(mbps, budget); "
            "node budget class unchanged; budget-less leaf rate=ceil=comp*mbps",
        }
    cmds, meta = build_plan(
        solution, args.n_nodes, args.wire_overhead_comp, args.link_delay_ms, args.buffer_bdp,
        args.data_loss_pct, args.control_loss_pct, args.keep_offloads, args.shaping_side,
        edge_capacities=edge_caps, capacity_schedule=schedule, n_cpus=args.n_cpus,
        tcp_buf_max=args.tcp_buf_max, link_prefix=args.link_prefix,
    )
    edge_classes = meta.pop("edge_classes")
    if cap_meta is not None:
        meta["capacity_override"] = cap_meta
    if args.edge_classes_output:
        args.edge_classes_output.parent.mkdir(parents=True, exist_ok=True)
        args.edge_classes_output.write_text(json.dumps(edge_classes, indent=1) + "\n", encoding="utf-8")
    meta["bbr"] = {
        "available_congestion_control": args.available_cc,
        "bbr_available": "bbr" in args.available_cc.split(),
        "modprobe_tcp_bbr_ok": args.modprobe_ok,
    }
    if args.metadata_output:
        args.metadata_output.parent.mkdir(parents=True, exist_ok=True)
        args.metadata_output.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    if args.commands_output:
        args.commands_output.write_text("".join(c.machine() + "\n" for c in cmds), encoding="utf-8")
    if args.dry_run:
        for c in cmds:
            print(c.human())
    return 0


DEV_RE = re.compile(r"^dev=(\S+)")
FEAT_RE = re.compile(
    r"^\s*(tcp-segmentation-offload|generic-segmentation-offload|generic-receive-offload):\s*(\S+)"
)


def cmd_readback(args: argparse.Namespace) -> int:
    devices: dict[str, dict[str, str]] = {}
    current = None
    for line in args.readback.read_text(encoding="utf-8").splitlines():
        m = DEV_RE.match(line)
        if m:
            current = m.group(1)
            devices[current] = {}
            continue
        m = FEAT_RE.match(line)
        if m and current:
            devices[current][m.group(1)] = m.group(2)
    meta = json.loads(args.metadata.read_text(encoding="utf-8"))
    not_off = sorted(
        dev for dev, feats in devices.items() if any(v != "off" for v in feats.values())
    )
    no_data = sorted(dev for dev, feats in devices.items() if not feats)
    meta["offload_readback"] = {
        "devices_read": len(devices),
        "devices_all_off": len(devices) - len(not_off) - len(no_data),
        "devices_with_features_on": not_off,
        "devices_without_readback": no_data,
        "per_device": devices,
    }
    args.metadata.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("solution", type=pathlib.Path)
    p.add_argument("--link-prefix", required=True,
                   help="prefix of the run's link names: node i has <prefix><i-1>b in its namespace "
                   "and <prefix><i-1>a on the host")
    p.add_argument("--n-nodes", type=int, default=0)
    p.add_argument("--n-cpus", type=int, default=None,
                   help="host CPU count (nproc --all): node CPU groups are min(4, n_cpus // n_nodes) "
                   "wide and disjoint; without it they are 4 wide at 4*(node-1)")
    p.add_argument("--tcp-buf-max", type=int, default=TCP_BUF_MAX_DEFAULT, metavar="BYTES",
                   help="per-node-netns tcp_wmem[2] = tcp_rmem[2] ceiling, set before any overlay socket "
                   f"exists (default {TCP_BUF_MAX_DEFAULT}; 0 keeps the kernel defaults)")
    p.add_argument("--wire-overhead-comp", type=float, default=1.0456)
    p.add_argument("--link-delay-ms", type=float, default=None)
    p.add_argument("--buffer-bdp", type=float, default=1.0)
    p.add_argument("--data-loss-pct", type=float, default=0.0)
    p.add_argument("--control-loss-pct", type=float, default=0.0)
    p.add_argument("--keep-offloads", action="store_true")
    p.add_argument("--shaping-side", choices=("split", "egress"), default="egress",
                   help="egress (default): HTB+netem only on the sender's netns egress; "
                   "split: HTB on both veth ends with netem on the host-side ingress")
    p.add_argument("--available-cc", default="")
    p.add_argument("--modprobe-ok", type=lambda v: v == "true", default=False)
    p.add_argument("--edge-capacities-json", type=pathlib.Path,
                   help="capacity plan.json: override every scenario edge capacity with its initial_mbps")
    p.add_argument("--capacity-schedule-json", type=pathlib.Path,
                   help="capacity plan.json: implies initial_mbps; limits sized for peak; see tools/capacity_player.py")
    p.add_argument("--edge-classes-output", type=pathlib.Path,
                   help="write the edge->(scope,node,dev,parent,classid,budget) mapping as JSON")
    p.add_argument("--commands-output", type=pathlib.Path)
    p.add_argument("--metadata-output", type=pathlib.Path)
    p.add_argument("--dry-run", action="store_true", help="print the commands; needs no root/netns")
    p.set_defaults(func=cmd_plan)
    r = sub.add_parser("readback")
    r.add_argument("metadata", type=pathlib.Path)
    r.add_argument("readback", type=pathlib.Path)
    r.set_defaults(func=cmd_readback)
    args = parser.parse_args()
    if args.cmd == "plan":
        for name in ("link_delay_ms", "buffer_bdp", "data_loss_pct", "control_loss_pct"):
            v = getattr(args, name)
            if v is not None and v < 0:
                parser.error(f"--{name.replace('_', '-')} must be non-negative")
        try:
            validate_tcp_buf_max(args.tcp_buf_max)
        except ValueError as e:
            parser.error(f"--tcp-buf-max: {e}")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
