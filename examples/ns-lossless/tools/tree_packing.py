#!/usr/bin/env python3
"""Multicast bounds, tree packings and capacity plans for ns-lossless scenarios.

Subcommands:

- `bound SOLUTION [--plan PLAN]`: the min-cut bound (min over receivers of the max s->d flow;
  node budgets ignored) and the LP tree-packing optimum (edge capacities and node egress/ingress
  budgets) for the scenario's capacities, or for a capacity plan's `initial_mbps`.
- `plan-mismatch SOLUTION --seed N --out PLAN`: a static mismatch draw, every edge capacity
  multiplied by U[1 - a, 1 + a] (default a = 0.5), with its reference rate.
- `plan-switching SOLUTION --seed N --dwell-s T --out PLAN`: every edge alternates between
  (1 - a) and (1 + a) times its capacity (default a = 0.6) with exponential dwell times of mean
  T, starting in a random state; the reference is the bound of the time-averaged capacities.
- `pack SOLUTION --out SOLUTION2`: re-solve the scenario's tree packing (the planner trees and
  weights a TBP-Family or static baseline run uses) and write a harness solution JSON.
- `scenario-relays --receivers R --relays K --seed N --out SOLUTION`: a random overlay with a
  source, K relays that are not receivers and R receivers, solved like `pack`.

Plans use the capacity-plan format `run.sh --edge-capacities-json / --capacity-schedule-json`
reads: `initial_mbps` in scenario edge order, `capacity_schedule` entries
`{at_s, edge, mbps}`, and `reference_mbps`.

The LP is solved by column generation (scipy HiGHS). Pricing is an exact directed Steiner
dynamic programme for at most `--exact-max` receivers and a shortest-path heuristic above it;
with heuristic pricing the LP value is a lower bound, certified optimal when it reaches the
min-cut bound and no budget binds.
"""

from __future__ import annotations

import argparse
import heapq
import json
import math
import pathlib
import random
import sys
from collections import deque
from typing import Any

EPS = 1e-9


# ----- scenario I/O -----


def load(path: pathlib.Path, budgets: str = "egress") -> dict[str, Any]:
    """`budgets`: which node budgets constrain the LP: `egress` (what the emulation enforces),
    `all` (the planner's, ingress too) or `none`."""
    data = json.loads(path.read_text(encoding="utf-8"))
    scenario = data["scenario"]
    edges = [(int(e["src"]), int(e["dst"]), float(e["bw"])) for e in scenario["edges"]]
    caps = scenario.get("node_caps") or {}
    nodes = sorted({scenario["source"], *scenario["receivers"]} | {u for u, _, _ in edges} | {v for _, v, _ in edges})
    return {
        "data": data,
        "source": int(scenario["source"]),
        "receivers": [int(r) for r in scenario["receivers"]],
        "nodes": nodes,
        "edges": edges,
        "egress": {}
        if budgets == "none"
        else {int(k): float(v) for k, v in (caps.get("egress") or {}).items()},
        "ingress": {int(k): float(v) for k, v in (caps.get("ingress") or {}).items()}
        if budgets == "all"
        else {},
    }


# ----- max flow (Dinic) -----


def max_flow(n_nodes: int, arcs: list[tuple[int, int, float]], s: int, t: int) -> float:
    graph: list[list[list]] = [[] for _ in range(n_nodes)]
    for u, v, c in arcs:
        fwd = [v, c, None]
        rev = [u, 0.0, fwd]
        fwd[2] = rev
        graph[u].append(fwd)
        graph[v].append(rev)
    flow = 0.0
    while True:
        level = [-1] * n_nodes
        level[s] = 0
        queue = deque([s])
        while queue:
            u = queue.popleft()
            for v, c, _ in graph[u]:
                if c > EPS and level[v] < 0:
                    level[v] = level[u] + 1
                    queue.append(v)
        if level[t] < 0:
            return flow
        it = [0] * n_nodes

        def push(u: int, f: float) -> float:
            if u == t:
                return f
            while it[u] < len(graph[u]):
                arc = graph[u][it[u]]
                v, c, rev = arc
                if c > EPS and level[v] == level[u] + 1:
                    got = push(v, min(f, c))
                    if got > EPS:
                        arc[1] -= got
                        rev[1] += got
                        return got
                it[u] += 1
            return 0.0

        while True:
            got = push(s, math.inf)
            if got <= EPS:
                break
            flow += got


def mincut_bound(sc: dict[str, Any], caps: list[float]) -> float:
    index = {v: i for i, v in enumerate(sc["nodes"])}
    arcs = [(index[u], index[v], c) for (u, v, _), c in zip(sc["edges"], caps)]
    return min(
        max_flow(len(index), arcs, index[sc["source"]], index[d]) for d in sc["receivers"]
    )


# ----- Steiner arborescence pricing -----


def _dijkstra_to(n: int, radj: list[list[tuple[int, float, int]]], target: int):
    """Shortest distances from every node to `target` (reverse graph), with next-edge ids."""
    dist = [math.inf] * n
    nxt = [-1] * n
    dist[target] = 0.0
    heap = [(0.0, target)]
    while heap:
        d, v = heapq.heappop(heap)
        if d > dist[v]:
            continue
        for u, c, e in radj[v]:
            if d + c < dist[u] - EPS:
                dist[u] = d + c
                nxt[u] = e
                heapq.heappush(heap, (dist[u], u))
    return dist, nxt


def steiner_exact(n: int, arcs: list[tuple[int, int]], cost: list[float], root: int, terms: list[int]):
    """Minimum-cost arborescence from `root` spanning `terms` (Dreyfus-Wagner, directed)."""
    k = len(terms)
    full = (1 << k) - 1
    radj: list[list[tuple[int, float, int]]] = [[] for _ in range(n)]
    for e, (u, v) in enumerate(arcs):
        radj[v].append((u, cost[e], e))
    inf = math.inf
    dp = [[inf] * n for _ in range(full + 1)]
    back: list[list[Any]] = [[None] * n for _ in range(full + 1)]
    for i, t in enumerate(terms):
        dp[1 << i][t] = 0.0
        back[1 << i][t] = ("leaf",)
    for mask in range(1, full + 1):
        row = dp[mask]
        brow = back[mask]
        sub = (mask - 1) & mask
        while sub:
            if sub < (mask ^ sub):
                a, b = dp[sub], dp[mask ^ sub]
                for v in range(n):
                    c = a[v] + b[v]
                    if c < row[v] - EPS:
                        row[v] = c
                        brow[v] = ("split", sub)
            sub = (sub - 1) & mask
        # relax along edges into v: dp[mask][u] <= cost(u,v) + dp[mask][v]
        heap = [(row[v], v) for v in range(n) if row[v] < inf]
        heapq.heapify(heap)
        while heap:
            d, v = heapq.heappop(heap)
            if d > row[v]:
                continue
            for u, c, e in radj[v]:
                if d + c < row[u] - EPS:
                    row[u] = d + c
                    brow[u] = ("edge", e)
                    heapq.heappush(heap, (row[u], u))
    edges: set[int] = set()

    def build(mask: int, v: int) -> None:
        step = back[mask][v]
        if step is None or step[0] == "leaf":
            return
        if step[0] == "split":
            build(step[1], v)
            build(mask ^ step[1], v)
        else:
            e = step[1]
            edges.add(e)
            build(mask, arcs[e][1])

    build(full, root)
    return dp[full][root], sorted(edges)


def steiner_heuristic(n: int, arcs: list[tuple[int, int]], cost: list[float], root: int, terms: list[int]):
    """Grow from `root`: repeatedly attach the uncovered terminal nearest to the tree."""
    radj: list[list[tuple[int, float, int]]] = [[] for _ in range(n)]
    for e, (u, v) in enumerate(arcs):
        radj[v].append((u, cost[e], e))
    in_tree = {root}
    edges: set[int] = set()
    left = set(terms) - in_tree
    to_target = {t: _dijkstra_to(n, radj, t) for t in left}
    while left:
        best = None
        for t in left:
            dist, nxt = to_target[t]
            for u in in_tree:
                if best is None or dist[u] < best[0] - EPS:
                    best = (dist[u], u, t)
        if best is None or best[0] == math.inf:
            raise ValueError("a receiver is unreachable")
        _, u, t = best
        nxt = to_target[t][1]
        while u != t:
            e = nxt[u]
            edges.add(e)
            u = arcs[e][1]
            in_tree.add(u)
        left -= in_tree
    # prune non-terminal leaves
    while True:
        out_deg: dict[int, int] = {}
        for e in edges:
            out_deg[arcs[e][0]] = out_deg.get(arcs[e][0], 0) + 1
        prune = [e for e in edges if arcs[e][1] not in terms and out_deg.get(arcs[e][1], 0) == 0]
        if not prune:
            break
        edges -= set(prune)
    return sum(cost[e] for e in edges), sorted(edges)


# ----- LP tree packing by column generation -----


def pack(sc: dict[str, Any], caps: list[float], exact_max: int = 10, max_rounds: int = 400):
    from scipy.optimize import linprog  # imported lazily: only the solver needs scipy

    index = {v: i for i, v in enumerate(sc["nodes"])}
    n = len(index)
    arcs = [(index[u], index[v]) for u, v, _ in sc["edges"]]
    root = index[sc["source"]]
    terms = [index[d] for d in sc["receivers"]]
    exact = len(terms) <= exact_max
    egress = [(index[v], b) for v, b in sorted(sc["egress"].items()) if v in index]
    ingress = [(index[v], b) for v, b in sorted(sc["ingress"].items()) if v in index]
    m = len(arcs)
    rows = m + len(egress) + len(ingress)
    b_ub = list(caps) + [b for _, b in egress] + [b for _, b in ingress]
    columns: list[list[int]] = []

    def column(tree: list[int]) -> list[float]:
        col = [0.0] * rows
        out_deg: dict[int, int] = {}
        nodes_in: set[int] = set()
        for e in tree:
            col[e] = 1.0
            out_deg[arcs[e][0]] = out_deg.get(arcs[e][0], 0) + 1
            nodes_in.add(arcs[e][1])
        for i, (v, _) in enumerate(egress):
            col[m + i] = float(out_deg.get(v, 0))
        for i, (v, _) in enumerate(ingress):
            col[m + len(egress) + i] = 1.0 if v in nodes_in else 0.0
        return col

    price = steiner_exact if exact else steiner_heuristic
    for seed_cost in ([1.0] * m, [1.0 / max(c, EPS) for c in caps]):
        tree = sorted(price(n, arcs, seed_cost, root, terms)[1])
        if tree not in columns:
            columns.append(tree)
    value = 0.0
    x: list[float] = []
    for _ in range(max_rounds):
        a_ub = [[column(t)[r] for t in columns] for r in range(rows)]
        res = linprog(
            c=[-1.0] * len(columns), A_ub=a_ub, b_ub=b_ub, bounds=(0, None), method="highs"
        )
        if res.status != 0:
            raise RuntimeError(f"LP failed: {res.message}")
        value, x = -res.fun, list(res.x)
        duals = [-d for d in res.ineqlin.marginals]
        node_out = {v: duals[m + i] for i, (v, _) in enumerate(egress)}
        node_in = {v: duals[m + len(egress) + i] for i, (v, _) in enumerate(ingress)}
        cost = [
            max(duals[e], 0.0) + node_out.get(u, 0.0) + node_in.get(v, 0.0) + 1e-12
            for e, (u, v) in enumerate(arcs)
        ]
        best, tree = price(n, arcs, cost, root, terms)
        tree = sorted(tree)
        if best >= 1.0 - 1e-7 or tree in columns:
            break
        columns.append(tree)
    trees = [
        (w, [(sc["nodes"][arcs[e][0]], sc["nodes"][arcs[e][1]]) for e in t])
        for w, t in zip(x, columns)
        if w > 1e-6
    ]
    trees.sort(key=lambda wt: -wt[0])
    return value, trees, exact


# ----- plans -----


def plan_record(name: str, case: str, sc_path: pathlib.Path, initial: list[float], schedule: list[dict],
                reference: float, reference_kind: str) -> dict[str, Any]:
    return {
        "run": name,
        "case": case,
        "scenario": str(sc_path),
        "capacity_scale": 1.0,
        "initial_mbps": initial,
        "capacity_schedule": schedule,
        "reference_mbps": reference,
        "reference": reference_kind,
    }


def reference_for(sc: dict[str, Any], caps: list[float], exact_max: int) -> tuple[float, str]:
    if sc["egress"] or sc["ingress"]:
        value, _, exact = pack(sc, caps, exact_max)
        which = "egress and ingress" if sc["ingress"] else "egress"
        kind = f"LP tree-packing optimum with the {which} node budgets" + (
            "" if exact else " (heuristic pricing)"
        )
        return value, kind
    return mincut_bound(sc, caps), "multicast bound (min-cut) for the capacities, no node budgets"


def harness_solution(sc: dict[str, Any], scenario: dict[str, Any], name: str, value: float,
                     trees: list, exact: bool, mincut: float) -> dict[str, Any]:
    return {
        "scenario_name": name,
        "scenario": scenario,
        "ordered_nodes": sc["nodes"],
        "T_opt": value,
        "session_rate": value,
        "mincut_bound": mincut,
        "pricing": "exact" if exact else "heuristic",
        "certified_optimal": exact or abs(value - mincut) <= 1e-6 * max(mincut, 1.0),
        "trees": [
            {"tree_id": i + 1, "weight": w, "edges": [[u, v] for u, v in edges]}
            for i, (w, edges) in enumerate(trees)
        ],
    }


def relay_scenario(receivers: int, relays: int, seed: int, source_mbps: float, relay_mbps: tuple[float, float],
                   mesh_mbps: tuple[float, float], mesh_degree: int, budget: float | None) -> dict[str, Any]:
    """Source 1 -> relays 2..K+1 (not receivers) -> every receiver; receiver i also forwards to
    receivers i + o (mod R) for `mesh_degree` distinct seeded offsets o, so every receiver has the
    same in-degree. Every edge has a capacity drawn uniformly from its range."""
    rng = random.Random(seed)
    source = 1
    relay_ids = list(range(2, 2 + relays))
    receiver_ids = list(range(2 + relays, 2 + relays + receivers))
    edges: list[dict[str, Any]] = []

    def add(u: int, v: int, lo_hi: tuple[float, float]) -> None:
        edges.append({"src": u, "dst": v, "bw": round(rng.uniform(*lo_hi), 3)})

    for r in relay_ids:
        add(source, r, (source_mbps * 0.9, source_mbps * 1.1))
    # every relay feeds every receiver; receivers form a sparse random mesh
    for r in relay_ids:
        for d in receiver_ids:
            add(r, d, relay_mbps)
    offsets = sorted(rng.sample(range(1, receivers), mesh_degree))
    for i, d in enumerate(receiver_ids):
        for o in offsets:
            add(d, receiver_ids[(i + o) % receivers], mesh_mbps)
    scenario: dict[str, Any] = {
        "name": f"relays{relays}-r{receivers}-seed{seed}",
        "source": source,
        "receivers": receiver_ids,
        "forwarding_nodes": relay_ids + receiver_ids,
        "receiver_relays": True,
        "edges": edges,
    }
    if budget is not None:
        scenario["node_caps"] = {
            "egress": {str(v): budget for v in relay_ids + receiver_ids},
            "ingress": {},
        }
    return scenario


# ----- CLI -----


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("bound")
    p.add_argument("solution", type=pathlib.Path)
    p.add_argument("--plan", type=pathlib.Path)
    p.add_argument("--exact-max", type=int, default=10)
    p = sub.add_parser("plan-mismatch")
    p.add_argument("solution", type=pathlib.Path)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--amplitude", type=float, default=0.5)
    p.add_argument("--name", default=None)
    p.add_argument("--exact-max", type=int, default=10)
    p.add_argument("--out", type=pathlib.Path, required=True)
    p = sub.add_parser("plan-switching")
    p.add_argument("solution", type=pathlib.Path)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--dwell-s", type=float, required=True)
    p.add_argument("--amplitude", type=float, default=0.6)
    p.add_argument("--duration-s", type=float, default=180.0)
    p.add_argument("--name", default=None)
    p.add_argument("--exact-max", type=int, default=10)
    p.add_argument("--out", type=pathlib.Path, required=True)
    p = sub.add_parser("pack")
    p.add_argument("solution", type=pathlib.Path)
    p.add_argument("--exact-max", type=int, default=10)
    p.add_argument("--out", type=pathlib.Path, required=True)
    p = sub.add_parser("scale")
    p.add_argument("solution", type=pathlib.Path)
    p.add_argument("--factor", type=float, required=True)
    p.add_argument("--out", type=pathlib.Path, required=True)
    p = sub.add_parser("scenario-relays")
    p.add_argument("--receivers", type=int, required=True)
    p.add_argument("--relays", type=int, required=True)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--source-mbps", type=float, default=200.0)
    p.add_argument("--relay-mbps", type=float, nargs=2, default=(15.0, 45.0))
    p.add_argument("--mesh-mbps", type=float, nargs=2, default=(20.0, 80.0))
    p.add_argument("--mesh-degree", type=int, default=3)
    p.add_argument("--budget-mbps", type=float, default=None)
    p.add_argument("--exact-max", type=int, default=10)
    p.add_argument("--out", type=pathlib.Path, required=True)
    for name, sp in sub.choices.items():
        if name not in ("scenario-relays", "scale"):
            sp.add_argument("--budgets", choices=("egress", "all", "none"), default="egress",
                            help="node budgets in the LP (default: egress, as emulated)")
    args = parser.parse_args(argv)

    if args.cmd == "scale":
        data = json.loads(args.solution.read_text(encoding="utf-8"))
        f = args.factor
        scenario = data["scenario"]
        for edge in scenario["edges"]:
            edge["bw"] = edge["bw"] * f
        for kind, table in (scenario.get("node_caps") or {}).items():
            for node in table:
                table[node] = table[node] * f
        for tree in data.get("trees") or []:
            tree["weight"] = tree.get("weight", 0.0) * f
        for key in ("T_opt", "T_sched", "session_rate", "objective_value", "original_T_sched"):
            if isinstance(data.get(key), (int, float)):
                data[key] = data[key] * f
        scenario["name"] = f"{scenario.get('name', 'scenario')}-x{f:g}"
        data["scenario_name"] = scenario["name"]
        data["scaled_from"] = {"path": str(args.solution), "factor": f}
        args.out.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")
        print(json.dumps({"out": str(args.out), "T_opt": data.get("T_opt")}))
        return 0

    if args.cmd == "scenario-relays":
        scenario = relay_scenario(
            args.receivers, args.relays, args.seed, args.source_mbps, tuple(args.relay_mbps),
            tuple(args.mesh_mbps), args.mesh_degree, args.budget_mbps,
        )
        path = args.out
        path.write_text(json.dumps({"scenario": scenario}), encoding="utf-8")
        sc = load(path)
        caps = [c for _, _, c in sc["edges"]]
        value, trees, exact = pack(sc, caps, args.exact_max)
        mincut = mincut_bound(sc, caps)
        out = harness_solution(sc, scenario, scenario["name"], value, trees, exact, mincut)
        path.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
        print(json.dumps({k: out[k] for k in ("T_opt", "mincut_bound", "pricing", "certified_optimal")}
                         | {"trees": len(out["trees"]), "edges": len(scenario["edges"])}))
        return 0

    sc = load(args.solution, args.budgets)
    nominal = [c for _, _, c in sc["edges"]]
    if args.cmd == "bound":
        caps = nominal
        if args.plan:
            caps = json.loads(args.plan.read_text(encoding="utf-8"))["initial_mbps"]
        value, trees, exact = pack(sc, caps, args.exact_max)
        print(json.dumps({"mincut_bound": mincut_bound(sc, caps), "lp_optimum": value,
                          "pricing": "exact" if exact else "heuristic", "trees": len(trees)}))
        return 0
    if args.cmd == "pack":
        value, trees, exact = pack(sc, nominal, args.exact_max)
        mincut = mincut_bound(sc, nominal)
        out = harness_solution(sc, sc["data"]["scenario"], sc["data"].get("scenario_name", "packed"),
                               value, trees, exact, mincut)
        args.out.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
        print(json.dumps({"T_opt": value, "mincut_bound": mincut, "trees": len(trees)}))
        return 0
    rng = random.Random(args.seed)
    name = args.name or args.out.parent.name
    if args.cmd == "plan-mismatch":
        a = args.amplitude
        caps = [c * rng.uniform(1 - a, 1 + a) for c in nominal]
        ref, kind = reference_for(sc, caps, args.exact_max)
        plan = plan_record(name, f"static mismatch, x U[{1 - a:g}, {1 + a:g}] per edge, seed {args.seed}",
                           args.solution, caps, [], ref, kind)
    else:
        a = args.amplitude
        initial: list[float] = []
        schedule: list[dict[str, Any]] = []
        mean_caps: list[float] = []
        for e, c in enumerate(nominal):
            lo, hi = c * (1 - a), c * (1 + a)
            state = rng.random() < 0.5
            initial.append(hi if state else lo)
            t = 0.0
            weighted = 0.0
            while True:
                dwell = rng.expovariate(1.0 / args.dwell_s)
                end = min(t + dwell, args.duration_s)
                weighted += (end - t) * (hi if state else lo)
                t += dwell
                if t >= args.duration_s:
                    break
                state = not state
                schedule.append({"at_s": round(t, 6), "edge": e, "mbps": hi if state else lo})
            mean_caps.append(weighted / args.duration_s)
        schedule.sort(key=lambda x: (x["at_s"], x["edge"]))
        ref, kind = reference_for(sc, mean_caps, args.exact_max)
        plan = plan_record(
            name,
            f"{a:.0%} two-level switching, exponential dwell mean {args.dwell_s:g} s, seed {args.seed}",
            args.solution, initial, schedule, ref, kind + f", time-averaged over [0, {args.duration_s:g}] s",
        )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(plan, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({"plan": str(args.out), "reference_mbps": plan["reference_mbps"],
                      "events": len(plan["capacity_schedule"])}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
