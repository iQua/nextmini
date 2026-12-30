"""Plan Spring multicast trees for a directed network with capacities in Mbps."""

from __future__ import annotations

import argparse
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from cflow_steiner_decompose import (
    COLUMN_TOL,
    Capacities,
    Edge,
    Edges,
    SteinerTree,
    _solve_final_decomposition_master,
    shortest_tree,
    solve_and_decompose,
    validate_tree,
)

MAX_TREES = 255  # The FEC manifest encodes its tree count in one byte.


@dataclass(frozen=True)
class Network:
    source: int
    workers: tuple[int, ...]
    names: dict[int, str]
    capacities: Capacities

    def star(self) -> SteinerTree | None:
        edges = tuple((self.source, worker) for worker in self.workers)
        if any(e not in self.capacities for e in edges):
            return None
        return SteinerTree(min(self.capacities[e] for e in edges), edges)

    def best_single_tree(self) -> SteinerTree:
        """Find the highest link threshold at which all workers are reachable."""
        for rate in sorted(set(self.capacities.values()), reverse=True):
            links = {e: 1.0 for e, cap in self.capacities.items() if cap >= rate}
            edges = shortest_tree(links, self.source, self.workers)
            if edges:
                return SteinerTree(rate, edges)
        raise ValueError("The trainer cannot reach every worker.")


def read_network(path: Path) -> Network:
    """Number nodes in file order, starting at one. A receiver cannot forward."""
    data = json.loads(path.read_text())
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("nodes"), list)
        or not data["nodes"]
    ):
        raise ValueError("Expected a nonempty nodes array.")
    ids: dict[str, int] = {}
    roles = {}
    for node_id, node in enumerate(data["nodes"], start=1):
        if not isinstance(node, dict) or "name" not in node or "role" not in node:
            raise ValueError("Each node needs a name and a role.")
        name, role = node.get("name"), node.get("role")
        if not isinstance(name, str) or not name.strip() or name in ids:
            raise ValueError("Node names must be unique, nonempty strings.")
        if role not in ("trainer", "worker", "receiver", "relay"):
            raise ValueError(f"Unknown role for {name}.")
        ids[name] = node_id
        roles[node_id] = role

    trainers = [i for i, role in roles.items() if role == "trainer"]
    workers = tuple(i for i, role in roles.items() if role in ("worker", "receiver"))
    if len(trainers) != 1 or not workers:
        raise ValueError("Expected one trainer and at least one worker or receiver.")

    if not isinstance(data.get("links_mbps"), list) or not data["links_mbps"]:
        raise ValueError("Expected a nonempty links_mbps array.")
    links: Capacities = {}
    for link in data["links_mbps"]:
        if not isinstance(link, list) or len(link) != 3:
            raise ValueError("Each link needs a source, destination and speed in Mbps.")
        src, dst, speed = link
        if not all(isinstance(name, str) and name in ids for name in (src, dst)):
            raise ValueError(f"Unknown link endpoint in {link}.")
        edge = (ids[src], ids[dst])
        if src == dst or edge in links:
            raise ValueError(f"Self-loop or duplicate link in {link}.")
        if type(speed) not in (int, float) or not math.isfinite(speed) or speed <= 0:
            raise ValueError(f"Each speed must be positive and finite in {link}.")
        links[edge] = float(speed)
    capacities = {
        (u, v): rate
        for (u, v), rate in links.items()
        if roles[u] != "receiver" and v != trainers[0]
    }
    return Network(
        trainers[0], workers, {i: name for name, i in ids.items()}, capacities
    )


def plan_routes(trees: Sequence[SteinerTree]) -> list[tuple[int, list[Edge]]]:
    """Only dense tree IDs and directed edges go to set_group_routes_multi."""
    if len(trees) > MAX_TREES:
        raise ValueError("Nextmini supports at most 255 trees. Raise --prune-mbps.")
    return [(tree_id, list(tree.edges)) for tree_id, tree in enumerate(trees)]


def route_rates(network: Network, columns: Sequence[Edges]) -> list[SteinerTree]:
    """Compute what the exported routes can carry after any pruning."""
    weights, _ = _solve_final_decomposition_master(network.capacities, columns)
    return [SteinerTree(float(w), tree) for w, tree in zip(weights, columns)]


def read_plan(network: Network, path: Path) -> list[SteinerTree]:
    """Validate installed routes and solve the packing LP for just these trees."""
    routes = json.loads(path.read_text())
    if not isinstance(routes, list) or not 1 <= len(routes) <= MAX_TREES:
        raise ValueError("Expected a list of 1 to 255 trees.")
    columns: list[Edges] = []
    for tree_id, route in enumerate(routes):
        if not isinstance(route, list) or len(route) != 2:
            raise ValueError("Each tree needs an ID and an edge list.")
        identifier, links = route
        if type(identifier) is not int or identifier != tree_id:
            raise ValueError("Tree IDs must start at zero and be consecutive.")
        if not isinstance(links, list) or not all(
            isinstance(link, list)
            and len(link) == 2
            and all(type(node) is int for node in link)
            for link in links
        ):
            raise ValueError(f"Tree {tree_id} needs pairs of node IDs.")
        edges = tuple(sorted((u, v) for u, v in links))
        validate_tree(edges, network.capacities, network.source, network.workers)
        if edges in columns:
            raise ValueError(f"Tree {tree_id} repeats an earlier tree.")
        columns.append(edges)
    return route_rates(network, columns)


def show_plan(network: Network, trees: Sequence[SteinerTree]) -> None:
    names = network.names
    print(f"Planned rate {sum(tree.weight for tree in trees):g} Mbps")
    for tree_id, tree in enumerate(trees):
        paths = ", ".join(f"{names[u]}→{names[v]}" for u, v in tree.edges)
        print(f"  Tree {tree_id}  {tree.weight:g} Mbps  {paths}")
    star = network.star()
    star_rate = f"{star.weight:g} Mbps" if star else "unavailable"
    single_rate = network.best_single_tree().weight
    print(f"Star {star_rate}  |  Best single tree {single_rate:g} Mbps (no hop cap)")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("network", type=Path, help="nodes and directed links in JSON")
    parser.add_argument("--output", type=Path, default=Path("plan.json"))
    parser.add_argument("--solver", choices=("highs", "gurobi"), default="highs")
    parser.add_argument("--max-hops", type=int, help="limit hops on each worker path")
    parser.add_argument(
        "--prune-mbps", type=float, default=0, help="omit trees below this planned rate"
    )
    args = parser.parse_args(argv)
    try:
        if args.network.resolve() == args.output.resolve():
            raise ValueError("Choose a different file for the plan.")
        if not math.isfinite(args.prune_mbps) or args.prune_mbps < 0:
            raise ValueError("The pruning threshold must be finite and nonnegative.")
        net = read_network(args.network)
        result = solve_and_decompose(
            net.capacities,
            net.source,
            net.workers,
            solver=args.solver,
            max_tree_hops=args.max_hops,
        )
        print(f"Conceptual-flow limit {result.rho_cf:g} Mbps")
        status = (
            "verified against the limit" if result.realized else "feasible lower bound"
        )
        print(f"Full packing {result.rho_pack:g} Mbps ({status})")
        trees = [tree for tree in result.trees if tree.weight >= args.prune_mbps]
        if not trees:
            raise ValueError("No tree remains. Lower the pruning threshold.")
        if len(trees) != len(result.trees):
            retained = sum(tree.weight for tree in trees)
            print(
                f"Kept {len(trees)} of {len(result.trees)} trees, "
                f"retaining {retained:g} Mbps before repacking."
            )
            repacked = route_rates(net, [tree.edges for tree in trees])
            trees = [tree for tree in repacked if tree.weight > COLUMN_TOL]
        routes = plan_routes(trees)
        show_plan(net, trees)
        args.output.write_text(json.dumps(routes) + "\n")
        print(f"Wrote {args.output}")
    except (OSError, RuntimeError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
