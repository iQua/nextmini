"""Prepare files for a WAN probe round, its directed network and a transfer."""

from __future__ import annotations

import argparse
import csv
import json
import math
import tomllib
from ipaddress import IPv4Address
from pathlib import Path

from cflow_steiner_decompose import SteinerTree
from demo import controller_config, node_config, peer_config, transfer_case
from plan import Network, read_network, read_plan


def delivery(
    method: str, network: Network, plan: Path
) -> tuple[str, list[SteinerTree]]:
    """Figure 7a uses the same measured links for each topology."""
    if method == "transfer":
        return "fec", read_plan(network, plan)
    if method == "star":
        star = network.star()
        if star is None:
            raise ValueError("The direct star needs a link to each worker.")
        return "plain", [star]
    if method == "single":
        return "plain", [network.best_single_tree()]
    trees = []
    for relay in network.names:
        if relay == network.source or relay in network.workers:
            continue
        edges = ((network.source, relay), *((relay, w) for w in network.workers))
        rate = min(network.capacities[edge] for edge in edges)
        trees.append(SteinerTree(rate, edges))
    if not trees:
        raise ValueError("The relay star needs at least one relay.")
    return "fec", trees


def prepare(stage: str, folder: Path) -> None:
    """Keep all host-specific inputs and outputs beside the private inventory."""
    inventory = tomllib.loads((folder / "inventory.toml").read_text())
    controller = str(IPv4Address(inventory["controller"]))
    if len(inventory["trainer"]) != 1 or not inventory["worker"]:
        raise ValueError("Use one trainer and at least one worker.")
    nodes = []
    hosts = {}
    for role in ("trainer", "worker", "relay"):
        for name, address in inventory.get(role, {}).items():
            nodes.append({"name": name, "role": role})
            hosts[len(nodes)] = str(IPv4Address(address))
    names = {i: node["name"] for i, node in enumerate(nodes, 1)}
    if len(set(names.values())) != len(nodes) or len(set(hosts.values())) != len(nodes):
        raise ValueError("Each dataplane node needs its own name and address.")

    # The trainer feeds relays. All nodes can feed other workers.
    workers = range(2, len(inventory["worker"]) + 2)
    edges = [
        (u, v) for u in hosts for v in hosts if u != v and (u == 1 or v in workers)
    ]
    network = folder / "network.json"
    if stage == "probes":
        (folder / "controller.toml").write_text(controller_config(len(nodes)))
        for i, address in hosts.items():
            (folder / f"probe{i}.toml").write_text(peer_config(i, controller, address))
        # One statement submits every directed link together. Use a fresh database.
        sql = "INSERT INTO probe_requests (from_node_id, to_node_id) VALUES\n"
        (folder / "probe.sql").write_text(sql + ",\n".join(map(str, edges)) + ";\n")
    elif stage == "network":
        rates = {}
        with (folder / "rates.csv").open(newline="") as file:
            for src, dst, speed in csv.reader(file):
                edge = (int(src), int(dst))
                rate = float(speed)
                if edge in rates or not math.isfinite(rate) or rate <= 0:
                    raise ValueError(f"Invalid or duplicate probe for {edge}.")
                rates[edge] = rate
        if rates.keys() != set(edges):
            raise ValueError("Expected exactly one measurement for each directed link.")
        links = [[names[u], names[v], rates[u, v]] for u, v in edges]
        network.write_text(json.dumps({"nodes": nodes, "links_mbps": links}, indent=2))
    else:
        net = read_network(network)
        if net.names != names or net.source != 1 or net.workers != tuple(workers):
            raise ValueError("The inventory no longer matches the measured network.")
        mode, trees = delivery(stage, net, folder / "plan.json")
        case = transfer_case(net, trees, mode)
        (folder / "case.json").write_text(json.dumps(case, indent=2))
        weights = [t.weight for t in trees]
        for i, address in hosts.items():
            config = node_config(
                i, weights, mode, 1, controller=controller, address=address
            )
            (folder / f"node{i}.toml").write_text(config)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "stage",
        choices=("probes", "network", "transfer", "star", "single", "relay-star"),
    )
    parser.add_argument("folder", type=Path, help="directory containing inventory.toml")
    args = parser.parse_args()
    try:
        prepare(args.stage, args.folder)
    except (OSError, ValueError, KeyError) as exc:
        parser.error(str(exc))
