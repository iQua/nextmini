"""Repeat the planner study or a single-machine experiment from Section V."""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from cflow_steiner_decompose import SteinerTree
from demo import MIB, build_images, transfer
from plan import Network
from study import DATA, run_study

THRESHOLDS = (0, 1, 5, 10, 20, 30)
BUFFERS = (1, 2, 4, 8, 16, 32, 64, 128, 256)


def local_network(relays: int, threshold: int) -> tuple[Network, list[SteinerTree]]:
    """Keep the paper's trees so an alternative optimum cannot change the sweep."""
    data = json.loads((DATA / "local.json").read_text())
    n = 8 + relays
    network = Network(
        source=1,
        workers=tuple(range(2, 9)),
        names={i: str(i) for i in range(1, n + 1)},
        capacities={
            (u, v): rate
            for u, v, rate in data["links_mbps"]
            if max(u, v) <= n and (not relays or u != 1 or v > 8)
        },
    )
    trees = [
        SteinerTree(tree["mbps"], tuple((u, v) for u, v in tree["edges"]))
        for tree in data["trees_by_relay_count"][str(relays)]
        if tree["mbps"] >= threshold
    ]
    return network, trees


def slowdown() -> tuple[Network, list[SteinerTree]]:
    """Two 80 Mbps feeds. Relay 3 slows down five seconds after payload starts."""
    trees = [SteinerTree(80, ((1, relay), (relay, 4), (relay, 5))) for relay in (2, 3)]
    capacities = {
        (u, v): 80.0 if u == 1 else 10000.0 for tree in trees for u, v in tree.edges
    }
    return Network(1, (4, 5), {i: str(i) for i in range(1, 6)}, capacities), trees


def wait_for_load(limit: float | None) -> None:
    """Keep timed transfers separate from other heavy work on a shared host."""
    if limit is None:
        return
    if not math.isfinite(limit) or limit <= 0:
        raise ValueError("Choose a positive finite load limit.")
    while os.getloadavg()[0] > limit:
        print(f"Waiting for one-minute load to fall below {limit:g}", flush=True)
        time.sleep(30)
    print(subprocess.check_output(["uptime"], text=True).strip(), flush=True)


def run_local(args: argparse.Namespace, payload: Path) -> None:
    if args.figure == "fig4":
        settings = [(3, t, b) for t in THRESHOLDS for b in args.buffers]
    elif args.figure == "fig5a":
        settings = [(k, 5, 1) for k in range(9)]
    else:
        settings = []
    for relays, threshold, buffer in settings:
        net, trees = local_network(relays, threshold)
        print(
            f"{relays} relays, threshold {threshold} Mbps, C={buffer}, "
            f"{len(trees)} trees, planned {sum(t.weight for t in trees):.3f} Mbps",
            flush=True,
        )
        for i in range(args.repeats):
            wait_for_load(args.max_load)
            rate, drops = transfer(
                net,
                trees,
                payload,
                "fec",
                buffer=buffer,
                node_limit=True,
                processors=55 if args.figure == "fig4" else 80,
            )
            report("Spring", i, rate, drops)
    if args.figure == "fig5b":
        net, trees = slowdown()
        for slow_mbps in (60, 40, 20, 10):
            print(f"One feed slows from 80 to {slow_mbps} Mbps", flush=True)
            for name, mode in (("Spring", "fec"), ("Cloudcast", "cloudcast")):
                for i in range(args.repeats):
                    wait_for_load(args.max_load)
                    rate, drops = transfer(
                        net,
                        trees,
                        payload,
                        mode,
                        slow_mbps=slow_mbps,
                        processors=80,
                    )
                    report(name, i, rate, drops)


def report(name: str, i: int, rate: float, drops: int | None) -> None:
    count = "n/a" if drops is None else str(drops)
    print(f"{name} {i + 1}  {rate:.3f} Mbps  SHA-256 match  drops {count}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="figure", required=True)
    study = commands.add_parser("planner", help="verify all 200 networks in Fig. 3")
    study.add_argument("--jobs", type=int, default=1, help="1 to 24 processes")
    for name, label in (
        ("fig4", "vary tree pruning and buffer size"),
        ("fig5a", "vary the number of relays"),
        ("fig5b", "slow one relay feed during delivery"),
    ):
        cmd = commands.add_parser(name, help=label)
        cmd.add_argument("--repeats", type=int, default=3)
        cmd.add_argument("--max-load", type=float, help="wait for low one-minute load")
        if name == "fig4":
            cmd.add_argument(
                "--buffers", nargs="+", type=int, choices=BUFFERS, default=BUFFERS
            )
    args = parser.parse_args()
    if args.figure == "planner":
        run_study(args.jobs)
        return
    if args.repeats < 1:
        parser.error("Choose at least one repeat.")
    build_images()
    with tempfile.TemporaryDirectory() as tmp:
        payload = Path(tmp) / "input.bin"
        with payload.open("wb") as file:
            for _ in range(500):
                file.write(os.urandom(MIB))
        run_local(args, payload)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
