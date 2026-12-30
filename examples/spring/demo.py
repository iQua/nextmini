"""Compare Spring, a star, one tree and Nextmini's Cloudcast mode in Compose."""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any

from cflow_steiner_decompose import Edge, SteinerTree
from links import class_id
from plan import Network, plan_routes, read_network, read_plan, show_plan

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PROJECT = "spring-example"
STRIPES = 16
MIB = 1024 * 1024


def stripe_ids(weights: list[float]) -> list[int]:
    """Allocate whole stripes by largest remainder, as in Nextmini's Cloudcast mode."""
    total = sum(weights)
    exact = [w / total * STRIPES for w in weights]
    counts = [int(x) for x in exact]
    order = sorted(range(len(counts)), key=lambda i: counts[i] - exact[i])
    for i in order[: STRIPES - sum(counts)]:
        counts[i] += 1
    return [i for i, n in enumerate(counts) for _ in range(n)]


def planned_rate(net: Network, trees: list[SteinerTree], mode: str) -> float:
    if mode != "cloudcast":
        return sum(tree.weight for tree in trees)
    # Fixed stripes must each finish. The busiest edge limits the object rate.
    stripes = stripe_ids([tree.weight for tree in trees])
    use = Counter(edge for i in stripes for edge in trees[i].edges)
    return min(net.capacities[edge] * STRIPES / count for edge, count in use.items())


def peer_config(node: int, controller: str, address: str) -> str:
    return f"""node_id = {node}
controller_addr = "ws://{controller}:3000"
controller_connect_timeout_ms = 30000
private_network_name = "spring"
private_network_addr = "{address}"
public_network_addr = "{address}"
feature = "sequential"
"""


def block_size(mode: str) -> int:
    return 131072 if mode == "fec" else 8192


def node_config(
    node: int,
    weights: list[float],
    mode: str,
    buffer: int,
    processors: int | None = None,
    *,
    controller: str = "controller",
    address: str = "",
) -> str:
    """Reserve one independent processor lane per tree, plus a lane for control."""
    config = peer_config(node, controller, address)
    config += f"""
num_packet_processors = {processors or len(weights) + 1}
channel_backpressure = true
channel_capacity = {buffer}
queue_capacity = {buffer}

[lossless_runtime_config]
session_mode = "{mode}"
default_block_size = {block_size(mode)}
fec_enabled = {str(mode == "fec").lower()}
fec_default_tree_ids = {list(range(len(weights)))}
fec_default_symbols_per_block = 16
"""
    if mode == "cloudcast":
        config += f"cloudcast_stripe_tree_ids = {stripe_ids(weights)}\n"
    return config


def controller_config(nodes: int) -> str:
    # A mesh lets receivers return feedback directly. Group data uses only the
    # supplied trees, even when a shorter unicast path exists.
    return f"""protocol = "tcp"
[topology]
type = "full_mesh"
full_mesh_config = {{ n_nodes = {nodes} }}
[routing]
protocol = "shortest_path"
[db]
host = "db"
user = "postgres"
password = ""
database = "postgres"
"""


def transfer_case(net: Network, trees: list[SteinerTree], mode: str) -> dict[str, Any]:
    return {
        "source": net.source,
        "workers": net.workers,
        "trees": plan_routes(trees),
        "block_size": block_size(mode),
    }


def shaped_edges(
    net: Network, trees: list[SteinerTree], node_limit: bool
) -> list[Edge]:
    # Figures 4 and 5a leave local trainer-to-relay feeds free at both ends.
    edges = {edge for tree in trees for edge in tree.edges}
    return sorted((u, v) for u, v in edges if not node_limit or v in net.workers)


def write_case(
    folder: Path,
    net: Network,
    trees: list[SteinerTree],
    mode: str,
    buffer: int,
    node_limit: bool,
    delay_ms: int,
    processors: int | None = None,
) -> None:
    active = shaped_edges(net, trees, node_limit)
    case = {
        **transfer_case(net, trees, mode),
        "links_mbps": [[u, v, net.capacities[u, v]] for u, v in active],
        "node_limit": node_limit,
        "delay_ms": delay_ms,
    }
    (folder / "case.json").write_text(json.dumps(case, indent=2))
    (folder / "controller.toml").write_text(controller_config(len(net.names)))
    weights = [t.weight for t in trees]
    for i in net.names:
        config = node_config(i, weights, mode, buffer, processors)
        (folder / f"node{i}.toml").write_text(config)


def build_images() -> None:
    for name, recipe in [
        ("controller", "controller/Dockerfile"),
        ("node", "examples/fec/Dockerfile"),
    ]:
        image = f"{PROJECT}-{name}:local"
        if (
            subprocess.run(
                ["docker", "image", "inspect", image], capture_output=True, check=False
            ).returncode
            == 0
        ):
            continue
        print(f"Building {image}", flush=True)
        subprocess.run(
            ["docker", "build", "-t", image, "-f", recipe, "."], cwd=ROOT, check=True
        )


def compose_file(
    folder: Path, net: Network, payload: Path, *, node_limit: bool = False
) -> Path:
    services: dict[str, Any] = {
        "db": {
            "image": "postgres:17",
            "environment": {"POSTGRES_HOST_AUTH_METHOD": "trust"},
            "healthcheck": {
                "test": ["CMD", "pg_isready", "-h", "db", "-U", "postgres"],
                "interval": "1s",
                "timeout": "2s",
                "retries": 30,
            },
        },
        "controller": {
            "image": f"{PROJECT}-controller:local",
            "depends_on": {"db": {"condition": "service_healthy"}},
            "volumes": [f"{folder}/controller.toml:/var/nextmini/config.toml:ro"],
            "command": ["/var/nextmini/controller"],
            "healthcheck": {
                "test": ["CMD", "bash", "-c", "echo > /dev/tcp/localhost/3000"],
                "interval": "1s",
                "timeout": "2s",
                "retries": 30,
            },
        },
    }
    for node in net.names:
        mounts = [f"{HERE}:/spring:ro", f"{folder}:/trial"]
        if node == net.source:
            mounts.append(f"{payload}:/input.bin:ro")
        services[f"node{node}"] = {
            "image": f"{PROJECT}-node:local",
            "depends_on": {"controller": {"condition": "service_healthy"}},
            "cap_add": ["NET_ADMIN"],
            "volumes": mounts,
            "environment": {
                "RUST_LOG": "warn,nextmini::node::transfer=info,nextmini::node::python::transfer=info",
                "TOKIO_WORKER_THREADS": "3",
            },
            "command": [
                "sh",
                "-ec",
                (
                    f"exec > /trial/node{node}.log 2>&1; "
                    f"python /spring/links.py /trial/case.json {node}; "
                    "exec python -u /spring/node.py "
                    f"/trial/node{node}.toml /trial/case.json"
                ),
            ],
        }
        if node_limit:
            # Figures 4 and 5a capped TCP buffers in each node's network namespace.
            services[f"node{node}"]["sysctls"] = {
                "net.ipv4.tcp_wmem": "4096 16384 131072",
                "net.ipv4.tcp_rmem": "4096 87380 131072",
            }
    path = folder / "compose.json"
    path.write_text(
        json.dumps({"services": services, "networks": {"default": {"internal": True}}})
    )
    return path


def read_result(logs: dict[int, str], source: int, workers: tuple[int, ...]) -> float:
    """A transfer counts only if every worker reconstructed the original file."""
    digests = set()
    rates = []
    for i in (source, *workers):
        digest = re.search(rf"SPRING SHA256 {i} ([a-f0-9]{{64}})", logs[i])
        if not digest:
            raise ValueError(f"Missing checksum for node {i}.")
        digests.add(digest[1])
        if i != source:
            match = re.search(r"receiver_mbps=([0-9.]+)", logs[i])
            if not match:
                raise ValueError(f"Missing payload timing for worker {i}.")
            rates.append(float(match[1]))
    if len(digests) != 1:
        raise ValueError("SHA-256 mismatch.")
    return min(rates)


def wait_for_transfer(
    command: list[str], folder: Path, net: Network, slow_mbps: int | None
) -> float:
    deadline = time.monotonic() + 2100
    check_exit = 0
    started = None
    changed = False
    while time.monotonic() < deadline:
        logs = {}
        for i in net.names:
            path = folder / f"node{i}.log"
            if not path.exists():
                continue
            log = re.sub(r"\x1b\[[0-9;]*m", "", path.read_text(errors="replace"))
            if "Traceback" in log or "panicked at" in log:
                raise RuntimeError(f"Node {i} failed.\n{log[-1500:]}")
            logs[i] = log
        if time.monotonic() >= check_exit:
            exited = subprocess.check_output(
                [*command, "ps", "--status", "exited", "--services"], text=True
            ).strip()
            if exited:
                raise RuntimeError(f"Services exited before delivery: {exited}")
            check_exit = time.monotonic() + 15
        source_log = logs.get(net.source, "")
        if slow_mbps and not changed:
            if started is None and "froze the active session quorum" in source_log:
                started = time.monotonic()
            if started is not None and time.monotonic() - started >= 5:
                # Feed 1→3. Change the existing class without restarting TCP.
                change = (
                    f"tc class change dev eth0 parent 1: classid {class_id(3)} "
                    f"htb rate {slow_mbps}mbit ceil {slow_mbps}mbit quantum 1514"
                )
                subprocess.run(
                    [*command, "exec", "-T", "node1", *change.split()], check=True
                )
                changed = True
        if all("SPRING SHA256" in logs.get(i, "") for i in (net.source, *net.workers)):
            if slow_mbps and not changed:
                raise RuntimeError("The file arrived before the link changed.")
            return read_result(logs, net.source, net.workers)
        time.sleep(0.05 if slow_mbps and not changed else 0.25)
    raise TimeoutError("The transfer did not finish.")


def dropped_packets(
    command: list[str], net: Network, trees: list[SteinerTree], node_limit: bool
) -> int | None:
    """Count each HTB root once. Incomplete counters cannot establish zero drops."""
    senders = {u for u, _ in shaped_edges(net, trees, node_limit)}
    total = 0
    for i in net.names:
        expected = int(i in senders) + int(node_limit and i in net.workers)
        if not expected:
            continue
        result = subprocess.run(
            [*command, "exec", "-T", f"node{i}", "tc", "-s", "-j", "qdisc", "show"],
            capture_output=True,
            check=False,
        )
        if result.returncode:
            return None
        try:
            queues = json.loads(result.stdout)
        except json.JSONDecodeError:
            return None
        roots = [q for q in queues if q.get("root") and q["kind"] == "htb"]
        if len(roots) != expected or any("drops" not in q for q in roots):
            return None
        total += sum(q["drops"] for q in roots)
    return total


def transfer(
    net: Network,
    trees: list[SteinerTree],
    payload: Path,
    mode: str,
    *,
    buffer: int = 1,
    node_limit: bool = False,
    slow_mbps: int | None = None,
    processors: int | None = None,
) -> tuple[float, int | None]:
    """Run one isolated transfer and always remove its containers and volumes."""
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        write_case(
            folder,
            net,
            trees,
            mode,
            buffer,
            node_limit,
            2 if slow_mbps else 0,
            processors,
        )
        compose = compose_file(folder, net, payload.resolve(), node_limit=node_limit)
        command = ["docker", "compose", "-p", PROJECT, "-f", str(compose)]
        if subprocess.check_output([*command, "ps", "--all", "--quiet"]):
            raise RuntimeError(f"Compose project {PROJECT} is already in use.")
        try:
            result = subprocess.run(
                [*command, "up", "-d"],
                capture_output=True,
                text=True,
                check=False,
            )
            if result.returncode:
                raise RuntimeError(result.stderr)
            rate = wait_for_transfer(command, folder, net, slow_mbps)
            return rate, dropped_packets(command, net, trees, node_limit)
        finally:
            original = sys.exception()
            # A second Ctrl-C must not stop the cleanup. Compose inherits this.
            stop = (signal.SIGINT, signal.SIGTERM)
            handlers = [signal.signal(s, signal.SIG_IGN) for s in stop]
            try:
                subprocess.run(
                    [*command, "down", "--volumes", "--timeout", "1"],
                    check=True,
                    capture_output=True,
                    text=True,
                )
            except (OSError, subprocess.CalledProcessError) as exc:
                reason = getattr(exc, "stderr", None) or exc
                print(f"Compose cleanup failed: {reason}", file=sys.stderr)
                if original is None:
                    raise
            finally:
                for s, handler in zip(stop, handlers):
                    signal.signal(s, handler)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("network", type=Path)
    parser.add_argument("plan", type=Path)
    parser.add_argument(
        "--file", type=Path, help="send this file instead of generating 8 MiB"
    )
    args = parser.parse_args()
    if args.file and (not args.file.is_file() or not args.file.stat().st_size):
        parser.error("Choose a nonempty input file.")
    net = read_network(args.network)
    trees = read_plan(net, args.plan)
    show_plan(net, trees)
    cases = [("Spring", trees, "fec")]
    star = net.star()
    if star:
        cases.append(("Star", [star], "plain"))
    cases.append(("Single tree", [net.best_single_tree()], "plain"))
    cases.append(("Cloudcast", trees, "cloudcast"))
    sys.stdout.flush()
    build_images()
    with tempfile.TemporaryDirectory() as tmp:
        payload = args.file or Path(tmp) / "input.bin"
        if not args.file:
            payload.write_bytes(os.urandom(8 * MIB))
        rows = []
        for name, family, mode in cases:
            print(f"Sending {payload.stat().st_size} bytes with {name}", flush=True)
            rate, drops = transfer(net, family, payload, mode)
            planned = planned_rate(net, family, mode)
            rows.append((name, planned, rate, drops))
    print("\nMethod        Planned Mbps  Measured Mbps  SHA-256  Drops")
    for name, planned, rate, drops in rows:
        count = "n/a" if drops is None else str(drops)
        print(f"{name:12}  {planned:12.2f}  {rate:13.2f}  match    {count}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
