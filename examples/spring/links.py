"""Set up Linux traffic control inside one Compose node before its transfer."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import time
from pathlib import Path


def peer_address(node: int) -> str:
    # Compose may still be attaching other nodes to the network.
    for _ in range(300):
        try:
            return socket.gethostbyname(f"node{node}")
        except socket.gaierror:
            time.sleep(0.1)
    raise RuntimeError(f"Node {node} did not join the network.")


def run(command: str) -> None:
    subprocess.run(command.split(), check=True)


def class_id(destination: int) -> str:
    return f"1:{destination + 10:x}"


def limit_node(dev: str, links: list[tuple[int, int, float]]) -> None:
    """Share a 1 Gbps budget across one direction in Figures 4 and 5a."""
    if not links:
        return
    if dev == "incoming":
        run("ip link add dev incoming type ifb")
        run("ip link set incoming txqueuelen 1000 up")
    run(f"tc qdisc add dev {dev} root handle 1: htb default ffff")
    run(f"tc class add dev {dev} parent 1: classid 1:1 htb rate 1gbit ceil 1gbit")
    # Unmatched traffic bypasses the shared budget.
    run(f"tc class add dev {dev} parent 1: classid 1:ffff htb rate 100gbit")
    for i, (src, dst, mbps) in enumerate(links, 10):
        ceiling = min(round(mbps * 1000), 1_000_000)
        rate = min(ceiling, 1_000_000 // len(links))
        run(
            f"tc class add dev {dev} parent 1:1 classid 1:{i:x} htb "
            f"rate {rate}kbit ceil {ceiling}kbit"
        )
        run(
            f"tc filter add dev {dev} parent 1: protocol ip prio {i} u32 "
            f"match ip src {peer_address(src)}/32 match ip dst {peer_address(dst)}/32 "
            f"flowid 1:{i:x}"
        )
    if dev == "incoming":
        run("tc qdisc add dev eth0 ingress")
        run(
            "tc filter add dev eth0 parent ffff: protocol ip u32 match u32 0 0 "
            "action mirred egress redirect dev incoming"
        )


def shape(
    node: int, links: list[tuple[int, int, float]], node_limit: bool, delay_ms: int
) -> None:
    outgoing = [link for link in links if link[0] == node]
    if node_limit:
        limit_node("eth0", outgoing)
        limit_node("incoming", [link for link in links if link[1] == node])
        return

    # The demo and Figure 5b shape individual outgoing links only.
    if not outgoing:
        return
    run("tc qdisc add dev eth0 root handle 1: htb default ffff")
    for _, dst, mbps in outgoing:
        rate = max(1, round(mbps * 1000))
        leaf = class_id(dst)
        run(
            f"tc class add dev eth0 parent 1: classid {leaf} htb "
            f"rate {rate}kbit ceil {rate}kbit quantum 1514"
        )
        run(
            f"tc filter add dev eth0 parent 1: protocol ip prio {dst} u32 "
            f"match ip dst {peer_address(dst)}/32 flowid {leaf}"
        )
        queue = (
            f"netem limit 4096 delay {delay_ms}ms" if delay_ms else "pfifo limit 4096"
        )
        run(f"tc qdisc add dev eth0 parent {leaf} {queue}")


if __name__ == "__main__":
    case = json.loads(Path(sys.argv[1]).read_text())
    shape(int(sys.argv[2]), case["links_mbps"], case["node_limit"], case["delay_ms"])
