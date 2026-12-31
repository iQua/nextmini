"""Run one Spring trainer, worker or relay in a Nextmini container."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import time
from collections import Counter
from pathlib import Path
from threading import Event, Thread
from typing import Any
from uuid import uuid4

try:
    import nextmini_py as nm  # ty: ignore[import-not-found]
except ImportError as exc:
    raise SystemExit("Use the image built with examples/spring/Dockerfile.") from exc


SETUP_MS = 120_000
TRANSFER_MS = 1_800_000


def sha256(path: str) -> str:
    with open(path, "rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def file_mbps(sizes: list[tuple[float, int]]) -> float:
    """Rate from the first block to the last. One block alone has no interval."""
    if len(sizes) < 2:
        return 0.0
    (start, first), (end, last) = sizes[0], sizes[-1]
    return (last - first) * 8e-6 / (end - start)


class FileTimer(Thread):
    """Note when a file grows. Nextmini writes every block as soon as it is complete."""

    def __init__(self, path: str) -> None:
        super().__init__(daemon=True)
        self.path = path
        self.ended = Event()
        self.sizes: list[tuple[float, int]] = []
        self.start()

    def run(self) -> None:
        ended = False
        last = 0
        while not ended:
            ended = self.ended.wait(0.002)
            size = os.path.getsize(self.path)
            if size != last:
                self.sizes.append((time.monotonic(), size))
                last = size

    def stop(self) -> float:
        self.ended.set()
        self.join()
        return file_mbps(self.sizes)


def wait_for_peers(
    dp: nm.Dataplane, peers: set[int], group_id: int, digest: str
) -> None:
    """Send the group ID over Nextmini, so hosts need no shared filesystem."""
    pending = {peer: dp.register_receiver_from_node(peer) for peer in peers}
    message = nm.PacketView(json.dumps([group_id, digest]).encode())
    deadline = time.monotonic() + SETUP_MS / 1000
    while pending:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Nodes did not signal readiness: {sorted(pending)}")
        # A node may still be registering its control receiver at the first send.
        for peer in pending:
            dp.send_to_node(peer, message)
        for peer, inbox in list(pending.items()):
            reply = inbox.recv(timeout_ms=1000)
            if reply is not None and reply.payload == b"ready":
                del pending[peer]


def transfer(dp: nm.Dataplane, case: dict[str, Any]) -> None:
    node_id = dp.node_id
    source = case["source"]
    workers = case["workers"]
    trees = [(i, [(u, v) for u, v in edges]) for i, edges in case["trees"]]

    # A relay needs one route per tree it forwards, regardless of fanout.
    routes = Counter[int]()
    for _, edges in trees:
        routes.update({u for u, _ in edges})
    for worker in workers:
        routes[worker] = len(trees)

    if not dp.wait_for_topology_ready(timeout_ms=SETUP_MS):
        raise TimeoutError("The controller did not announce a ready topology.")
    if node_id not in routes:
        return  # A pruned tree may have been the only one using this relay.

    if node_id == source:
        path = case.get("input", "/input.bin")
        expected = sha256(path)
        dp.create_group(f"spring-{uuid4().hex}")
        group = dp.group_is_ready(timeout_ms=SETUP_MS)
        if group is None:
            raise TimeoutError("The controller did not create the multicast group.")
        group_id, group_ip, _ = group
        dp.set_group_routes_multi(group_id, trees)
    else:
        notice = dp.register_receiver_from_node(source).recv(timeout_ms=SETUP_MS)
        if notice is None:
            raise TimeoutError("The trainer did not announce a multicast group.")
        group_id, expected = json.loads(notice.payload)
        if node_id in workers:
            dp.join_group(group_id)
            if not dp.wait_for_local_membership(group_id, timeout_ms=SETUP_MS):
                raise TimeoutError(f"Node {node_id} could not join group {group_id}.")

    if not dp.wait_for_group_routes(
        group_id, source, min_routes=routes[node_id], timeout_ms=SETUP_MS
    ):
        raise TimeoutError(f"Missing group routes on node {node_id}.")

    if node_id == source:
        wait_for_peers(dp, set(routes) - {source}, group_id, expected)
        print("SPRING SEND", flush=True)
        session = dp.send_data_from_file(
            group_id, group_ip, workers, path, block_size=case["block_size"]
        )
    else:
        if node_id in workers:
            path = case.get("output", "/output.bin")
            session = dp.receive_data_to_file(group_id, source, path)
            timer = FileTimer(path)
        dp.send_to_node(source, nm.PacketView(b"ready"))
        if node_id not in workers:
            return

    complete = dp.lossless_wait(session, timeout_ms=TRANSFER_MS)
    mbps = None if node_id == source else timer.stop()
    if not complete:
        raise RuntimeError(f"Transfer failed or timed out on node {node_id}.")
    if mbps is not None:
        print(f"receiver_mbps={mbps:.6f}", flush=True)
    digest = expected if node_id == source else sha256(path)
    print(f"SPRING SHA256 {node_id} {digest}", flush=True)
    if digest != expected:
        raise RuntimeError(f"SHA-256 mismatch on node {node_id}.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", help="Nextmini node TOML file")
    parser.add_argument("case", type=Path, nargs="?", help="omit for a probe round")
    args = parser.parse_args()
    dp = nm.Dataplane(args.config)
    if args.case is None:
        if not dp.wait_for_topology_ready(timeout_ms=SETUP_MS):
            raise TimeoutError("The probe topology did not become ready.")
        print(f"SPRING PROBE READY {dp.node_id}", flush=True)
    else:
        transfer(dp, json.loads(args.case.read_text()))
    # A worker can still be forwarding data after its own file is complete.
    signal.pause()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        pass
