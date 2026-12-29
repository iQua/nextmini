import re
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from testbed.adapters import Nextmini
from testbed.e2e.test_nextmini import reconnected, transfer
from testbed.lab import until

REJOIN_TIMEOUT = 15
SHORT_SECONDS = 3
LONG_SECONDS = SHORT_SECONDS + REJOIN_TIMEOUT + 5
RATE = 256_000


def received_sizes(receiver, lossless):
    # The diagnostic tail in Child.logs() can roll over during a transfer loop.
    log = receiver.log.read_text(errors="replace")
    if not lossless:
        return sorted(map(int, re.findall(r"User-space TCP server received (\d+) bytes", log)))

    # The receiver logs this only after consuming every record. Failed flows have no finish time.
    return sorted(map(int, re.findall(r"Lossless transfer received .*?total_bytes=(\d+)", log)))


def test_udp_refuses_lossless_flows_and_different_weights_warn_once():
    with Nextmini("udp", flow_transport="lossless_unicast") as net:
        net.query("INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes, flow_weight) "
                  "VALUES (1,2,'bytes',100,1), (1,2,'bytes',100,2), (1,2,'bytes',100,3)")
        src = net.nodes[0]
        src.wait_for(lambda: src.logs().count("Lossless transfers cannot use UDP") == 3, "three UDP errors")
        assert net.controller.logs().count("Lossless transfers ignore different flow weights") == 1
        assert net.query("SELECT count(*) FROM flows WHERE is_finished OR finish_time IS NOT NULL") == "0"


def exercise_flows(net):
    sender, _, receiver = net.nodes
    lossless = net.flow_transport == "lossless_unicast"
    # The lossless token bucket starts with two seconds of credit.
    burst = 2 if lossless else 0
    long, short, third = ((seconds + burst) * RATE for seconds in (LONG_SECONDS, SHORT_SECONDS, 1))

    def insert(size):
        net.query(
            "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes, flow_rate) "
            f"VALUES (1, 3, 'bytes', {size}, {RATE})"
        )

    def running():
        starts = net.query(
            "SELECT start_time FROM flows WHERE start_time IS NOT NULL AND NOT is_finished ORDER BY id"
        ).splitlines()
        return list(map(int, starts)) if len(starts) == 2 else None

    def finishes():
        return sender.log.read_bytes().count(b"finished (user space).")

    insert(long)
    insert(short)
    starts = net.controller.wait_for(running, "both flow starts")
    net.controller.stop(kill=True)
    stopped = time.time_ns() // 1_000_000
    transfer(net, Barrier(1))  # A new connection while the controller is dead.
    sender.wait_for(lambda: finishes() == 1, "short flow finish while disconnected")
    receiver.wait_for(lambda: received_sizes(receiver, lossless) == [short], "short flow delivery")
    restarting = time.time_ns() // 1_000_000
    net.start_controller()
    until(lambda: reconnected(net), "all nodes reconnected and ready", timeout=REJOIN_TIMEOUT)
    assert finishes() == 1
    insert(third)

    sender.wait_for(lambda: finishes() >= 3, "all flow finishes", timeout=LONG_SECONDS + 10)
    completed = time.time_ns() // 1_000_000
    receiver.wait_for(lambda: len(received_sizes(receiver, lossless)) >= 3, "all flow deliveries")
    net.controller.wait_for(
        lambda: net.query("SELECT count(*) FROM flows WHERE is_finished") == "3",
        "all three finishes in PostgreSQL",
    )
    rows = net.query("SELECT start_time, finish_time FROM flows ORDER BY id").splitlines()
    (start1, end1), (start2, end2), (start3, end3) = [map(int, row.split("|")) for row in rows]
    assert [start1, start2] == starts
    assert stopped <= end2 <= restarting <= start3 < end1 <= completed
    assert start3 < end3 <= completed
    # TCP grants credit a millisecond ahead. Both timestamps are rounded down.
    assert end1 - start1 >= LONG_SECONDS * 1000 - 2
    assert end2 - start2 >= SHORT_SECONDS * 1000 - 2
    assert received_sizes(receiver, lossless) == sorted([long, short, third])
    assert finishes() == 3
    start_event = "Lossless sender started" if lossless else "Reported start of user-space flow"
    assert sender.log.read_text().count(start_event) == 3
    if lossless:
        for node in (sender, receiver):
            assert node.log.read_bytes().count(b"start rejected by runtime") == 0


@pytest.mark.parametrize(
    ("protocol", "flow_transport"),
    [(link, "tcp") for link in ("tcp", "max", "udp", "quic")] + [("tcp", "lossless_unicast")],
)
def test_controller_restart_under_load(protocol, flow_transport, monkeypatch):
    if flow_transport == "lossless_unicast":
        monkeypatch.setenv("NO_COLOR", "1")
        monkeypatch.setenv("RUST_LOG", "info")
    with (
        Nextmini(protocol, 3, delay_ms=2, flow_transport=flow_transport) as net,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        flows = pool.submit(exercise_flows, net)
        while not flows.done():
            transfer(net, Barrier(1))
        flows.result()
