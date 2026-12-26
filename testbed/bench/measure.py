"""Use application bytes at the receiver. iperf's UDP packet count includes gaps."""

import json
import math
import re
import time

from .resources import (
    annotate_cpu,
    counters,
    finish,
    load_delta,
    network_counters,
    snapshot,
)

DURATION = 5
SCENARIOS = ("tcp1", "tcp8", "udp", "small", "idle", "loaded")
UDP = {"udp": (1200, "1G"), "small": (64, "0")}


def throughput(end, payload):
    received = end["sum_received"]
    size, seconds = received["bytes"], received["seconds"]
    if size <= 0 or seconds <= 0:
        raise ValueError("No payload delivered")
    metrics = {"rx_mbps": size * 8 / seconds / 1e6}
    if payload:
        sent = end["sum_sent"]["bytes"]
        if size % payload or sent % payload or sent < size:
            raise ValueError(
                f"Inconsistent UDP delivery for {payload} byte datagrams: {size}/{sent}"
            )
        metrics.update(rx_pps=size / payload / seconds, loss_pct=(sent - size) * 100 / sent)
    return metrics


def latency(output):
    samples = [float(rtt) for rtt in re.findall(r"icmp_seq=\d+ .*?time=([\d.]+) ms", output)]
    match = re.search(r"(\d+) packets transmitted, (\d+) received", output)
    if not samples or not match or len(samples) != int(match[2]):
        raise ValueError("Missing or inconsistent ping samples")
    sent = int(match[1])
    times = sorted(samples)
    return {
        "p50_ms": times[math.ceil(len(times) * 0.50) - 1],
        "p99_ms": times[math.ceil(len(times) * 0.99) - 1],
        "ping_loss_pct": (sent - len(times)) * 100 / sent,
    }, samples


def validate_traffic(raw):
    end = raw["client_end"]
    if end["sum_received"]["bytes"] != raw["server_end"]["sum_received"]["bytes"]:
        raise ValueError("The client and server disagree on the receiver byte count")
    if raw.get("ping_end_s", 0) > end["sum_sent"]["seconds"]:
        raise ValueError("Latency sampling outlasted the TCP load")


def measure(net, scenario):
    src, dst = net.hosts
    target = net.address(1)
    daemons = list(net.lab.children)
    raw = {}
    metrics = {}
    delivered = 0
    payload = None
    if scenario != "idle":
        port = str(dst.port())
        server = dst.start("iperf-server", "iperf3", "-s", "-1", "-J", "-B", target, "-p", port)
        server.wait_for(lambda: dst.run("ss", "-Hlnt", "sport", "=", f":{port}"), "iperf3")
        args = [
            "iperf3",
            "-c",
            target,
            "-B",
            net.address(0),
            "-p",
            port,
            "-t",
            str(DURATION),
            "--json-stream",
            "--forceflush",
            "-i",
            "0.5",
            "--connect-timeout",
            "5000",
        ]
        if scenario == "tcp8":
            args.extend(["-P", "8"])
        if scenario in UDP:
            payload, rate = UDP[scenario]
            args.extend(["-u", "-l", str(payload), "-b", rate])
        raw["client_command"] = args

    initial = network_counters(net)
    before = snapshot(daemons)
    start = counters()
    if scenario != "idle":
        client = src.start("iperf-client", *args)
        if scenario == "loaded":
            client.wait_for(
                lambda: re.search(r'"event"\s*:\s*"interval"', client.logs()),
                "first iperf3 interval",
                timeout=DURATION,
            )
    if scenario in ("idle", "loaded"):
        args = ["ping", "-n", "-3", "-i", "0.01", "-c", "250", "-W", "1", target]
        raw["ping_command"] = args
        raw["ping_start_s"] = time.monotonic() - start["time"]
        ping = src.start("ping", *args)

    # Sample live images together. wait4's peak includes the pre-exec Python heap.
    time.sleep(max(0, start["time"] + 1 - time.monotonic()))
    raw["rss_at_s"] = time.monotonic() - start["time"]
    sample = snapshot(net.lab.children)
    if scenario in ("idle", "loaded"):
        sample[ping.process.pid]["cpu_s"] = finish(ping, timeout=10)
        raw["ping_end_s"] = time.monotonic() - start["time"]
        if scenario == "loaded" and client.process.poll() is not None:
            raise RuntimeError("Load stopped before ping finished")
        metrics, raw["ping_ms"] = latency(ping.log.read_text())
    if scenario != "idle":
        sample[client.process.pid]["cpu_s"] = finish(client, DURATION + 15)
        sample[server.process.pid]["cpu_s"] = finish(server, 10)
    during = load_delta(start, counters())
    for pid, proc in snapshot(daemons).items():
        sample.setdefault(pid, proc)["cpu_s"] = proc["cpu_s"] - before.get(pid, {}).get("cpu_s", 0)
    processes = list(sample.values())
    raw["kernel_delta"] = {
        key: value - initial[key] for key, value in network_counters(net).items()
    }
    if scenario != "idle":
        events = [json.loads(line) for line in client.log.read_text().splitlines()]
        end = next(e["data"] for e in events if e["event"] == "end")
        raw["intervals"] = [e["data"]["sum"] for e in events if e["event"] == "interval"]
        raw["client_end"] = end
        raw["server_end"] = json.loads(server.log.read_text())["end"]
        validate_traffic(raw)
        delivered = end["sum_received"]["bytes"]
        metrics.update(throughput(end, payload))
    annotate_cpu(processes, delivered)
    return {
        "metrics": metrics,
        "processes": processes,
        "delivered_bytes": delivered,
        "raw": raw,
        "during": during,
    }
