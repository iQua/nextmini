"""Linux counters for the benchmark window and its isolated processes."""

import hashlib
import json
import os
import platform
import select
import time
from pathlib import Path

from testbed.lab import run

TICKS = os.sysconf("SC_CLK_TCK")


def environment():
    commands = {
        "rust": "rustc -V",
        "python": "python3 -V",
        "nextmini": "nextmini --version",
        "postgres": "postgres --version",
        "headscale": "headscale version",
        "tailscale": "tailscale version",
        "tailscaled": "tailscaled --version",
        "wireguard_tools": "wg --version",
        "iperf3": "iperf3 -v",
        "ping": "ping -V",
        "ip": "ip -V",
        "tc": "tc -V",
        "ethtool": "ethtool --version",
    }
    versions = {key: run(*cmd.split()).splitlines()[0] for key, cmd in commands.items()}
    release = {}
    for name in ("controller", "nextmini", "cert-gen"):
        with (Path("/target/release") / name).open("rb") as binary:
            release[name] = hashlib.file_digest(binary, "sha256").hexdigest()
    return {
        "commit": os.environ["TESTBED_COMMIT"],
        "release_sha256": release,
        "versions": versions,
        "kernel": platform.release(),
        "cpu": {
            "machine": platform.machine(),
            "host_model": os.environ.get("TESTBED_HOST_CPU"),
            "cpuinfo": Path("/proc/cpuinfo").read_text().split("\n\n")[0],
            "cpu_count": os.cpu_count(),
            "affinity": sorted(os.sched_getaffinity(0)),
            "clock_ticks": TICKS,
        },
    }


def interfaces(net):
    devices = {}
    for name, host in (("src", net.hosts[0]), ("dst", net.hosts[1]), ("switch", net.lan)):
        for link in json.loads(host.run("ip", "-j", "link")):
            dev = link["ifname"]
            if dev != "lo":
                devices[f"{name}/{dev}"] = {
                    "mtu": link["mtu"],
                    "offloads": host.run("ethtool", "-k", dev).splitlines()[1:],
                }
    return devices


def network_counters(net):
    """Keep socket-buffer loss separate from link drops and TCP retransmits."""
    counts = {}
    for role, host in zip(("src", "dst"), net.hosts, strict=True):
        stats = host.run(
            "nstat",
            "-aszj",
            "UdpRcvbufErrors",
            "UdpSndbufErrors",
            "UdpInErrors",
            "UdpInDatagrams",
            "UdpOutDatagrams",
            "TcpRetransSegs",
            "IpInDiscards",
            "IpOutDiscards",
        )
        for key, count in json.loads(stats)["kernel"].items():
            counts[f"{role}/{key}"] = count
        for link in json.loads(host.run("ip", "-j", "-s", "link")):
            if link["ifname"] == "lo":
                continue
            for direction, values in link["stats64"].items():
                for metric in ("bytes", "packets", "dropped", "errors"):
                    counts[f"{role}/{link['ifname']}/{direction}/{metric}"] = values[metric]
    return counts


def counters():
    # /proc/stat covers the VM, cpu.stat covers only this test container.
    with Path("/proc/stat").open() as stats:
        cpu = [int(v) / TICKS for v in stats.readline().split()[1:9]]
    cgroup = dict(line.split() for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines())
    return {
        "time": time.monotonic(),
        "busy": sum(cpu[:3]) + sum(cpu[5:]),
        "user": cpu[0] + cpu[1],
        "own_user": int(cgroup["user_usec"]) / 1e6,
        "throttled": int(cgroup.get("nr_throttled", 0)),
    }


def load_delta(start, end):
    elapsed = end["time"] - start["time"]
    external = end["user"] - start["user"] - (end["own_user"] - start["own_user"])
    return {
        "seconds": elapsed,
        "busy_cores": (end["busy"] - start["busy"]) / elapsed,
        "external_user_cores": max(0.0, external / elapsed),
        "throttled": end["throttled"] - start["throttled"],
    }


def wait_for_quiet():
    start = counters()
    for i in range(600):
        time.sleep(1)  # Integrate actual CPU time instead of gating on a stale load average.
        end = counters()
        window = load_delta(start, end)
        if window["busy_cores"] < 1 and window["external_user_cores"] < 0.5:
            return {**window, "loadavg": os.getloadavg(), "busy_windows_skipped": i}
        if i % 30 == 0:
            print(f"Waiting for the VM to quiet down ({window['busy_cores']:.2f} busy cores)")
        start = end
    raise TimeoutError("No quiet one-second CPU window in ten minutes")


def snapshot(children):
    """Account for the Postgres workers as well as their parent and the overlay daemons."""
    pids = {}
    for child in children:
        child.running()
        pid = child.process.pid
        pids[pid] = child.name
        if child.name == "postgres":
            workers = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
            pids.update((int(worker), "postgres") for worker in workers)
    result = {}
    for pid, name in pids.items():
        proc = Path(f"/proc/{pid}")
        try:
            fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
            status = (proc / "status").read_text().splitlines()
        except FileNotFoundError:
            if name == "postgres":
                continue  # A transient backend exited between reads.
            raise
        rss = next(line.split()[1] for line in status if line.startswith("VmRSS:"))
        result[pid] = {
            "name": name,
            "pid": pid,
            "cpu_s": (int(fields[11]) + int(fields[12])) / TICKS,
            "rss_mib": int(rss) / 1024,
        }
    return result


def finish(child, timeout):
    """Reap a short-lived generator with its CPU time, even after exit."""
    proc = child.process
    fd = os.pidfd_open(proc.pid)
    try:
        if not select.select([fd], [], [], timeout)[0]:
            raise TimeoutError(f"{child.name} exceeded {timeout}s: {child.logs()}")
        _, status, usage = os.wait4(proc.pid, 0)
    finally:
        os.close(fd)
    proc.returncode = os.waitstatus_to_exitcode(status)
    if proc.returncode:
        raise RuntimeError(f"{child.name} exited {proc.returncode}: {child.logs()}")
    return usage.ru_utime + usage.ru_stime


def annotate_cpu(processes, delivered_bytes):
    for proc in processes:
        proc["cpu_s_per_gb"] = proc["cpu_s"] * 1e9 / delivered_bytes if delivered_bytes else None
