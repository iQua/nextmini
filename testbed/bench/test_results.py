import json
import sys
from collections import Counter

import pytest

from testbed.bench import ADAPTERS, SCENARIOS, matrix, table
from testbed.bench.measure import latency, throughput
from testbed.bench.resources import annotate_cpu, load_delta


def test_every_pair_runs_in_five_interleaved_rounds():
    schedule = list(matrix(ADAPTERS, SCENARIOS, 5))
    pairs = {(a, s) for a in ADAPTERS for s in SCENARIOS}
    assert Counter((a, s) for _, a, s in schedule) == dict.fromkeys(pairs, 5)
    for repeat in range(5):
        arms = [(a, s) for r, a, s in schedule if r == repeat]
        assert len(arms) == len(pairs) and set(arms) == pairs
        for scenario in SCENARIOS:
            order = [a for a, s in arms if s == scenario]
            assert set(order) == set(ADAPTERS)
            if repeat:
                assert order != [a for r, a, s in schedule if r == repeat - 1 and s == scenario]
    with pytest.raises(ValueError):
        list(matrix(ADAPTERS, SCENARIOS, 4))


def test_udp_counts_delivered_datagrams_including_tail_loss():
    end = {
        "sum_sent": {"bytes": 120_000, "packets": 100, "seconds": 2.0},
        "sum_received": {"bytes": 108_000, "packets": 97, "lost_packets": 7, "seconds": 2.0},
    }
    metrics = throughput(end, 1200)
    assert metrics["rx_mbps"] == pytest.approx(0.432)
    assert metrics["rx_pps"] == 45
    assert metrics["loss_pct"] == pytest.approx(10)


def test_tcp_uses_receiver_bytes_and_duration():
    end = {"sum_sent": {"bytes": 4_000_000}, "sum_received": {"bytes": 3_000_000, "seconds": 2.0}}
    assert throughput(end, None)["rx_mbps"] == 12
    with pytest.raises(ValueError):
        throughput({"sum_received": {"bytes": 0, "seconds": 2}}, None)


def test_latency_is_nearest_rank_over_replies_and_reports_missing_probes():
    output = "\n".join(
        f"64 bytes from peer: icmp_seq={i} ttl=64 time={i / 10} ms" for i in range(100, 0, -1)
    )
    output += "\n101 packets transmitted, 100 received, 0.99% packet loss, time 1024ms"
    output += "\nrtt min/avg/max/mdev = 0.100/5.050/10.000/2.886 ms"
    metrics, samples = latency(output)
    assert len(samples) == 100
    assert metrics["p50_ms"] == 5 and metrics["p99_ms"] == 9.9
    assert metrics["ping_loss_pct"] == pytest.approx(100 / 101)
    with pytest.raises(ValueError):
        latency("1 packets transmitted, 0 received, 100% packet loss")


def test_process_cpu_per_decimal_gigabyte_excludes_idle():
    proc = {"cpu_s": 3}
    annotate_cpu([proc], 2_000_000_000)
    assert proc["cpu_s_per_gb"] == 1.5
    annotate_cpu([proc], 0)
    assert proc["cpu_s_per_gb"] is None


def test_load_gate_discounts_the_test_cgroup_but_detects_other_compiles():
    before = {"time": 2, "busy": 10, "user": 7, "own_user": 2, "throttled": 0}
    after = {"time": 4, "busy": 21, "user": 15, "own_user": 10, "throttled": 0}
    assert load_delta(before, after)["external_user_cores"] == 0
    after["user"] += 8
    assert load_delta(before, after)["external_user_cores"] == 4


def test_table_excludes_disturbed_attempts_and_reports_range():
    rows = [
        {
            "adapter": "direct",
            "scenario": "tcp1",
            "metrics": {"rx_mbps": value},
            "delivered_bytes": 1_000_000_000,
            "load": {"during": {"busy_cores": value, "seconds": 2}},
            "processes": [],
            "status": "disturbed" if value == 1000 else "ok",
        }
        for value in (1, 2, 5, 6, 9, 1000)
    ]
    summary = table([*rows, {"status": "failed", "error": "timeout"}])
    assert "5 [1..9]" in summary
    assert "whole VM 10 [2..18] -" in " ".join(summary.split())
    assert "1000" not in summary
    assert "1 failed, 1 disturbed" in summary


def test_table_includes_encryption_tunnel_mtu_and_kernel_cpu():
    trial = {
        "adapter": "wireguard",
        "scenario": "tcp8",
        "interfaces": {"src/wg0": {"mtu": 1420}},
        "metrics": {"rx_mbps": 3000},
        "delivered_bytes": 2_000_000_000,
        "load": {"during": {"busy_cores": 3.5, "seconds": 5}},
        "processes": [{"name": "iperf-client", "cpu_s_per_gb": 0.4, "rss_mib": 3}],
        "status": "ok",
    }
    summary = " ".join(table([trial]).split())
    assert "wireguard yes 1420" in summary
    assert "wireguard tcp8 1 whole VM 8.75 [8.75..8.75] -" in summary
    assert "iperf-client 0.4 [0.4..0.4] 3 [3..3]" in summary
    trial.update(scenario="idle", delivered_bytes=0, processes=[])
    assert "wireguard idle 1 whole VM - -" in " ".join(table([trial]).split())


def test_failed_arms_leave_json_continue_and_exit_nonzero(tmp_path, monkeypatch):
    from testbed.bench import __main__ as cli

    # Fail real adapter lookup before any hosts or traffic can start.
    monkeypatch.setattr(cli, "ADAPTERS", ("missing",))
    monkeypatch.setattr(sys, "argv", ["bench", "--output", str(tmp_path), "--scenario", "tcp1"])
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 1
    results = [json.loads(path.read_text()) for path in sorted(tmp_path.glob("*.json"))]
    assert [row["repeat"] for row in results] == [1, 2, 3, 4, 5]
    for row in results:
        assert row["status"] == "failed" and "missing" in row["error"]
        assert row["adapter"] == "missing" and row["scenario"] == "tcp1"
    (report,) = tmp_path.glob("*-table.txt")
    assert "5 failed, 0 disturbed" in report.read_text()


def test_generator_memory_uses_live_rss_not_forked_interpreter_peak():
    from testbed.bench.resources import finish, snapshot
    from testbed.lab import Lab

    with Lab() as lab:
        host = lab.host("probe")
        # wait4.ru_maxrss includes the Python process image inherited at fork.
        ballast = bytearray(32 * 1024 * 1024)
        child = host.start("probe", "ping", "-c2", "-i0.5", "127.0.0.1")
        child.wait_for(lambda: "bytes from" in child.logs(), "loopback response")
        record = snapshot([child])[child.process.pid]
        assert 0 < record["rss_mib"] < len(ballast) / 2**20
        assert finish(child, timeout=3) > 0


def test_kernel_counters_observe_datagrams_in_the_correct_namespaces():
    import socket

    from testbed.adapters import Direct
    from testbed.bench.resources import network_counters

    with Direct() as net:
        before = network_counters(net)
        with (
            net.hosts[0].bind(net.address(0), socket.SOCK_DGRAM) as src,
            net.hosts[1].bind(net.address(1), socket.SOCK_DGRAM) as dst,
        ):
            dst.settimeout(1)
            src.sendto(b"sample", dst.getsockname())
            assert dst.recv(32) == b"sample"
        after = network_counters(net)
        assert after["src/UdpOutDatagrams"] - before["src/UdpOutDatagrams"] == 1
        assert after["dst/UdpInDatagrams"] - before["dst/UdpInDatagrams"] == 1
        assert after["src/eth0/tx/bytes"] > before["src/eth0/tx/bytes"]
        assert after["dst/eth0/rx/bytes"] > before["dst/eth0/rx/bytes"]


def test_invalid_measurement_gets_rejected():
    from testbed.bench.measure import validate_traffic

    raw = {
        "client_end": {"sum_sent": {"seconds": 5}, "sum_received": {"bytes": 100}},
        "server_end": {"sum_received": {"bytes": 99}},
    }
    with pytest.raises(ValueError, match="receiver"):
        validate_traffic(raw)
    raw["server_end"]["sum_received"]["bytes"] = 100
    raw["ping_end_s"] = 5.2
    with pytest.raises(ValueError, match="load"):
        validate_traffic(raw)
