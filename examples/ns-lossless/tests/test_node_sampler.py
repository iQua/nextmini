from __future__ import annotations

import importlib.util
import pathlib
import sys
import tempfile
import unittest


TOOLS_DIR = pathlib.Path(__file__).parents[1] / "tools"
sys.path.insert(0, str(TOOLS_DIR))
SPEC = importlib.util.spec_from_file_location("node_sampler", TOOLS_DIR / "node_sampler.py")
assert SPEC is not None and SPEC.loader is not None
node_sampler = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(node_sampler)

SS_OUTPUT = """\
0      48612   172.16.8.10:8080 172.16.8.2:39298
\t cubic wscale:10,10 rto:248 bytes_sent:5707 bytes_acked:5708 bytes_received:4630430 segs_out:5766
2502976 0       172.16.8.10:8080 172.16.8.2:39300
\t bbr wscale:10,10 rto:242 bytes_received:401370603 segs_out:18295 rcv_space:5466288
"""


class NodeSamplerTests(unittest.TestCase):
    def test_parse_ss_reads_queues_and_cumulative_counters(self) -> None:
        sockets = node_sampler.parse_ss(SS_OUTPUT)
        self.assertEqual(
            sockets["172.16.8.10:8080>172.16.8.2:39298"],
            {"recvq": 0, "sendq": 48612, "bytes_acked": 5708, "bytes_received": 4630430},
        )
        self.assertEqual(
            sockets["172.16.8.10:8080>172.16.8.2:39300"],
            {"recvq": 2502976, "sendq": 0, "bytes_acked": 0, "bytes_received": 401370603},
        )

    def test_case_dir_is_the_one_of_the_running_matrix_case(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.assertIsNone(node_sampler.find_case_dir(directory, "tbp_a"))
            for run_id in ("tbp_a", "tbp_b"):
                (pathlib.Path(directory) / run_id / ".case.x1" / "custom-fec").mkdir(parents=True)
            self.assertEqual(
                pathlib.Path(node_sampler.find_case_dir(directory, "tbp_a")),
                pathlib.Path(directory) / "tbp_a" / ".case.x1" / "custom-fec",
            )

    def test_cpu_shares_split_busy_softirq_system_user(self) -> None:
        # user nice system idle iowait irq softirq steal
        before = [100, 0, 100, 700, 0, 0, 100, 0]
        after = [130, 0, 120, 720, 0, 0, 130, 0]
        self.assertEqual(
            node_sampler.cpu_shares(before, after),
            {"busy": 80.0, "soft": 30.0, "sys": 20.0, "user": 30.0},
        )

    def test_summary_reports_fan_out_as_egress_over_ingress(self) -> None:
        def sample(acked: int, received: int, recvq: int) -> dict:
            return {
                "nodes": {
                    "9": {
                        "cpu": {"24": {"busy": 90.0, "soft": 50.0, "sys": 10.0, "user": 30.0}},
                        "threads": [["tokio-rt-worker", 7, 60.0]],
                        "sockets": {
                            "in": {"recvq": recvq, "sendq": 0, "bytes_acked": 0,
                                   "bytes_received": received},
                            "out": {"recvq": 0, "sendq": 10, "bytes_acked": acked,
                                    "bytes_received": 0},
                        },
                    }
                }
            }

        summary = node_sampler.summarize(
            [sample(0, 0, 100), sample(1200, 1000, 300)], [9]
        )["node9"]
        self.assertEqual(summary["egress_bytes"], 1200)
        self.assertEqual(summary["ingress_bytes"], 1000)
        self.assertEqual(summary["egress_over_ingress"], 1.2)
        self.assertEqual(summary["sockets"]["in"]["recvq_mean"], 200)
        self.assertEqual(summary["group_busy_mean"], 90.0)


if __name__ == "__main__":
    unittest.main()
