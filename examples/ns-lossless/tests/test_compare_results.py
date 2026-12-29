from __future__ import annotations

import importlib.util
import pathlib
import sys
import tempfile
import unittest


TOOLS_DIR = pathlib.Path(__file__).parents[1] / "tools"
sys.path.insert(0, str(TOOLS_DIR))
SPEC = importlib.util.spec_from_file_location(
    "compare_results", TOOLS_DIR / "compare_results.py"
)
assert SPEC is not None and SPEC.loader is not None
compare_results = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(compare_results)


def complementary_solution() -> dict:
    return {
        "T_opt": 0.2,
        "scenario": {
            "source": 1,
            "receivers": [4, 5],
            "edges": [
                {"src": 1, "dst": 2, "bw": 2.0},
                {"src": 2, "dst": 4, "bw": 1.0},
                {"src": 2, "dst": 5, "bw": 0.1},
                {"src": 1, "dst": 3, "bw": 2.0},
                {"src": 3, "dst": 4, "bw": 0.1},
                {"src": 3, "dst": 5, "bw": 1.0},
            ],
        },
        "trees": [
            {"tree_id": 0, "edges": [[1, 2], [2, 4], [2, 5]]},
            {"tree_id": 1, "edges": [[1, 3], [3, 4], [3, 5]]},
        ],
    }


class CompareResultsTests(unittest.TestCase):
    def test_metrics_and_per_tree_summaries_are_reported(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for receiver in (4, 5):
                (root / f"receiver-{receiver}.metrics").write_text(
                    f"role=receiver\nnode_id={receiver}\npayload_bytes=125000\n"
                    "duration_seconds=1.000000000\nthroughput_gbps=0.001000000\n",
                    encoding="utf-8",
                )
            log = root / "dataplane.log"
            log.write_text(
                "admitted_packets=7 stall_entries=2\n"
                "INFO Lossless transfer tree node_id=1 transfer=53 tree=2 records=17 "
                "extra_symbols=3 seconds_without_room=0.125\n"
                "INFO Lossless transfer tree node_id=1 transfer=53 tree=4 records=9 "
                "extra_symbols=0 seconds_without_room=1.3e-5\n"
                "INFO Lossless transfer tree \x1b[2mnode_id\x1b[0m=1 transfer=54 tree=2 records=2 "
                "extra_symbols=0 seconds_without_room=0.0\n"
                "INFO Lossless transfer tree node_id=1 transfer=54 tree=7 records=\n",
                encoding="utf-8",
            )

            report = compare_results.compare(complementary_solution(), root, [log])

        self.assertAlmostEqual(report["min_receiver_achieved_mbit"], 1.0)
        self.assertAlmostEqual(report["pi_star_mbit"], 0.2)
        self.assertAlmostEqual(report["achieved_to_pi_star"], 5.0)
        self.assertEqual(
            report["log_counters"]["trees"],
            [
                dict(
                    node_id=1,
                    transfer=53,
                    tree=2,
                    records=17,
                    extra_symbols=3,
                    seconds_without_room=0.125,
                ),
                dict(
                    node_id=1,
                    transfer=53,
                    tree=4,
                    records=9,
                    extra_symbols=0,
                    seconds_without_room=1.3e-5,
                ),
                dict(
                    node_id=1,
                    transfer=54,
                    tree=2,
                    records=2,
                    extra_symbols=0,
                    seconds_without_room=0.0,
                ),
            ],
        )
        self.assertEqual(
            compare_results.collect_log_counters([]), {"files": [], "trees": []}
        )


if __name__ == "__main__":
    unittest.main()
