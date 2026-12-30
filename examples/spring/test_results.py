"""Check the published numbers directly from the measurement tables."""

import json
import unittest
from statistics import mean, median, stdev

from plot import DATA, extra_percent, rates, read, values


def rounded_stats(samples: list[float]) -> tuple[int, int]:
    return round(mean(samples)), round(stdev(samples))


class PaperResults(unittest.TestCase):
    def test_planner(self) -> None:
        rows = read("fig3-planner.csv")
        overlays = json.loads((DATA / "overlays.json").read_text())
        families = ["source_side_egress_relays", "receiver_forwarding", "both"]
        self.assertEqual(len(rows), 200)
        self.assertEqual(len(overlays), 50)
        self.assertEqual(
            {(o["workers"], o["pair"]) for o in overlays},
            {(n, i) for n in range(4, 13, 2) for i in range(1, 11)},
        )
        for overlay in overlays:
            n = overlay["workers"]
            links = {(s, d): rate for s, d, rate in overlay["links"]}
            self.assertEqual(len(links), n * (n + 4) + 4)
            for (_, dst), rate in links.items():
                if dst <= n + 1:
                    self.assertTrue(20 <= rate <= 1000)
            for relay in range(n + 2, n + 6):
                outgoing = sum(links[relay, d] for d in range(2, n + 2))
                self.assertAlmostEqual(links[1, relay], outgoing)
            pair = [
                r
                for r in rows
                if int(r["workers"]) == n and int(r["pair"]) == overlay["pair"]
            ]
            self.assertCountEqual(
                [r["family"] for r in pair], ["source_only", *families]
            )
            self.assertEqual(values(pair, "trees", family="source_only"), [1])
            self.assertEqual(
                values(pair, "rho_cf_mbps", family="source_only"),
                [min(links[1, d] for d in range(2, n + 2))],
            )
        for row in rows:
            self.assertEqual(row["realized"], "True")
            self.assertEqual(row["optimal"], "True")
            target = float(row["rho_cf_mbps"])
            self.assertLess(abs(float(row["rho_pack_mbps"]) - target) / target, 1e-14)

        def result(family: str, field: str, workers: int = 12) -> float:
            return median(values(rows, field, family=family, workers=workers))

        self.assertEqual(round(result("source_only", "rho_cf_mbps")), 52)
        self.assertEqual(
            round(result("receiver_forwarding", "rho_cf_mbps") / 1000, 2), 2.19
        )
        self.assertEqual(round(result("both", "rho_cf_mbps") / 1000, 2), 3.07)
        self.assertEqual(round(result("both", "solve_s"), 2), 7.32)
        times = [result(f, "solve_s", n) for n in range(4, 13, 2) for f in families]
        self.assertEqual(max(times), result("both", "solve_s"))
        self.assertEqual(
            [round(result(f, "solve_s", 4), 2) for f in families], [0.03, 0.02, 0.09]
        )

    def test_buffers(self) -> None:
        rows = read("fig4-buffers.csv")
        self.assertEqual(len(rows), 162)
        speeds = {}
        for cutoff, count in {0: 44, 1: 42, 5: 37, 10: 31, 20: 21, 30: 14}.items():
            self.assertEqual(set(values(rows, "trees", threshold_mbps=cutoff)), {count})
            for c in (1, 2, 4, 8, 16, 32, 64, 128, 256):
                settings = {"threshold_mbps": cutoff, "buffer_symbols": c}
                samples = rates(rows, **settings)
                self.assertEqual(len(samples), 3)
                speeds[cutoff, c] = mean(samples)
                self.assertEqual(len(values(rows, "extra_symbols", **settings)), 1)
        self.assertEqual(max(speeds.values()), speeds[5, 1])

        full = rates(rows, threshold_mbps=0, buffer_symbols=1)
        pruned = [r for r in rows if r["threshold_mbps"] == "5"]
        self.assertEqual(rounded_stats(full), (741, 4))
        self.assertEqual(rounded_stats(rates(pruned, buffer_symbols=1)), (763, 3))
        self.assertEqual(round(mean(rates(pruned, buffer_symbols=256))), 594)
        self.assertEqual({round(x, 1) for x in values(pruned, "retained_pct")}, {98.3})
        for c, percent in [(1, 3.1), (256, 110.4)]:
            [extras] = values(pruned, "extra_symbols", buffer_symbols=c)
            self.assertEqual(round(extra_percent(extras), 1), percent)

    def test_local_delivery(self) -> None:
        rows = read("fig5-local.csv")
        self.assertEqual(len(rows), 51)
        relay_rates = []
        for k in range(9):
            samples = rates(rows, panel="a", relays=k)
            self.assertEqual(len(samples), 3)
            relay_rates.append(round(mean(samples)))
        self.assertEqual([relay_rates[k] for k in (0, 4, 6)], [545, 839, 876])
        self.assertEqual((min(relay_rates[6:]), max(relay_rates[6:])), (874, 876))
        self.assertEqual(
            {round(x / 1000, 2) for x in values(rows, "planned_mbps", relays=8)}, {1.62}
        )
        for slow, gain in [(60, 1.14), (40, 1.42), (20, 2.28), (10, 4.07)]:
            spring = rates(rows, panel="b", slow_mbps=slow, method="Spring")
            fixed = rates(rows, panel="b", slow_mbps=slow, method="Fixed stripes")
            self.assertEqual((len(spring), len(fixed)), (3, 3))
            self.assertEqual(round(mean(spring) / mean(fixed), 2), gain)
            [extras] = values(rows, "extra_symbols", slow_mbps=slow, method="Spring")
            self.assertLess(extra_percent(extras), 0.7)
            if slow == 10:
                self.assertEqual(round(mean(spring), 1), 91.4)
                self.assertEqual(round(mean(fixed), 1), 22.5)
        # Separate audits covered both methods at the lowest link speed.
        self.assertEqual(values(rows, "audit_max_drops"), [0, 0])
        for method in ("Spring", "Fixed stripes"):
            drops = values(rows, "audit_max_drops", slow_mbps=10, method=method)
            self.assertEqual(drops, [0])

    def test_wan_settings(self) -> None:
        rows = read("fig6-wan-settings.csv")
        self.assertEqual(len(rows), 75)
        thresholds = {}
        for cutoff in (0, 1, 10, 20, 30, 40, 50, 60, 70, 80):
            samples = rates(rows, panel="a", threshold_mbps=cutoff, relays=2)
            self.assertEqual(len(samples), 5)
            thresholds[cutoff] = mean(samples)
        self.assertEqual(max(thresholds.values()), thresholds[50])
        for cutoff, bounds, expected in [
            (0, (31, 33), (762, 61)),
            (50, (8, 15), (1196, 151)),
            (80, (3, 7), (987, 140)),
        ]:
            trees = values(rows, "trees", panel="a", threshold_mbps=cutoff)
            self.assertEqual((min(trees), max(trees)), bounds)
            samples = rates(rows, panel="a", threshold_mbps=cutoff)
            self.assertEqual(rounded_stats(samples), expected)

        plans = []
        relays = {}
        for k in (0, 2, 3, 4, 5):
            samples = rates(rows, panel="b", relays=k, threshold_mbps=50)
            self.assertEqual(len(samples), 5)
            relays[k] = mean(samples)
            plans.append(mean(values(rows, "unpruned_mbps", panel="b", relays=k)))
        self.assertEqual(max(relays.values()), relays[2])
        self.assertEqual(plans, sorted(plans))
        for k, stats in [(0, (1173, 178)), (2, (1420, 115)), (5, (1245, 116))]:
            self.assertEqual(rounded_stats(rates(rows, panel="b", relays=k)), stats)

    def test_wan_delivery(self) -> None:
        rows = read("fig7-wan-delivery.csv")
        self.assertEqual(len(rows), 40)
        topology = [r for r in rows if r["panel"] == "a"]
        controlled = [r for r in rows if r["panel"] == "b" and r["object"] == "3 GiB"]
        policy = [r for r in rows if r["object"] == "Qwen3-8B"]
        fixed = []
        for method in ("Direct star", "Relay star", "Single tree"):
            samples = rates(topology, method=method)
            self.assertEqual(len(samples), 5)
            fixed.append(mean(samples))
        self.assertEqual((round(min(fixed)), round(max(fixed))), (175, 348))
        spring = rates(topology, method="Spring")
        self.assertEqual(len(spring), 5)
        self.assertEqual(rounded_stats(spring), (1488, 54))
        self.assertEqual(set(values(topology, "trees", method="Spring")), {14})
        self.assertEqual(round(mean(spring) / max(fixed), 1), 4.3)

        for campaign in (controlled, policy):
            for method in ("Spring", "Cloudcast"):
                self.assertEqual(len(rates(campaign, method=method)), 5)
        spring = rates(controlled, method="Spring")
        cloudcast = rates(controlled, method="Cloudcast")
        self.assertEqual(rounded_stats(spring), (1310, 156))
        self.assertEqual(rounded_stats(cloudcast), (416, 83))
        self.assertEqual(round(mean(spring) / mean(cloudcast), 1), 3.1)
        self.assertEqual(set(values(controlled, "stripes", method="Cloudcast")), {16})
        trees = values(controlled, "trees", method="Cloudcast")
        self.assertEqual((min(trees), max(trees)), (10, 13))

        for row in policy:
            size = int(row["payload_bytes"])
            self.assertEqual(round(size / 1e9, 2), 16.39)
            rate = size * 8 / float(row["delivery_s"]) / 1e6
            self.assertAlmostEqual(rate, float(row["throughput_mbps"]))
        for method, stats, seconds in [
            ("Spring", (1212, 217), 110.9),
            ("Cloudcast", (431, 85), 313.3),
        ]:
            self.assertEqual(rounded_stats(rates(policy, method=method)), stats)
            durations = values(policy, "delivery_s", method=method)
            self.assertEqual(round(mean(durations), 1), seconds)
