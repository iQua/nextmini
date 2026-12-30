"""Check the wide-area file handoff without starting a network."""

import json
import tomllib
import unittest
from ipaddress import IPv4Address
from pathlib import Path
from tempfile import TemporaryDirectory

from plan import read_network
from wan import prepare


class InventoryTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.inventory = self.folder / "inventory.toml"
        self.inventory.write_text(
            f'controller = "{IPv4Address(5)}"\n'
            f'[trainer]\nT = "{IPv4Address(1)}"\n'
            f'[worker]\nA = "{IPv4Address(2)}"\nB = "{IPv4Address(3)}"\n'
            f'[relay]\nR = "{IPv4Address(4)}"\n'
        )

    def test_probe_round_and_export_use_the_same_node_ids(self) -> None:
        prepare("probes", self.folder)
        probe = tomllib.loads((self.folder / "probe4.toml").read_text())
        self.assertEqual(probe["node_id"], 4)
        self.assertEqual(probe["private_network_addr"], str(IPv4Address(4)))
        self.assertNotIn("lossless_runtime_config", probe)
        sql = (self.folder / "probe.sql").read_text()
        self.assertIn("(1, 4)", sql)
        self.assertIn("(2, 3)", sql)
        self.assertNotIn("(4, 1)", sql)
        self.assertNotIn("(2, 4)", sql)
        (self.folder / "rates.csv").write_text(
            "1,2,5\n1,3,3\n1,4,4\n2,3,5\n3,2,3\n4,2,2\n4,3,4\n"
        )
        prepare("network", self.folder)
        network = read_network(self.folder / "network.json")
        self.assertEqual(network.names, {1: "T", 2: "A", 3: "B", 4: "R"})
        self.assertEqual(network.capacities[4, 3], 4)
        trees = [[0, [[1, 4], [4, 2], [4, 3]]]]
        (self.folder / "plan.json").write_text(json.dumps(trees))
        prepare("transfer", self.folder)
        case = json.loads((self.folder / "case.json").read_text())
        self.assertEqual(case["workers"], [2, 3])
        self.assertEqual(case["trees"], trees)
        node = tomllib.loads((self.folder / "node4.toml").read_text())
        self.assertEqual(node["controller_addr"], f"ws://{IPv4Address(5)}:3000")
        self.assertEqual(node["public_network_addr"], str(IPv4Address(4)))
        self.assertEqual(node["lossless_runtime_config"]["session_mode"], "fec")

    def test_missing_and_duplicate_measurements_are_rejected(self) -> None:
        for rows in ("1,2,5\n", "1,2,5\n1,2,6\n"):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                (self.folder / "rates.csv").write_text(rows)
                prepare("network", self.folder)
            self.assertFalse((self.folder / "network.json").exists())

    def test_fixed_comparisons_reuse_the_probed_network(self) -> None:
        with self.inventory.open("a") as file:
            file.write(f'S = "{IPv4Address(6)}"\n')
        (self.folder / "rates.csv").write_text(
            "1,2,5\n1,3,3\n1,4,4\n1,5,6\n2,3,5\n3,2,3\n4,2,2\n4,3,4\n5,2,1\n5,3,1\n"
        )
        prepare("network", self.folder)
        for method, mode, routes in (
            ("star", "plain", [[0, [[1, 2], [1, 3]]]]),
            ("single", "plain", [[0, [[1, 2], [2, 3]]]]),
            (
                "relay-star",
                "fec",
                [
                    [0, [[1, 4], [4, 2], [4, 3]]],
                    [1, [[1, 5], [5, 2], [5, 3]]],
                ],
            ),
        ):
            with self.subTest(method=method):
                prepare(method, self.folder)
                case = json.loads((self.folder / "case.json").read_text())
                self.assertEqual(case["trees"], routes)
                node = tomllib.loads((self.folder / "node1.toml").read_text())
                self.assertEqual(node["lossless_runtime_config"]["session_mode"], mode)
