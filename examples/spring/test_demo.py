"""Exercise the demo's input, configuration and completion checks without Docker."""

import csv
import io
import json
import signal
import tomllib
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from subprocess import CalledProcessError, CompletedProcess
from tempfile import TemporaryDirectory
from unittest.mock import patch

from cflow_steiner_decompose import verify_decomposition
from demo import (
    PROJECT,
    compose_file,
    dropped_packets,
    node_config,
    read_result,
    stripe_ids,
    transfer,
    wait_for_transfer,
    write_case,
)
from links import shape
from replay import local_network, slowdown, wait_for_load
from study import DATA


class DemoTests(unittest.TestCase):
    def test_compose_uses_two_local_images_and_postgres(self) -> None:
        net, _ = slowdown()
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            config = compose_file(folder, net, folder / "input.bin")
            services = json.loads(config.read_text())["services"]
        self.assertEqual(PROJECT, "spring-example")
        self.assertEqual(services["db"]["image"], "postgres:17")
        self.assertEqual(
            services["controller"]["image"], "spring-example-controller:local"
        )
        self.assertEqual(services["node1"]["image"], "spring-example-node:local")
        self.assertNotIn("sysctls", services["node1"])

    def test_worker_limits_leave_the_local_relay_feed_free(self) -> None:
        net, trees = local_network(1, 5)
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            write_case(folder, net, trees, "fec", 1, True, 0, 80)
            links = json.loads((folder / "case.json").read_text())["links_mbps"]
            self.assertEqual(len(links), 46)
            self.assertTrue(all(dst in net.workers for _, dst, _ in links))
            config = compose_file(folder, net, folder / "input.bin", node_limit=True)
            services = json.loads(config.read_text())["services"]
        for node in net.names:
            self.assertEqual(
                services[f"node{node}"]["sysctls"],
                {
                    "net.ipv4.tcp_wmem": "4096 16384 131072",
                    "net.ipv4.tcp_rmem": "4096 87380 131072",
                },
            )
        with patch("links.run") as run, patch("links.peer_address", side_effect=str):
            shape(1, links, True, 0)
            run.assert_not_called()
            shape(9, links, True, 0)
            self.assertTrue(run.called)
            self.assertFalse(any("incoming" in c.args[0] for c in run.call_args_list))
            run.reset_mock()
            shape(2, links, True, 0)
            commands = [c.args[0] for c in run.call_args_list]
            self.assertTrue(any("dev incoming parent 1:1" in cmd for cmd in commands))
            self.assertTrue(any("dev eth0 parent 1:1" in cmd for cmd in commands))

    def test_spring_uses_separate_lanes_and_no_pacing_weights(self) -> None:
        config = tomllib.loads(node_config(1, [5, 3], "fec", 4))
        self.assertEqual(config["feature"], "sequential")
        self.assertGreaterEqual(config["num_packet_processors"], 3)
        self.assertTrue(config["channel_backpressure"])
        self.assertEqual(config["channel_capacity"], 4)
        self.assertEqual(config["queue_capacity"], 4)
        runtime = config["lossless_runtime_config"]
        self.assertEqual(runtime["fec_default_tree_ids"], [0, 1])
        self.assertEqual(runtime["session_mode"], "fec")
        self.assertNotIn("fec_default_tree_weights", runtime)
        self.assertEqual(runtime["fec_default_symbols_per_block"], 16)
        self.assertEqual(runtime["default_block_size"], 128 * 1024)

    def test_cloudcast_assigns_whole_stripes_before_sending(self) -> None:
        config = tomllib.loads(node_config(2, [5, 3], "cloudcast", 1))
        runtime = config["lossless_runtime_config"]
        self.assertEqual(runtime["session_mode"], "cloudcast")
        self.assertEqual(runtime["cloudcast_stripe_tree_ids"], [0] * 10 + [1] * 6)
        self.assertEqual(stripe_ids([80, 80]), [0] * 8 + [1] * 8)

    def test_throughput_requires_every_receiver_and_matching_hashes(self) -> None:
        digest = "a" * 64
        logs = {
            1: f"SPRING SHA256 1 {digest}",
            2: f"receiver_mbps=4.9\nSPRING SHA256 2 {digest}",
            3: f"receiver_mbps=3.5\nSPRING SHA256 3 {digest}",
        }
        self.assertEqual(read_result(logs, 1, (2, 3)), 3.5)
        for bad in (
            "",
            "receiver_mbps=4",
            "SPRING SHA256 3 " + digest,
            "receiver_mbps=4\nSPRING SHA256 3 " + "b" * 64,
        ):
            with self.subTest(log=bad), self.assertRaises(ValueError):
                read_result({**logs, 3: bad}, 1, (2, 3))

    def test_replay_uses_archived_families_and_pruning_thresholds(self) -> None:
        with (DATA / "fig5-local.csv").open() as file:
            planned = {
                int(row["relays"]): float(row["planned_mbps"])
                for row in csv.DictReader(file)
                if row["panel"] == "a"
            }
        for relays, count in enumerate((24, 26, 36, 37, 38, 46, 52, 63, 62)):
            network, trees = local_network(relays, 5)
            self.assertEqual(len(network.workers), 7)
            self.assertEqual(len(network.names), 8 + relays)
            self.assertEqual(len(trees), count)
            self.assertTrue(
                verify_decomposition(
                    trees, network.capacities, 1, network.workers, planned[relays]
                )
            )
        with (DATA / "fig4-buffers.csv").open() as file:
            retained = {
                int(row["threshold_mbps"]): float(row["retained_pct"])
                for row in csv.DictReader(file)
            }
        _, full = local_network(3, 0)
        total = sum(t.weight for t in full)
        for threshold, count in zip((0, 1, 5, 10, 20, 30), (44, 42, 37, 31, 21, 14)):
            network, trees = local_network(3, threshold)
            self.assertEqual(len(trees), count)
            self.assertTrue(
                verify_decomposition(
                    trees,
                    network.capacities,
                    1,
                    network.workers,
                    total * retained[threshold] / 100,
                )
            )

    def test_slowdown_uses_two_disjoint_relay_feeds(self) -> None:
        network, trees = slowdown()
        self.assertEqual(network.workers, (4, 5))
        self.assertEqual([tree.weight for tree in trees], [80, 80])
        self.assertEqual(trees[0].edges, ((1, 2), (2, 4), (2, 5)))
        self.assertEqual(trees[1].edges, ((1, 3), (3, 4), (3, 5)))

    def test_no_drop_measurement_is_distinct_from_zero(self) -> None:
        net, trees = slowdown()
        with patch("demo.subprocess.run") as run:
            run.return_value.returncode = 0
            run.return_value.stdout = "[]"
            self.assertIsNone(dropped_packets([], net, trees, False))
            run.return_value.stdout = json.dumps(
                [{"root": True, "kind": "htb", "drops": 0}]
            )
            self.assertEqual(dropped_packets([], net, trees, False), 0)
            self.assertIsNone(dropped_packets([], *local_network(1, 5), True))
            run.side_effect = [run.return_value, CompletedProcess([], 0, "[]")]
            self.assertIsNone(dropped_packets([], net, trees, False))

    def test_missing_node_fails_before_the_transfer_timeout(self) -> None:
        net, _ = slowdown()
        with (
            TemporaryDirectory() as tmp,
            patch("demo.subprocess.check_output", return_value="node2"),
            patch("demo.time.sleep", side_effect=AssertionError),
            self.assertRaisesRegex(RuntimeError, "node2"),
        ):
            wait_for_transfer([], Path(tmp), net, None)

    def test_waits_for_low_load_then_prints_uptime(self) -> None:
        with (
            patch("replay.os.getloadavg", side_effect=[(10, 4, 4), (4, 5, 4)]),
            patch("replay.time.sleep") as sleep,
            patch("replay.subprocess.check_output", return_value="quiet") as uptime,
            patch("builtins.print") as output,
        ):
            wait_for_load(8)
            sleep.assert_called_once()
            uptime.assert_called_once_with(["uptime"], text=True)
            output.assert_called_with("quiet", flush=True)

    def test_interrupt_always_removes_the_compose_project(self) -> None:
        net, trees = slowdown()
        removed = []

        def compose(command: list[str], **_: object) -> CompletedProcess[str]:
            if "down" in command:
                # uv passes on Ctrl-C again while Compose removes the project.
                signal.raise_signal(signal.SIGINT)
                removed.append(command)
            return CompletedProcess(command, 0)

        handler = signal.getsignal(signal.SIGINT)
        with (
            TemporaryDirectory() as tmp,
            patch("demo.subprocess.check_output", return_value=b""),
            patch("demo.subprocess.run", side_effect=compose),
            patch("demo.wait_for_transfer", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            transfer(net, trees, Path(tmp) / "input.bin", "fec")
        self.assertIn("--volumes", removed[0])
        self.assertIs(signal.getsignal(signal.SIGINT), handler)

    def test_failed_cleanup_does_not_hide_the_transfer_error(self) -> None:
        net, trees = slowdown()
        with (
            TemporaryDirectory() as tmp,
            patch("demo.subprocess.check_output", return_value=b""),
            patch("demo.subprocess.run") as run,
            patch("demo.wait_for_transfer", side_effect=ValueError("bad checksum")),
            redirect_stderr(io.StringIO()) as errors,
        ):
            run.side_effect = [
                CompletedProcess([], 0),
                CalledProcessError(1, ["down"], stderr="volume busy"),
            ]
            with self.assertRaisesRegex(ValueError, "bad checksum"):
                transfer(net, trees, Path(tmp) / "input.bin", "fec")
            self.assertIn("volume busy", errors.getvalue())
