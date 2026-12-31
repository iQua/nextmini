"""Exercise the transfer handshake without Docker or the native extension."""

import hashlib
import json
import sys
import time
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

with patch.dict(sys.modules, nextmini_py=SimpleNamespace(PacketView=bytes)):
    import node
from demo import read_result


class TransferTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "example.bin"
        self.path.write_bytes(b"example")
        self.digest = hashlib.sha256(b"example").hexdigest()
        self.case = {
            "source": 1,
            "workers": [2, 3],
            "trees": [
                [0, [[1, 4], [4, 2], [4, 3]]],
                [1, [[1, 3], [3, 2]]],
            ],
            "block_size": 8192,
            "input": str(self.path),
            "output": str(self.path),
        }
        self.dp = Mock()
        self.inbox = self.dp.register_receiver_from_node.return_value
        self.inbox.recv.return_value.payload = json.dumps([7, self.digest]).encode()
        self.dp.group_is_ready.return_value = (7, "group", 1)

    def test_source_waits_for_workers_and_forwarders(self) -> None:
        self.dp.node_id = 1
        self.inbox.recv.return_value.payload = b"ready"
        with patch("builtins.print") as log:
            node.transfer(self.dp, self.case)
        log.assert_any_call("SPRING SEND", flush=True)
        log.assert_called_with(f"SPRING SHA256 1 {self.digest}", flush=True)
        self.dp.set_group_routes_multi.assert_called_once_with(
            7, [(0, [(1, 4), (4, 2), (4, 3)]), (1, [(1, 3), (3, 2)])]
        )
        peers = [c.args[0] for c in self.dp.register_receiver_from_node.call_args_list]
        self.assertCountEqual(peers, [2, 3, 4])
        self.assertEqual(self.inbox.recv.call_count, 3)
        self.dp.send_data_from_file.assert_called_once_with(
            7, "group", [2, 3], self.case["input"], block_size=8192
        )

    def test_source_does_not_start_if_a_relay_is_missing(self) -> None:
        self.dp.node_id = 1
        self.inbox.recv.return_value.payload = b"ready"
        relay = Mock()
        relay.recv.return_value = None
        self.dp.register_receiver_from_node.side_effect = lambda peer: (
            relay if peer == 4 else self.inbox
        )
        with (
            patch.object(node.time, "monotonic", side_effect=[0, 0, 121]),
            self.assertRaisesRegex(TimeoutError, r"\[4\]"),
        ):
            node.transfer(self.dp, self.case)
        self.dp.send_data_from_file.assert_not_called()

    def test_relay_waits_only_for_trees_it_forwards(self) -> None:
        self.dp.node_id = 4
        node.transfer(self.dp, self.case)
        args = self.dp.wait_for_group_routes.call_args
        self.assertEqual(args.kwargs["min_routes"], 1)
        self.dp.join_group.assert_not_called()
        self.dp.receive_data_to_file.assert_not_called()
        self.dp.send_to_node.assert_called_once_with(1, b"ready")

    def test_receiver_checks_file_even_when_session_succeeds(self) -> None:
        self.dp.node_id = 3
        self.path.write_bytes(b"damaged")
        with patch("builtins.print"), self.assertRaisesRegex(RuntimeError, "SHA-256"):
            node.transfer(self.dp, self.case)
        self.dp.join_group.assert_called_once_with(7)
        self.dp.wait_for_local_membership.assert_called_once()
        self.dp.receive_data_to_file.assert_called_once_with(7, 1, self.case["output"])

    def test_demo_reads_the_checksums_and_the_rate_that_nodes_print(self) -> None:
        def write_blocks(*_: object, **__: object) -> bool:
            with self.path.open("ab") as file:
                for block in (b"a" * 1000, b"b" * 2000):
                    file.write(block)
                    file.flush()
                    time.sleep(0.05)
            return True

        written = b"a" * 1000 + b"b" * 2000
        notice = json.dumps([7, hashlib.sha256(written).hexdigest()]).encode()
        logs = {}
        for i in (1, 2, 3):
            self.path.write_bytes(written if i == 1 else b"")
            self.dp.node_id = i
            self.dp.lossless_wait.side_effect = None if i == 1 else write_blocks
            self.inbox.recv.return_value.payload = b"ready" if i == 1 else notice
            with redirect_stdout(StringIO()) as out:
                node.transfer(self.dp, self.case)
            logs[i] = out.getvalue()
        self.assertIn("SPRING SEND", logs[1])
        # The second block of 2,000 bytes took at least 50 ms.
        self.assertGreater(read_result(logs, 1, (2, 3)), 0)
        self.assertLessEqual(read_result(logs, 1, (2, 3)), 0.32)

    def test_receiver_never_signals_ready_if_routes_are_missing(self) -> None:
        self.dp.node_id = 2
        self.dp.wait_for_group_routes.return_value = False
        with self.assertRaises(TimeoutError):
            node.transfer(self.dp, self.case)
        self.dp.send_to_node.assert_not_called()

    def test_receiver_never_certifies_a_partial_file(self) -> None:
        self.dp.node_id = 2
        self.dp.lossless_wait.return_value = False
        with patch("builtins.print") as log, self.assertRaises(RuntimeError):
            node.transfer(self.dp, self.case)
        log.assert_not_called()
