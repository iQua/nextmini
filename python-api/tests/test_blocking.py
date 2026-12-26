"""Tests for the installed wheel. No controller or TUN device is required."""

import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import tempfile
import unittest


def connect(config):
    import threading

    import nextmini_py

    # A background test runner can pass SIG_IGN to its children. Exercise the
    # same interrupt handler a foreground Python interpreter installs.
    signal.signal(signal.SIGINT, signal.default_int_handler)

    def worker():
        if sys.stdin.buffer.read(1):
            print("worker ran", flush=True)

    threading.Thread(target=worker, daemon=True).start()
    try:
        nextmini_py.Dataplane(config)
    except KeyboardInterrupt:
        print("interrupted", flush=True)


class BlockingTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        listener = self.enterContext(socket.create_server(("127.0.0.1", 0)))
        listener.settimeout(5)
        config = Path(directory, "config.toml")
        config.write_text(
            f'controller_addr = "ws://127.0.0.1:{listener.getsockname()[1]}"\n'
            'private_network_addr = "127.0.0.1"\n'
            'private_network_port = "0"\n'
        )
        child = subprocess.Popen(
            [sys.executable, __file__, "--connect", config],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env={**os.environ, "RUST_LOG": "off"},
        )
        self.child = self.enterContext(child)
        self.addCleanup(child.kill)
        # Hold the WebSocket handshake open so the constructor is actually waiting.
        connection, _ = listener.accept()
        self.addCleanup(connection.close)
        connection.settimeout(5)
        self.assertTrue(connection.recv(1024))

    def test_constructor_allows_another_python_thread_to_run(self):
        self.child.stdin.write(b"x")
        self.child.stdin.flush()
        self.assertTrue(select.select([self.child.stdout], [], [], 3)[0], "GIL held")
        self.assertEqual(self.child.stdout.readline(), b"worker ran\n")

    def test_constructor_responds_to_ctrl_c(self):
        self.child.send_signal(signal.SIGINT)
        output, _ = self.child.communicate(timeout=3)
        self.assertEqual(self.child.returncode, 0)
        self.assertEqual(output, b"interrupted\n")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--connect"]:
        connect(sys.argv[2])
    else:
        unittest.main()
