"""Exercise the real namespace manager in a privileged Linux test container.

Run with Python 3.13+, iproute2, iptables and ping installed and NEXTMINI_BIN set.
Each case unshares its network before changing any links, routes or settings.
No controller, PostgreSQL or external connectivity is needed.
"""

import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import unittest


def command(*args):
    return subprocess.check_output(args, text=True, timeout=5)


def links():
    return {link["ifname"]: link["ifindex"] for link in json.loads(command("ip", "-j", "link"))}


def children(pid):
    return [int(child) for child in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()]


class Namespace(unittest.TestCase):
    def setUp(self):
        os.unshare(os.CLONE_NEWNET)
        command("ip", "link", "set", "lo", "up")
        self.directory = self.enterContext(tempfile.TemporaryDirectory())

    def start(self, *, reserve_veth=None, nohup=False, tools=os.environ["PATH"], **options):
        with socket.socket() as sock:
            sock.bind(("", 0))
            port = sock.getsockname()[1]
        config = dict(n_nodes=2, num_packet_processors=1, enable_local_interface=False,
                      controller_addr=f"127.0.0.1:{port}", interval_between_spawn=0,
                      child_start_delay_ms=0, carrier_poll_interval_ms=10)
        config.update(options)
        path = Path(self.directory) / "config.toml"
        path.write_text("".join(f"{key} = {json.dumps(value)}\n" for key, value in config.items()))
        args = [shutil.which(os.environ["NEXTMINI_BIN"]), "--config-path", str(path)]
        if nohup:
            args.insert(0, "nohup")
        if reserve_veth:
            # exec keeps the PID used by the manager to name this run.
            args = ["sh", "-ec",
                    'ip link add "nm$(printf %x $$)-$0" type dummy; exec "$@"',
                    reserve_veth, *args]
        process = subprocess.Popen(
            args,
            env=dict(os.environ, RUST_LOG="info", PATH=tools), start_new_session=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        self.addCleanup(self.stop, process)
        return process

    @staticmethod
    def stop(process):
        # Also bound failed cases where a bug left a child holding the output pipe.
        if process.poll() is not None and process.stdout.closed:
            return
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.communicate(timeout=5)

    def wait_for(self, process, message=b"established carrier", count=2):
        deadline = time.monotonic() + 10
        output = b""
        while output.count(message) < count:
            remaining = max(0, deadline - time.monotonic())
            if not select.select([process.stdout], [], [], remaining)[0]:
                self.fail(f"Missing {message!r} in {output[-1000:]!r}")
            data = os.read(process.stdout.fileno(), 8192)
            if not data:
                self.fail(f"Early exit before {message!r}: {output[-1000:]!r}")
            output += data

    def finish(self, process, sig=None, *, failure=None):
        if sig:
            process.send_signal(sig)
        # EOF requires every descendant, including an orphan after SIGKILL, to exit.
        try:
            output, _ = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            self.fail("Namespace processes still running")
        if failure:
            self.assertGreater(process.returncode, 0, "Startup failure must report an error")
            self.assertIn(failure, output)
        else:
            expected = -signal.SIGKILL if sig == signal.SIGKILL else 0
            self.assertEqual(process.returncode, expected, output[-1000:])

    def shutdown(self, sig):
        before = links()
        process = self.start()
        self.wait_for(process)
        self.finish(process, sig)
        self.assertEqual(links(), before)

    def test_sigterm_stops_children_and_removes_links(self):
        self.shutdown(signal.SIGTERM)

    def test_ctrl_c_stops_children_and_removes_links(self):
        self.shutdown(signal.SIGINT)

    def test_foreground_interrupt_reaps_the_entire_group(self):
        before = links()
        process = self.start()
        self.wait_for(process)
        os.killpg(process.pid, signal.SIGINT)
        self.finish(process)
        self.assertEqual(links(), before)

    def test_hangup_stops_children_and_removes_links(self):
        self.shutdown(signal.SIGHUP)

    def test_nohup_preserves_nodes_on_group_hangup(self):
        before = links()
        process = self.start(nohup=True)
        self.wait_for(process)
        running = links()
        os.killpg(process.pid, signal.SIGHUP)
        with self.assertRaises(subprocess.TimeoutExpired):
            process.wait(timeout=1)
        self.assertEqual(links(), running)
        self.finish(process, signal.SIGTERM)
        self.assertEqual(links(), before)

    def test_sigkill_stops_children_and_removes_links(self):
        self.shutdown(signal.SIGKILL)

    def test_interrupt_during_first_handshake_cleans_up(self):
        before = links()
        process = self.start(child_start_delay_ms=60000)
        self.wait_for(process, b"Child process started", 1)
        self.finish(process, signal.SIGINT)
        self.assertEqual(links(), before)

    def test_a_node_that_dies_during_startup_is_reported_at_once(self):
        before = links()
        process = self.start(interval_between_spawn=60000)
        self.wait_for(process, count=1)
        node, = children(children(process.pid)[0])
        os.kill(node, signal.SIGKILL)
        self.wait_for(process, b"node 1 exited on signal SIGKILL", 1)
        self.finish(process, signal.SIGINT)
        self.assertEqual(links(), before)

    def test_kill_between_nodes_cleans_up(self):
        before = links()
        process = self.start(interval_between_spawn=60000)
        self.wait_for(process, count=1)
        self.finish(process, signal.SIGKILL)
        self.assertEqual(links(), before)

    def test_existing_bridge_is_refused_and_untouched(self):
        command("ip", "link", "add", "br-lab", "type", "bridge")
        command("ip", "addr", "add", "192.0.2.1/24", "dev", "br-lab")
        before = links()
        address = command("ip", "-4", "addr", "show", "br-lab")
        self.finish(self.start(bridge_name="br-lab"), failure=b"br-lab")
        self.assertEqual(links(), before)
        self.assertEqual(command("ip", "-4", "addr", "show", "br-lab"), address)

    def test_veth_collision_aborts_without_deleting_the_conflict(self):
        original = set(links())
        process = self.start(reserve_veth="0a")
        self.finish(process, failure=f"nm{process.pid:x}-0a".encode())
        self.assertEqual(set(links()), original | {f"nm{process.pid:x}-0a"})

    def test_peer_collision_unwinds_the_first_node_only(self):
        original = set(links())
        process = self.start(reserve_veth="1b")
        self.wait_for(process, count=1)
        self.finish(process, failure=f"nm{process.pid:x}-1a".encode())
        self.assertEqual(set(links()), original | {f"nm{process.pid:x}-1b"})

    def test_traffic_control_can_identify_its_own_veths(self):
        process = self.start()
        self.wait_for(process)
        for idx in range(2):
            name = f"nm{process.pid:x}-{idx}a"
            link, = json.loads(command("ip", "-j", "link", "show", "dev", name))
            self.assertEqual(link["ifalias"], f"nextmini:{process.pid}")
        self.finish(process, signal.SIGTERM)

    def test_replacement_bridge_is_left_alone(self):
        process = self.start(bridge_name="br-lab")
        self.wait_for(process)
        command("ip", "link", "del", "br-lab")
        command("ip", "link", "add", "br-lab", "type", "bridge")
        replacement = links()["br-lab"]
        self.finish(process, signal.SIGINT)
        self.assertEqual(links()["br-lab"], replacement)

    def test_replacement_veth_name_is_left_alone(self):
        process = self.start()
        self.wait_for(process)
        name = f"nm{process.pid:x}-0a"
        command("ip", "link", "del", name)
        command("ip", "link", "add", name, "type", "dummy")
        replacement = links()[name]
        self.finish(process, signal.SIGTERM)
        self.assertEqual(links()[name], replacement)

    def test_old_veth_names_are_never_reclaimed(self):
        command("ip", "link", "add", "veth0a", "type", "veth", "peer", "name", "veth0b")
        before = links()
        process = self.start()
        self.wait_for(process)
        self.finish(process, signal.SIGINT)
        self.assertEqual(links(), before)

    def test_concurrent_runs_have_distinct_links(self):
        before = links()
        first = self.start()
        self.wait_for(first)
        with_first = links()
        second = self.start(bridge_ip="172.20.0.1")
        self.wait_for(second)
        self.assertEqual(len(links()) - len(with_first), 3)
        self.finish(second, signal.SIGTERM)
        self.assertEqual(links(), with_first)
        self.finish(first, signal.SIGTERM)
        self.assertEqual(links(), before)

    def test_failed_handshake_unwinds_instead_of_skipping_node(self):
        before = links()
        self.finish(self.start(handshake_timeout_ms=0), failure=b"handshake")
        self.assertEqual(links(), before)

    def test_failed_second_node_restores_forwarding(self):
        forwarding = Path("/proc/sys/net/ipv4/ip_forward")
        forwarding.write_text("0")
        process = self.start(reserve_veth="1a", auto_enable_ip_forward=True)
        self.wait_for(process, count=1)
        self.finish(process, failure=f"nm{process.pid:x}-1a".encode())
        self.assertEqual(forwarding.read_text().strip(), "0")

    def test_missing_command_is_named(self):
        tools = Path(self.directory) / "bin"
        tools.mkdir()
        for name in ("ip", "iptables"):
            self.finish(self.start(tools=str(tools), auto_add_forward_rules=True),
                        failure=f"Cannot run {name}: No such file".encode())
            (tools / name).symlink_to(shutil.which(name))

    def test_nat_still_requires_a_default_route(self):
        process = self.start(auto_add_forward_rules=True, auto_add_nat=True)
        self.finish(process, failure=b"No default IPv4")

    def test_shutdown_restores_forwarding_and_preserves_existing_rules(self):
        command("ip", "link", "add", "uplink", "type", "dummy")
        command("ip", "link", "set", "uplink", "up")
        command("ip", "route", "add", "default", "dev", "uplink")
        forwarding = Path("/proc/sys/net/ipv4/ip_forward")
        forwarding.write_text("0")
        command("iptables", "-A", "FORWARD", "-i", "br-lab", "-o", "uplink", "-j", "ACCEPT")
        original = command("iptables", "-S", "FORWARD")
        nat = command("iptables", "-t", "nat", "-S", "POSTROUTING")
        process = self.start(bridge_name="br-lab", auto_enable_ip_forward=True,
                             auto_add_forward_rules=True, auto_add_nat=True)
        self.wait_for(process)
        self.assertEqual(forwarding.read_text().strip(), "1")
        self.assertNotEqual(command("iptables", "-S", "FORWARD"), original)
        self.assertNotEqual(command("iptables", "-t", "nat", "-S", "POSTROUTING"), nat)
        self.finish(process, signal.SIGKILL)
        self.assertEqual(forwarding.read_text().strip(), "0")
        self.assertEqual(command("iptables", "-S", "FORWARD"), original)
        self.assertEqual(command("iptables", "-t", "nat", "-S", "POSTROUTING"), nat)

    def test_nodes_on_two_bridges_reach_each_other_with_a_drop_policy(self):
        command("iptables", "-P", "FORWARD", "DROP")
        original = command("iptables", "-S", "FORWARD")
        process = self.start(auto_enable_ip_forward=True, auto_add_forward_rules=True,
                             interval_between_spawn=2000)
        self.wait_for(process, count=1)
        supervisor, = children(process.pid)
        os.kill(supervisor, signal.SIGSTOP)
        # A bridge has 1,023 ports, one of them for the first node. The full bridge sends the second node to the next one.
        subprocess.run(["ip", "-batch", "-"], check=True, timeout=30, text=True, input="".join(
            f"link add port{i} master nm{process.pid:x}-br0 type dummy\n" for i in range(1022)))
        os.kill(supervisor, signal.SIGCONT)
        self.wait_for(process, count=1)
        self.assertIn(f"nm{process.pid:x}-br1", links())
        first, second = children(supervisor)
        for node, peer in ((first, "172.16.12.2"), (second, "172.16.8.2")):
            command("nsenter", "-t", str(node), "-n", "ping", "-c", "1", "-W", "2", peer)
        self.finish(process, signal.SIGTERM)
        self.assertEqual(command("iptables", "-S", "FORWARD"), original)


if __name__ == "__main__":
    unittest.main(verbosity=2)
