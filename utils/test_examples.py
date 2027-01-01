"""Offline safety checks. Run with python3 -m unittest utils.test_examples."""

import os
import re
import shutil
import subprocess
import unittest
from pathlib import Path

from utils import docs_links

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"
PAGES = sorted((ROOT / "docs/content/docs").rglob("*.md*"))
# This page removes a bridge that a killed run left behind, by its exact name.
AFTER_A_KILLED_RUN = ROOT / "docs/content/docs/run/stop-and-clean-up.mdx"


def has_compose():
    return bool(shutil.which("docker")) and not subprocess.run(
        ["docker", "compose", "version"], capture_output=True
    ).returncode


class ExampleSafety(unittest.TestCase):
    def test_examples_do_not_ship_ssh_credentials(self):
        for directory in EXAMPLES.rglob("ssh"):
            with self.subTest(example=directory.parent.name):
                for key in directory.glob("id_*"):
                    self.assertFalse(key.read_bytes().startswith((b"-----BEGIN ", b"ssh-")))
                self.assertFalse((directory / "authorized_keys").exists())

    def test_published_ports_are_on_loopback_except_for_nodes_on_other_machines(self):
        # Whoever reaches the controller can join as a node.
        allowed = {("public-network/controller-docker-compose.yml", "3000:3000")}
        found = set()
        for path in EXAMPLES.rglob("*.yml"):
            for port in re.findall(r"^\s*- [\"']?([\d.:]*\d+:\d+)[\"']?\s*(?:#.*)?$", path.read_text(), re.M):
                if not port.startswith("127.0.0.1:"):
                    found.add((str(path.relative_to(EXAMPLES)), port))
        self.assertEqual(found, allowed)

    @unittest.skipUnless(has_compose(), "Docker Compose reads the files")
    def test_compose_files_are_valid(self):
        files = subprocess.check_output(
            ["git", "ls-files", "*compose*.yml"], cwd=ROOT, text=True
        ).split()
        environment = os.environ | {"CONTROLLER_IP": "192.0.2.1"}
        for name in files:
            with self.subTest(file=name):
                result = subprocess.run(
                    ["docker", "compose", "-f", name, "config", "--quiet"],
                    cwd=ROOT, env=environment, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_every_example_has_a_page_and_pages_name_only_examples_that_exist(self):
        files = subprocess.check_output(["git", "ls-files", "examples"], cwd=ROOT, text=True)
        folders = {name.split("/")[1] for name in files.split()}
        text = "\n".join(page.read_text() for page in PAGES)
        self.assertEqual(folders, set(re.findall(r"(?<!docs/)\bexamples/([\w-]+)", text)))

    def test_links_of_the_documentation_lead_somewhere(self):
        self.assertEqual(docs_links.problems(), [])

    def test_cleanup_does_not_target_host_resources_by_pattern(self):
        # Do not run cleanup commands, even on a test host.
        unsafe = re.compile(
            r"docker (?:system|image|volume|container|network) prune\b"
            r"|docker rm .*\$\(docker ps\b"
            r"|docker rm -f \"\$name\""
            r"|ip link (?:del|delete)\b"
        )
        for path in (*PAGES, *EXAMPLES.rglob("*.sh")):
            if path == AFTER_A_KILLED_RUN:
                continue
            with self.subTest(example=str(path.relative_to(ROOT))):
                match = unsafe.search(path.read_text())
                self.assertIsNone(match)


if __name__ == "__main__":
    unittest.main()
