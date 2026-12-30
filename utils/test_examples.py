"""Offline safety checks. Run with python3 -m unittest utils.test_examples."""

import os
import re
import shutil
import subprocess
import unittest
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"
PAGES = ROOT / "docs/content/docs/examples"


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

    def test_postgres_is_private_to_the_compose_network_or_loopback(self):
        for path in EXAMPLES.rglob("*.yml"):
            for line in path.read_text().splitlines():
                port = line.partition("#")[0].strip().removeprefix("- ").strip("\"'")
                if port.endswith(":5432"):
                    with self.subTest(example=str(path.relative_to(ROOT))):
                        self.assertTrue(port.startswith("127.0.0.1:"), port)

    @unittest.skipUnless(has_compose(), "Docker Compose reads the files")
    def test_compose_files_are_valid(self):
        files = subprocess.check_output(
            ["git", "ls-files", "*compose*.yml", "*swarm*.yml"], cwd=ROOT, text=True
        ).split()
        environment = os.environ | {"CONTROLLER_IP": "192.0.2.1"}
        for name in files:
            with self.subTest(file=name):
                result = subprocess.run(
                    ["docker", "compose", "-f", name, "config", "--quiet"],
                    cwd=ROOT, env=environment, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_the_rl_example_saves_its_model_in_a_mounted_folder(self):
        rl = EXAMPLES / "rl"
        trainer = (rl / "src/trainer.py").read_text()
        saved = re.search(r'save_pretrained\("(output/[^"]+)"\)', trainer)[1]
        compose = (rl / "docker-compose.yml").read_text()
        service = compose.split("\n  trainer:\n")[1].split("\n  worker_0:\n")[0]
        working_dir = re.search(r"working_dir: (\S+)", service)[1]
        mounted = re.search(r"- \./output:(\S+)", service)[1]
        self.assertTrue(PurePosixPath(working_dir, saved).is_relative_to(mounted))

    def test_cleanup_does_not_target_host_resources_by_pattern(self):
        # Do not run cleanup commands, even on a test host.
        unsafe = re.compile(
            r"docker (?:system|image|volume|container|network) prune\b"
            r"|docker rm .*\$\(docker ps\b"
            r"|docker rm -f \"\$name\""
            r"|ip link (?:del|delete)\b"
        )
        for path in (*PAGES.rglob("*.md"), *EXAMPLES.rglob("*.sh")):
            with self.subTest(example=str(path.relative_to(ROOT))):
                match = unsafe.search(path.read_text())
                self.assertIsNone(match)


if __name__ == "__main__":
    unittest.main()
