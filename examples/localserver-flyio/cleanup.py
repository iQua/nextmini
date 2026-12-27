#!/usr/bin/env python3
"""Remove explicitly selected hybrid deployment apps after confirmation."""

import argparse
from pathlib import Path
import re
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("apps", nargs="+", help="Exact app names, e.g. nextmini-node-1")
    parser.add_argument("--stop-controller", action="store_true")
    args = parser.parse_args()

    for app in args.apps:
        if not re.fullmatch(r"nextmini-node-[1-9][0-9]*", app):
            parser.error("Expected an exact nextmini-node-N app name")
        subprocess.run(["flyctl", "apps", "destroy", app], check=True)
    if args.stop_controller:
        subprocess.run(
            ["docker", "compose", "down"], cwd=Path(__file__).resolve().parent, check=True
        )


if __name__ == "__main__":
    main()
