#!/usr/bin/env python3
"""Stop a recorded rank left by an interrupted run on each configured host."""

import subprocess
from pathlib import Path


def main():
    here = Path(__file__).resolve().parent
    for line in (here / "ssh_hosts.txt").read_text().splitlines():
        host = line.strip()
        if not host or host.startswith("#"):
            continue
        with (here.parent / "process.sh").open() as helper:
            subprocess.run(
                ["ssh", "--", host, "cd ~/nextmini-physical && bash -s -- stop ./ringallreduce-routes"],
                stdin=helper,
                check=True,
            )


if __name__ == "__main__":
    main()
