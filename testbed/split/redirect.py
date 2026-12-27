"""Own one testbed-only NAT table for exactly the lifetime of the entry process."""

import os
import select
import sys
from pathlib import Path

from testbed.lab import run

APP_UID = 10001


def watch(ns, pid, target, port):
    here = Path("/proc/self/ns/net")
    if not (
        Path("/.dockerenv").is_file()
        and [row.split(":")[0].strip() for row in Path("/proc/1/net/dev").read_text().splitlines()[2:]]
        == ["lo"]
        and not here.samefile("/proc/1/ns/net")
        and ns.startswith("nm-")
        and ns.endswith("-node1")
        and "/" not in ns
        and here.samefile(Path("/run/netns") / ns)
        and here.samefile(f"/proc/{pid}/ns/net")
        and Path(f"/proc/{pid}").stat().st_uid != APP_UID
        and Path(f"/proc/{pid}/comm").read_text().strip() == "split-t1"
        and target in ("10.0.0.2", "10.0.0.3")
        and 0 < port <= 65535
    ):
        raise RuntimeError("Redirect requires an isolated split-t1 testbed namespace")
    # Fail atomically if the table already exists. Never adopt someone else's table.
    fd = os.pidfd_open(pid)
    rules = f"""
create table ip nm_split_t1
add chain ip nm_split_t1 out {{ type nat hook output priority dstnat; policy accept; }}
add rule ip nm_split_t1 out meta skuid {APP_UID} ip daddr {target} ip protocol tcp counter redirect to :{port}
"""
    run("nft", "-f", "-", input=rules)
    try:
        print("Redirect ready", flush=True)
        if not select.select([fd], [], [], 600)[0]:
            raise TimeoutError("Entry outlived the lab")
    finally:
        run("nft", "delete", "table", "ip", "nm_split_t1")
        os.close(fd)


if __name__ == "__main__":
    _, ns, pid, target, port = sys.argv
    watch(ns, int(pid), target, int(port))
