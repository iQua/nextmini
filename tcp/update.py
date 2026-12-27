"""Fetch the TCP core from a full Fuchsia commit hash. Never run the fetched code."""

import argparse
import base64
from http.client import HTTPSConnection
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parent
SOURCE = "src/connectivity/network/netstack3/core/tcp/src"
FILES = (
    "LICENSE", "buffer.rs", "congestion.rs", "congestion/cubic.rs", "rtt.rs",
    "sack_scoreboard.rs", "seq_ranges.rs", "state.rs", "state/info.rs", "timestamp.rs",
)
# Inclusive upstream line numbers. Review these before changing the revision.
EXTRACTS = {
    "base.rs": [(1, 9), (12, 16), (18, 20), (22, 22), (24, 26), (30, 185),
                (250, 322), (355, 430)],
    "counters.rs": [(1, 6), (9, 13), (75, 149), (285, 296), (307, 312)],
}


def fetch(revision, name):
    path = name if name == "LICENSE" else f"{SOURCE}/{name}"
    conn = HTTPSConnection("fuchsia.googlesource.com", timeout=30)
    try:
        conn.request("GET", f"/fuchsia/+/{revision}/{path}?format=TEXT")
        response = conn.getresponse()
        if response.status != 200:
            raise SystemExit(f"{name}: HTTP {response.status}")
        body = response.read(2_000_001)
        if not body or len(body) > 2_000_000:
            raise SystemExit(f"{name}: unexpected file size")
        data = base64.b64decode(body.strip(), validate=True)
    finally:
        conn.close()
    if name in EXTRACTS:
        lines = data.splitlines(keepends=True)
        if len(lines) < EXTRACTS[name][-1][1]:
            raise SystemExit(f"{name}: review the extract ranges")
        data = b"".join(line for a, b in EXTRACTS[name] for line in lines[a - 1:b])
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch("[0-9a-f]{40}", args.revision):
        parser.error("expected a full lowercase commit hash")
    files = {}
    for name in (*FILES, *EXTRACTS):
        path = ROOT / name if name == "LICENSE" else ROOT / "src/internal" / name
        if path.resolve() != path:
            raise SystemExit(f"refusing symlink in {path}")
        files[path] = fetch(args.revision, name)
    changed = False
    for path, data in files.items():
        if not path.is_file() or path.read_bytes() != data:
            print(path.relative_to(ROOT))
            changed = True
            if not args.check:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)
    return int(args.check and changed)


if __name__ == "__main__":
    raise SystemExit(main())
