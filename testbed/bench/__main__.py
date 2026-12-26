import argparse
import json
import logging
from collections import deque
from datetime import UTC, datetime
from pathlib import Path

from testbed.adapters import WireGuardUnavailable, adapter

from . import ADAPTERS, SCENARIOS, matrix, table
from .measure import measure
from .resources import environment, interfaces, wait_for_quiet

logger = logging.getLogger(__name__)


def run_arm(row):
    with adapter(row["adapter"]) as net:
        row["interfaces"] = interfaces(net)
        row["load"] = {"before": wait_for_quiet()}
        result = measure(net, row["scenario"])
        during = result.pop("during")
        row["load"]["during"] = during
        row.update(result)
        if row["adapter"] == "tailscale":
            net.check_direct()
        disturbed = during["external_user_cores"] >= 0.5 or during["throttled"] > 0
        row["status"] = "disturbed" if disturbed else "ok"


def main():
    parser = argparse.ArgumentParser(description="Interleaved Nextmini benchmark matrix")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--adapter", choices=ADAPTERS, action="append")
    parser.add_argument("--scenario", choices=SCENARIOS, action="append")
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    arms = deque(matrix(args.adapter or ADAPTERS, args.scenario or SCENARIOS, args.repeats))
    args.output.mkdir(parents=True, exist_ok=True)
    batch = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    env = environment()
    rows = []
    skipped = set()
    while arms:
        repeat, name, scenario = arms.popleft()
        if name in skipped:
            continue
        started = datetime.now(UTC).isoformat()
        label = f"{len(rows) + 1:03d}-{name}-{scenario}-r{repeat + 1}"
        print(f"{started} {label}", flush=True)
        row = {
            **env,
            "adapter": name,
            "scenario": scenario,
            "repeat": repeat + 1,
            "started_utc": started,
        }
        try:
            run_arm(row)
        except WireGuardUnavailable as error:
            print(f"SKIP {name}: {error}")
            skipped.add(name)
            continue
        except Exception as error:
            logger.exception("Failed benchmark %s", label)
            row.update(status="failed", error=f"{type(error).__name__}: {error}")
        with (args.output / f"{batch}-{label}.json").open("x") as f:
            json.dump(row, f, indent=2, allow_nan=False)
            f.write("\n")
        rows.append(row)
        if row["status"] == "failed":
            continue
        print(row["status"], row["metrics"], row["load"]["during"])
        if row["status"] == "disturbed":
            arms.append((repeat, name, scenario))

    summary = table(rows)
    (args.output / f"{batch}-table.txt").write_text(summary + "\n")
    print(summary)
    if any(row["status"] == "failed" for row in rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
