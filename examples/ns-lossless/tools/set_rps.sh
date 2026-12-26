#!/usr/bin/env bash
# Enable per-flow RPS on every RX queue of a veth device so one flow is always processed on
# one CPU. With GRO off, veth delivers via netif_rx into the transmitting CPU's backlog; when
# qdisc dequeues of one flow run on different CPUs this reorders packets (spurious
# retransmissions, BBR long-term policer mode). RPS hashes each flow to a fixed CPU instead.
# Usage: set_rps.sh <dev> <host|netns> [all|cpu:<index>|group:<first>:<count>]
#   all       hash flows over every CPU
#   cpu:<i>   pin the device's receive processing to CPU (i mod nproc): in order by construction
#             and, unlike "all", it keeps each egress qdisc lock to a few contending CPUs.
set -euo pipefail
dev="$1"; where="$2"
spec="${3:-all}"
# --all: the CPU indices in a group spec are host CPUs, whatever this shell's affinity
n="$(nproc --all 2>/dev/null || nproc)"
mask="$(python3 - "$n" "$spec" <<'PY'
import sys

n = int(sys.argv[1])
match sys.argv[2].split(":"):
    case ["group", first, count]:
        cpus = range(int(first), int(first) + int(count))
    case ["cpu", index]:
        cpus = [int(index)]
    case ["all"]:
        cpus = range(n)
    case _:
        raise SystemExit("Expected all, cpu:INDEX or group:FIRST:COUNT")
mask = 0
for cpu in cpus:
    mask |= 1 << (cpu % n)
# Linux cpumasks use comma-separated 32-bit words with the high word first.
print(",".join(f"{(mask >> i) & 0xffffffff:08x}" for i in reversed(range(0, n, 32))))
PY
)"
runner=(bash)
if [[ "$where" == "netns" ]]; then
  runner=(unshare -m --propagation private bash)
fi
"${runner[@]}" -seu -- "$dev" "$where" "$mask" <<'SH'
# sysfs reflects the mounting process's network namespace.
if [[ "$2" == "netns" ]]; then mount -t sysfs sysfs /sys; fi
for q in /sys/class/net/"$1"/queues/rx-*; do
  echo "$3" > "$q/rps_cpus"
  echo "$q $(cat "$q/rps_cpus")"
done
SH
