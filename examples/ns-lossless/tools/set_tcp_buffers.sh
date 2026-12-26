#!/usr/bin/env bash
# Raise this network namespace's TCP autotuning ceilings (tcp_wmem[2] and tcp_rmem[2]) so one
# long-RTT overlay socket is not window-limited by the kernel defaults (4 MiB send, 6 MiB
# receive): K1's single 1 -> 9 trunk needs about 4.1 MB in flight at 40 ms RTT, more under CUBIC.
# net.ipv4.tcp_{w,r}mem are per-netns, so run.sh runs this inside each node's netns
# (nsenter -n); the host's values never change. It must run before any overlay socket exists:
# rcv_wscale is fixed at SYN time.
# The values contain spaces, so they must be built here: run.sh splits every plan command on
# whitespace (read -r -a), which would turn one `sysctl -w` value into three arguments.
# Usage: set_tcp_buffers.sh <max_bytes>
set -euo pipefail
if [[ $# -ne 1 || ! "$1" =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: set_tcp_buffers.sh <max_bytes>" >&2
  exit 2
fi
max="$1"
want="4096 131072 ${max}"
sysctl -q -w "net.ipv4.tcp_wmem=${want}" "net.ipv4.tcp_rmem=${want}"
readback="$(sysctl -n net.ipv4.tcp_wmem net.ipv4.tcp_rmem)"
echo "tcp_buffers netns=$(readlink /proc/self/ns/net 2>/dev/null || echo unknown) max=${max}"
echo "$readback"
# a partial write must fail the case instead of silently keeping the old ceiling
while read -r lo def hi; do
  if [[ "${lo} ${def} ${hi}" != "$want" ]]; then
    echo "tcp buffer readback '${lo} ${def} ${hi}' != '${want}'" >&2
    exit 1
  fi
done <<<"$readback"
