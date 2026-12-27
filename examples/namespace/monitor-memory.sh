#!/usr/bin/env bash
set -euo pipefail

# Memory monitoring script for namespace experiments
# Usage: monitor-memory.sh <n_nodes> <tmux_signal> <report_file> <compose_file>

n_nodes="${1:-0}"
signal_name="${2:-}"
memory_report="${3:-memory-report.txt}"
compose_file="${4:-$(dirname "${BASH_SOURCE[0]}")/docker-compose.yml}"

node_count="$n_nodes"
if [[ "$node_count" == "0" ]]; then
  node_count="unknown"
fi

echo ""
echo "========================================"
echo "Run: n_nodes=${node_count} at $(date -Iseconds)"
echo "========================================"

# Wait for controller to be ready
echo "Waiting for controller (port 3000)..."
while ! nc -z localhost 3000 2>/dev/null; do
  sleep 1
done
echo "Controller is ready."

# Record memory before nodes connect
echo ""
echo "--- Memory BEFORE nodes connect ---"
free -h
mem_before=$(free -b | awk '/Mem:/ {print $3}')

# Follow controller logs from the moment we signal the dataplane.
since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Release the dataplane only after taking the baseline.
if [[ -n "$signal_name" ]]; then
  echo ""
  echo "Signaling dataplane to start..."
  tmux wait-for -S "$signal_name"
fi

# Wait for all nodes to connect
echo ""
echo "Waiting for all nodes to connect..."
wiring_time=""
while true; do
  # Don't rely on `docker logs -f` here: the stream can terminate early (e.g. container restart),
  # and process substitution doesn't reliably trip `set -e`, causing the script to fall through
  # into the "AFTER" and "Summary" sections prematurely.
  line="$(
    docker compose -f "$compose_file" logs --since "$since" controller 2>&1 \
      | grep -F "All dataplane nodes have connected" \
      | tail -n 1 || true
  )"

  if [[ -n "$line" ]]; then
    echo "$line"
    if [[ "$line" =~ It\ takes\ ([0-9.]+)\ seconds ]]; then
      wiring_time="${BASH_REMATCH[1]}"
    fi
    break
  fi

  # If the controller container is missing or stopped, keep waiting (and keep the pane open)
  # so the user can see the failure and intervene (e.g. fix sudo prompt / restart compose).
  if ! docker compose -f "$compose_file" ps --services --status running controller 2>/dev/null | grep -qx 'controller'; then
    echo "Controller container is not running yet; waiting..."
  fi
  sleep 1
done

# Record memory after nodes connect
echo ""
echo "--- Memory AFTER nodes connect ---"
free -h
mem_after=$(free -b | awk '/Mem:/ {print $3}')

# Calculate differences
mem_diff=$((mem_after - mem_before))
mem_before_mb=$((mem_before / 1024 / 1024))
mem_after_mb=$((mem_after / 1024 / 1024))
mem_diff_mb=$((mem_diff / 1024 / 1024))

# Display and save summary
echo ""
echo "--- Summary ---"
{
  echo ""
  echo "========================================"
  echo "Run: n_nodes=${node_count} at $(date -Iseconds)"
  echo "========================================"
  echo "Memory before: ${mem_before_mb} MB"
  echo "Memory after:  ${mem_after_mb} MB"
  echo "Difference:    ${mem_diff_mb} MB"
  echo "Nodes:         ${node_count}"
  if [[ -n "$wiring_time" ]]; then
    echo "Wiring time:   ${wiring_time}s"
  else
    echo "Wiring time:   n/a"
  fi
  if [[ "$n_nodes" -gt 0 ]]; then
    per_node_mb=$(awk -v diff="$mem_diff" -v nodes="$n_nodes" 'BEGIN { printf "%.1f", diff / (1024*1024*nodes) }')
    echo "Per-node:      ${per_node_mb} MB"
  else
    echo "Per-node:      n/a"
  fi
  echo ""
} | tee -a "$memory_report"

echo "Report appended to: $memory_report"

if [[ -n "${TMUX:-}" ]]; then
  echo ""
  echo "Press Enter to close this pane..."
  read -r
fi
