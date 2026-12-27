#!/usr/bin/env bash
set -euo pipefail

# Resolve paths
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root_dir="$(cd "${script_dir}/../.." && pwd)"

# Defaults
config_path="${root_dir}/examples/namespace/config.toml"
compose_file="${root_dir}/examples/namespace/docker-compose.yml"
session_name="nextmini-namespace"
n_nodes=""
log_level="${RUST_LOG:-info}"
monitor_memory="true"
memory_report="${script_dir}/memory-report.txt"

usage() {
  cat <<'EOF'
Usage: run.sh [options]

Options:
  --n-nodes N       Set node count for this run (default: dataplane config).
  --config PATH     Override dataplane config path.
  --compose PATH    Override controller compose file.
  --log-level LVL   Set RUST_LOG for the dataplane (default: info).
  --session NAME    tmux session name (default: nextmini-namespace).
  --no-monitor      Disable automatic memory monitoring.
  -h, --help        Show this help.
EOF
}

resolve_path() {
  local path="$1"
  if [[ "$path" = /* ]]; then
    echo "$path"
  else
    echo "${root_dir}/${path}"
  fi
}

# Parse arguments
while [[ $# -gt 0 ]]; do
  case "$1" in
    --n-nodes)
      n_nodes="${2:-}"
      shift 2
      ;;
    --config)
      config_path="$(resolve_path "${2:-}")"
      shift 2
      ;;
    --compose)
      compose_file="$(resolve_path "${2:-}")"
      shift 2
      ;;
    --log-level)
      log_level="${2:-}"
      shift 2
      ;;
    --session)
      session_name="${2:-}"
      shift 2
      ;;
    --no-monitor)
      monitor_memory="false"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage
      exit 1
      ;;
  esac
done

# Validate files
if [[ ! -f "$config_path" ]]; then
  echo "Config file not found: $config_path" >&2
  exit 1
fi

if [[ ! -f "$compose_file" ]]; then
  echo "Compose file not found: $compose_file" >&2
  exit 1
fi

# Use one count for both processes without modifying either checked-in config.
if [[ -z "$n_nodes" ]]; then
  n_nodes="$(awk -F= '/^n_nodes[[:space:]]*=/ {sub(/#.*/, "", $2); gsub(/[[:space:]]/, "", $2); print $2; exit}' "$config_path")"
fi

if [[ ! "$n_nodes" =~ ^[1-9][0-9]*$ || "$n_nodes" == 1 ]]; then
  echo "Namespace mode requires an integer node count greater than one." >&2
  exit 1
fi

# Check tmux
if ! command -v tmux >/dev/null 2>&1; then
  echo "tmux is required." >&2
  exit 1
fi

if tmux has-session -t "$session_name" 2>/dev/null; then
  echo "Session exists: $session_name (attach with: tmux attach -t $session_name)" >&2
  exit 1
fi

signal_name="nextmini-start-$$"

# Build commands
printf -v compose_cmd 'NEXTMINI_NAMESPACE_NODES=%s docker compose -f %q up --build' "$n_nodes" "$compose_file"

printf -v dataplane_cmd 'cd %q && ulimit -u 20000 && ulimit -n 200000 && cargo build --locked -p nextmini --release' "$root_dir"
if [[ "$monitor_memory" == "true" ]]; then
  dataplane_cmd+=" && echo 'Waiting for memory monitor to record baseline...'"
  dataplane_cmd+=" && tmux wait-for $signal_name"
fi
printf -v run_cmd 'sudo -E RUST_LOG=%q ./target/release/nextmini --config-path %q --n-nodes %s' "$log_level" "$config_path" "$n_nodes"
dataplane_cmd+=" && $run_cmd"

# Memory monitoring command (uses separate script for cleaner output)
printf -v monitor_cmd '%q %s %q %q %q' "${script_dir}/monitor-memory.sh" "$n_nodes" "$signal_name" "$memory_report" "$compose_file"

# Launch tmux session
tmux new-session -d -s "$session_name" -n namespace

# Pane 0: Controller (docker compose)
tmux send-keys -t "${session_name}:0.0" "$compose_cmd" C-m

# Pane 1: Dataplane
tmux split-window -h -t "${session_name}:0.0"
tmux send-keys -t "${session_name}:0.1" "$dataplane_cmd" C-m

# Pane 2: Memory monitor (bottom)
if [[ "$monitor_memory" == "true" ]]; then
  tmux split-window -v -t "${session_name}:0.1"
  tmux send-keys -t "${session_name}:0.2" "$monitor_cmd" C-m
fi

tmux select-layout -t "${session_name}:0" tiled
tmux attach -t "$session_name"
