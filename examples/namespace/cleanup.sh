#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# The manager also handles hangup when the tmux session closes.
if command -v tmux >/dev/null && tmux has-session -t '=nextmini-namespace' 2>/dev/null; then
  tmux kill-session -t '=nextmini-namespace'
fi
docker compose down --volumes
