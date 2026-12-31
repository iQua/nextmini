#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
session_name="${SESSION_NAME:-nextmini-ns-flow}"
if [[ ${1:-} == --session && $# == 2 && -n $2 ]]; then
  session_name="$2"
elif (( $# )); then
  echo "Usage: ./cleanup.sh [--session NAME]" >&2
  exit 2
fi

# Closing the launcher's terminal sends SIGHUP. The manager owns all link cleanup.
if command -v tmux >/dev/null && tmux has-session -t "=$session_name" 2>/dev/null; then
  tmux kill-session -t "=$session_name"
fi

if docker compose version >/dev/null 2>&1; then
  docker compose down --volumes
else
  docker-compose down --volumes
fi
