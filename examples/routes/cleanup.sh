#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

SESSION_NAME="${SESSION_NAME:-routes-iperf}"
PROJECT_NAME="${COMPOSE_PROJECT_NAME:-nextmini-routes}"
LOCK_DIR="$ROOT_DIR/.run_routes_tmux.${SESSION_NAME}.lock"
LOG_FILE="$ROOT_DIR/.run_routes_tmux.${SESSION_NAME}.log"

usage() {
  cat <<EOF
Usage:
  ./cleanup.sh

Env:
  SESSION_NAME           (default: routes-iperf)
  COMPOSE_PROJECT_NAME   (default: nextmini-routes)

What it does:
  - Kills tmux session (\$SESSION_NAME) if present
  - Kills any background runner process recorded in the lock dir
  - docker compose down for this project
  - Deletes temp files (.controller-config.toml.bak.*, .controller-config.toml.tmp.*, runner log, lock dir)
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi

echo "Cleaning routes environment..."
echo "- session: $SESSION_NAME"
echo "- project: $PROJECT_NAME"

if command -v tmux >/dev/null 2>&1; then
  if [[ $(tmux show-options -qv -t "=$SESSION_NAME:" @nextmini_routes 2>/dev/null) == "$ROOT_DIR" ]]; then
    tmux kill-session -t "=$SESSION_NAME"
  fi
fi

if [[ -f "$LOCK_DIR/pid" ]]; then
  pid="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
  if [[ $pid =~ ^[1-9][0-9]*$ ]] && [[ $(ps -p "$pid" -o args= || true) == *run.sh*"--internal-run"* ]]; then
    kill -TERM "$pid"
  fi
fi
rm -rf "$LOCK_DIR" >/dev/null 2>&1 || true

docker compose down --volumes

shopt -s nullglob
rm -f "$ROOT_DIR"/.controller-config.toml.bak.* "$ROOT_DIR"/.controller-config.toml.tmp.* "$LOG_FILE" >/dev/null 2>&1 || true
shopt -u nullglob

echo "Done."
