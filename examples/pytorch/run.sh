#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# Keep the launcher's key outside the build context. Compose mounts the files
# while up is running.
umask 077
NEXTMINI_SSH_DIR=$(mktemp -d)
export NEXTMINI_SSH_DIR
trap 'rm -f "$NEXTMINI_SSH_DIR"/mpi{,.pub}; rmdir "$NEXTMINI_SSH_DIR"' EXIT
ssh-keygen -q -t ed25519 -N '' -f "$NEXTMINI_SSH_DIR/mpi"

docker compose up --build
