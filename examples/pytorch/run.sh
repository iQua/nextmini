#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# Keep the launcher's key outside the build context. Compose mounts the files
# while up is running. Swarm imports them as stack secrets at deploy time.
umask 077
NEXTMINI_SSH_DIR=$(mktemp -d)
export NEXTMINI_SSH_DIR
trap 'rm -f "$NEXTMINI_SSH_DIR"/mpi{,.pub}; rmdir "$NEXTMINI_SSH_DIR"' EXIT
ssh-keygen -q -t ed25519 -N '' -f "$NEXTMINI_SSH_DIR/mpi"

case "${1:-local}" in
  local) docker compose up --build ;;
  swarm)
    : "${CONTROLLER_HOST:?Set CONTROLLER_HOST to the controller IPv4 address}"
    docker stack deploy -c dataplane-swarm.yml nextmini-pytorch
    ;;
  *) echo "Usage: ./run.sh [local|swarm]" >&2; exit 2 ;;
esac
