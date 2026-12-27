#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# A smoke test must leave an interactive example in the same checkout alone.
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-nextmini-simple}-$$-$RANDOM"
trap 'docker compose down --volumes --rmi local' EXIT
docker compose up --build --wait --wait-timeout 90
for ip in 10.0.0.2 10.0.0.3; do
  docker compose exec -T node1 ping -I utun -c 3 -w 15 "$ip"
done
