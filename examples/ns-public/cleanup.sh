#!/usr/bin/env bash
set -euo pipefail

# Run on the controller host. Signal each dataplane manager on its own VM.
cd "$(dirname "$0")"
docker compose down
