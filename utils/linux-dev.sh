#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
branch=$(git rev-parse --abbrev-ref HEAD)
name="nextmini-${branch//[^a-zA-Z0-9_.-]/-}"

# Keep tool installation in Docker's layer cache, independent of the checkout.
image=$(docker build --quiet - <<'DOCKERFILE'
FROM rust:1.100-trixie
RUN apt-get update && apt-get install -y --no-install-recommends cmake iproute2 python3-dev \
        wireguard-tools \
    && rm -rf /var/lib/apt/lists/*
RUN rustup component add clippy rustfmt
RUN curl -fsSL "https://get.nexte.st/latest/$(uname -m)-unknown-linux-gnu.tar.gz" \
    | tar -xz -C /usr/local/bin cargo-nextest
DOCKERFILE
)

exec docker run --rm --privileged --name "$name-dev-$$" \
    -v "$PWD:/workspace" -w /workspace -v "$name-target:/target" \
    -e CARGO_TARGET_DIR=/target -e CARGO_HOME=/target/cargo-home \
    -e CARGO_BUILD_JOBS=8 -e DATABASE_URL \
    "$image" cargo "$@"
