#!/bin/bash
set -eu

INTERACTIVE=${1:-}  # -i for interactive mode

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"

# Prepare bundle
if grep -q '192\.0\.2\.' "$SCRIPT_DIR/hosts.txt" "$SCRIPT_DIR/node.toml"; then
    echo "Replace the example addresses in hosts.txt and node.toml before deploying." >&2
    exit 1
fi
BUNDLE=$(mktemp)
trap 'rm -f "$BUNDLE"' EXIT
tar -czf "$BUNDLE" \
    -C "$REPO_ROOT/target/release" nextmini \
    -C "$REPO_ROOT" server_cert.pem server_key.pem \
    -C "$SCRIPT_DIR/.." process.sh -C "$SCRIPT_DIR" node.toml

ssh_opts=(-n)
[[ $INTERACTIVE != -i ]] || ssh_opts=(-t)
mapfile -t nodes < <(grep -E '^[0-9]+' "$SCRIPT_DIR/hosts.txt")
for node in "${nodes[@]}"; do
    IFS='|' read -r id host ip <<< "$node"
    [[ $id =~ ^[0-9]+$ && $ip =~ ^[0-9.]+$ ]] || exit 1
    ssh -- "$host" 'mkdir -p ~/nextmini-node && cd ~/nextmini-node && test ! -e nextmini.pid && tar xzf -' < "$BUNDLE"
    ssh "${ssh_opts[@]}" -- "$host" "cd ~/nextmini-node && sudo bash ./process.sh start ./nextmini --config-path node.toml --public-network-addr $ip --private-network-addr $ip --node-id $id"
done
