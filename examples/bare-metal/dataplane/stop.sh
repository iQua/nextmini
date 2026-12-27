#!/bin/bash
set -eu
cd "$(dirname "$0")"
ssh_opts=(-n)
[[ ${1:-} != -i ]] || ssh_opts=(-t)
mapfile -t nodes < <(grep -E '^[0-9]+' hosts.txt)
for node in "${nodes[@]}"; do
    IFS='|' read -r _ host _ <<< "$node"
    ssh "${ssh_opts[@]}" -- "$host" 'cd ~/nextmini-node && sudo bash ./process.sh stop ./nextmini'
done
