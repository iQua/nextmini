#!/bin/bash
# Run ring all-reduce on physical network (bypassing Nextmini)
# Usage: ./run_physical.sh (run from bare-metal directory)

set -e

cd "$(dirname "$0")"

# Default test (~400KB: 104857 elements * 4 bytes)
# ./launch_physical.py \
#   --hosts 192.0.2.1 192.0.2.2 192.0.2.3 192.0.2.4 \
#   --ssh-hosts lab@192.0.2.1 lab@192.0.2.2 lab@192.0.2.3 lab@192.0.2.4 \
#   --len 104857 \
#   --reps 10 \
#   --verify

# 500MB test (131072000 elements * 4 bytes = 500MB)
./launch_physical.py \
  --ssh-hosts-file ssh_hosts.txt \
  --len 131072000 \
  --reps 2 \
  --verify

# 1GB test (262144000 elements * 4 bytes = 1GB)
# ./launch_physical.py \
#   --hosts 192.0.2.1 192.0.2.2 192.0.2.3 192.0.2.4 \
#   --ssh-hosts lab@192.0.2.1 lab@192.0.2.2 lab@192.0.2.3 lab@192.0.2.4 \
#   --len 262144000 \
#   --reps 10 \
#   --verify

# 3GB test (786432000 elements * 4 bytes = 3GB)
# ./launch_physical.py \
#   --hosts 192.0.2.1 192.0.2.2 192.0.2.3 192.0.2.4 \
#   --ssh-hosts lab@192.0.2.1 lab@192.0.2.2 lab@192.0.2.3 lab@192.0.2.4 \
#   --len 786432000 \
#   --reps 10 \
#   --verify

echo ""
echo "Physical network test complete!"
