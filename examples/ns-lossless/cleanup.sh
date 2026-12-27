#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 || $1 != --config || ! -f $2 ]]; then
  echo "Usage: ./cleanup.sh --config PATH/TO/dataplane-config.toml" >&2
  exit 2
fi

config=$(realpath "$2")
case_dir=$(dirname "$config")
for role in dataplane controller; do
  file="$case_dir/$role.pid"
  [[ -s $file ]] || continue
  read -r pid < "$file"
  if [[ ! $pid =~ ^[1-9][0-9]*$ ]]; then
    echo "Invalid PID in $file" >&2
    exit 1
  fi

  # A stale PID file must not turn cleanup into a signal to an unrelated process.
  if [[ -d /proc/$pid ]]; then
    if [[ $role == dataplane ]]; then
      grep -Fzxq -- "$config" "/proc/$pid/cmdline" || {
        echo "PID $pid does not use $config. No signal sent." >&2
        exit 1
      }
    elif [[ $(readlink "/proc/$pid/cwd") != "$case_dir/controller-run" ]]; then
      echo "PID $pid is outside the case directory. No signal sent." >&2
      exit 1
    fi
    kill -TERM "$pid"
  fi
  rm -f "$file"
done
