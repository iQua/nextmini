#!/bin/bash
# Run in the service directory on Linux. Never signal a recycled PID.
set -eu
action=$1
binary=$(realpath "$2")
shift 2
name=${binary##*/}
pidfile="$name.pid"

if [[ $action == stop ]]; then
    [[ -f $pidfile ]] || exit 0
    read -r pid started < "$pidfile"
    if [[ ! $pid =~ ^[1-9][0-9]*$ || ! $started =~ ^[0-9]+$ ]]; then
        echo "Invalid $pidfile" >&2
        exit 1
    fi
    if [[ -d /proc/$pid ]]; then
        if [[ $(readlink "/proc/$pid/exe") != "$binary" ||
              $(readlink "/proc/$pid/cwd") != "$PWD" ||
              $(awk '{print $22}' "/proc/$pid/stat") != "$started" ]]; then
            echo "Process $pid does not match $pidfile. No signal sent." >&2
            exit 1
        fi
        kill -TERM "$pid"
    fi
    rm "$pidfile"
    exit 0
fi

[[ $action == start && -x $binary ]] || exit 1
umask 077
if ! (set -C; : > "$pidfile") 2>/dev/null; then
    echo "Check $pidfile and stop the old run first." >&2
    exit 1
fi
RUST_LOG=info nohup "$binary" "$@" > "$name.log" 2>&1 < /dev/null &
pid=$!
if ! started=$(awk '{print $22}' "/proc/$pid/stat"); then
    rm "$pidfile"
    echo "Could not launch $name. Check $name.log." >&2
    exit 1
fi
echo "$pid $started" > "$pidfile"
echo "Launched $name as PID $pid. Check $PWD/$name.log for readiness."
