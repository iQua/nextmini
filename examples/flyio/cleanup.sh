#!/bin/bash
# Let flyctl confirm each app separately. Never select apps by prefix.
set -eu
if (( $# == 0 )); then
    echo "Usage: $0 APP_NAME [APP_NAME ...]" >&2
    exit 1
fi

for app in "$@"; do
    if [[ ! $app =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
        echo "Expected an exact Fly app name." >&2
        exit 1
    fi
    flyctl apps destroy "$app"
done
