#!/bin/bash
set -eu
cd "$(dirname "$0")"
repo_root=$(cd ../../.. && pwd)

(cd "$repo_root" && ./utils/start-database.sh)
bash ../process.sh start "$repo_root/target/release/controller"
