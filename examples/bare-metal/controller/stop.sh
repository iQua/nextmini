#!/bin/bash
set -eu
cd "$(dirname "$0")"
bash ../process.sh stop ../../../target/release/controller
