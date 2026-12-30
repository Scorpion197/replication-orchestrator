#!/usr/bin/env bash
# Runs the M7 chaos suite through the harness runner.
#   scripts/chaos.sh [--only ID[,ID...]] [--out DIR]
# Needs the dev stack (docker compose up -d) and built binaries.
# Evidence goes to target/evidence/<run>/ unless --out is given.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build -q -p ro-controller -p ro-worker
exec cargo run -q -p ro-harness -- run chaos/scenarios.toml "$@"
