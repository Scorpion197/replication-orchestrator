#!/usr/bin/env bash
# Runs the worker with the demo config. Logs go to /tmp/ro-worker.log.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source config/local.env.example; set +a
cargo build -q -p ro-worker
echo "Worker running (logs: /tmp/ro-worker.log). Type 'help' for commands."
exec ./target/debug/ro-worker run --config config/demo.toml "$@" 2>/tmp/ro-worker.log
