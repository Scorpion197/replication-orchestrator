#!/usr/bin/env bash
# Runs the controller (API on 127.0.0.1:8080). Logs go to /tmp/ro-controller.log.
# It never runs pipelines itself: start the workers with scripts/agent.sh a|b|c.
# Extra arguments go to `ro-controller run`, e.g. --adopt-config after a config change.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source config/local.env.example; set +a
cargo build -q -p ro-controller
echo "Controller running on http://127.0.0.1:8080 (logs: /tmp/ro-controller.log). Ctrl-C to stop."
exec ./target/debug/ro-controller run --config config/controller.toml "$@" 2>/tmp/ro-controller.log
