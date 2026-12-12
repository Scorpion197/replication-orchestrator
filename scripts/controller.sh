#!/usr/bin/env bash
# Runs the control plane (API on 127.0.0.1:8080). Logs go to /tmp/ro-controller.log.
#   --break-alt-state   give the `etl-state-alt` profile a wrong password
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source config/local.env.example; set +a
if [ "${1:-}" = "--break-alt-state" ]; then
  export RO_STATE_ALT_PASSWORD=wrong-password
  echo "etl-state-alt profile has a WRONG password for this run."
fi
cargo build -q -p ro-controller
echo "Controller running on http://127.0.0.1:8080 (logs: /tmp/ro-controller.log). Ctrl-C to stop."
exec ./target/debug/ro-controller run --config config/controller.toml 2>/tmp/ro-controller.log
