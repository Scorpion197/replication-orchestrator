#!/usr/bin/env bash
# Runs a managed worker: scripts/agent.sh a|b|c [--break-alt-state]
# worker-a listens on 127.0.0.1:50061, worker-b on :50062, worker-c on :50063.
# Logs: /tmp/ro-worker-<a|b|c>.log
#   --break-alt-state   give the `etl-state-alt` profile a wrong password
set -euo pipefail
cd "$(dirname "$0")/.."
name=${1:-}
case "$name" in a|b|c) ;; *) sed -n '2,5p' "$0"; exit 2 ;; esac
set -a; source config/local.env.example; set +a
if [ "${2:-}" = "--break-alt-state" ]; then
  export RO_STATE_ALT_PASSWORD=wrong-password
  echo "etl-state-alt profile has a WRONG password on this worker."
fi
cargo build -q -p ro-worker
echo "worker-$name starting (logs: /tmp/ro-worker-$name.log). Ctrl-C to stop it gracefully."
exec ./target/debug/ro-worker serve --config "config/worker-$name.toml" 2>"/tmp/ro-worker-$name.log"
