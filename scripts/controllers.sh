#!/usr/bin/env bash
# Runs three controller replicas (127.0.0.1:8081, 8082, 8083) and the local
# proxy on 127.0.0.1:8080, all on one orchestration database.
#   controllers.sh                 start all, Ctrl-C stops all
#   controllers.sh one <a|b|c> [args]  start one replica in the foreground
#                                  (args go to `ro-controller run`, e.g. --adopt-config)
# RO_FAULT=... applies to the replicas started here (see docs/manual-testing.md#fault-seams).
# Logs: /tmp/ro-controller-<a|b|c>.log and /tmp/ro-proxy.log.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source config/local.env.example; set +a
cargo build -q -p ro-controller
bin=./target/debug/ro-controller
port() { case "$1" in a) echo 8081 ;; b) echo 8082 ;; c) echo 8083 ;; *) echo "replica a|b|c" >&2; exit 2 ;; esac; }
# Internal metrics: 9451, 9452, 9453 (scraped by observability/prometheus).
mport() { case "$1" in a) echo 9451 ;; b) echo 9452 ;; c) echo 9453 ;; esac; }

if [ "${1:-}" = "one" ]; then
  r=${2:?replica a|b|c}; shift 2
  echo "controller-$r on http://127.0.0.1:$(port "$r") (logs: /tmp/ro-controller-$r.log)"
  exec "$bin" run --config config/controller.toml --replica-id "controller-$r" \
    --listen "127.0.0.1:$(port "$r")" --metrics-listen "127.0.0.1:$(mport "$r")" "$@" 2>"/tmp/ro-controller-$r.log"
fi

pids=()
trap 'kill -TERM "${pids[@]}" 2>/dev/null; wait' EXIT INT TERM
for r in a b c; do
  "$bin" run --config config/controller.toml --replica-id "controller-$r" \
    --listen "127.0.0.1:$(port "$r")" --metrics-listen "127.0.0.1:$(mport "$r")" \
    2>"/tmp/ro-controller-$r.log" &
  pids+=($!)
done
"$bin" proxy --listen 127.0.0.1:8080 \
  --backends 127.0.0.1:8081,127.0.0.1:8082,127.0.0.1:8083 2>/tmp/ro-proxy.log &
pids+=($!)
echo "replicas: 8081 8082 8083; proxy: http://127.0.0.1:8080. Ctrl-C stops all."
echo "pids: controller-a=${pids[0]} controller-b=${pids[1]} controller-c=${pids[2]} proxy=${pids[3]}"
wait
