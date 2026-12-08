#!/usr/bin/env bash
# Scripted lifecycle demonstration against the local Docker Compose stack.
#
# Drives the worker's console with a fixed command sequence while writing to
# the source and reading the destination:
#   start three pipelines -> verify snapshot -> stop one -> write to all ->
#   verify the stopped one lagged -> restart it -> verify it caught up ->
#   graceful shutdown.
#
# Prerequisites: docker compose up -d --wait, and (once per fresh volume)
#   ro-worker prepare-source (done below, idempotent).
set -euo pipefail
cd "$(dirname "$0")/.."

set -a
# shellcheck disable=SC1091
source config/local.env.example
set +a

cargo build -q -p ro-worker
BIN=target/debug/ro-worker
CONFIG=config/demo.toml

psql_src() { docker compose exec -T source-postgres psql -U postgres -d source_db -qAt -c "$1"; }
ch() { docker compose exec -T clickhouse clickhouse-client --user orchestrator --password "$RO_CLICKHOUSE_PASSWORD" -q "$1"; }
counts() {
  ch "SELECT 'orders=' || toString((SELECT count() FROM demo_orders.public_orders__current))
          || ' customers=' || toString((SELECT count() FROM demo_customers.public_customers__current))
          || ' events=' || toString((SELECT count() FROM demo_events.public_events__current))" 2>/dev/null \
    || echo "(destination tables not created yet)"
}
note() { printf '\n\033[1m== %s\033[0m\n' "$*" >&2; }

note "Preparing source helpers (idempotent)"
"$BIN" prepare-source --config "$CONFIG" --admin-user postgres --admin-password-env RO_SOURCE_ADMIN_PASSWORD

# Console commands are fed through a FIFO so the script can interleave them
# with source writes and destination checks.
FIFO=$(mktemp -u)
mkfifo "$FIFO"
trap 'rm -f "$FIFO"' EXIT
LOG=${DEMO_LOG:-/tmp/ro-worker-demo.log}
RUST_LOG=${RUST_LOG:-info} "$BIN" run --config "$CONFIG" <"$FIFO" 2>"$LOG" &
WORKER=$!
exec 3>"$FIFO"
cmd() { echo "> $*" >&2; echo "$*" >&3; sleep 0.3; }

note "Start all three pipelines"
cmd "start orders"
cmd "start customers"
cmd "start events"
cmd "wait orders running 60"
cmd "wait customers running 60"
cmd "wait events running 60"
cmd "list"

note "Waiting for initial snapshots"
for _ in $(seq 1 60); do c=$(counts); [[ "$c" != *"not created"* && "$c" != *"=0"* ]] && break; sleep 1; done
counts

note "Stop 'customers' only"
cmd "stop customers"
cmd "wait customers stopped 30"
cmd "list"

note "Write to every source table while 'customers' is stopped"
psql_src "INSERT INTO orders SELECT g, 'demo-' || g, g, 'new' FROM generate_series(10000, 10004) g ON CONFLICT DO NOTHING;
          INSERT INTO customers SELECT g, 'demo-' || g, 'demo' || g || '@example.invalid' FROM generate_series(10000, 10004) g ON CONFLICT DO NOTHING;
          INSERT INTO events SELECT g, 'demo', 'demo-' || g FROM generate_series(10000, 10004) g ON CONFLICT DO NOTHING;"
sleep 5
counts
echo "(customers has not received its 5 new rows; the others have)" >&2

note "Restart 'customers' (same ETL identity, resumes from its slot/checkpoint)"
cmd "start customers"
cmd "wait customers running 60"
sleep 5
counts
cmd "status customers"

note "Graceful worker shutdown"
cmd "shutdown"
exec 3>&-
wait "$WORKER" && echo "worker exited cleanly (exit 0)" >&2 || echo "worker exit code $?" >&2
echo "worker log: $LOG" >&2
