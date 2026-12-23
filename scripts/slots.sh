#!/usr/bin/env bash
# Read-only diagnostics for one pipeline of the control-plane demo.
# Used before submitting recovery evidence. Changes nothing.
#   slots.sh <orders|customers|events> [west]
# Shows: replication slots (activity, restart/flush LSN, WAL status),
# ETL table states, and ClickHouse queries running on the destination database.
cd "$(dirname "$0")/.."
name=${1:?pipeline table: orders, customers or events}
key=$name; service=source-postgres
if [ "${2:-}" = "west" ]; then key="west_$name"; service=source-west; fi
etl="cp_$key"
echo "== source slots ($service)"
docker compose exec -T "$service" psql -U postgres -d source_db -P pager=off -c \
  "SELECT slot_name, active, active_pid, restart_lsn, confirmed_flush_lsn, wal_status
     FROM pg_replication_slots WHERE slot_name LIKE 'supabase_etl_%${etl}%' ORDER BY 1"
echo "== ETL table states (state-postgres)"
docker compose exec -T state-postgres psql -U postgres -d etl_state -P pager=off -c \
  "SELECT table_id, state, is_current FROM etl.replication_state
     WHERE pipeline_id_v2 = '${etl}' AND is_current ORDER BY 1" 2>/dev/null \
  || echo "(no ETL state yet)"
echo "== ClickHouse queries on database $etl"
docker compose exec -T clickhouse clickhouse-client --user orchestrator \
  --password clickhouse-dev-password -q \
  "SELECT count() FROM system.processes WHERE query_id != queryID()
     AND (current_database = '$etl' OR position(query, '$etl.') > 0)"
