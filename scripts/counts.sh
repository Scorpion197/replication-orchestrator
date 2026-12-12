#!/usr/bin/env bash
# Compares row counts: source PostgreSQL vs ClickHouse, for each pipeline.
#   counts.sh        worker demo (ClickHouse databases demo_*)
#   counts.sh cp     control-plane demo (ClickHouse databases cp_*)
cd "$(dirname "$0")/.."
prefix=${1:-demo}
for t in orders customers events; do
  src=$(docker compose exec -T source-postgres psql -U postgres -d source_db -qAt \
        -c "SELECT count(*) FROM $t")
  dst=$(docker compose exec -T clickhouse clickhouse-client --user orchestrator \
        --password clickhouse-dev-password \
        -q "SELECT count() FROM ${prefix}_$t.public_${t}__current" 2>/dev/null || echo 0)
  if [ "$src" = "$dst" ]; then mark="in sync"; else mark="NOT in sync"; fi
  printf "%-10s postgres=%-5s clickhouse=%-5s %s\n" "$t" "$src" "$dst" "$mark"
done
