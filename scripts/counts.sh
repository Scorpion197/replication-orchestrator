#!/usr/bin/env bash
# Compares row counts: source PostgreSQL vs ClickHouse, for each pipeline.
cd "$(dirname "$0")/.."
for t in orders customers events; do
  src=$(docker compose exec -T source-postgres psql -U postgres -d source_db -qAt \
        -c "SELECT count(*) FROM $t")
  dst=$(docker compose exec -T clickhouse clickhouse-client --user orchestrator \
        --password clickhouse-dev-password \
        -q "SELECT count() FROM demo_$t.public_${t}__current" 2>/dev/null || echo 0)
  if [ "$src" = "$dst" ]; then mark="in sync"; else mark="NOT in sync"; fi
  printf "%-10s postgres=%-5s clickhouse=%-5s %s\n" "$t" "$src" "$dst" "$mark"
done
