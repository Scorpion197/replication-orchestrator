#!/usr/bin/env bash
# Adds 5 new rows to each source table: add-rows.sh [west]
cd "$(dirname "$0")/.."
service=source-postgres
[ "${1:-}" = "west" ] && service=source-west
docker compose exec -T "$service" psql -U postgres -d source_db -q -c "
  INSERT INTO orders    SELECT m + g, 'manual', 1, 'new' FROM (SELECT max(id) m FROM orders) x, generate_series(1,5) g;
  INSERT INTO customers SELECT m + g, 'manual', 'manual@example.invalid' FROM (SELECT max(id) m FROM customers) x, generate_series(1,5) g;
  INSERT INTO events    SELECT m + g, 'manual', 'manual' FROM (SELECT max(id) m FROM events) x, generate_series(1,5) g;"
echo "Added 5 rows to orders, customers and events."
