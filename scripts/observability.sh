#!/usr/bin/env bash
# M7 observability helpers. Diagnostic only; changes no orchestration state.
#   observability.sh roles     create read-only roles (idempotent)
#   observability.sh up        start Prometheus (9090) and Grafana (3000)
#   observability.sh collector run the collector on 127.0.0.1:9470
#   observability.sh check     promtool config check and alert unit tests
#   observability.sh down      stop Prometheus and Grafana
set -euo pipefail
cd "$(dirname "$0")/.."
promtool() {
  docker run --rm --entrypoint promtool -v "$PWD/observability/prometheus:/p:ro" \
    -w /p/tests prom/prometheus:v3.5.0 "$@"
}
case "${1:-}" in
  roles)
    docker compose exec -T orchestration-db psql -U postgres -d orchestration -v ON_ERROR_STOP=1 \
      < infra/diagnostics/orchestration-roles.sql
    for s in source-postgres source-west; do
      docker compose exec -T "$s" psql -U postgres -d source_db -v ON_ERROR_STOP=1 \
        < infra/diagnostics/source-roles.sql
    done
    echo "roles ro_collector and ro_diag ready" ;;
  up) docker compose --profile observability up -d prometheus grafana
      echo "Prometheus http://127.0.0.1:9090  Grafana http://127.0.0.1:3000 (admin / grafana-dev-password)" ;;
  collector)
    set -a; source config/local.env.example; set +a
    cargo build -q -p ro-controller
    exec ./target/debug/ro-controller collect --config config/controller.toml ;;
  check)
    docker run --rm --entrypoint promtool -v "$PWD/observability/prometheus:/p:ro" \
      prom/prometheus:v3.5.0 check rules /p/alerts.yml
    docker run --rm --entrypoint promtool -v "$PWD/observability/prometheus:/p:ro" -w /p/tests \
      prom/prometheus:v3.5.0 test rules alerts_test.yml ;;
  down) docker compose --profile observability stop prometheus grafana ;;
  *) sed -n 2,8p "$0"; exit 2 ;;
esac
