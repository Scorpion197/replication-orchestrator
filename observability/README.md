# Observability (M7)

Diagnostic only. Nothing in the orchestrator reads these values, and no alert changes state.

| Path | What |
| --- | --- |
| `metrics.md` | Metric inventory, label rules, cardinality, upstream mapping |
| `prometheus/prometheus.yml` | Direct scrape of 3 controllers, 3 workers and the collector |
| `prometheus/alerts.yml` | 11 alert rules, development thresholds |
| `prometheus/tests/alerts_test.yml` | promtool unit tests (T10, T13) |
| `grafana/provisioning/` | Datasource and dashboard provisioning |
| `grafana/dashboards/` | 5 dashboards: overview, control plane, workers, replication, handover and telemetry |

## Bring it up

```bash
scripts/observability.sh roles       # read-only roles ro_collector and ro_diag (idempotent)
scripts/controllers.sh               # 3 replicas, metrics on 9451-9453
scripts/agent.sh a                   # workers, metrics on 9461-9463 (one terminal each: a, b, c)
scripts/observability.sh collector   # collector on 9470
scripts/observability.sh up          # Prometheus :9090, Grafana :3000
scripts/observability.sh check       # promtool rule check and unit tests
```

- Grafana login: `admin` / `grafana-dev-password` (local only).
- Images are pinned: `prom/prometheus:v3.5.0`, `grafana/grafana:12.1.1`.
