# M7 demonstration transcript

Recorded on 2026-12-29 against the local Compose stack, with no controllers or workers running. Output is unedited except for blank lines.

What it shows:

- The collector exports catalog and source values while fresh.
- With the orchestration database paused, catalog values disappear instead of dropping to zero. Only freshness and error series remain. Source groups stay fresh.
- After unpause, values come back.
- Alert rules and their unit tests pass under promtool.
- The seeded adversarial runner and two chaos scenarios run through `ro-harness`.

Notes on the data:

- `missing 3`: the roster has three workers and none is running, so none has a shared observation.
- The inactive `apply` slots are leftovers from earlier development runs. They hold WAL (`extended` means past `max_wal_size`). The collector only reports them; nothing in M7 drops a slot.

Setup:

```sh
docker compose up -d --wait
scripts/observability.sh roles
scripts/observability.sh collector &     # listens on 127.0.0.1:9470
```

Transcript:

```text
$ curl -s localhost:9470/metrics | grep -E '^ro_collector_up|^ro_catalog_worker_observations|^ro_source_slots' | sort
ro_catalog_worker_observations{freshness="blocked"} 0
ro_catalog_worker_observations{freshness="fresh"} 0
ro_catalog_worker_observations{freshness="missing"} 3
ro_catalog_worker_observations{freshness="stale"} 0
ro_collector_up{group="catalog"} 1
ro_collector_up{group="source:pg-east"} 1
ro_collector_up{group="source:pg-west"} 1
ro_source_slots{source="pg-east",kind="apply",activity="inactive",health="extended"} 7
ro_source_slots{source="pg-east",kind="apply",activity="inactive",health="reserved"} 4
ro_source_slots{source="pg-west",kind="apply",activity="inactive",health="reserved"} 3

$ docker compose pause orchestration-db
 Container replication-orchestrator-orchestration-db-1 Paused 

$ curl -s localhost:9470/metrics | grep -E '^ro_collector_(up|errors_total)|^ro_catalog_' | sort
ro_collector_errors_total{group="catalog",class="timeout"} 1
ro_collector_up{group="catalog"} 0
ro_collector_up{group="source:pg-east"} 1
ro_collector_up{group="source:pg-west"} 1

$ scripts/unpause.sh orchestration-db
 Container replication-orchestrator-orchestration-db-1 Unpaused 

$ curl -s localhost:9470/metrics | grep -E '^ro_collector_up|^ro_catalog_worker_observations' | sort
ro_catalog_worker_observations{freshness="blocked"} 0
ro_catalog_worker_observations{freshness="fresh"} 0
ro_catalog_worker_observations{freshness="missing"} 3
ro_catalog_worker_observations{freshness="stale"} 0
ro_collector_up{group="catalog"} 1
ro_collector_up{group="source:pg-east"} 1
ro_collector_up{group="source:pg-west"} 1

$ scripts/observability.sh check
Checking /p/alerts.yml
  SUCCESS: 11 rules found

  SUCCESS


$ cargo run -q -p ro-harness -- seeded --seeds 1-3 --actions 40 --out target/evidence/demo-seeded
seed 1: PASS
seed 2: PASS
seed 3: PASS

$ cargo run -q -p ro-harness -- run chaos/scenarios.toml --only F26,F27 --out target/evidence/demo-chaos
== F26 Read-only diagnostic query fails
   PASS: withheld values on failure: true; error series ["ro_collector_errors_total{group=\"catalog\",class=\"unavailable\"} 1"]; catalog unchanged true
== F27 Management proxy unavailable
   PASS: proxy down 10547 ms; direct mutation 202; CDC converged true
2 scenarios: 2 PASS, 0 FAIL, 0 INCONCLUSIVE, 0 UNSUPPORTED. Evidence: target/evidence/demo-chaos
```

Longer runs:

- Full chaos suite: `scripts/chaos.sh`. Results in [failure-matrix.md](failure-matrix.md).
- Benchmarks: `scripts/bench.sh`. Results in [benchmark-report.md](benchmark-report.md).
- Dashboards: `scripts/observability.sh up`, then Grafana at http://localhost:3000.
