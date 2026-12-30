# replication-orchestrator

A fault-tolerant control plane for PostgreSQL to ClickHouse replication pipelines, built in Rust on [Supabase ETL](https://github.com/supabase/etl). An independent project, not Supabase's managed control plane.

- Workers embed ETL and run many pipelines each, with local capacity limits and failure containment.
- Controllers keep desired state in PostgreSQL and reconcile workers through a versioned gRPC protocol.
- Several controller replicas run at once with no leader. Every worker command goes through a durable outbox.
- Placement respects source slot budgets and worker limits. Pipelines move with a safe break-before-make handover.
- Replication never depends on the controllers. Nothing moves on a missed heartbeat; recovery needs explicit operator evidence.
- Prometheus metrics, a read-only collector, Grafana dashboards and alerts. Seeded chaos and benchmark suites produce evidence records.

## Architecture

```mermaid
flowchart LR
    user([Operator / API client]) --> proxy[ro-controller proxy :8080]
    proxy --> c1[controller-a]
    proxy --> c2[controller-b]
    proxy --> c3[controller-c]
    c1 & c2 & c3 <--> odb[(Orchestration PostgreSQL<br/>catalog, outbox, budgets)]
    c1 & c2 & c3 -- gRPC: describe, inventory,<br/>apply, retire --> w1 & w2 & w3
    subgraph workers [Workers]
        w1[worker-a<br/>Supabase ETL]
        w2[worker-b<br/>Supabase ETL]
        w3[worker-c<br/>Supabase ETL]
    end
    src[(Source PostgreSQL<br/>pg-east, pg-west)] -- logical replication --> workers
    workers --> ch[(ClickHouse)]
    workers <--> st[(ETL state PostgreSQL)]
    col[ro-controller collect<br/>read-only] -.-> odb
    col -.-> src
    prom[Prometheus + Grafana] -. scrape .-> c1 & w1 & col
```

- Data flows only from sources through workers to ClickHouse. Controllers never touch it.
- Dotted lines are diagnostic and read-only. No metric or alert changes state.
- Prometheus scrapes every controller and worker; the diagram shows one of each.
- Details: [docs/architecture.md](docs/architecture.md).

## Quick start

```sh
./scripts/setup.sh                 # wipe and start the Compose stack, build, prepare sources
./scripts/agent.sh a               # one terminal each for workers a, b, c
./scripts/controllers.sh           # 3 replicas (8081-8083) and the proxy (8080)

./scripts/cp.sh create orders
./scripts/cp.sh start orders
./scripts/cp.sh status orders
./scripts/counts.sh cp             # source vs ClickHouse row counts
```

- Observability: `./scripts/observability.sh roles | collector | up | check`. Grafana on :3000, Prometheus on :9090.
- Step-by-step checks: [docs/manual-testing.md](docs/manual-testing.md).

## Repository layout

```text
crates/common/       ids, configuration, validation, lifecycle types
crates/replication/  replication runtime boundary, ETL adapter, fake runtime
crates/protocol/     gRPC contract (proto/worker/v1), client and server
crates/worker/       pipeline manager, supervisor, agent, ro-worker binary
crates/scheduler/    placement policy
crates/store/        orchestration schema, migrations, catalog, diagnostics
crates/controller/   API, reconcilers, outbox, handover, collector, ro-controller binary
crates/telemetry/    metric catalog, recorder, /metrics server
crates/harness/      workload, verifier, timing, evidence, invariants, suite runner
chaos/, benchmarks/  scenario suites F01-F30 and B01-B11
observability/       Prometheus, alert rules and tests, Grafana dashboards, metric inventory
config/, infra/      process configuration, init SQL, read-only roles, Toxiproxy
scripts/             setup, workers, controllers, API client, chaos, bench, observability
```

## Tests

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace                       # no infrastructure needed

docker compose up -d --wait                  # the suites below need the stack
cargo test -p ro-store --test pg -- --ignored
cargo test -p ro-controller --test e2e_m6 -- --ignored --test-threads=1
./scripts/chaos.sh                           # F01-F30, evidence in target/evidence/
./scripts/bench.sh                           # B01-B11, RO_REPS sets repetitions
```

- Other ignored suites: `ro-store diag_pg`; `ro-controller` `api_pg`, `e2e`, `e2e_m4`, `e2e_m5`, `chaos_m7`, `bench_m7`; `ro-worker etl_integration`.
- Tests create uniquely named fixtures and drop them at the end. `./scripts/reset.sh` clears everything.

## Versions (tested)

| Component | Version |
| --- | --- |
| Supabase ETL | git `35c8881`, pinned in `Cargo.toml` |
| Rust | 1.100.1; MSRV 1.95 |
| PostgreSQL | 18.1 |
| ClickHouse | 26.4 |
| Prometheus / Grafana | 3.5.0 / 12.1.1 |
| Toxiproxy | 2.12.0 |
| Host | macOS on Apple Silicon |

## Limitations

- One orchestration database and one proxy: both are single points of failure.
- No fencing. A partitioned worker keeps running; moving its pipelines needs operator evidence.
- No OpenTelemetry export. Source disk headroom needs an external exporter.
- Benchmark numbers come from one laptop and describe only that setup.
