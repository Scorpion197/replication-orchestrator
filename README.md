# replication-orchestrator

A fault-tolerant control plane for PostgreSQL replication pipelines, built in
Rust on top of [Supabase ETL](https://github.com/supabase/etl). This is an
independent project, not Supabase's managed control plane.

**Status: Milestone 7, observability, benchmarks and chaos testing.**

- **M1 (runtime).** A worker embeds Supabase ETL and supervises many
  independent PostgreSQL → ClickHouse pipelines, with local uniqueness,
  capacity, failure containment and graceful shutdown.
- **M2 (control plane).** `ro-controller` adds a REST API and a PostgreSQL
  catalog of pipeline definitions and desired state. A reconciler converges
  the worker to that intent, even after restarts.
- **M3 (distributed execution).** The controller and the workers are separate
  processes linked by a versioned gRPC protocol. Pipelines are bound to workers
  statically, and every process incarnation must be authorized. Commands are
  idempotent and generation-ordered. A replaced worker is recovered only
  through an explicit operator action.
- **M4 (placement).** Automatic initial placement with source slot budgets,
  worker execution limits and a durable admission queue.
- **M5 (handover).** A bound pipeline can move to another worker:
  break-before-make, with a target hold, an irreversible retirement on the
  origin, verified quiescence, and an atomic cutover. Also assisted crash
  recovery with operator evidence, and worker drain.
- **M6 (HA control plane).** Several identical `ro-controller` replicas run
  at once on one PostgreSQL, with no leader. Every worker command goes
  through a durable outbox with claims and sticky "may have escaped"
  tracking. Worker observations are shared and ordered. API idempotency keys
  are global, the configuration revision is adopted explicitly, and any
  ready replica can serve any request.
- **M7 (observability and evidence).** Prometheus metrics on every process,
  a separate read-only collector for catalog and source slot diagnostics,
  structured logs, Grafana dashboards, alert rules with runbooks, a seeded
  workload with a logical verifier, benchmarks B01-B11 and chaos scenarios
  F01-F30 with evidence records. Monitoring never authorizes anything.

Healthy replication never depends on the controller, its database or the
management network. Nothing moves on a missed heartbeat, and there is no
fencing (see [the roadmap](docs/milestone6.md#20-roadmap-and-review)).

- [docs/architecture.md](docs/architecture.md): control plane, reconciliation, runtime, concurrency
- [docs/guarantees.md](docs/guarantees.md): invariants with test evidence, crash windows, limitations
- [docs/protocol.md](docs/protocol.md): the worker gRPC protocol
- [docs/handover-safety.md](docs/handover-safety.md): ETL shutdown and recovery investigation, safety contract, M5 §19 answers
- [docs/benchmark-report.md](docs/benchmark-report.md): measured benchmark results (M7)
- [docs/failure-matrix.md](docs/failure-matrix.md): F01-F30 results with evidence
- [docs/runbooks/](docs/runbooks/README.md): alert runbooks
- [observability/](observability/README.md): metric inventory, Prometheus, alerts, Grafana
- [docs/demo-m7.md](docs/demo-m7.md): recorded demonstration
- [docs/decisions.md](docs/decisions.md): design decisions (M7 and answers to M7 §19, M6 and answers to M6 §19, M5, answers M4 §15, M3 §15, M2 §14, M1 §7)
- [docs/manual-testing-m6.md](docs/manual-testing-m6.md): step-by-step tests with three controller replicas
- [docs/manual-testing-m5.md](docs/manual-testing-m5.md): step-by-step handover, recovery and drain tests
- [docs/manual-testing-m3.md](docs/manual-testing-m3.md): step-by-step tests with two workers
- [docs/manual-testing.md](docs/manual-testing.md): step-by-step worker (M1) tests
- [docs/milestone1.md](docs/milestone1.md), [docs/milestone2.md](docs/milestone2.md), [docs/milestone3.md](docs/milestone3.md): the specifications

## Repository layout

```text
crates/common/        ro-common: ids, config + validation, lifecycle/status types, secret refs
crates/replication/   ro-replication: ReplicationRuntime boundary, Supabase ETL adapter, fake runtime
crates/protocol/      ro-protocol: gRPC contract (proto/worker/v1), domain types, client and server
crates/worker/        ro-worker: PipelineManager + supervisor, agent (managed mode), `ro-worker` binary
  tests/lifecycle.rs        M1 UT-01..UT-15 (fake runtime, no infrastructure)
  tests/agent.rs            M3 W01, W03..W15 (fake runtime)
  tests/etl_integration.rs  M1 IT-01..IT-09 (real databases; #[ignore])
  (agent.rs also holds M5 m5_w01..m5_w14: retirement and tombstones)
crates/store/         ro-store: orchestration schema + migrations, Catalog trait, PgStore, MemStore
  migrations/               versioned SQL (sqlx::migrate!)
  tests/pg.rs               DB-01..DB-07, M3 C01 (orchestration-db; #[ignore])
crates/telemetry/     ro-telemetry: metric catalog, recorder, /metrics server
crates/harness/       ro-harness: workload, verifier, timing, stats, evidence, invariants, suite runner
crates/controller/    ro-controller: API, fleet (pollers), per-worker reconcilers, collector, `ro-controller` binary
  tests/distributed.rs      M3 C02..C20 + M2 regressions (in-process workers, no infrastructure)
  tests/api_pg.rs           DB-08..DB-11 (orchestration-db + in-process workers; #[ignore])
  tests/e2e.rs              M3 E01..E12 (real controller and worker processes, real ETL; #[ignore])
  tests/handover.rs         M5 C02..C27 (in-process workers, no infrastructure)
  tests/e2e_m5.rs           M5 E01..E14 (real ETL handovers; #[ignore])
  tests/m6.rs               M6 U01..U05, U10..U12, C19, C23, E06, E08 (in-process replicas)
  tests/e2e_m6.rs           M6 E01..E14 and m01 measurement (three controller processes; #[ignore])
  tests/seeded_m7.rs        M7 seeded adversarial runner and F30 (in-process)
  tests/chaos_m7.rs         M7 F15, F21-F23, F25-F27 (real processes and ETL; #[ignore])
  tests/bench_m7.rs         M7 B01-B11 (real processes and ETL; #[ignore])
chaos/, benchmarks/   declarative suites (scenarios.toml) for `ro-harness run`
observability/        Prometheus config, alert rules and tests, Grafana provisioning and dashboards
config/               controller.toml (roster), worker-a.toml, worker-b.toml, demo.toml (M1), local.env.example
infra/                init SQL for the Compose services, Toxiproxy config
scripts/              setup / agent / controller / controllers (3 replicas + proxy) / cp (API client) / partition / counts / add-rows / worker / demo / reset
docker-compose.yml    source, ETL-state and orchestration PostgreSQL, ClickHouse, Toxiproxy; Prometheus and Grafana (profile `observability`)
```

## Versions (tested)

| Component | Version |
| --- | --- |
| Supabase ETL | git `35c8881d8affd0d3263488e6863d45bd00ee641c` (2026-12-08), pinned in `Cargo.toml`; lockfile committed |
| Rust | 1.100.1 tested; MSRV 1.95 (inherited from ETL) |
| PostgreSQL (source, ETL state, orchestration) | `postgres:18.1` (ETL supports 14-19) |
| Axum / SQLx | 0.8.9 / 0.9.1 (SQLx shares ETL's patched driver) |
| Tonic / Prost | 0.14.9 / 0.14.6; protos compiled with `protox` (no `protoc` needed) |
| Toxiproxy | `ghcr.io/shopify/toxiproxy:2.12.0` (manual partition test only) |
| ClickHouse | `clickhouse/clickhouse-server:26.4` (ReplacingMergeTree needs ≥ 23.5) |
| Docker / Compose | Docker 29.10, Compose v5.8 |
| Host | macOS (Apple Silicon); Linux is expected to work but was not exercised |

The workspace repeats ETL's `[patch.crates-io]` entries for `sqlx-core` and
`sqlx-postgres`: Cargo only applies patches from the root workspace, so every
downstream workspace has to repeat them.

## Quick start: observability, chaos and benchmarks (M7)

```sh
docker compose up -d --wait
scripts/observability.sh roles             # read-only roles (idempotent)
scripts/controllers.sh                     # 3 replicas + proxy; metrics :9451-9453
scripts/agent.sh a                         # one terminal each for a, b, c; metrics :9461-9463
scripts/observability.sh collector         # collector; metrics :9470
scripts/observability.sh up                # Prometheus :9090, Grafana :3000 (admin / grafana-dev-password)
scripts/observability.sh check             # promtool: rules and alert unit tests
curl -s localhost:9470/metrics | grep ro_collector_up
```

Suites (each writes evidence records to `target/evidence/<run>/`):

```sh
scripts/chaos.sh                           # F01-F30
scripts/chaos.sh --only F21,F27            # a subset
scripts/bench.sh --only B01                # benchmarks; RO_REPS sets repetitions (default 3)
cargo run -p ro-harness -- seeded --seeds 1-10 --actions 50
cargo run -p ro-harness -- manifest        # environment manifest
```

- Benchmark and chaos tests change the shared Compose stack (pause containers, kill processes). Run one suite at a time.
- Restoration steps always run. `scripts/unpause.sh <service>` is safe to run by hand.
- Results: [docs/benchmark-report.md](docs/benchmark-report.md), [docs/failure-matrix.md](docs/failure-matrix.md).

## Quick start: three controller replicas (M6)

```sh
./scripts/setup.sh
./scripts/agent.sh a          # worker-a
./scripts/agent.sh b          # worker-b
./scripts/controllers.sh      # controller-a/b/c on 8081-8083, proxy on 8080
```

In another terminal:

```sh
./scripts/cp.sh controllers                  # three replicas, same config revision
./scripts/cp.sh create orders && ./scripts/cp.sh start orders
./scripts/cp.sh outbox all                   # the start as one durable command
BASE=http://127.0.0.1:8082 ./scripts/cp.sh status orders   # same answer from any replica
```

- Deployment: run N replicas with the same configuration file, each with its own `--replica-id`, behind a load balancer that probes `/readyz`. `ro-controller proxy` is a demo of that.
- Upgrade from M5: stop the M5 controller, then `ro-controller migrate --config <file>` (or just start the replicas; they migrate). M5 dispatches become possibly escaped commands.
- A configuration change: restart one replica with `--adopt-config`, then the others with the same file. Until then a replica with another revision is unready and refuses mutations.
- Every POST and PUT needs an `Idempotency-Key` header (428 without). `cp.sh` adds one; set `KEY=` to retry the same request.
- Full walkthrough: [docs/manual-testing-m6.md](docs/manual-testing-m6.md). Design: [architecture](docs/architecture.md#highly-available-control-plane-milestone-6), [decisions](docs/decisions.md#decisions-m6), [guarantees](docs/guarantees.md#highly-available-control-plane-m6).

API additions:

| Method and path | Purpose |
| --- | --- |
| header `Idempotency-Key` | Required on POST and PUT (1-200 printable ASCII). A committed key answers with the stored response and `idempotent-replayed: true`, through any replica. Same key, other body: 409 `idempotency_key_reused`. |
| `POST /v1/pipelines/{id}/start`, `/stop` | Optional body `{"expected_generation": N}`; 409 `stale_intent` if the generation moved |
| `GET /v1/controllers` | Registered replicas, heartbeats, config revisions (diagnostics only) |
| `GET /v1/outbox?pipeline_id=&all=&limit=` | Outbox counters and commands (pending only unless `all=true`) |
| `GET /v1/outbox/events?command_id=` | Claims, results and late results of one command |
| 503 `config_mismatch` | This replica's configuration revision is not the adopted one |

## Quick start: automatic placement (M4)

```sh
./scripts/setup.sh            # also prepares the second source cluster (pg-west, :5443)
./scripts/agent.sh a          # worker-a: pg-east, limit 2
./scripts/agent.sh b          # worker-b: pg-east + pg-west, limit 2
./scripts/agent.sh c          # worker-c: pg-west, limit 1
./scripts/controller.sh
```

In a fifth terminal:

```sh
./scripts/cp.sh create orders && ./scripts/cp.sh start orders              # no assign: placed automatically
./scripts/cp.sh create orders west && ./scripts/cp.sh start west-orders    # pg-west pipeline
./scripts/cp.sh status        # origin=automatic, units=exec
./scripts/cp.sh workers       # reserved/effective limit, capabilities
./scripts/cp.sh budgets       # slot units per source cluster
./scripts/cp.sh queue         # running intents still waiting, with reasons
```

- Each pipeline declares `tables` (or `slot_demand`). Each source cluster has a `managed_slot_budget` in `config/controller.toml`.
- Stopping a pipeline frees its worker unit, but not its source quota.
- Full walkthrough: [docs/manual-testing-m4.md](docs/manual-testing-m4.md). Design: [architecture](docs/architecture.md#replication-aware-placement-milestone-4) and [decisions](docs/decisions.md#answers-to-m4-spec-15).
- M3 manual binding (`cp.sh assign`) still works. It is checked against quota and worker profiles.

API additions:

| Method and path | Purpose |
| --- | --- |
| `PUT /v1/pipelines/{id}/resources` | Declare `slot_demand` or `tables` once (pipelines from before M4) |
| `GET /v1/source-budgets` | Budget, reserved and available slot units per cluster |
| `GET /v1/scheduling/queue?limit=` | Unbound or unadmitted running intents, in queue order |

## Quick start: controller + two workers (M3)

```sh
# 1. Infrastructure, credentials, source helpers (wipes local volumes)
./scripts/setup.sh

# 2. Three terminals: two workers and the controller
./scripts/agent.sh a          # worker-a, gRPC 127.0.0.1:50061 (reached via Toxiproxy :50071)
./scripts/agent.sh b          # worker-b, gRPC 127.0.0.1:50062
./scripts/controller.sh       # REST API on 127.0.0.1:8080
```

In a fourth terminal:

```sh
./scripts/cp.sh create orders
./scripts/cp.sh assign orders worker-a     # PUT /v1/pipelines/orders/assignment
./scripts/cp.sh start orders               # 202, generation 2
./scripts/cp.sh status
#  orders  worker=worker-a desired=running observed=running condition=converged reason=running gen=2 run=<incarnation>-1
./scripts/cp.sh workers
./scripts/counts.sh cp
```

The full walkthrough is in [docs/manual-testing-m3.md](docs/manual-testing-m3.md):
three pipelines on two workers, a controller restart, a management partition
of worker-a (`./scripts/partition.sh off|on`), an orchestration database outage,
and killing and recovering a worker.

Results of those manual fault tests on the reference machine:

- **Controller killed, then restarted.** The workers kept replicating, and the run ids were unchanged.
- **worker-a partitioned.**
  - worker-a was `unreachable` within a few seconds, and its pipelines showed `unknown`.
  - Rows kept arriving in ClickHouse, and worker-b stayed manageable.
  - A stop committed during the partition was delivered about 2 s after healing.
- **worker-a killed with SIGKILL, then restarted.**
  - The new process was `recovery_required` and started nothing.
  - After `recover`, `orders` resumed on the new incarnation without a new initial copy.
- **Shutdown.**
  - A controller SIGTERM did not touch the workers.
  - A worker SIGTERM printed `clean=true`.

### API

| Method | Path | Success | Notes |
| --- | --- | --- | --- |
| POST | `/v1/pipelines` | 201 created, 200 identical replay | 409 `pipeline_exists` / `identity_conflict`; 422 `invalid_definition` with per-field `issues` |
| GET | `/v1/pipelines` | 200 | ordered by id, no pagination |
| GET | `/v1/pipelines/{id}` | 200 | definition, desired vs observed, condition, reason, run, durable failure |
| POST | `/v1/pipelines/{id}/start` | 202 changed, 200 already desired | does not wait for replication |
| POST | `/v1/pipelines/{id}/stop` | 202 changed, 200 already desired | does not wait for termination |
| POST | `/v1/pipelines/{id}/retry` | 202 | body `{"expected_generation": N}`; 409 `retry_rejected` unless that generation is blocked, its run is gone and cleanup is confirmed |
| PUT | `/v1/pipelines/{id}/assignment` | 200 | body `{"worker_id"}`; only while stopped and unbound; replay is a no-op; 409 `assignment_rejected`, 404 `worker_not_found` |
| GET | `/v1/workers`, `/v1/workers/{id}` | 200 | status, authorized and observed incarnation, capacity, freshness, bound pipelines |
| POST | `/v1/workers/{id}/recover` | 200 | body `{expected_incarnation, replacement_incarnation, previous_process_terminated: true, reason, acknowledge_uncertainty?}`; 409 `recovery_rejected` |
| POST | `/v1/pipelines/{id}/handover` | 202 new, 200 replay | body `{mode: planned\|recovery, target_worker_id?, expected_assignment_id, expected_assignment_generation, request_id, reason}`; 409 `handover_rejected` |
| GET | `/v1/handovers`, `/v1/handovers/{id}` | 200 | `?active=true&limit=`; phase, origin, target, blocker, evidence; events on the single view |
| POST | `/v1/handovers/{id}/cancel` | 200 | only before `retiring_origin`; replay is a no-op; 409 afterwards |
| POST | `/v1/handovers/{id}/recovery-evidence` | 200 | structured evidence ([manual-testing-m5.md](docs/manual-testing-m5.md#test-5-crash-recovery-with-evidence)); 409 if incomplete or the origin still answers |
| GET | `/v1/pipelines/{id}/assignments` | 200 | current and retired assignments |
| POST | `/v1/workers/{id}/drain`, `/undrain` | 202 / 200 | maintenance on/off; drain requests a handover per binding |
| GET | `/healthz` | 200 | liveness |
| GET | `/readyz` | 200 / 503 | store reachable, configuration adopted, reconciler running, accepting requests; shows `replica_id`, `incarnation`, `config_revision` |

Errors look like `{"error": {"code", "message", "issues"?}}`. Other codes:
404 `pipeline_not_found`, 503 `store_unavailable` (nothing acknowledged; for
writes, re-read before retrying) and `shutting_down`, 500 `internal`.
Responses never contain hosts or credentials: requests name **profiles** from
`config/controller.toml`.

Conditions: `converged`, `pending`, `waiting_for_capacity`,
`waiting_for_assignment`, `blocked`, `unknown`. A pipeline view also shows
`assignment`, `observation_fresh`, `observed_incarnation`, `last_observed_at`,
the worker's `watermark` and the last `dispatch`. The `run` field is shown only
when the observation is fresh; otherwise the last one seen is in
`last_known_run`. The `reason` field gives the cause, for example
`terminal_failure`, `cleanup_unconfirmed` or `previous_run_stopping`.
`etl_identity` follows ETL's slot naming rule: `[a-z0-9_]`, at most 28
characters. The destination namespace (ClickHouse database) must already exist.

### Controller CLI and configuration

```text
ro-controller run --config <file> [--replica-id <id>] [--listen <addr>] [--adopt-config]
ro-controller migrate --config <file>
ro-controller proxy --listen <addr> --backends <addr,addr,...>
ro-controller validate --config <file>      # also checks referenced env secrets exist
ro-controller prepare-source --config <file> --admin-user <role> --admin-password-env <VAR>
```

Exit codes are the same as the worker's: 0 clean, 1 unclean shutdown, 2
usage/config/startup error, 130 forced by a second signal.

| Setting | Default | Trade-off |
| --- | --- | --- |
| `controller.listen` | `127.0.0.1:8080` | there is no auth, so keep it on loopback |
| `controller.reconcile_interval_ms` | 2000 | upper bound on reacting to a missed wake-up; each pass is one `SELECT` |
| `controller.action_concurrency` | 4 | pipelines worked on in parallel within one pass |
| `controller.backoff_initial_ms` / `backoff_max_ms` | 500 / 15000 | doubling backoff while the store is unreachable |
| `controller.startup_timeout_ms` | 60000 | how long startup waits for the store and migrations |
| `controller.poll_interval_ms` / `rpc_timeout_ms` | 2000 / 2000 | observation cadence and per-RPC deadline; stale after 3 x poll + 2 x RPC |
| `controller.unreachable_after` | 3 | consecutive failed polls before `unreachable` (`suspect` before that) |
| `controller.rpc_concurrency_per_worker` | 4 | in-flight RPCs per worker |
| `controller.poll_backoff_initial_ms` / `poll_backoff_max_ms` | 250 / 10000 | poll retry backoff while a worker fails |
| `controller.replica_id` | `controller` | name in logs and `/v1/controllers`; `--replica-id` overrides it |
| `controller.claim_ttl_ms` | 10000 | how long a claim blocks other replicas; also the floor of recovery after a sender crash |
| `controller.heartbeat_interval_ms` | 2000 | replica heartbeat and configuration re-check |
| `controller.outbox_interval_ms` | 5000 | sweep that supersedes outdated commands |
| `controller.require_idempotency_key` | true | 428 for POST/PUT without a key |
| `store.connect_timeout_ms` / `statement_timeout_ms` | 3000 / 3000 | bound every store call; an operation is capped at their sum + 0.5 s |
| `[[workers]]` | none | the roster: `id` and `endpoint` (`http://host:port`); ids and endpoints must be unique |
| `pipeline_defaults` | as for M1 | options for pipelines created without `options` |

A managed worker (`ro-worker serve --config config/worker-a.toml`) has
`[agent]` (`id`, `listen`, `max_pipelines`), `[worker]` (capacity, shutdown
budgets) and the same profile names as the controller. Only workers resolve
profile secrets; the controller needs only its store password.

Profiles: `[profiles.source.<name>]`, `[profiles.state.<name>]` (PostgreSQL
endpoints) and `[profiles.destination.<name>]` (`type = "clickhouse"`, `url`,
`user`, `password`, `engine`). Passwords are always `{ env = "VAR" }`.

## Quick start: worker only (M1)

```sh
# 1. Infrastructure (PostgreSQL :5440 source, :5441 ETL state; ClickHouse HTTP :8124)
docker compose up -d --wait

# 2. Throwaway local credentials (environment-only; never in config files)
set -a; source config/local.env.example; set +a

# 3. Install ETL's source helpers as an admin, once per source database (idempotent)
cargo run -p ro-worker -- prepare-source --config config/demo.toml \
    --admin-user postgres --admin-password-env RO_SOURCE_ADMIN_PASSWORD

# 4. Run the worker with the interactive console
cargo run -p ro-worker -- run --config config/demo.toml
#   > start orders
#   > wait orders running
#   > list
#   > stop orders
#   > shutdown          (or Ctrl-C / SIGTERM)

# Or run the scripted lifecycle demonstration (start 3, stop 1, write, restart, shut down)
./scripts/demo.sh
```

Inspect the destination (each pipeline has its own database):

```sh
docker compose exec clickhouse clickhouse-client --user orchestrator \
  --password clickhouse-dev-password \
  -q "SELECT count() FROM demo_orders.public_orders__current"
```

Query the `<table>__current` views. They apply `FINAL` and drop tombstones,
which gives the logical state even when rows were replayed (at-least-once
delivery). Raw table row counts are not meaningful.

### Worker CLI

```text
ro-worker run --config <file> [--start all|<id>[,<id>...]] [--no-console]
ro-worker validate --config <file>          # also checks referenced env secrets exist
ro-worker prepare-source --config <file> --admin-user <role> --admin-password-env <VAR>
```

Exit codes: `0` clean shutdown; `1` shutdown completed but was **not** clean
(an execution failed to stop, was force-cancelled, or its cleanup is
unconfirmed); `2` usage, configuration or setup error; `130` a second
SIGINT/SIGTERM forced the exit during shutdown, without a graceful stop.

Console commands: `list`, `status <id>`, `start <id>`, `stop <id>`,
`wait <id> <state> [secs]`, `worker`, `shutdown`, `help`. Logs go to stderr
(`RUST_LOG`, `RO_LOG_FORMAT=json`) and console output goes to stdout.

### Configuration

See [`config/demo.toml`](config/demo.toml). Each `[[pipeline]]` has a logical
`id`, an ETL identity `etl_pipeline_id` (which determines slot names and
durable-state keys, so never change it for an existing pipeline), a
`publication`, `source`, `state_store`, `destination` and optional `options`.
Passwords are always `{ env = "VAR" }` references; inline values are rejected.

Worker defaults: `max_active_executions = 8`, `stop_grace_period_ms = 45000`,
`abort_timeout_ms = 5000`. Each pipeline's ETL drain budget
(`options.shutdown_drain_timeout_ms`, upstream default 30000) must be lower
than the grace period. Validation reports every issue at once, including
duplicate IDs, the same ETL identity on one source cluster or state database,
two pipelines writing to the same ClickHouse database, malformed endpoints,
credentials embedded in URLs, and invalid capacity or shutdown settings.

## Tests

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                     # unit, agent (W*), distributed, placement and handover tests; no infrastructure

# Database-backed suites, excluded from the default run:
docker compose up -d --wait
cargo test -p ro-worker --test etl_integration -- --ignored                 # M1 IT-01..IT-09
cargo test -p ro-store --test pg -- --ignored                               # DB-01..DB-07, C01, M4, M5 and M6 store tests
cargo test -p ro-controller --test api_pg -- --ignored                      # DB-08..DB-11, M6 two-replica API tests
cargo test -p ro-controller --test e2e -- --ignored --test-threads=2        # M3 E01..E12
cargo test -p ro-controller --test e2e_m4 -- --ignored --test-threads=2     # M4 E01..E10 (two clusters)
cargo test -p ro-controller --test e2e_m5 -- --ignored --test-threads=2     # M5 E01..E14 (handover, real ETL)
cargo test -p ro-controller --test e2e_m6 -- --ignored --test-threads=1     # M6 E01..E14 (three controller processes, RO_FAULT seams)
cargo test -p ro-controller --test e2e_m6 -- --ignored --nocapture m01      # M6 failover measurement (prints results)
cargo test -p ro-store --test diag_pg -- --ignored                          # M7 T14 read-only diagnostic role
cargo test -p ro-controller --test chaos_m7 -- --ignored --test-threads=1   # M7 F15, F21-F23, F25-F27
cargo test -p ro-controller --test bench_m7 -- --ignored --test-threads=1 --nocapture   # M7 B01-B11
cargo run --release -p ro-scheduler --example bench                          # policy timings
```

The controller and store tests create one throwaway orchestration database per test on
`orchestration-db` (port 5442) and drop it at the end. The store-outage tests
(DB-09, E08) cut connections through an in-test TCP proxy instead of
stopping the container, so suites can run in parallel. A test that fails part
way can leave its fixtures behind; `./scripts/reset.sh` clears everything.

The integration tests create uniquely named tables, publications, ETL
identities and ClickHouse databases, and drop only those objects (including
their replication slots), so they can run in parallel and alongside the demo.
Connection settings default to the Compose stack and can be overridden with
`RO_IT_SOURCE_HOST/PORT`, `RO_IT_STATE_HOST/PORT`, `RO_IT_CLICKHOUSE_URL` and
the `RO_*_PASSWORD` variables.

Results on the reference machine (observations, not performance claims):

- `cargo test --workspace` passes 197 tests and ignores 97 (M7 adds telemetry, collector, harness and seeded tests).
- M7: chaos_m7 passes 7 of 7 in about 190 s; diag_pg 1 of 1; the chaos suite runs F01-F30 with 30 PASS; the benchmark suite B01-B11 with 11 PASS (see the reports). The M6 replica suite (`m6.rs`, 10 tests) takes about 0.3 s.
- The handover suite (27 tests) takes about 0.6 s. The agent suite (28 tests, with M5 retirement) takes about 2 s.
- The placement suite (22 tests) takes about 0.3 s, and the scheduler policy suite (14 tests) is instant.
- The distributed suite (23 tests) takes about 0.4 s.
- The store suite passes 34 of 34 in about 9 s, and api_pg passes 6 of 6 in about 5 s.
- The M6 end-to-end suite passes 9 of 9 in about 110 s: E01-E05, E07, E09, E11, E12 and E14 plus the `m01` measurement. E06 and E08 are in `m6.rs`; E10 and E13 are the unchanged M5 tests.
- The M5 end-to-end suite passes 7 of 7 tests, covering E01-E04, E07, E09, E10 and E12-E14, in about 50 s (real ETL, ClickHouse, killed and partitioned workers).
- The M4 end-to-end suite passes 5 of 5 in about 26 s, with two source clusters and three workers.
- The M3 end-to-end suite passes 8 of 8 tests, covering E01-E12, in about 36 s.
  - It spawns real `ro-worker serve` and `ro-controller` processes.
  - It cuts links with an in-test TCP proxy.
- The M1 integration suite still passes 9 of 9 in about 7 s.

### M6 measurements

- Setup: Apple M1, 8 cores, 16 GB, macOS, Docker Compose stack, debug build.
- Three replicas behind `ro-controller proxy`, two workers, `claim_ttl_ms = 5000`, `heartbeat_interval_ms = 500`, proxy probe every 500 ms.
- Test `m01` in `e2e_m6.rs`: a replica accepts a start (202) and is killed with SIGKILL right after; markers are inserted into a healthy pipeline just before. 5 samples per run, two runs:

| Measure | Run 1 median / max | Run 2 median / max |
| --- | --- | --- |
| Kill until the proxy accepts the next keyed mutation | 36 / 42 ms | 33 / 39 ms |
| Kill until the committed start is observed running | 537 / 744 ms | 662 / 747 ms |
| Healthy pipeline: marker insert until in ClickHouse | 554 / 763 ms | 689 / 781 ms |

- The healthy pipeline kept the same run in every sample: a controller loss does not interrupt replication.
- These kills land after the start was already delivered or before it was claimed. A kill while holding a claim (`e03`, `e04`) waits for the claim to expire: about `claim_ttl_ms` plus one poll. With the default 10 s, plan for that.
- Small samples on one laptop. They show behavior, not a service level. The database and the proxy are single points of failure.

## Resetting

```sh
./scripts/reset.sh      # docker compose down -v && up -d --wait: wipes data, slots, ETL state
```

Stopping the worker or the containers (`docker compose stop`) without `-v`
keeps volumes, slots and ETL state, so the next start resumes.

## Known limitations (summary)

Full list in [docs/guarantees.md](docs/guarantees.md#known-limitations).

- **One shared database.** Any number of controller replicas may run, but the orchestration PostgreSQL is a single point of failure for management (not for replication). The demo proxy is one process too.
- **Recovery after a sender crash waits for its claim** (`claim_ttl_ms`, 10 s by default) plus a fresh worker poll.
- **Explicit moves only.**
  - A binding changes only by an explicit handover, never by a missed heartbeat.
  - A handover stops the pipeline before it starts elsewhere: expect a short interruption.
  - Slot budgets are logical quotas from configuration. They are not observed slots.
  - Do not run an M1 `ro-worker run` with the same ETL identities.
- **No fencing.**
  - Recovery trusts the operator's statement that the old process is gone.
  - Every worker restart, graceful or not, needs a `recover` call.
- The REST API and the worker gRPC endpoints have no authentication or TLS. Keep them on loopback or a private network.
- If the process dies before a terminal failure is durably recorded, the next
  process tries that pipeline once more (documented crash window).
- `Running` means ETL started. It does not mean the destination is caught up.
  The controller does not track replication progress.

- Delivery is at-least-once (inherited from ETL). Validate the destination
  through `__current` views, not raw row counts.
- Duplicate prevention is local to one process. Across workers it comes from
  retirement and quiescence evidence, not from fencing in the destination.
- `Running` means ETL's `Pipeline::start()` returned. It does not mean the
  initial copy finished or that the destination is caught up.
- A pipeline whose execution panicked or had to be force-cancelled is
  quarantined (`cleanup=UNCONFIRMED`) until the worker process restarts.
- No TLS for PostgreSQL.
- The demo and test configs **disable ETL memory backpressure**. On macOS,
  ETL counts reclaimable cache as used memory, crosses its 85% threshold, and
  pauses replication indefinitely. Leave it enabled (the default) elsewhere.
