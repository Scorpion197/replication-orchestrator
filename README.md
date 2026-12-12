# replication-orchestrator

A fault-tolerant control plane for PostgreSQL replication pipelines, built in
Rust on top of [Supabase ETL](https://github.com/supabase/etl). This is an
independent project, not Supabase's managed control plane.

**Status: Milestone 2, the persistent control plane.**

- **M1 (runtime).** A worker embeds Supabase ETL and supervises many
  independent PostgreSQL → ClickHouse pipelines, with local uniqueness,
  capacity, failure containment and graceful shutdown.
- **M2 (control plane).** `ro-controller` adds a REST API and a PostgreSQL
  catalog of pipeline definitions and desired state. A reconciler converges
  the worker to that intent, even after restarts.

Healthy replication never depends on the controller or its database. M2 is
single-instance: there are no remote workers, scheduler, fencing or HA (see
[the roadmap](docs/milestone2.md#15-revised-roadmap-after-m2)).

- [docs/architecture.md](docs/architecture.md): control plane, reconciliation, runtime, concurrency
- [docs/guarantees.md](docs/guarantees.md): invariants with test evidence, crash windows, limitations
- [docs/decisions.md](docs/decisions.md): design decisions (answers M2 §14 and M1 §7)
- [docs/manual-testing-m2.md](docs/manual-testing-m2.md): step-by-step control-plane tests
- [docs/manual-testing.md](docs/manual-testing.md): step-by-step worker (M1) tests
- [docs/milestone1.md](docs/milestone1.md), [docs/milestone2.md](docs/milestone2.md): the specifications

## Repository layout

```text
crates/common/        ro-common: ids, config + validation, lifecycle/status types, secret refs
crates/replication/   ro-replication: ReplicationRuntime boundary, Supabase ETL adapter, fake runtime
crates/worker/        ro-worker: PipelineManager + supervisor, console, `ro-worker` binary
  tests/lifecycle.rs        M1 UT-01..UT-15 (fake runtime, no infrastructure)
  tests/etl_integration.rs  M1 IT-01..IT-09 (real databases; #[ignore])
crates/store/         ro-store: orchestration schema + migrations, Catalog trait, PgStore, MemStore
  migrations/               versioned SQL (sqlx::migrate!)
  tests/pg.rs               DB-01..DB-06 (orchestration-db; #[ignore])
crates/controller/    ro-controller: API, reconciler, assess(), profiles, `ro-controller` binary
  tests/reconcile.rs        M2 UT-01..UT-18 (fake runtime + in-memory store, no infrastructure)
  tests/api_pg.rs           DB-07..DB-10 (orchestration-db + fake runtime; #[ignore])
  tests/e2e.rs              M2 IT-01..IT-10 (real ETL through the REST API; #[ignore])
config/               demo.toml (worker), controller.toml (control plane), local.env.example
infra/                init SQL for the Compose services
scripts/              setup / controller / cp (API client) / counts / add-rows / worker / demo / reset
docker-compose.yml    source PostgreSQL, ETL-state PostgreSQL, orchestration PostgreSQL, ClickHouse
```

## Versions (tested)

| Component | Version |
| --- | --- |
| Supabase ETL | git `35c8881d8affd0d3263488e6863d45bd00ee641c` (2026-12-08), pinned in `Cargo.toml`; lockfile committed |
| Rust | 1.100.1 tested; MSRV 1.95 (inherited from ETL) |
| PostgreSQL (source, ETL state, orchestration) | `postgres:18.1` (ETL supports 14-19) |
| Axum / SQLx | 0.8.9 / 0.9.1 (SQLx shares ETL's patched driver) |
| ClickHouse | `clickhouse/clickhouse-server:26.4` (ReplacingMergeTree needs ≥ 23.5) |
| Docker / Compose | Docker 29.10, Compose v5.8 |
| Host | macOS (Apple Silicon); Linux is expected to work but was not exercised |

The workspace repeats ETL's `[patch.crates-io]` entries for `sqlx-core` and
`sqlx-postgres`: Cargo only applies patches from the root workspace, so every
downstream workspace has to repeat them.

## Quick start: control plane (M2)

```sh
# 1. Infrastructure, credentials, source helpers (wipes local volumes)
./scripts/setup.sh

# 2. Run the controller: API on 127.0.0.1:8080, logs in /tmp/ro-controller.log
./scripts/controller.sh
#    (equivalent: set -a; source config/local.env.example; set +a
#                 cargo run -p ro-controller -- run --config config/controller.toml)
```

In a second terminal, create a pipeline, start it, and watch it converge:

```sh
BASE=http://127.0.0.1:8080
curl -s -X POST $BASE/v1/pipelines -H 'Content-Type: application/json' -d '{
  "id": "orders", "etl_identity": "cp_orders", "source_profile": "source-local",
  "publication": "orders_pub", "destination_profile": "clickhouse-local",
  "destination_namespace": "cp_orders", "state_profile": "etl-state-local" }'
#  201, desired_state "stopped", generation 1

curl -s -X POST $BASE/v1/pipelines/orders/start
#  202 {"id":"orders","desired_state":"running","generation":2,"changed":true}

./scripts/cp.sh status
#  orders  desired=running observed=running condition=converged reason=running generation=2 run=<incarnation>-1
./scripts/counts.sh cp
```

Then try a restart (Ctrl-C and run `./scripts/controller.sh` again: running
pipelines resume and stopped ones stay stopped). Also try an outage of the
orchestration store (`docker compose stop orchestration-db`: replication
continues, the API returns 503, and everything recovers after `docker compose
start orchestration-db`). The full walkthrough, including terminal failure and
retry, is in [docs/manual-testing-m2.md](docs/manual-testing-m2.md).

### API

| Method | Path | Success | Notes |
| --- | --- | --- | --- |
| POST | `/v1/pipelines` | 201 created, 200 identical replay | 409 `pipeline_exists` / `identity_conflict`; 422 `invalid_definition` with per-field `issues` |
| GET | `/v1/pipelines` | 200 | ordered by id, no pagination |
| GET | `/v1/pipelines/{id}` | 200 | definition, desired vs observed, condition, reason, run, durable failure |
| POST | `/v1/pipelines/{id}/start` | 202 changed, 200 already desired | does not wait for replication |
| POST | `/v1/pipelines/{id}/stop` | 202 changed, 200 already desired | does not wait for termination |
| POST | `/v1/pipelines/{id}/retry` | 202 | body `{"expected_generation": N}`; 409 `retry_rejected` unless that generation is blocked, its run is gone and cleanup is confirmed |
| GET | `/healthz` | 200 | liveness |
| GET | `/readyz` | 200 / 503 | store reachable, reconciler running, accepting requests |

Errors look like `{"error": {"code", "message", "issues"?}}`. Other codes:
404 `pipeline_not_found`, 503 `store_unavailable` (nothing acknowledged; for
writes, re-read before retrying) and `shutting_down`, 500 `internal`.
Responses never contain hosts or credentials: requests name **profiles** from
`config/controller.toml`.

Conditions: `converged`, `pending`, `waiting_for_capacity`, `blocked`,
`unknown`. The `reason` field gives the cause, for example
`terminal_failure`, `cleanup_unconfirmed` or `previous_run_stopping`.
`etl_identity` follows ETL's slot naming rule: `[a-z0-9_]`, at most 28
characters. The destination namespace (ClickHouse database) must already exist.

### Controller CLI and configuration

```text
ro-controller run --config <file>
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
| `store.connect_timeout_ms` / `statement_timeout_ms` | 3000 / 3000 | bound every store call; an operation is capped at their sum + 0.5 s |
| `worker.*`, `pipeline_defaults` | as for M1 | capacity, grace/abort budgets, and options for pipelines created without `options` |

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
cargo test --workspace                     # unit, lifecycle and reconciliation tests; no infrastructure

# Database-backed suites, excluded from the default run:
docker compose up -d --wait
cargo test -p ro-worker --test etl_integration -- --ignored                 # M1 IT-01..IT-09
cargo test -p ro-store --test pg -- --ignored                               # DB-01..DB-06
cargo test -p ro-controller --test api_pg -- --ignored                      # DB-07..DB-10
cargo test -p ro-controller --test e2e -- --ignored --test-threads=3        # M2 IT-01..IT-10
```

The M2 tests create one throwaway orchestration database per test on
`orchestration-db` (port 5442) and drop it at the end. The store-outage tests
(DB-08, IT-08) cut connections through an in-test TCP proxy instead of
stopping the container, so suites can run in parallel. A test that fails part
way can leave its fixtures behind; `./scripts/reset.sh` clears everything.

The integration tests create uniquely named tables, publications, ETL
identities and ClickHouse databases, and drop only those objects (including
their replication slots), so they can run in parallel and alongside the demo.
Connection settings default to the Compose stack and can be overridden with
`RO_IT_SOURCE_HOST/PORT`, `RO_IT_STATE_HOST/PORT`, `RO_IT_CLICKHOUSE_URL` and
the `RO_*_PASSWORD` variables.

Results on the reference machine (observations, not performance claims):

- `cargo test --workspace` passes 55 tests and ignores 29.
- The M2 reconciliation suite (18 tests) takes about 0.3 s and passed 15
  consecutive runs.
- DB-01..06 pass in about 1-2 s, and DB-07..10 in about 2.5 s.
- The M2 end-to-end suite passes 10 of 10 in about 11-13 s and passed 5
  consecutive runs.
- The M1 integration suite still passes 9 of 9 in about 6 s.

## Resetting

```sh
./scripts/reset.sh      # docker compose down -v && up -d --wait: wipes data, slots, ETL state
```

Stopping the worker or the containers (`docker compose stop`) without `-v`
keeps volumes, slots and ETL state, so the next start resumes.

## Known limitations (summary)

Full list in [docs/guarantees.md](docs/guarantees.md#known-limitations).

- M2 is single-instance. Run one `ro-controller`, and do not run an M1
  `ro-worker` with the same ETL identities. Confirm the old process exited
  before starting a new one.
- The API has no authentication or TLS and is meant for loopback only.
- If the process dies before a terminal failure is durably recorded, the next
  process tries that pipeline once more (documented crash window).
- `Running` means ETL started. It does not mean the destination is caught up.
  The controller does not track replication progress.

- Delivery is at-least-once (inherited from ETL). Validate the destination
  through `__current` views, not raw row counts.
- Duplicate prevention is local to one process. Nothing stops a second
  process from starting the same pipeline; safe takeover is M5.
- `Running` means ETL's `Pipeline::start()` returned. It does not mean the
  initial copy finished or that the destination is caught up.
- A pipeline whose execution panicked or had to be force-cancelled is
  quarantined (`cleanup=UNCONFIRMED`) until the worker process restarts.
- No TLS for PostgreSQL.
- The demo and test configs **disable ETL memory backpressure**. On macOS,
  ETL counts reclaimable cache as used memory, crosses its 85% threshold, and
  pauses replication indefinitely. Leave it enabled (the default) elsewhere.
