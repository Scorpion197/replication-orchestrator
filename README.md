# replication-orchestrator

A fault-tolerant control plane for PostgreSQL replication pipelines, built in
Rust on top of [Supabase ETL](https://github.com/supabase/etl). This is an
independent project, not Supabase's managed control plane.

**Status: Milestone 1, the replication runtime.** A single worker process
embeds Supabase ETL and supervises many independent PostgreSQL → ClickHouse
pipelines: it starts, stops, restarts and reports them, enforces local
uniqueness and capacity, contains failures, and shuts down gracefully. There
is no network API, controller, scheduler or fencing yet (see
[the roadmap](docs/milestone1.md#3-implementation-roadmap)).

- [docs/architecture.md](docs/architecture.md): components, concurrency model, lifecycle
- [docs/guarantees.md](docs/guarantees.md): what is and is not guaranteed, plus known limitations
- [docs/decisions.md](docs/decisions.md): design decisions and trade-offs (answers spec §7)
- [docs/manual-testing.md](docs/manual-testing.md): step-by-step manual test scenarios
- [docs/milestone1.md](docs/milestone1.md): the specification

## Repository layout

```text
crates/common/        ro-common: ids, config + validation, lifecycle/status types, secret refs
crates/replication/   ro-replication: ReplicationRuntime boundary, Supabase ETL adapter, fake runtime
crates/worker/        ro-worker: PipelineManager + supervisor, console, `ro-worker` binary
  tests/lifecycle.rs        UT-01..UT-15 (fake runtime, no infrastructure)
  tests/etl_integration.rs  IT-01..IT-09 (real PostgreSQL / ClickHouse / ETL state; #[ignore])
config/               demo.toml (no secrets) + local.env.example (throwaway dev credentials)
infra/                init SQL for the Compose services
scripts/              demo.sh (scripted lifecycle demo), reset.sh (wipe volumes)
docker-compose.yml    source PostgreSQL, ETL-state PostgreSQL, ClickHouse
```

## Versions (tested)

| Component | Version |
| --- | --- |
| Supabase ETL | git `35c8881d8affd0d3263488e6863d45bd00ee641c` (2026-12-08), pinned in `Cargo.toml`; lockfile committed |
| Rust | 1.100.1 tested; MSRV 1.95 (inherited from ETL) |
| PostgreSQL (source and ETL state) | `postgres:18.1` (ETL supports 14-19) |
| ClickHouse | `clickhouse/clickhouse-server:26.4` (ReplacingMergeTree needs ≥ 23.5) |
| Docker / Compose | Docker 29.10, Compose v5.8 |
| Host | macOS (Apple Silicon); Linux is expected to work but was not exercised |

The workspace repeats ETL's `[patch.crates-io]` entries for `sqlx-core` and
`sqlx-postgres`: Cargo only applies patches from the root workspace, so every
downstream workspace has to repeat them.

## Quick start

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
cargo test --workspace                     # unit + lifecycle tests; no infrastructure needed

# Real-database integration tests (IT-01..IT-09), excluded from the default run:
docker compose up -d --wait
cargo test -p ro-worker --test etl_integration -- --ignored
```

The integration tests create uniquely named tables, publications, ETL
identities and ClickHouse databases, and drop only those objects (including
their replication slots), so they can run in parallel and alongside the demo.
Connection settings default to the Compose stack and can be overridden with
`RO_IT_SOURCE_HOST/PORT`, `RO_IT_STATE_HOST/PORT`, `RO_IT_CLICKHOUSE_URL` and
the `RO_*_PASSWORD` variables.

Results on the reference machine (observations, not performance claims):
`cargo test --workspace` passes 30 tests and ignores 9; the lifecycle suite
takes about 0.5 s and was stable over 10 consecutive runs; the integration
suite passes 9 of 9 in about 5-6 s and was stable over 3 consecutive runs on a
freshly reset stack (plus earlier runs before the reset).

## Resetting

```sh
./scripts/reset.sh      # docker compose down -v && up -d --wait: wipes data, slots, ETL state
```

Stopping the worker or the containers (`docker compose stop`) without `-v`
keeps volumes, slots and ETL state, so the next start resumes.

## Known limitations (summary)

Full list in [docs/guarantees.md](docs/guarantees.md#known-limitations).

- Delivery is at-least-once (inherited from ETL). Validate the destination
  through `__current` views, not raw row counts.
- Duplicate prevention is local to one worker process. Nothing stops a second
  worker from starting the same pipeline; that is M5 fencing.
- `Running` means ETL's `Pipeline::start()` returned. It does not mean the
  initial copy finished or that the destination is caught up.
- A pipeline whose execution panicked or had to be force-cancelled is
  quarantined (`cleanup=UNCONFIRMED`) until the worker process restarts.
- No TLS for PostgreSQL in M1.
- The demo and test configs **disable ETL memory backpressure**. On macOS,
  ETL counts reclaimable cache as used memory, crosses its 85% threshold, and
  pauses replication indefinitely. Leave it enabled (the default) elsewhere.
