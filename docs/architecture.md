# Architecture (Milestones 1-7)

This document describes what is implemented now. It starts with the newest
layer (M6 replicas), then M5 handover, M4 placement, M3 distributed execution
and the M2 control plane; the rest describes the M1 worker runtime, which is
unchanged apart from the small additions listed under "Runtime boundary".

## Observability and verification (Milestone 7)

Diagnostic only. No component reads a metric, a log or an alert to make a decision.

```text
 controllers (3) --/metrics--+
 workers (3)     --/metrics--+--> Prometheus --> Grafana, alert rules --> runbooks
 collector       --/metrics--+
     |  read-only role, READ ONLY transactions
     +--> orchestration catalog (one snapshot)
     +--> each source cluster (pg_replication_slots, pg_control_system)
```

- **Process metrics.** `ro-telemetry` installs one Prometheus recorder per process. Controllers record their own API, store, reconcile and dispatch activity. Workers record local runs, commands and retirements, and the ETL engine's own metrics reach the same recorder.
- **Collector.** `ro-controller collect` runs separately. Every interval it takes one consistent catalog snapshot and, per source cluster, reads managed slots with server-side WAL distances. Each group has its own freshness. Stale or failed groups export only freshness series.
- **Logs.** `RO_LOG_FORMAT=json` gives structured logs. HTTP spans carry `x-request-id`; outbox and worker logs carry `command_id`, `pipeline_id`, `generation` and incarnation.
- **Harness (`crates/harness`).** A seeded workload with a transaction log, a logical verifier, marker timing with bounds, an open-loop scheduler, summary statistics, evidence records, an invariant observer and a declarative suite runner.
- **Test rigs.** `tests/support/ha.rs` runs three controller processes, the proxy and real workers. `tests/fleet` runs replicas and fake workers in one process, with an exact effect witness from the fake runtime.
- **Suites.** `chaos/scenarios.toml` (F01-F30) and `benchmarks/scenarios.toml` (B01-B11) map each scenario to tests, restoration steps and a result kind.

## Highly available control plane (Milestone 6)

```text
            clients ──► load balancer / ro-controller proxy (probes /readyz)
                          │            │            │
                     controller-a  controller-b  controller-c     (identical, no leader)
                          │  API, reconciler, scheduler, handover, outbox sweep, membership
                          ▼
                 orchestration PostgreSQL (the only shared state)
   intent · bindings · budgets · handovers · commands (outbox) · command_events
   worker_observations · api_requests · controllers · control_config
                          │
          claim ──► send stored bytes ──► worker (gRPC v1) ──► finish attempt
```

- **Replicas.** `ro-controller run --replica-id <id>` runs every component.
  Each process has an incarnation `<replica>-<time><pid><n>`. Any number may
  run at once on one database.
- **Mutations.** Every API mutation goes through `Controller::commit`. It runs
  one store transaction that applies the change and records the idempotency
  key (`crates/controller/src/service.rs`, `crates/store/src/pg/ops.rs`).
- **Idempotency.** A middleware in `crates/controller/src/api.rs` handles every
  POST and PUT. It looks up the key first and replays a stored answer.
  Otherwise it runs the handler with the key in a task-local, so the commit
  stores it. After a 2xx answer it stores the full body.
- **Outbox.** `crates/controller/src/outbox.rs::deliver` is the only path to a
  state-changing worker RPC:
  1. `prepare_command`: insert the row, or check the existing one matches.
  2. `claim_command`: one transaction locks the row, re-checks authority, sets
     `may_have_escaped`, bumps `attempt`, sets the claim and expiry.
  3. Send exactly the stored bytes.
  4. `finish_attempt`: write the outcome only if the attempt is still current.
  - A periodic sweep (`outbox::run`) supersedes commands that lost authority.
- **Command states.** `ready` → `claimed` → `awaiting_observation` →
  `resolved` (effect seen). `superseded_unsent` and `superseded` are final.
  A resolved or awaiting command is claimed again only after a newer worker
  snapshot and its backoff.
- **Observations.** Each replica polls each worker itself. A verified
  snapshot is also published to `worker_observations` (conditional on
  incarnation and sequence). `membership::run` refreshes a local copy, which
  the API uses when the local poll is stale. Decisions use only local
  observations.
- **Recovery blocker.** An unexpected incarnation sets
  `workers.blocked_incarnation`. Every allocation, dispatch and claim checks
  it in its transaction.
- **Membership.** `membership::run` registers the replica, heartbeats every
  `heartbeat_interval_ms`, re-checks the configuration revision and marks the
  replica stopped on exit. The `controllers` table is diagnostics only.
- **Configuration.** `AppConfig::config_revision()` hashes the roster,
  clusters and profiles. `control_config` holds the adopted one. A replica
  with another revision sets `config_problem`: unready, mutations 503,
  reconciler, scheduler and handover passes skipped.
- **Transactions.** READ COMMITTED with explicit row locks. `retrying` reruns
  the whole transaction on 40001/40P01 (3 times) and 23505 (once).
- **Readiness.** `/readyz` is 200 only with the store reachable, the
  configuration adopted and the components running. It reports
  `replica_id`, `incarnation` and `config_revision`.
- **Shutdown.** SIGTERM stops the API and loops, releases this incarnation's
  claims, marks the replica stopped and contacts no worker.
- **Fault seams.** `RO_FAULT=after_claim=abort,before_send=pause:5000,...`
  (points `after_claim`, `before_send`, `after_send`; actions `abort`, `drop`,
  `pause:<ms>`). For tests and manual checks only.
- **Proxy.** `ro-controller proxy --listen <addr> --backends <a,b,c>`
  (`crates/controller/src/proxy.rs`): round-robin over ready replicas. It
  cuts open connections to a replica that becomes unready.

## Handover (Milestone 5)

```text
 request ──► waiting_for_target ──► target_reserved ──► retiring_origin ──► origin_safe
   (one active per pipeline)   (hold on target)     │ (origin frozen)       │
                                                    └► awaiting_evidence ───┘
                                                       (recovery mode)
 origin_safe ──► cutover_committed ──► completed        cancel: only before retiring_origin
```

- **Coordinator.** `crates/controller/src/handover.rs` runs one loop with
  bounded concurrency (`handover_concurrency`). Each pass rereads the store
  and advances each active handover by at most a few steps. No transaction is
  held across an RPC.
- **Target.** Chosen by the M4 policy without the origin and maintenance
  workers. The source quota is not charged again.
- **Retirement.** The coordinator commits `retiring_origin` (this freezes the
  origin), then sends `RetireAssignment`. It replays the same command id until
  the inventory shows the correlated tombstone.
- **Worker side.** `crates/worker/src/agent.rs` installs the tombstone and
  requests the stop under the ledger lock. When the run's task ends it checks
  cleanup, the run's effects report and the runtime's quiescence probe.
- **Evidence.** A `Retired` tombstone becomes the evidence for planned moves.
  For recovery the operator posts structured evidence.
- **Cutover.** One store transaction (see [decisions.md](decisions.md#decisions-m5)).
  After it, ordinary reconciliation starts the new assignment on the target.
- **Completion.** Running intent: the target reports `running` for the
  current generation. Stopped intent: converged with nothing reserved.
- **Assess.** Only the current assignment's execution counts. A frozen
  pipeline gets no action and no release.
- **Drain.** A maintenance flag on the worker row. The scheduler and admission
  skip the worker, and the coordinator requests a handover per binding.


## Replication-aware placement (Milestone 4)

```text
 start intent ──► queue (FIFO, durable queue_seq)
                      │ scheduler pass: snapshot -> ro_scheduler::place -> store.place
                      ▼
   one transaction: binding + source reservation + execution reservation
                      │
 per-worker reconciler: admit (bound pipelines) -> record dispatch -> ApplyIntent
                      │
 fresh ordered observation of absence -> release execution reservation
```

- **Two kinds of budget.**
  - Source clusters: `[source_clusters.<id>]` gives a `managed_slot_budget` in logical slot units and the source profiles that reach the cluster.
  - Workers: `max_executions` per roster entry. The effective limit is `min(configured, freshly reported)`.
- **Resource declaration.**
  - Each pipeline declares `slot_demand` or `tables` (demand = 1 apply + min(tables, `max_table_sync_workers`)).
  - It is stored once, next to the immutable definition.
- **Two kinds of reservation.**
  - Source reservation: one per binding, for the binding's whole life. Never released in M4.
  - Execution reservation: zero or one per binding, while an execution may exist or a start may be in flight.
- **Policy** (`crates/scheduler`, pure):
  - Hard filters: worker blocked, missing profiles, no capacity, source quota.
  - Score: lowest projected utilization `(reserved+1)/limit`, exact. Ties broken by worker id.
  - `plan()` charges each placement to the snapshot, so a batch stays consistent.
- **Scheduler loop** (`scheduling.rs`).
  - First it synchronizes the configured budgets into the store.
  - Each pass reads the catalog and the fleet snapshot, and walks the FIFO queue of unbound running intents. A rotating window of `scan_limit` entries means skipped entries do not block later ones.
  - It commits at most `max_placements_per_pass` placements.
  - Waits (`waiting_for_source_budget`, `no_eligible_worker`, ...) are kept in memory and shown in status.
- **Admission.** For a bound pipeline, the reconciler reserves the execution unit on its own worker (`admit`) before recording a start dispatch. It never relocates the pipeline.
  - `record_dispatch` for a start also requires a matching reservation.
- **Release.** `assess()` sets `release` only on ordered evidence:
  - Stopped, and nothing ever dispatched to this incarnation.
  - Or the stop recognized at this generation, with confirmed cleanup.
  - Or a durable terminal failure with confirmed cleanup.
  - The store deletes the reservation only if the generation is still current.
- **Lock order** in every allocation transaction: source budget row, then worker budget row, then pipeline row.
- **Inconsistency.** A live execution without a reservation blocks new work on that worker (`resource_accounting_inconsistent`). The execution is never stopped automatically.
- **Catalog additions** (migration `0003`):
  - `pipelines`: resource declaration, `assignment_origin`, placement decision JSON, `queue_seq` and `queued_at`.
  - New tables: `source_budgets`, `worker_budgets`, `source_reservations` and `execution_reservations`.

### Synthetic policy measurements

`cargo run --release -p ro-scheduler --example bench`

Setup:
- Apple M1, rustc 1.100.1, release build, best of 20 runs.
- 8 source clusters with budget pipelines/2 each. Every worker resolves 6 of 8 source profiles.
- Worker limits 4-16; 1 in 20 workers is stale. Slot demand 1-5.

| Pipelines | Workers | Placed | No fit | Whole `plan()` | Per decision |
| --- | --- | --- | --- | --- | --- |
| 100 | 10 | 95 | 5 | 0.17 ms | 1.7 µs |
| 100 | 100 | 97 | 3 | 1.1 ms | 10.9 µs |
| 1,000 | 10 | 103 | 897 | 1.1 ms | 1.1 µs |
| 1,000 | 100 | 970 | 30 | 6.8 ms | 6.8 µs |

- A linear scan of the candidates per decision is fast enough. Nothing is optimized.
- This is the pure policy only. It is not end-to-end scheduling latency and not ETL throughput.

## Distributed execution (Milestone 3)

```text
             REST (loopback)
 operator ───────────────► ro-controller ─────────► orchestration PostgreSQL
                            │  per worker:          (catalog, bindings, dispatches,
                            │  poller + reconciler   authorized incarnations)
                gRPC (poll + commands)
             ┌──────────────┴──────────────┐
             ▼                             ▼
     ro-worker serve (worker-a)     ro-worker serve (worker-b)
     Agent ─► PipelineManager       Agent ─► PipelineManager
             │  Supabase ETL                │  Supabase ETL
             ▼                              ▼
   source PostgreSQL ──► ClickHouse   (ETL state in its own PostgreSQL)
```

- **Separate processes.** The controller never runs ETL, and it has no source or destination credentials.
- **Protocol.** `replication.worker.v1` (see [protocol.md](protocol.md)): `DescribeWorker`, `ListExecutions` and `ApplyIntent`.
- **Polling.** Each worker has one poller that sends describe, then inventory, every `poll_interval_ms`.
  - The first contact with an empty worker authorizes its incarnation.
  - Any other incarnation is `RecoveryRequired`.
- **Reconciliation.** Each worker has one reconciler. A pass reads the catalog, keeps the pipelines bound to that worker, and runs the M2 `assess()` against the latest trusted inventory.
  - Stops and failure markers go first, concurrently.
  - Starts follow, oldest intent first.
- **Dispatch.** The controller first writes a dispatch row with a conditional upsert. The row is written only if the generation, desired state, assignment and authorized incarnation are still current. Only then does it send the RPC with a deadline.
  - A lost reply is never resent until a newer inventory has been read.
- **Worker agent.** A per-pipeline watermark records the generation, intent and admitted run, and is checked and advanced under one lock.
  - Starts go through the M1 `PipelineManager`, so capacity, supervision and cleanup semantics are unchanged.
- **Catalog additions** (migration `0002`):
  - `pipelines`: `worker_id`, `assignment_id` and `assigned_at`, immutable once set.
  - New table `workers`: authorized and previous incarnation, plus the recovery reason.
  - New table `dispatches`: the last command per pipeline.
- **Shutdown.**
  - A controller shutdown never contacts the workers.
  - A worker shutdown (SIGTERM) first refuses new starts, then stops its own executions as in M1.

## Control plane (Milestone 2)

One process, `ro-controller`, contains two independently managed parts: the
**management components** (HTTP API and reconciler) and the **worker runtime**
(the M1 `PipelineManager`). The runtime is created first and outlives the
management components; they hold a handle to it but do not own its tasks.

```mermaid
flowchart TD
    O[operator / curl] --> A[Axum API<br/>/v1/pipelines, /healthz, /readyz]
    A -->|commit intent| S[(orchestration PostgreSQL<br/>pipelines table)]
    A -.->|wake-up hint| R
    R[reconciler<br/>periodic full rescan] -->|read intent| S
    R -->|record terminal failure<br/>conditional on generation| S
    R <-->|register / start / stop / observe| W[M1 PipelineManager]
    W --> E1[ETL pipeline A] & E2[ETL pipeline B]
    E1 & E2 --> P[(source PostgreSQL)]
    E1 & E2 --> T[(ETL state PostgreSQL)]
    E1 & E2 --> D[(ClickHouse)]
```

| Crate | Responsibility |
| --- | --- |
| `ro-store` | Versioned migrations (`crates/store/migrations`, applied with `sqlx::migrate!`), the `Catalog` trait, `PgStore` (SQLx), and `MemStore` (feature `mem`, fault injection for tests). |
| `ro-controller` | Config and connection profiles, the pure `assess` decision function, the application service, the reconciler, the Axum API, the `ControlPlane` component harness and the `ro-controller` binary. |

ETL does not know the controller exists. Nothing in `ro-replication` or the
supervisor reads the catalog, so a running execution needs neither the
controller nor the orchestration store.

### Persistent model

One row per pipeline in `pipelines` (migration `0001_pipeline_catalog.sql`):

| Columns | Meaning |
| --- | --- |
| `id`, `etl_pipeline_id`, `publication`, `*_profile`, `*_scope`, `destination_namespace`, `options` | Immutable definition. A trigger rejects any change. |
| `desired_state`, `generation` | Operator intent and its revision. Creation is generation 1, desired `stopped`. |
| `failure_*` | The last durably recorded terminal failure, tagged with the generation it blocks. |
| `created_at`, `updated_at` | Audit: creation and last intent change. |

Unique constraints: `(source_scope, etl_pipeline_id)` (slot namespace on a
source cluster), `(state_scope, etl_pipeline_id)` (ETL state namespace) and
`(destination_scope, destination_namespace)` (ClickHouse database). Scopes are
the canonical `host:port[/db]` of the profile when the pipeline was created.
Nothing replication-specific (LSNs, slots, table states) is stored.

Generation rules: a start or stop that changes the desired state increments
it; one that does not is a no-op (HTTP 200, generation unchanged); `retry`
increments it. It never decreases (also enforced by the trigger).
A pipeline is **blocked** when `desired_state = running` and
`failure_generation = generation`.

### Linearization points

Every mutation is one SQL statement, so the database serializes concurrent
requests and the last committed intent wins:

- create: `INSERT`. On a unique violation the row is re-read: an identical
  definition returns 200 with the existing resource; anything else is 409.
- start/stop: `UPDATE ... SET desired_state = $2, generation = generation + 1
  WHERE id = $1 AND desired_state <> $2`.
- retry: `UPDATE ... SET generation = generation + 1 WHERE id = $1 AND
  generation = $expected AND desired_state = 'running' AND failure_generation
  = $expected`. Only one request per failed generation can match.
- record failure: `UPDATE ... WHERE id = $1 AND generation = $g AND
  desired_state = 'running' AND failure_generation IS DISTINCT FROM $g`. An
  outcome from an older generation cannot block a newer one.

The API responds only after the statement returns. A timeout or connection
error becomes 503 `store_unavailable` and no runtime action is taken.

### Reconciler

```text
loop:
  records = store.list()            -- failure: back off (500 ms .. 15 s), take no action
  phase 1 (≤ action_concurrency pipelines at a time):
      assess(record, runtime.observe(id), worker capacity)
      Stop            -> re-read the record, re-assess, runtime.stop(id)
      Adopt(run)      -> runtime.adopt(id, run, generation)
      RecordFailure   -> store.record_failure(...)   (failure: keep blocking, retry next pass)
  phase 2: pipelines wanting a start, oldest intent first:
      re-read the record, re-assess, register the spec, runtime.start(id, generation)
  wait for: the interval (2 s), an API commit, or any runtime state change
```

- **No lost commands.** Every pass re-reads the full catalog. The API's wake-up
  is only a hint, so a crash between commit and notification delays the action
  until the next pass.
- **Per-pipeline serialization** comes from the single reconciler task: each
  pass touches a pipeline at most once and passes do not overlap. No lock is
  held across store or runtime I/O.
- **Admission** stays with M1. `PipelineManager::start` is the final atomic
  guard against duplicates, capacity overflow and unconfirmed cleanup.
- **Fairness.** Stops run in phase 1 and never wait for capacity. Starts are
  ordered by `updated_at`, so the longest-waiting intent is admitted first.

### The decision function

`assess(record, observation, worker)` is pure. The API uses it to report
status, the reconciler to choose an action:

| Desired | Observed | Condition / reason | Action |
| --- | --- | --- | --- |
| any | observation unavailable | `unknown` / `runtime_observation_unavailable` | none |
| stopped | starting, running | `pending` / `stop_pending` | stop |
| stopped | stopping | `pending` / `stopping` | none |
| stopped | none, pending, stopped | `converged` / `stopped` | none |
| stopped | failed, cleanup confirmed | `converged` / `stopped_after_failure` | none |
| stopped | failed, cleanup unconfirmed | `blocked` / `cleanup_unconfirmed` | none |
| running | starting / running | `pending` / `starting`, `converged` / `running` | adopt the run if it carries an older generation |
| running | stopping | `pending` / `previous_run_stopping` | none |
| running | failed, run of the current generation | `blocked` / `terminal_failure[_not_recorded]` | record failure if not durable |
| running | stored failure for current generation | `blocked` / `terminal_failure` | none |
| running | failed earlier run, cleanup unconfirmed | `blocked` / `cleanup_unconfirmed` | none |
| running | profile missing or moved | `blocked` / `definition_unavailable` | none |
| running | worker full | `waiting_for_capacity` / `worker_capacity_exhausted` | none |
| running | none, pending, stopped, superseded failure | `pending` / `start_pending` | start |

### Runs and generations

Each start passes the intent generation to the runtime, which stores it in
`RunInfo.generation`. The run's outcome is therefore tied to the intent that
caused it, even after the management components restart. A run that is still
alive when newer Running intent appears (for example stop and start committed
between two passes) is **adopted**: it is relabelled with the new generation
and not restarted. Run identities shown by the API are `<incarnation>-<n>`.
The incarnation is derived from the process start time and PID, so ids do not collide across restarts.

### Runtime boundary

The `Runtime` trait (`register`, `observe`, `capacity`, `start`, `stop`,
`adopt`, `changes`, `run_label`) is implemented by `LocalRuntime` over
`PipelineManager`. M2 added to the manager: `register(spec)` (dynamic,
validated against the existing pipelines), `start_for_generation`,
`assign_generation`, and `RunInfo.generation`. The calls are synchronous and
non-blocking because the manager never holds its lock across I/O. A remote
worker in M3 would implement the same operations over the network, with
`observe` able to return `Unavailable`.

### Component lifecycle

`ControlPlane::start(controller, settings, {listen, reconcile})` spawns the
HTTP server and the reconciler. `ControlPlane::stop()` stops accepting
mutations, cancels both and waits for them. It does not touch the runtime. A
new `ControlPlane` over the same runtime and store adopts the live runs. This
is the seam the tests use for "management restart while the worker survives".

Process shutdown (SIGTERM/SIGINT): stop the management components, then
`PipelineManager::shutdown()` with the M1 grace and abort budgets, then print
the report. Desired states are not modified, and a second signal exits 130.

### Readiness

`/healthz` is liveness and always returns 200 while the process serves HTTP.
`/readyz` returns 200 only when the store answers `SELECT 1`, the reconciler
is running and the components accept requests. Otherwise it returns 503, with
details. Readiness is about management only. Do not wire it to anything that
restarts the process, because that would kill healthy replication.

## Components (worker runtime, Milestone 1)

```mermaid
flowchart TD
    CLI[ro-worker binary<br/>bootstrap, signals, console] --> M[PipelineManager<br/>admission, state, shutdown]
    M --> S1[supervisor task<br/>run A]
    M --> S2[supervisor task<br/>run B]
    S1 --> E1[execution task<br/>ReplicationRuntime::run]
    S2 --> E2[execution task]
    E1 & E2 --> ETL[EtlRuntime adapter<br/>PostgresStore + ClickHouseDestination + Pipeline]
    ETL --> PG[(source PostgreSQL)]
    ETL --> ST[(ETL state PostgreSQL)]
    ETL --> CH[(ClickHouse)]
```

| Crate | Responsibility |
| --- | --- |
| `ro-common` | Logical and ETL identities, `RunId`, TOML config and validation, lifecycle states, status snapshots, secret references and resolvers. No Tokio, no I/O. |
| `ro-replication` | The `ReplicationRuntime` boundary and its execution contract; `EtlRuntime` (Supabase ETL + ClickHouse); `FakeRuntime` (feature `fake`); credential redaction; `prepare_source`. |
| `ro-worker` | `PipelineManager` (lifecycle operations), the per-attempt supervisor, the console, logging, and the `ro-worker` binary. |

Lifecycle logic depends only on `ReplicationRuntime`. It never sees ETL
types, so the lifecycle tests run against `FakeRuntime` without databases.

## The replication boundary

```rust
pub trait ReplicationRuntime: Send + Sync + Debug + 'static {
    fn run(&self, spec: Arc<PipelineSpec>, ctx: RunContext)
        -> impl Future<Output = Result<(), ReplicationError>> + Send + 'static;
}
pub struct RunContext { run_id, shutdown: CancellationToken, ready: ReadySignal }
```

One call to `run` is one execution attempt. The contract:

1. call `ready.notify()` once initialisation completes;
2. on `shutdown` cancellation, abandon initialisation or run the engine's
   graceful drain, then release everything it owns;
3. return only after cleanup. `Ok(())` means a clean stop *after a shutdown
   request*, and `Err` carries a sanitized `ReplicationError { phase, kind,
   message }`.

`EtlRuntime::run` builds a fresh `PostgresStore` (keyed by the ETL identity,
on the configured state database), a `ClickHouseDestination` and an ETL
`Pipeline`, all per execution. Its three phases:

| Phase | What happens | Shutdown request during it |
| --- | --- | --- |
| init | resolve secrets, `PostgresStore::new` (store migrations), build destination, `validate_engine_support` | drop the in-flight step (no tasks spawned yet), return `Ok` |
| start | `Pipeline::start()` | drop the in-flight start, then `Pipeline::shutdown_and_wait()` (destination teardown) |
| steady | `ready.notify()`, await `Pipeline::wait()` | `Pipeline::shutdown()` and keep awaiting the *same* `wait()` future (drain ≤ `shutdown_drain_timeout_ms`, join workers, destination teardown) |

The adapter passes every error string through a `Redactor` that holds that
execution's resolved secret values.

## Pipeline vs execution attempt

A **pipeline** (`PipelineId`) is the persistent logical definition: its spec,
lifecycle state, last error, attempt count, and its stable ETL identity. An
**execution attempt** (`RunId`, unique and increasing per worker process) is
one call to `run`, from start admission until the supervisor joins its task.
Restarting a pipeline creates a new attempt with a new `RunId` and the same
ETL identity, so it reuses the same slot and durable state.

## Concurrency model

All lifecycle state for the worker sits in one `std::sync::Mutex<State>`.
Every operation is a short critical section that never awaits and never does
I/O, and acquiring the lock is the operation's linearization point:

| Operation | Under the lock |
| --- | --- |
| `start` | check not active → not shutting down → cleanup confirmed → `active < max`; reserve a slot; assign `RunId`; `→ Starting`; spawn the supervisor on a `TaskTracker` |
| `stop` | `Pending → Stopped`, or `Starting/Running → Stopping` plus cancel the attempt's token; idempotent otherwise |
| readiness | if `RunId` is current and the state is `Starting` → `Running` (stays `Stopping` if a stop already arrived) |
| completion | if `RunId` is current: classify the termination → `Stopped`/`Failed`; release the slot only if the task was joined |
| `shutdown` | set `shutting_down`, stop every active attempt, record them as shutdown targets |

Because start, capacity admission and shutdown serialise on one lock:

- concurrent starts of one pipeline admit exactly one attempt (M1-INV-01);
- admitted attempts never exceed `max_active_executions` (M1-INV-02);
- a start ordered after shutdown begins is rejected, and every start ordered
  before it is a shutdown target (UT-13).

Readiness and completion reports carry the `RunId` and are dropped when it
does not match the current attempt (M1-INV-03). A capacity slot is released
only after the supervisor has joined the execution task, so a restart can
never overlap its predecessor (M1-INV-04).

The lock is never held across an await, and status/list just clone
snapshots, so lifecycle operations stay responsive while ETL performs I/O
(UT-15). Clippy's `await_holding_lock` is set to `deny`.

## Supervision

Each attempt has two Tokio tasks:

- the **execution task** runs `runtime.run(...)`. It has its own task so that
  a panic is contained and shows up through the `JoinHandle`;
- the **supervisor task** owns that `JoinHandle` and selects over (a) the
  join result, (b) the readiness signal, and (c) a deadline that starts at the
  first stop request and lasts `stop_grace_period`.

When the deadline fires, the supervisor aborts the execution task and waits up
to `abort_timeout` for the abort to be confirmed. Possible terminations:

| Termination | State | Cleanup | Slot |
| --- | --- | --- | --- |
| returned `Ok` after a stop request | Stopped | confirmed | released |
| returned `Ok` without a stop request | Failed (UnexpectedCompletion) | confirmed | released |
| returned `Err` | Failed (StartupFailed / ExecutionError / ShutdownError, from `phase`) | confirmed | released |
| panicked | Failed (Panicked) | **unconfirmed** | released |
| aborted, then joined | Failed (ForcedCancellation) | **unconfirmed** | released |
| aborted, never joined | Failed (ForcedCancellation) | **unconfirmed** | **kept** (counted in `unconfirmed_tasks`) |

"Unconfirmed" means the ETL `Pipeline` was dropped instead of completing its
own teardown. Dropping it aborts ETL's workers but does not join them, and
destination teardown is skipped. The manager therefore refuses to start that
pipeline again in this process (`CleanupUnconfirmed`) until the worker
restarts.

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Starting: start
    Pending --> Stopped: stop
    Starting --> Running: ready signal
    Starting --> Stopping: stop
    Starting --> Failed: startup error / unexpected end / panic
    Running --> Stopping: stop / worker shutdown
    Running --> Failed: error / unexpected completion / panic
    Stopping --> Stopped: clean return
    Stopping --> Failed: error / panic / forced cancellation
    Stopped --> Starting: start (restart)
    Failed --> Starting: start, only if cleanup confirmed
```

`LifecycleState::can_transition_to` encodes this diagram, and every manager
transition asserts it.

**Observing completion.** `start` and `stop` return when the request is
accepted. Callers observe progress through `status`/`list` snapshots (each
carries a per-worker `version`), a `watch` change counter (`subscribe`), or
`wait_for(id, deadline, predicate)`.

**Readiness (`Running`).** The pinned ETL revision has no explicit readiness
API. `Running` means `Pipeline::start()` returned `Ok`: the source connection
succeeded, the publication exists, store caches are loaded, table states are
reconciled, destination startup ran, and the apply worker was spawned. It does
not mean the initial copy finished, that streaming has begun, or that the
destination has caught up. ETL may still be retrying table errors internally,
and those retries are not terminal failures.

## Shutdown

`PipelineManager::shutdown` rejects new starts, stops every active attempt,
closes the `TaskTracker` and waits for every supervisor, bounded by
`stop_grace_period + abort_timeout + 1s`. It returns a `ShutdownReport`
listing each targeted attempt's final state and cleanup status. `is_clean()`
is true only if every target ended `Stopped` with confirmed cleanup and
nothing was abandoned.

The binary maps SIGINT/SIGTERM (or the console's `shutdown`) to this call and
exits `0` only on a clean report. A second signal during shutdown exits
immediately with `130`; process termination is a last resort, not a graceful
stop.

## Persistence boundaries

The orchestration store (M2) holds only the catalog and intent. It is a
separate PostgreSQL service in the Compose stack (`orchestration-db`), so its
outage does not affect the source or ETL state.

| Store | Owner | Contents |
| --- | --- | --- |
| source PostgreSQL | operator | data, publications, ETL apply/table-sync slots, ETL `etl` helper schema (installed by `prepare-source`) |
| ETL state PostgreSQL (separate instance) | ETL | `etl.replication_state`, `etl.replication_progress`, schemas, destination metadata, keyed by ETL identity |
| ClickHouse | ETL | one database per pipeline; `<schema>_<table>` plus `__current` views |
| orchestration PostgreSQL (M2, separate instance) | controller | pipeline catalog, desired state, generation, terminal failure markers |
| worker process memory | worker | lifecycle state of executions; empty after a process restart |

The orchestrator never writes ETL-owned state, never drops slots, and never
resets checkpoints.
