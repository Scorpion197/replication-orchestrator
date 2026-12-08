# Architecture (Milestone 1)

This document describes what is implemented now. It will change as later
milestones land.

## Components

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

| Store | Owner | Contents |
| --- | --- | --- |
| source PostgreSQL | operator | data, publications, ETL apply/table-sync slots, ETL `etl` helper schema (installed by `prepare-source`) |
| ETL state PostgreSQL (separate instance) | ETL | `etl.replication_state`, `etl.replication_progress`, schemas, destination metadata, keyed by ETL identity |
| ClickHouse | ETL | one database per pipeline; `<schema>_<table>` plus `__current` views |
| orchestrator | none yet (M2) | worker state is in memory and starts as `Pending` after a restart |

The orchestrator never writes ETL-owned state, never drops slots, and never
resets checkpoints.
