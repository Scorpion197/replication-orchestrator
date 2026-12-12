# Decision record (Milestones 1 and 2)

Short records of decisions and trade-offs. The first section answers the M2
design questions (milestone2.md §14). The M1 answers (milestone1.md §7)
follow.

## Answers to M2 spec §14

1. **Linearization points.** Each mutation is a single SQL statement: an
   `INSERT` for create, and conditional `UPDATE`s for start, stop, retry and
   failure recording (see [architecture.md](architecture.md#linearization-points)).
   PostgreSQL row locks serialize concurrent writers, and the committed order
   is the order of intent. There are no multi-statement transactions, so none
   can be held across anything slow.
2. **Identity uniqueness without alias detection.** At creation, each profile
   resolves to a canonical scope (`host:port`, `host:port/db`,
   `scheme://host:port`). The scope is stored with the definition and
   unique-constrained together with the ETL identity or destination
   namespace. Aliases (two names for one server) are explicitly not detected.
   If a profile is later edited to point somewhere else, its pipelines are
   blocked (`definition_unavailable`) rather than silently moved.
3. **Simplest lossless reconciliation.** A periodic full rescan of the catalog
   (a single `SELECT`). Notifications from the API and runtime only shorten
   the wait. Losing one costs at most one interval.
4. **Per-pipeline serialization without long locks.** One reconciler task per
   control plane. A pass handles each pipeline at most once, and passes do not
   overlap. Inside a pass, up to `action_concurrency` pipelines are worked on
   concurrently, each by a single future. Runtime calls are synchronous and
   non-blocking. Store calls are bounded by pool and statement timeouts. M1's
   admission is still the final atomic check, because a status read followed
   by a start is not atomic.
5. **Associating outcomes with generations.** Every start passes the intent
   generation into the runtime (`RunInfo.generation`), so a run's outcome
   carries the generation it served. Failure writes are conditional on that
   generation still being current. A live run that predates newer Running
   intent is adopted (relabelled) instead of restarted, so its later failure
   counts against the intent it now serves.
6. **Telling failure types apart.** Internal ETL retries happen inside the
   execution, which stays Starting or Running, so the controller sees nothing.
   A terminal failure is an execution that ended `Failed` for the current
   generation. A transient store error is a failed `list`, which means backoff
   and no actions. An unknown observation is `Runtime::observe` returning
   `Unavailable`, reported as `unknown`, with nothing started. Capacity
   exhaustion is `waiting_for_capacity`, never a failure.
7. **No restart loop when the failure write fails.** The failed run stays in
   the runtime with its generation until something new is started, and nothing
   new can start for that generation. The runtime state therefore acts as the
   pending local marker (UT-16). The write is retried every pass.
8. **Capacity starvation.** Stops never wait for capacity and run before
   starts in every pass. Starts are admitted oldest intent first. A pipeline
   whose intent was withdrawn while it waited never starts (UT-10).
9. **Component vs process shutdown.** The `PipelineManager` and its
   supervisors are created by `main` and are not owned by the control plane.
   `ControlPlane` owns only the HTTP server and reconciler tasks, with its own
   `CancellationToken` and `TaskTracker`. Process shutdown stops the control
   plane first, then calls `PipelineManager::shutdown()`.
10. **Readiness.** "Can this process accept and act on management requests
    now?": the store is reachable, the reconciler is running, and the process
    is not shutting down. It says nothing about replication health, so it
    must not trigger a restart. In this single process, a restart would kill
    healthy pipelines.
11. **Testing the crash windows.** Commit, then crash before the action: start
    a control plane with the reconciler disabled, commit through the API, stop
    it, and start a new one with the reconciler (DB-07, plus a fake-store
    variant). IT-07 adds a real SIGKILL just after the 202s. Terminal outcome
    before durable recording: make the store reject writes while a run fails
    (UT-16). The whole-process variant of that window is documented in
    [guarantees.md](guarantees.md#crash-windows-documented-not-hidden), not
    tested.
12. **Path to M3.** `Runtime` already has the shape of a remote worker API:
    register, observe, start and stop by id, carrying generation labels, with
    `observe` allowed to fail. A remote worker would keep running its
    executions when the controller is unreachable, because ETL never asks for
    permission. Heartbeats would feed `observe` only and would never revoke a
    run.
13. **What would justify more coordination.** Moving a pipeline between
    workers needs proof that the old worker's destination writes and ETL state
    mutations have stopped, not just that the slot is free. Running more than
    one controller needs a single writer per pipeline action. Neither exists
    in M2, so neither leases nor epochs were added.

## Other decisions (M2)

- **Profiles in config, not in the API.** Requests name profiles, and
  connection details plus secret references stay in local configuration. The
  API therefore never accepts or returns credentials or host names.
  Unrecognised JSON fields are rejected, and deserializer messages have
  quoted values removed before they are returned.
- **Generation starts at 1.** Creation is generation 1 (Stopped). Every
  effective change adds one.
- **Idempotent mutations return 200, effective ones 202.** An identical
  create replay returns 200 with the existing resource. A conflicting one
  returns 409 `pipeline_exists`.
- **Last committed intent wins.** There are no optimistic preconditions on
  start/stop. Retry requires `expected_generation` because replaying it must
  not authorize another run.
- **Run ids carry a process incarnation** (`<incarnation>-<n>`), so failure
  markers stay unambiguous across restarts.
- **`MemStore` beside `PgStore`.** It exists to inject read and write failures
  deterministically. Atomicity is tested against real PostgreSQL (DB-01..06).
- **Store-outage tests use a TCP proxy** instead of `docker compose stop`, so
  they can run in parallel with tests that need the same database service.
  The manual test uses the real `docker compose stop`.
- **No persisted observation cache.** Observations are live and in-process,
  so there was nothing to gain and stale data to explain.

## Answers to M1 spec §7

1. **Definition vs attempt.** `PipelineSpec` and `PipelineId` describe the
   durable logical pipeline. An attempt is identified by a `RunId` (unique and
   increasing per process) and lives from admission until its task is joined.
   Status reports the current or last attempt (`RunInfo`) plus the last error,
   which is tagged with the `RunId` that produced it.
2. **Concurrency model.** One synchronous mutex over all lifecycle state.
   Critical sections never await. The linearization point of start, stop,
   capacity admission and shutdown is the lock acquisition (see
   [architecture.md](architecture.md#concurrency-model)). We rejected an actor
   or command loop because it adds a queue and a second place for state
   without making admission any more atomic.
3. **Communication.** Commands are direct method calls. Stop and shutdown
   requests travel through a per-attempt `CancellationToken`. Readiness is a
   `oneshot` (`ReadySignal`). Execution outcomes come from the `JoinHandle`.
   Status changes are published on a `watch` counter.
4. **Detecting unexpected completion and panics.** Each attempt runs on its
   own task, and a supervisor task owns that task's `JoinHandle`, so panics
   surface as `JoinError::is_panic`. All supervisors are tracked by a
   `TaskTracker` that shutdown waits on, so no task outlives the manager's
   accounting.
5. **Cancellation during initialisation.** The adapter races each startup
   step against the token. Before `Pipeline::start` it drops the step, since
   nothing has been spawned yet. During `start` it drops the start future
   (ETL only spawns workers at the very end of `start`) and then runs
   `shutdown_and_wait()`, which still tears down the destination.
6. **Stale results.** Readiness and completion reports carry the `RunId` and
   are applied only when it matches the pipeline's current active attempt.
   Since a restart also requires the previous supervisor to have finished, a
   stale report cannot exist through the public API. UT-12 drives old fake
   handles after two restarts to check this.
7. **Identity across restarts.** The ETL identity is explicit configuration
   (`etl_pipeline_id`), separate from the logical ID, and reused unchanged on
   every attempt. Validation rejects two pipelines that share an ETL identity
   on the same source cluster (shared slot names) or the same state database
   (shared checkpoints).
8. **Meaning of Running.** `Pipeline::start()` returned `Ok`. The pinned ETL
   has nothing finer; see [architecture.md](architecture.md#lifecycle) for
   what this does and does not imply.
9. **Keeping ETL out of lifecycle logic.** The `ReplicationRuntime` trait has
   one async method plus a context, and the manager is generic over it. All
   ETL types stay inside `ro_replication::etl_runtime`.
10. **Non-cooperative executions.** A grace deadline (default 45s, which must
    exceed ETL's drain budget) starts at the first stop request. After it
    passes, the task is aborted and we wait `abort_timeout` for the abort to
    be confirmed. The attempt becomes `Failed/ForcedCancellation` with
    cleanup unconfirmed, and the pipeline is quarantined in this process. The
    worker shutdown report is not clean, and the exit code is 1.
11. **Real recovery vs re-copy.** Integration tests assert that ETL's
    copy-history rows (`init`/`data_sync` in `etl.replication_state`) do not
    grow across restarts, that the apply checkpoint
    (`etl.replication_progress.flush_lsn`) does not regress, and that the
    apply slot survives. Logs confirm ETL selected the *existing* slot.
12. **Visible status and redaction.** Status exposes the IDs, state, run
    metadata (timestamps, attempt, `stop_requested`), cleanup status and the
    last error (kind, message, run). It contains no endpoints or credentials.
    Error text passes through a per-execution redactor of resolved secrets,
    and secrets exist only as env references until an execution starts.

## Other decisions

- **ETL pin.** `supabase/etl@35c8881d` (HEAD on 2026-12-08). Using it requires
  copying upstream's `[patch.crates-io]` for `sqlx-core`/`sqlx-postgres` into
  our root manifest. `etl-destinations` is used with the `clickhouse` feature
  only.
- **Separate ETL-state instance.** Compose runs a second PostgreSQL for
  ETL's durable state, so the persistence boundary is physical and ETL's
  `etl` tables can never fall into a source publication. Publications are
  always explicit table lists.
- **Non-superuser replication role.** `replicator` has only `LOGIN
  REPLICATION` and `SELECT`. ETL's source helpers and DDL event trigger are
  installed by `ro-worker prepare-source` (which calls the public
  `etl::migrations::run_source_migrations`), and the adapter sets
  `run_source_migrations = false`.
- **Replica identity FULL** on the demo tables. ETL warns that, for the
  ClickHouse destination, updates which omit unchanged TOASTed values are
  rejected unless the identity is FULL.
- **Permanent slots and `drain_on_shutdown = true`**, which are upstream's
  defaults and are required for durable resume and graceful stop.
- **TOML configuration.** Strict (`deny_unknown_fields`), validated as a
  whole, and every issue reported with a path.
- **Synchronous `start` and `stop`.** They only take a lock and spawn, so
  making them `async` would add nothing. They must run inside a Tokio runtime
  and never block.
- **Minimal CLI.** Hand-rolled argument parsing and a line console avoid
  pulling in `clap` for three subcommands. An interactive CLI is optional in
  the spec.
- **Memory backpressure exposed as an option.** See
  [guarantees.md](guarantees.md#known-limitations) item 3. It was found while
  bringing up the first real pipeline: copies stalled forever on macOS.
