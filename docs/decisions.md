# Decision record (Milestone 1)

Short records of decisions and trade-offs made while implementing M1. The
first section answers the design questions in spec §7.

## Answers to spec §7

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
