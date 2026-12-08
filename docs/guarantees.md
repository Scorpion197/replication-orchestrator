# Guarantees and limitations (Milestone 1)

This lists what the worker guarantees, how each guarantee is tested, and what
is explicitly not guaranteed. A claim belongs here only if a test or a cited
upstream contract backs it.

## Local lifecycle invariants

| Invariant | Mechanism | Evidence |
| --- | --- | --- |
| M1-INV-01 at most one active attempt per pipeline | single-lock admission; `AlreadyActive` | UT-04 (32 racing starts → 1 admitted, `max_active_for == 1`), UT-06, UT-11 churn |
| M1-INV-02 active attempts ≤ capacity, including Starting/Stopping | slot reserved at admission and released only after join | UT-11 (12 racing starts at capacity 3; 2,000-op churn) |
| M1-INV-03 documented transitions only; stale reports ignored | `can_transition_to` assertion; `RunId` check on every report | UT-03, UT-05, UT-12 (stale handles after two restarts) |
| M1-INV-04 no restart before the previous attempt is cleaned up | slot released after join; `CleanupUnconfirmed` quarantine | UT-06, UT-09, UT-14 |
| M1-INV-05 failures are isolated | one task per attempt; tokens per attempt | UT-10 (panic + error beside a healthy run), IT-08 |
| M1-INV-06 a clean shutdown is never claimed while tasks still run | `TaskTracker` wait; `ShutdownReport::is_clean` | UT-13, UT-14, IT-09 |
| M1-INV-07 restart keeps ETL identity, publication, destination and state; stop deletes nothing | identity in spec; adapter never drops slots or state; `invalidated_slot_behavior = error` | IT-05, IT-06, IT-07 (slot survives; no new copy rows) |
| M1-INV-08 no swallowed errors; never stuck in Running | every termination classified; grace deadline then abort | UT-08, UT-09, UT-14 |

## Replication and recovery

Supabase ETL does the snapshot, streaming and checkpointing. The worker
inherits ETL's delivery model and adds nothing stronger.

- **At-least-once.** Events after the last durable checkpoint are replayed
  after a restart or crash. With the default `replacing_merge_tree` engine,
  `<table>__current` (FINAL, tombstones filtered) gives logical state that
  tolerates replay. All destination assertions compare source rows to
  `__current` contents.
- **Durable resume.** Supported only while the ETL state, the apply slot and
  the WAL it retains are all intact, the configuration (ETL identity,
  publication, destination) is compatible, and the destination kept what it
  acknowledged. IT-05 (stop/restart), IT-06 (worker restart) and IT-07
  (SIGKILL mid-stream) show resume rather than re-copy: the copy-history
  count in `etl.replication_state` (`init`/`data_sync` rows, which ETL
  appends whenever a table starts a copy) is unchanged, the apply checkpoint
  in `etl.replication_progress` does not move backwards, the apply slot
  survives, and the restarted worker logs
  `replication position selected from existing replication slot`.
- **Controlled shutdown** uses ETL's own path (`shutdown()` plus the same
  `wait()`), which drains up to `shutdown_drain_timeout_ms`, joins workers and
  tears down the destination. **Abrupt exit** can leave in-flight work for
  replay (IT-07).
- **No silent reinitialisation.** `invalidated_slot_behavior = error`: an
  invalidated slot fails startup and is reported as `Failed`. A missing
  publication or bad credentials fail startup with a typed error (IT-08). The
  worker never resets state, drops slots or creates a fresh identity.

## Not guaranteed

- **No global exclusivity.** Duplicate prevention covers one worker process.
  Two workers (or two processes on one host) configured with the same
  pipeline would both start it. On the same source, the second apply worker
  would find the slot active and keep retrying, but nothing in this project
  fences them. Fencing is M5.
- **Validation is local and syntactic.** Conflicts are detected among one
  configuration's pipelines, compared by `host:port` strings. `localhost` and
  `127.0.0.1`, or two DNS names for one server, are not recognised as the same.
- **No exactly-once delivery, no zero-downtime restart, and no protection
  against lost WAL** (for example `max_slot_wal_keep_size` exceeded while
  stopped). IT-07 covers a crash with retained WAL only.
- **No resource isolation** between pipelines in one process: they share the
  Tokio runtime, CPU and memory. Admission bounds the number of executions,
  not their memory. Each pipeline runs its own ETL memory monitor and batch
  budget (`batch.memory_budget_ratio` of *host* memory), and these are not
  coordinated, so N pipelines can together target N × the configured ratio.
- **No performance or recovery-time SLO.** Timings in the README are
  observations from one machine.

## Credential handling

- Config files hold only `{ env = "VAR" }` references. Inline literals and
  credentials embedded in URLs are rejected, and the validation message does
  not echo the value.
- Secrets are resolved per execution at start and wrapped in `Secret`, whose
  `Debug` is redacted. Status snapshots contain no connection details.
- Errors from ETL and drivers pass through a per-execution `Redactor`. IT-08
  checks that a wrong password does not appear in the error, and IT-09 checks
  that no credential value appears anywhere in the worker's stdout or stderr.
- Not protected: process environment inspection, core dumps, and secrets
  that a client library might log on its own at debug/trace level.

## Known limitations

1. **Quarantine needs a process restart.** After a panic or forced
   cancellation, the pipeline is `Failed` with `cleanup=UNCONFIRMED`, and
   starts are refused until the worker restarts. There is no operator
   override in M1.
2. **An abandoned task keeps its capacity slot.** If an aborted task does not
   finish within `abort_timeout` (only possible if it blocks an executor
   thread), its slot stays in use until the process exits. This path is
   implemented but not exercised by a test, because simulating it means
   deliberately blocking a runtime thread.
3. **Memory backpressure on macOS.** ETL reads host "used" memory through
   `sysinfo`. On macOS that includes reclaimable cache, so the default 85%
   threshold can be permanently exceeded. Replication then pauses with
   `backpressure active, stream paused` and never resumes. The demo and test
   configs set `memory_backpressure = { enabled = false }`. Production Linux
   hosts and cgroups should keep the default.
4. **No TLS** to PostgreSQL in M1 (ClickHouse `https://` URLs use webpki roots).
5. **Source preparation is out-of-band.** The replication role is not a
   superuser, so `run_source_migrations = false`, and an admin must run
   `ro-worker prepare-source` once per source database and again after ETL
   upgrades that add helpers. It grants `EXECUTE ON ALL FUNCTIONS IN SCHEMA
   etl`, which is broader than upstream's per-function list.
6. **Error classification follows ETL's labels.** State-store connection
   failures are reported as `Source` errors because ETL classifies them as
   `SourceError`.
7. **Unexpected completion.** If ETL's `wait()` returns `Ok` without a stop
   request, the pipeline is marked `Failed`. With the pinned revision this has
   not been observed.
8. **Console `wait` blocks the console** until it completes or times out.
   Other lifecycle operations are unaffected.
9. **ETL's process-global metrics registry** is shared by all pipelines.
   Metrics export is out of scope until M7.
