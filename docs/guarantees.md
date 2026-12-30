# Guarantees and limitations (Milestones 1-7)

This lists what the worker and the control plane guarantee, how each
guarantee is tested, and what is explicitly not guaranteed. A claim belongs
here only if a test or a cited upstream contract backs it.

Test ids: `UT-*` (M2) are in `crates/controller/tests/reconcile.rs`, `DB-01..06`
in `crates/store/tests/pg.rs`, `DB-07..10` in
`crates/controller/tests/api_pg.rs`, and `IT-*` (M2) in
`crates/controller/tests/e2e.rs`. M1 ids refer to `crates/worker/tests`.

## Observability and testing (M7)

| Guarantee | Evidence |
| --- | --- |
| Metric labels never carry identifiers | T01, T02 (telemetry tests) |
| Shared catalog gauges are exported once, by the collector | T03 |
| A failed or stale collection exports no values, never zero | T04, T05, F26 |
| WAL distances come from the source itself; a changed lineage is refused | T06, T07 |
| Only slots of pipelines observed running are expected | T08, T09 |
| The collector cannot write: read-only role and transactions | T14 |
| Telemetry loss changes no state and stops no replication | F25, T28 |
| Proxy loss leaves direct replica access and replication intact | F27 |
| Workload and verifier are deterministic; duplicates and conflicts are classified | T16-T18 |
| Censored, dropped and timed-out samples are reported, not hidden | T19-T22 |
| Restoration steps always run; failed restoration downgrades the result | T25 |
| Fault storms stay bounded and do not starve healthy pipelines | F30 |
| Seeded adversarial runs keep I01, I02, I04-I07 | seeded_adversarial_run (seeds 1-10) |

Not guaranteed:

- Benchmark numbers hold only for the reference machine and stack in `docs/benchmark-report.md`.
- On real ETL there is no exact effect witness. Overlap safety there rests on the M5 protocol and the single active slot consumer.
- Source disk headroom is not measured locally. `SourceDiskCritical` needs an external exporter.
- No OpenTelemetry export.

## Highly available control plane (M6)

Test ids:
- `u*`, `c19`, `e06`, `e08`, `u10_c23`, `u12`: `crates/controller/tests/m6.rs` (several in-process replicas on one store).
- `m6_c*` (pg): `crates/store/tests/pg.rs` (real PostgreSQL, two connection pools).
- `m6_c01_c03`, `m6_config_mismatch_*`: `crates/controller/tests/api_pg.rs` (two HTTP replicas on one database).
- `e01`..`e14`, `m01`: `crates/controller/tests/e2e_m6.rs` (three `ro-controller` processes, the proxy, real workers, ETL and ClickHouse; crashes at `RO_FAULT` seams).

### Guaranteed (and tested)

- **One mutation per key.** The same `Idempotency-Key` through two replicas at once commits once; the other gets the stored answer with `idempotent-replayed: true` (pg `m6_c01_c02`, api_pg `m6_c01_c03`).
- **Key reuse is refused.** The same key with another body gets 409 `idempotency_key_reused`. No key gets 428 (api_pg `m6_c01_c03`).
- **Lost responses are safe.** A retry after a commit returns the original outcome; the generation does not move. An old key after a newer intent returns history and changes nothing (`m6_c03_c05`).
- **Conditional intents serialize.** `expected_generation` on start and stop: one wins, the other gets 409 `stale_intent` (`m6_c04`).
- **One command per step.** Replicas planning the same step share one immutable row; another payload is refused (`u01`, `u02`, pg `m6_c14_c17`).
- **Escape is sticky.** A claim sets `may_have_escaped` before any send. Supersession racing a claim never clears it (pg `m6_c15`). A trigger refuses to clear it or reopen a superseded command.
- **Claims are reclaimed, not trusted.** An expired claim is taken by another replica with a higher attempt. The older attempt's result is kept as `late_result` and changes nothing (pg `m6_c18_u11`, `e03`, `e04`).
- **Uncertain delivery yields one run.** A start sent twice (two replicas, a lost reply, a crash after send) admits one run (`u03`, `c19`, `e05`).
- **Stale sends are harmless.** A paused replica's old start, sent after another replica's stop, is refused by the worker's barrier. The unit is released only after the stop is observed (`u05`, `e06`).
- **Failures stay terminal.** A duplicate start after a terminal failure does not restart (`u04`).
- **Ordered observations.** Shared snapshots are kept only for the authorized incarnation and a higher sequence (pg `m6_c22_c23`).
- **Sticky recovery blocker.** An unexpected incarnation blocks the worker for every replica until `recover` (`u10_c23`, pg `m6_c22_c23`).
- **Old assignments lose their commands.** Cutover supersedes the old assignment's pending commands; an unsent retirement becomes `superseded_unsent` (pg `m6_c24`).
- **Config revision guards allocation.** A placement or admission planned under another revision is refused (pg `m6_c25`). A replica with another revision is unready and refuses mutations (api_pg `m6_config_mismatch_*`).
- **Whole-transaction retry.** Injected serialization failures and deadlocks are retried with no partial effect (pg `m6_c26`).
- **Conservative migration.** M5 dispatches and retirements become possibly escaped commands (pg `m6_c28`).
- **Shutdown is local.** A stopping replica sends nothing, keeps intent and releases its claims (`u12`, `e14`).
- **Shared state across replicas.** Any replica reports the same state and run; another replica finishes work after a kill, including a handover killed twice (`e01_e02`, `e09`).
- **Replication does not need controllers.** One replica cut off from the database, all replicas stopped, or the database down: running pipelines keep delivering and no mutation is acknowledged (`e07_e12`, `e11`).
- **Shared observation on a partial partition.** A replica that cannot reach a worker sends nothing and reports the newest shared snapshot with `observed_via` (`e08`).

### Covered by earlier tests (unchanged code paths, now shared by all replicas)

| M6 id | Test |
| --- | --- |
| U06 | `m4_c07_stop_during_an_ambiguous_start_keeps_the_unit_until_the_barrier` (placement.rs) |
| U07 | `m5_w05_late_starts_with_any_intent_generation_are_refused` (agent.rs) |
| U08 | `m5_e12_round_trip_a_b_a_uses_fresh_assignments` (handover.rs) |
| U09 | `c08_empty_inventory_with_a_start_in_flight_needs_the_stop_barrier`, `c10_failed_poll_is_stale_at_once_and_replaces_nothing` (distributed.rs) |
| C06 | `c02_concurrent_assignment_to_different_workers` (distributed.rs), pg `m4_c03`, `m4_c04` |
| C07 | pg `m4_c01_concurrent_placements_claim_the_last_worker_units` |
| C08 | pg `m4_c02_placements_on_different_workers_share_the_last_source_quota` |
| C09 | pg `m5_c05_holds_compete_for_the_last_unit_and_count_as_executions` |
| C10 | pg `m5_c02_concurrent_requests_leave_one_active_handover` |
| C11 | pg `m5_c07_cancel_and_retirement_dispatch_serialize` |
| C12 | pg `m5_c14_cutover_transfers_authority_and_accounting_atomically` |
| C13 | `m5_c23_origin_recovery_gives_a_frozen_assignment_no_authority` (handover.rs) |
| C16 | `c12_store_failure_before_dispatch_commit_sends_nothing` (distributed.rs) |
| C20 | `m5_c15_c26_store_failures_never_send_or_cut_over_from_stale_state` (handover.rs), DB-09 |
| C21 | `m4_c07_stop_during_an_ambiguous_start_keeps_the_unit_until_the_barrier` (placement.rs) |
| C27 | `m4_c22_a_blocked_prefix_does_not_starve_later_work` (placement.rs) |
| E10 | `e07_management_partition_keeps_replicating_and_never_takes_over` (e2e_m5.rs). Each replica runs the same path, so the count does not change it. |
| E13 | M5 `e13_drain_moves_every_binding_and_blocks_new_placement` (e2e_m5.rs) |

### Not guaranteed (M6)

- **Management availability without the store.** The database is a single point of failure for management. Replication is not affected.
- **The local proxy.** `ro-controller proxy` is one process and a demo. Use a real load balancer probing `/readyz`.
- **A fixed recovery time.** Recovery of a claimed command waits for `claim_ttl_ms` (default 10 s). Measured times are in the README; they are observations, not promises.
- **Authentication.** The API and gRPC endpoints still have none.
- **Mixed configurations.** All replicas must run the same configuration revision; a replica with another one does not mutate.

## Handover and recovery (M5)

Test ids:
- `m5_w01`..`m5_w14`: `crates/worker/tests/agent.rs` (retirement, fake runtime).
- `m5_c*`, `m5_e04`, `m5_e09`, `m5_e12`: `crates/controller/tests/handover.rs` (in-process workers).
- `m5_c01`..`m5_c22` (pg): `crates/store/tests/pg.rs` (real PostgreSQL).
- `E01`..`E14`: `crates/controller/tests/e2e_m5.rs` (real controller, workers, ETL and ClickHouse).

The ETL facts these rely on are in [handover-safety.md](handover-safety.md).

### Guaranteed (and tested)

- **One authority.** A pipeline has one current assignment and at most one
  active handover. A unique index and the request transaction enforce it
  (`m5_c02`, pg `m5_c02`).
- **Hold first.** No retirement is sent before a target unit is held. A full
  or incompatible target leaves the origin running (both `m5_c04` tests).
- **Holds count.** A hold uses one unit of the target's budget, and the last
  unit goes to one hold only (`m5_c05`, pg `m5_c05`).
- **Retirement is permanent.** A recognized retirement refuses every later
  start for that assignment in that incarnation, at any intent generation
  (`m5_w03`, `m5_w05` in agent.rs and in handover.rs).
- **No start before evidence.** The target starts only after a committed
  cutover. That needs a `Retired` tombstone (cleanup confirmed, nothing
  unresolved, probe passed) or complete operator evidence (`m5_w07`,
  `m5_w08`, `m5_c11`, E09/E10).
- **Frozen origin.** From the retirement dispatch on, nothing is dispatched,
  admitted or released for the origin assignment (`m5_c07`, `m5_c23`, pg `m5_c14`).
- **Atomic cutover.** History, new assignment, old unit release, hold
  conversion and phase change commit together. One source unit before,
  during and after (`m5_c14`, pg `m5_c14`, pg `m5_c20`).
- **Old outcomes are history.** A failure or release for an old assignment id
  changes nothing (`m5_c17`, pg `m5_c14`).
- **Crash and outage recovery.** A controller restart resumes the same
  workflow and hold. A store outage sends no retirement and commits no
  cutover from stale state (`m5_c08`, `m5_c15_c26`, `m5_c16`).
- **No heartbeat takeover.** Missed polls never create, advance or approve a
  handover (`m5_c13`, E07).
- **Same identity.** A moved pipeline keeps its ETL identity and slots, and
  resumes without a new copy (E01/E02/E12).
- **Move during initial copy.** The origin is retired while a table is still
  in `data_sync`. The target re-copies it, keeps the same apply slot, and the
  destination matches the source (E03). If the origin could not prove it was
  quiet, the handover would stay in `retiring_origin` and the target would
  never start; the test accepts either outcome.
- **No silent reset.** A missing or lost apply slot after sync blocks the
  start with `missing replication state` (E14).
- **Independent work.** A blocked handover does not delay other pipelines
  (`m5_c27`).

### Not guaranteed

- **Fencing.** Nothing in ClickHouse or the state store rejects a write from
  an old assignment. Safety comes from retirement and quiescence evidence.
- **Arbitrary crash safety.** Crash recovery relies on the operator's
  evidence. The controller cannot verify that a process is gone.
- **No retargeting.** A target outage after retirement strands the workflow
  until the target is back.
- **Tombstone bound.** At `max_retired_assignments` the worker refuses new
  retirements (`HISTORY_FULL`). Restart the worker to reset it.
- **M3 recovery.** Same-worker recovery still trusts the operator about
  external effects.
- **Catch-up.** `completed` means the target reached readiness. It does not
  mean the destination is caught up.

## Placement and admission (M4)

Test ids:
- `S*`: `crates/scheduler/src/tests.rs` (pure policy).
- `m4_c01`..`m4_c06`, `m4_c24`, `m4_c25`: `crates/store/tests/pg.rs` (real PostgreSQL).
- `m4_c05`..`m4_c23`: `crates/controller/tests/placement.rs` (in-process workers).
- `E01`..`E10`: `crates/controller/tests/e2e_m4.rs` (real controller, workers and ETL; two source clusters).

### Guaranteed (and tested)

| Invariant | Evidence |
| --- | --- |
| Placement is deterministic, whatever the input order | S02, S14 |
| A new allocation never exceeds a worker's effective limit or a source budget, even under concurrent transactions | S07, S08, m4_c01, m4_c02 |
| At most one binding and one source reservation per pipeline; manual and automatic binding cannot both win | m4_c03, m4_c04 |
| An automatic binding is committed together with its source and execution reservations | m4_c01, m4_c12 |
| A stop committed before the placement commit makes the decision stale | m4_c05 (store, controller) |
| No start is recorded or sent without a matching execution reservation | DB07, c06 |
| An execution unit is released only on fresh, ordered evidence; never on silence, timeout or desired state alone | m4_c06, m4_c07, m4_c14, assess unit tests |
| A stale release cannot remove a newer admission | m4_c05 (store), m4_c08 |
| A stopped or failed binding keeps its source quota | m4_c06, m4_c10, E03, E04, E10 |
| A bound pipeline waits on its own worker; it is never relocated | m4_c09, m4_c16 |
| Lowered budgets keep existing reservations, block new ones and still allow stops and re-admission | m4_c06 (store), m4_c19, m4_c20 |
| Raised budgets admit waiting work without a new start request | m4_c21 |
| A blocked queue prefix does not hide later feasible work | m4_c22 |
| Queue order and reservations survive repeated requests and controller restarts | m4_c23, E06 |
| A live execution without a reservation blocks new admissions on that worker | S13, untracked-execution test |
| A populated M3 catalog migrates with its bindings, dispatches and intent; ambiguous dispatches keep a unit | m4_c24 |
| Undeclared or unmapped pipelines fail closed for new starts only | m4_c25, assess unit tests |
| Separate source clusters do not block each other; workers without a profile are never chosen | S06, S10, E02/E04/E05 |

### Not guaranteed

- **Budgets are logical.** A slot unit is a planning quota, not an observed slot. ETL can still fail on a source that has no free slots or connections.
- **Slot demand is declared.** Adding tables to a publication later is not detected.
- **Source identity is declared.** Two clusters configured for the same server are not detected.
- **FIFO with skip is best effort.** A large request can wait forever while smaller ones use the quota. Reservations are never revoked by age.
- **No relocation.** A pipeline bound to a dead worker waits for recovery of that worker (M5).
- **Budgets change at controller start only.** There is no hot reload.

## Distributed execution (M3)

Test ids:
- `W*`: `crates/worker/tests/agent.rs`. W02 is in `crates/protocol/src/server.rs`.
- `C*`: `crates/controller/tests/distributed.rs`. C01 is in `crates/store/tests/pg.rs`.
- `E*`: `crates/controller/tests/e2e.rs`, with real controller and worker processes.

### Guaranteed (and tested)

| Invariant | Evidence |
| --- | --- |
| A command for another worker id or incarnation changes nothing | W01, W15, C17 |
| Replaying a command never admits a second run of the same generation | W04, W05, W06, C06 |
| A stale generation never overrides a newer one, in either direction | W08, W09, C09 |
| A stop for a pipeline the worker never saw is a barrier against delayed older starts | W08, C08 |
| No new run starts until the previous run's cleanup is confirmed | W10 |
| Worker capacity holds under concurrent commands | W11 |
| A dispatch is durable, and conditional on the current intent, binding and authorization, before it is sent | C06, C12, DB07 |
| A failed poll makes status `unknown` at once; nothing is dispatched on stale data | C10, C20, E06 |
| One slow or unreachable worker does not delay the others | C11, E06 |
| A new incarnation is never trusted automatically; recovery is explicit, atomic and idempotent | C15, C16, C17, E09, E10 |
| A durable terminal failure stays blocked across controller restarts and worker replacement | C13, C18, E11 |
| A controller restart reuses live runs (same run ids) | C14, E05 |
| Controller, store or network outages never stop healthy replication | E05, E06, E08, E12 |
| An M2 catalog upgrades in place without gaining bindings | C01 |

### Not guaranteed

- **No fencing.** A recovered worker can run a pipeline while an old process the operator wrongly declared dead is still running. PostgreSQL's single active slot connection is the only backstop.
- **No automatic failover or rebinding.** A dead worker's pipelines wait for the operator.
- **"Stopped" while unreachable means "intent recorded".** It is not a confirmed stop.
- **Recovery after a controller restart is `unknown`.** The controller cannot report the old incarnation's last state, so the operator must acknowledge that uncertainty.
- **Every worker restart needs recovery,** including a graceful one, because the incarnation changes.
- **No authentication or TLS** on gRPC or REST. Keep both on loopback or a private network.

## Control-plane invariants (M2)

| Invariant | Mechanism | Evidence |
| --- | --- | --- |
| M2-INV-01 a successful mutation is backed by a committed record | the response is built from the statement's `RETURNING` row; errors and timeouts become 503 | DB-08 (store down: 503, nothing acted on, nothing changed after recovery), IT-08 |
| M2-INV-02 one definition per id; incompatible identities cannot be admitted, even concurrently | primary key plus three unique constraints; definitions immutable (trigger) | DB-01, DB-02 (16 racing creates), DB-03 (racing slot/state/destination clashes), UT-01, DB-09 |
| M2-INV-03 the generation never regresses or changes for an equivalent start/stop | conditional `UPDATE ... WHERE desired_state <> $2`; trigger forbids regression | DB-04 (40 racing writes), UT-07, DB-09 |
| M2-INV-04 no overlapping attempts and capacity never exceeded | M1 admission remains the final guard; one reconciler task per control plane | UT-02/03, UT-06, UT-07 (`max_active_for == 1`), UT-09, UT-17, IT-02, IT-04 |
| M2-INV-05 an old run or generation cannot overwrite newer failure state | failure writes conditional on the current generation; runs carry their generation | DB-05, UT-08 |
| M2-INV-06 no restart while cleanup is unresolved; unknown is not stopped | `assess` blocks on `cleanup_unconfirmed` and on an unavailable observation | UT-13, UT-14 |
| M2-INV-07 a recorded terminal block prevents automatic starts until new intent | `is_blocked()` checked before every start; retry bound to the blocked generation | UT-11, UT-12, DB-06, DB-10, IT-06, IT-09 |
| M2-INV-08 lifecycle operations never touch checkpoints or slots | the controller only calls register/start/stop; no slot or `etl.*` SQL anywhere in it | IT-03, IT-10 (same slots, no new copy) |
| M2-INV-09 healthy execution needs no controller or store | ETL and the supervisor never consult the catalog | UT-15, UT-17, IT-05, IT-08 |
| M2-INV-10 shutdown preserves intent and reports cleanup honestly | shutdown never writes intent; M1 `ShutdownReport` | UT-18, IT-06 (`clean=true`, desired states unchanged) |
| M2-INV-11 eventual convergence under stable intent and healthy dependencies | full rescan every interval plus wake-ups; FIFO admission | UT-07, UT-09, DB-07, IT-04, IT-07 |

### Recovery behaviour

| Event | What happens | Evidence |
| --- | --- | --- |
| API commit, then crash before the reconciler acts | the next process (or control-plane instance) finds the committed intent by scanning | DB-07, `committed_intent_is_found_without_notification`, IT-07 |
| Management components restart, worker alive | live runs are observed and adopted; run ids unchanged; pending stops applied | UT-17, IT-05 |
| Graceful process restart | Running intent resumes on the same ETL identity and state; Stopped stays stopped; Blocked stays blocked | DB-10, IT-06 |
| Abrupt process termination | after the old process has exited, Running intent resumes from durable ETL state; replay allowed | IT-07, IT-10 |
| Orchestration store outage | executions continue; mutations, `GET`s and `/readyz` return 503; the reconciler backs off and does nothing; it recovers when the store returns | UT-15, DB-08, IT-08 |
| Terminal execution failure | the generation is blocked durably; no automatic retry; `POST /retry` with that generation starts a new one | UT-11, UT-12, UT-16, IT-09 |

### Crash windows (documented, not hidden)

1. **Terminal failure before the marker is durable.** While the process is
   alive, the failed run stays in the runtime as `Failed` with its generation.
   It blocks starts (`terminal_failure_not_recorded`), and the reconciler
   retries the write every pass (UT-16). If the whole process dies before the
   write commits, that outcome is lost, and the next process starts the
   pipeline again because its durable intent is still Running. That is one
   extra attempt per crash, not a loop.
2. **A commit whose response is lost.** A timeout after the statement was sent
   returns 503 "outcome may be unknown". The client must re-read before
   retrying. Idempotent start/stop and generation-bound retry make a blind
   retry safe anyway.
3. **Stop intent and process death.** A stop committed just before a crash is
   applied by the next process. Because that process starts with no executions,
   nothing runs in between.
4. **Single instance only.** Nothing prevents two `ro-controller` processes
   (or an M1 `ro-worker`) from running the same ETL identities. PostgreSQL's
   slot exclusivity makes the second apply worker fail to acquire the slot,
   which is reported as an ETL error. It is not fencing of destination writes
   or ETL state. Before starting a replacement, confirm the previous process
   has exited (`pgrep -f "ro-controller run"`).

### Not guaranteed (M2)

- High availability, leader election, or several controllers.
- Exactly-once execution or exactly-once failure recording.
- Instant cancellation across the database/runtime boundary. A stop is applied
  within one reconcile interval (default 2 s) or sooner after a wake-up.
- Detection of aliases. Two profiles naming the same server through different
  host names, or a DNS change, are not recognised as the same scope.
- Freshness of anything other than live, in-process observations. No
  observation cache is persisted.

## Local lifecycle invariants (M1)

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

### Milestone 2

1. **The API has no authentication or TLS.** It binds to `127.0.0.1` by
   default and logs a warning for any other address.
2. **Profiles are read at startup.** Changing a profile needs a restart. If a
   profile disappears or now points at a different scope, its pipelines become
   `blocked` / `definition_unavailable` instead of starting elsewhere.
3. **Destination namespaces must already exist.** ETL does not create
   ClickHouse databases. The Compose init creates `cp_orders`, `cp_customers`
   and `cp_events` for the demo.
4. **Retry after `cleanup_unconfirmed` needs a process restart.** That is the
   M1 quarantine. The retry endpoint refuses it with 409.
5. **List has no pagination.** That is fine for a local catalog of tens of
   pipelines.
6. **Readiness covers management only.** Never use it as a liveness or
   restart probe.
7. **Process-level tests use real signals.** IT-06, IT-07 and IT-10 spawn the
   binary and send it SIGTERM or SIGKILL, so they need a Unix host.

### Milestone 1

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
