# Decision record (Milestones 1-7)

Short records of decisions and trade-offs. This file starts with the M7
decisions and the answers to milestone7.md §19, then the M6 decisions and the
answers to milestone6.md §19. The M5 design questions
(milestone5.md §19) are answered in [handover-safety.md](handover-safety.md#4-answers-to-m5-19),
next to the ETL investigation they depend on. Then come the other M5
decisions and the M4 (§15), M3 (§15), M2 (§14) and M1 (§7) answers.

## Decisions (M7)

- **One recorder per process.** `ro-telemetry` installs one Prometheus recorder through the `metrics` facade. The pinned ETL engine uses the same facade, so its metrics appear on the worker's endpoint unchanged and nothing is counted twice.
- **Shared state has one exporter.** Catalog aggregates come from `ro-controller collect`, a separate read-only process. Controllers export only their own activity.
- **The collector holds no authority.** It connects with a role that has `SELECT` only and `default_transaction_read_only`, runs every query in a `READ ONLY` transaction, and has no code path that writes. T14 shows that even an explicit `READ WRITE` transaction is denied by privileges.
- **Freshness gates values.** A group's values are exported only while its latest collection succeeded and is younger than `stale_after_ms`. Otherwise only `ro_collector_*` series remain. There are no last-good values and no zero fallbacks.
- **Lineage check before distances.** Each source group remembers `pg_control_system().system_identifier`. A different identifier refuses that collection, and the next one starts the new lineage. Distances are always computed by the source server itself, from its own current position.
- **Expected slots come from observation.** Only apply slots of pipelines a fresh shared observation reports running are expected. Table-sync slots are never expected, because ETL drops them when a table is synchronized.
- **Benchmarks and chaos are tests.** Every B and F scenario is an `#[ignore]` test on the real process harness, or an in-process test where that is the right seam. `ro-harness run` executes the declarative suites, always runs restoration steps and writes evidence records.
- **An exact effect witness for overlap.** The fake runtime can record every run's start and end into a shared, globally ordered log. The invariant observer checks overlap on that log, not on polled snapshots.
- **No OpenTelemetry export.** Correlation uses structured logs: `x-request-id` on the HTTP span, `command_id` from the outbox to the worker. An exporter is optional in the spec and adds a dependency that could block; it is left out.

## Answers to M7 spec §19

1. **Shared gauges without double counting.**
   - One collector per orchestration store reads the catalog and exports it. Controllers do not export catalog state at all.
   - Controller metrics are local counters (requests, passes, attempts), which are meant to be summed over replicas.
   - T03 checks that each shared gauge appears once with the right value.
2. **Metric or trace.**
   - Metrics: rates, durations and bounded states, with fixed label values.
   - Logs and spans: anything that identifies one thing (pipeline, command, run, incarnation, request id, LSN, error text).
   - The catalog in `observability/metrics.md` lists every label value; T02 shows 1,000 distinct identifiers produce one series.
3. **Freshness without false zeros.**
   - Every group exports `ro_collector_up`, last success time and snapshot age.
   - Values are withheld when the group is stale or failed. An empty queue is exported as an observed `0`; a failed read exports nothing (T04, T05).
   - Alerts on values therefore go silent when data is missing, and `TelemetryMissing` fires instead (T13, promtool test).
4. **Which ETL signals mean what (pinned rev 35c8881).**
   - Decoded: `etl_events_received_total`. Processed by the pipeline: `etl_events_processed_total`.
   - Applied: `etl_clickhouse_insert_*` and `etl_destination_batch_write_duration_seconds` (the batch write returned).
   - Acknowledged: `confirmed_flush_lsn` on the source and `flush_lsn` in `etl.replication_progress`.
   - Query-visible: only a read of the `__current` view shows it. The harness measures it with markers.
5. **Why confirmed flush does not prove delivery or handover safety.**
   - It says what the server may discard, as reported by the client. It does not name rows or prove they are queryable in ClickHouse.
   - It says nothing about other side effects of a run that is still alive. Handover safety needs the M5 retirement and quiescence evidence.
   - F21 shows the expected direction: no flush progress while the destination is unavailable. That is consistent, but it is not a proof for every failure mode.
6. **End-to-end latency without clock sync.**
   - One harness process and one monotonic clock measure commit acknowledgment and the first query that sees the marker.
   - Each sample has a lower bound (last miss) and an upper bound (first hit). A marker seen at the first probe has no known lower bound.
7. **Coordinated omission and censored samples.**
   - Load is open loop: requests are scheduled at fixed times whatever earlier ones do. Latency is measured from the scheduled time.
   - The report keeps scheduled, issued, dropped, failed and timed-out counts. Timeouts stay as unresolved samples, never as successes or as non-execution.
   - Percentiles are reported only with enough samples (p95 needs 20, p99 needs 100); otherwise the values are listed.
8. **Detecting temporary unauthorized overlap.**
   - The fake runtime records every run's start and end in one ordered log shared by all workers. The observer replays it and fails on any overlap (I04) or any run on a worker the pipeline was never assigned to (I02).
   - Catalog snapshots are checked too, but they can miss short states; they are not used for overlap claims.
   - For real ETL, there is no such witness. Overlap evidence there comes from the M5 protocol and the slot's single active consumer; that gap is stated in the failure matrix.
9. **Pausing a controller after commit, before the result is persisted.**
   - The test-only `RO_FAULT` seams from M6 (`after_claim`, `before_send`, `after_send`) pause or abort the process at exact points. They are compiled into the binary but need an explicit environment variable.
   - In-process, the fleet transport can hold a command or drop its reply.
10. **Lost response versus lost request.**
    - A lost request never ran: a retry is a first delivery.
    - A lost response may have run: the retry must return the same result and must not run twice. Only worker-side idempotency (generation order, stop barriers, tombstones) makes that safe.
    - So a scenario that wants a lost response must prove the worker processed the command (F04 checks the delivery counter). Otherwise it is inconclusive.
11. **Logical correctness versus physical duplicates.**
    - The verifier reads the destination's `__current` view and compares every key and value with the model, including deletions.
    - Identical extra copies count as physical duplicates. Copies that disagree are a divergence (T18).
12. **Showing safety when the expected outcome is blocked.**
    - The scenario declares blocking as its expected result, then checks the blocker is explicit (`worker_recovery_required`, a handover blocker) and that no unsafe effect happened (no run elsewhere, same slot, same generation).
    - F14, F15 and F24 pass this way.
13. **Isolating orchestration overhead.**
    - B03 and B04 load only the control plane (synthetic catalog, labelled as such).
    - B01 and B06 measure the data plane with one controller; B09 and B10 show replication continuing with controllers killed or stopped.
    - B11 compares the same workload with telemetry on and off.
14. **Monitoring failure independent of authorization.**
    - No controller or worker reads a metric. Authorization comes only from the catalog and worker incarnations.
    - Metrics listeners are optional: a failed bind logs a warning (F25). The collector is a separate process with a read-only role (T14, F26).
15. **Limitations to explain before discussing results.**
    - One laptop, Docker Desktop, every service sharing CPU and disk. Numbers describe this setup only.
    - Short runs by default; percentiles only where sample counts allow.
    - Synthetic catalog results are not ETL runtimes or slots.
    - The real-ETL path has no exact effect witness; overlap safety there rests on the protocol and upstream behaviour.
    - The management proxy and the orchestration database are single instances here.
16. **Kubernetes.**
    - Delegate: process restarts, scheduling of controller and worker pods, liveness probes on `/healthz`, readiness on `/readyz`, secrets, service discovery, rolling updates of controllers.
    - Keep in the orchestrator: incarnation authority, recovery evidence, the outbox, budgets and holds, handovers. A pod restart is a new incarnation that still needs explicit recovery; Kubernetes cannot know whether the old process's external effects ended.
    - Never let a readiness probe or a rescheduled pod imply that a pipeline may start elsewhere.

## Decisions (M6)

- **Active-active on one PostgreSQL.** Every replica serves the API and runs
  every loop (reconciler, scheduler, handover, outbox sweep). There is no
  leader. Correctness comes from conditional transactions and the outbox, not
  from who runs a loop. A duplicate pass only wastes work.
- **The outbox replaces `sent_recently`.** Every state-changing worker RPC
  (`ApplyIntent`, `RetireAssignment`) is a `commands` row first. The row holds
  the exact protobuf bytes. Any replica may claim it and must send those bytes.
- **Escape is sticky.** `may_have_escaped` is set in the claim transaction,
  before any send, and a trigger refuses to clear it. A command is final only
  as `superseded_unsent` (never claimed) or `superseded` (claimed, then
  outdated). `resolved` means "effect observed" and may be claimed again if a
  newer observation shows it is needed.
- **A claim is a work lease, not a proof.** Its expiry lets another replica
  resend. It is never read as "not delivered". The worker's generation order,
  stop barriers and retirement tombstones make a resend harmless.
- **Claims need a newer observation.** A non-ready command is claimable again
  only when the claimer has seen a worker inventory with a higher sequence
  than the attempt was based on, after the backoff. Replicas cannot spin on one
  command.
- **Authority is re-checked in the claim transaction.** A permanent change
  (generation, assignment, incarnation, freeze, terminal failure) supersedes the
  command. A temporary one (no reservation yet, recovery blocker) refuses the
  claim only.
- **Observations are shared but advisory.** `worker_observations` keeps the
  newest complete snapshot per worker, from any replica. A write is
  conditional on the authorized incarnation and a higher sequence. The API uses
  it when the local poll is stale (`observed_via`). Releases and absence still
  need the replica's own fresh poll.
- **The recovery blocker is a column.** An unexpected incarnation sets
  `workers.blocked_incarnation`. Placement, admission, holds, cutover, dispatch
  and claims refuse the worker until `recover` clears it. A later old snapshot
  cannot hide it.
- **Idempotency is global, per route.** `api_requests (scope, key)` with scope
  `METHOD path` and a SHA-256 of the canonical JSON body. The key row and the
  mutation commit in one transaction; the full response is stored after. Only
  successful answers are bound to a key: a 4xx or 5xx changed nothing, so a
  retry is evaluated again.
- **Configuration is adopted, not merged.** `control_config` holds one
  revision (an FNV hash of roster, clusters and profiles). The first replica
  adopts it. A replica with another revision serves reads, is not ready and
  refuses mutations until it is restarted with the same file or with
  `--adopt-config`. Placement and admission carry the revision and fail if it
  moved.
- **Whole-transaction retry.** Serialization failures and deadlocks are
  retried up to 3 times with jitter, a lost unique-key race once. Nothing
  external happens inside a transaction, so a retry is always safe.
- **Shutdown is local.** A stopping replica sends nothing to workers, keeps
  every intent, releases its claims and marks itself stopped.
- **The local proxy is a demo.** `ro-controller proxy` is a small TCP proxy
  that probes `/readyz` and cuts connections to a replica that becomes
  unready. Production would use a real load balancer with the same probe.

## Answers to M6 spec §19

1. **Active-active without leader election.**
   - Replication data never passes through a controller, so only management needs to be available.
   - Every decision is a conditional write to one PostgreSQL, which serializes them. Two replicas doing the same pass produce one result.
   - A leader would only reduce duplicate work. It would not add safety, because a paused leader is the same problem as a paused replica.
2. **Invariants PostgreSQL must enforce.**
   - One binding and one active handover per pipeline (unique indexes, row locks).
   - Source quota and worker execution limits, including target holds.
   - Monotonic generations; terminal failure markers.
   - Command immutability: payload set once, sticky escape, non-regressing attempts, no reopening of superseded commands (trigger).
   - One outcome per idempotency key; config revision on allocation.
   - A Tokio mutex covers one process only, so it protects nothing here.
3. **Budget transactions and lock order.**
   - Placement and admission run at READ COMMITTED with explicit row locks in one order: pipeline row, source budget row, worker budget row.
   - Totals are recounted under those locks, so two placements on different workers still serialize on the shared source row (`m4_c02`).
   - Claim and intent change can lock in opposite order (command then pipeline, pipeline then commands). The resulting deadlock is detected by PostgreSQL and the whole transaction is retried (`m6_c15`, `m6_c26`).
4. **Linearization of an intent; lost commit response.**
   - The commit of the intent transaction, which also inserts the idempotency row.
   - If the response is lost, the client retries with the same key on any replica. The stored outcome is returned and the generation does not move (`m6_c03_c05`, api_pg `m6_c01_c03`).
   - If the store's own commit outcome is unknown to the controller, it answers 503. The same key resolves it on retry.
5. **Key scope.**
   - The key is bound to the route and the body fingerprint, not to the current state.
   - A replay always returns the historical answer and never re-runs the mutation. An old start key replayed after a newer stop does not start anything.
   - `expected_generation` on start and stop lets a client make the intent itself conditional (409 `stale_intent`).
6. **Command identity versus claim.**
   - Identity: `assignment/incarnation/generation/intent` for apply, `handover/assignment/incarnation` for retire. It is deterministic, so every replica plans the same row.
   - The claim is (`claimed_by`, `attempt`, expiry). It changes on every resend; the identity and bytes never do.
   - Results are written only for the current attempt; older ones become `late_result` history (`m6_c18_u11`).
7. **Why escape is persisted before send.**
   - A sender may die right after the RPC leaves. If escape were written after, a crash would leave "never sent" for a command the worker may have applied. Its unit could be released and a stop barrier skipped.
   - With escape in the claim transaction, every uncertain case is visible to every replica.
8. **Paused claimer after a newer intent.**
   - The claim expires. Another replica sends the newer stop; the worker installs the stop barrier for that generation.
   - The paused replica resumes and sends its old start (stored bytes). The worker answers `STALE_GENERATION`. Its result is a `late_result` or lands on a superseded command and changes nothing.
   - The execution unit is released only after a fresh observation shows the stop (`e06` in `m6.rs`).
9. **Unsent versus uncertain.**
   - Provably unsent: `attempt = 0`, `may_have_escaped = false`, and it becomes `superseded_unsent` in a transaction that sees exactly that.
   - Anything once claimed is uncertain forever. An expired claim only means the claimer stopped reporting; the bytes may be in the network or applied.
10. **Snapshot ordering.**
    - Each worker incarnation numbers its inventory snapshots with a counter that grows on every `ListExecutions`.
    - The shared write keeps a snapshot only for the authorized, unblocked incarnation and a higher sequence (`m6_c22_c23`).
    - Sequences of different incarnations are never compared.
11. **One replica cut off, another observing.**
    - Each replica polls on its own. A cut-off replica marks its own view stale and sends nothing.
    - Its API shows the newest shared snapshot with `observed_via: <replica>` and its age, so clients see the same state from any replica (`e08`).
    - Decisions that need absence (releases) wait for a replica with its own fresh poll.
12. **Authorization, retirement and cutover across replicas.**
    - Each is a single conditional transaction on the handover and pipeline rows (M5), now also gated by the blocker and the config revision.
    - The retire command is created with `retiring_origin`. Cutover supersedes the old assignment's pending commands in the same transaction (`m6_c24`).
    - Replicas racing on a step all see the same row state; one commits, the others no-op.
13. **Terminal failure versus admission.**
    - The failure marker is a generation-scoped column written conditionally. Admission and claim both re-read it in their transaction and refuse a failed generation (`u04`).
14. **Bounding claim pressure.**
    - A claim needs a newer observation and an elapsed backoff; the backoff grows per attempt.
    - The scheduler's bounded queue scan skips blocked prefixes (`m4_c22`).
    - Reconciler and handover passes have fixed concurrency per replica.
    - Recovery is not delayed by this: an expired claim plus a new poll is enough.
15. **Shared store down.**
    - Guaranteed: running pipelines keep replicating; no mutation is acknowledged; no command is sent; no unit is released (`e07_e12`).
    - Not guaranteed: management availability. Every replica is unready.
    - An HA store would need synchronous replication with a single writable primary and fencing of the old primary, so that a committed claim or intent is never lost on failover.
16. **Mixed versions and migration.**
    - Workers are unchanged (protocol v1); the outbox is controller-only.
    - Controllers register their version. All replicas must run the same configuration revision; a different binary with the same schema is tolerated only within one migration.
    - 0005 turns each M5 dispatch into a possibly escaped command (`may_have_escaped`, `attempt = 1`, `migrated`). One for the current assignment waits for an observation; an older one is kept as `superseded` history. A retirement of a handover still in `retiring_origin` stays pending. Nothing is marked unsent (`m6_c28`).
    - Upgrade: stop every M5 controller, run `ro-controller migrate`, start the M6 replicas.
17. **Separate measurements.**
    - API availability: the gap after a replica kill until the proxy accepts a keyed mutation.
    - Reconciliation progress: kill until the committed operation is observed running.
    - Replication delivery: insert time of source markers until they are in ClickHouse.
    - All three are measured by `m01` in `e2e_m6.rs`; results are in the README.

## Decisions (M5)

- **Break-before-make.** The target never starts before the origin is retired
  and quiet. The interruption this costs is accepted. Make-before-break would
  need fencing in ClickHouse and the state store.
- **One workflow, three uses.** Planned moves, assisted recovery and drain all
  use the same `handovers` record and the same phases. Drain only creates
  planned handovers with request id `drain/<worker>/<assignment>`.
- **Phases plus a blocker.** The phase is durable progress. The blocker is
  only the latest reason it cannot advance. A timeout sets a blocker and never
  moves a phase back.
- **The freeze is a column.** `pipelines.dispatch_frozen_by` is set in the same
  transaction as `retiring_origin` (or `awaiting_evidence`). Dispatch,
  admission and release check it in SQL, so no reconciler race can reopen the
  origin.
- **Assignment changes only by cutover.** A trigger allows a new assignment
  only with generation + 1, a new id, origin `handover` and the old id already
  in `assignment_history`.
- **Holds are rows.** `target_holds` rows count in the worker budget, like
  execution reservations. The cutover deletes the hold and, only for an
  eligible Running intent, inserts one execution reservation.
- **Lock order.** Worker budget row, then pipeline, then handover. This is the
  M4 order with the handover added last.
- **Evidence is structured.** Recovery evidence names the incarnation, the
  process and three effect checks (source sessions, destination writes, state
  store). The controller refuses it while that incarnation still answers.
  Text fields are clipped to 500 bytes. No hosts or credentials are stored.
- **Planned needs a live origin at request time.** The request is refused
  (409) if the origin is not freshly observed, or lacks `retirement/v1`. Once
  requested, the workflow waits through later outages.
- **Recovery mode is refused while the origin answers.** It would bypass a
  retirement the origin can still perform.
- **Feature flag.** Workers advertise `retirement/v1`. Protocol version stays 1:
  new fields are optional and old controllers ignore them.
- **Return to a worker.** A worker may replace an old entry with a new
  assignment only if the old one has a tombstone, the new generation is
  higher, the definition is equal and the old run is not active.
- **Stopped moves also reserve.** A stopped pipeline still takes a target hold
  first. It may wait for capacity it will not use; the hold is released at
  cutover. This keeps one code path.
- **No retargeting.** After retirement is sent, the target is fixed. A target
  outage strands the workflow until the target is back or recovered.
- **M3 same-worker recovery is unchanged.** It still trusts the operator for
  external effects. M5 adds the probe and the effects report, but does not
  enforce them there.

## Answers to M4 spec §15

1. **Capacity without double counting.**
   - A worker's usage is the number of durable execution reservations on it, nothing else.
   - A live run that has a reservation counts once, through the reservation.
   - A live run without one is not counted as free or used: it marks the worker inconsistent and blocks new admissions there (`ro_scheduler::accounting`).
   - The effective limit is `min(configured max_executions, freshly reported limit)`. No fresh report gives 0.
2. **Linearization points.**
   - Binding plus source and execution reservations of an automatic placement: the `place` transaction commit.
   - Manual binding plus source reservation: the `assign` transaction commit.
   - Execution reservation of a bound pipeline: the `admit` transaction commit.
   - Release: the conditional `DELETE` in `release_execution`.
3. **No overcommit of the last source unit.**
   - Every allocator first locks the cluster's `source_budgets` row, then the worker's `worker_budgets` row, then the pipeline row (`FOR UPDATE`), always in that order.
   - Sums are recomputed after the locks, so read committed is enough: a second transaction waits on the budget row and then sees the first one's rows.
   - Primary keys make a second binding or reservation for one pipeline impossible.
   - Tested on real PostgreSQL by `m4_c01`..`m4_c04`.
4. **M3 ambiguous dispatches on migration.**
   - Migration 0003 gives every bound pipeline that wants to run, or has any dispatch row, one execution reservation for its authorized incarnation (origin `migrated`).
   - That over-reserves rather than under-reserves. The normal release path frees it once a fresh, ordered observation proves nothing runs.
   - Legacy pipelines have no resource declaration, so they cannot be admitted until `PUT /v1/pipelines/{id}/resources` (`m4_c24`, `m4_c25`).
5. **Projected-utilization scoring.**
   - Choose the lowest `(reserved + 1) / limit`, compared exactly by cross-multiplication, with ties broken by worker id.
   - This spreads load, so one worker failure affects few pipelines, and workers with different limits fill proportionally.
   - Bin packing would be better when idle workers cost money and can be scaled down. Not a goal here.
6. **Canonical source identity.**
   - It is declared, not detected: `[source_clusters.<id>]` lists the source profiles that reach it.
   - A profile may belong to one cluster only (config validation).
   - Two clusters that are really the same server are not detected; that is an operator error.
   - The cluster is stored on the pipeline. If the mapping later changes, starts are withheld (`source_mapping_changed`).
7. **Conservative slot demand.**
   - `1 apply + min(tables, max_table_sync_workers)`, with the pinned ETL default of 4 sync workers when unset. Alternatively an explicit `slot_demand`.
   - The pinned ETL revision uses one apply slot, plus one table-sync slot per table being copied, at most `max_table_sync_workers` at once.
   - It becomes wrong if tables are added to the publication later, if ETL changes its slot usage, or if slots leak (for example a crash during table sync). It is a planning bound, not a measurement.
8. **Source quota survives a stop; execution capacity does not.**
   - A stopped pipeline keeps its apply slot on the source, and that slot retains WAL. Restarting may need table-sync slots again.
   - Worker capacity is only a running task, gone once cleanup is confirmed.
9. **A timed-out start cannot use a released unit.**
   - Release requires a fresh observation of the authorized incarnation showing, in order, either the stop recognized at the current generation, or no execution and no dispatch to that incarnation.
   - If anything was dispatched, the M3 stop barrier (a recorded `Stopped` watermark) must be seen first. A delayed older start then gets `StaleGeneration`.
   - A start also needs a reservation at commit time (`record_dispatch`).
10. **Bounded scans without hiding work.**
    - Each pass looks at `scan_limit` entries from a cursor that rotates across the FIFO queue, skipping entries that do not fit.
    - Every entry is evaluated within `ceil(queue / scan_limit)` passes (`m4_c22`).
    - At most `max_placements_per_pass` are committed per pass.
11. **Manual bind racing automatic placement, or stop during placement.**
    - Both take the pipeline row lock and require "unbound": exactly one wins, and the loser gets a rejection (`m4_c03`).
    - `place` also requires desired running at the decided generation, so a stop committed first makes the decision stale (`m4_c05`).
    - If the placement committed first, the binding stays and the reservation is released only through the normal safe path (`m4_c06`).
12. **Stale capacity between selection and dispatch.**
    - The snapshot is advisory. The transaction rechecks the budgets and the authorized incarnation.
    - The worker still enforces its own admission. A `CapacityUnavailable` answer keeps the binding and reservation and is retried with the same command.
    - A replaced process gets nothing until recovery (`m4_c16`).
13. **Recovery after a controller restart.**
    - Bindings, reservations and queue positions are all durable. Nothing is rebuilt from memory (`m4_c13`, `m4_c23`, E06).
    - A missing or stale inventory releases nothing: release needs a fresh, verified one (`m4_c14`).
14. **Why a heartbeat failure is not enough to reassign.**
    - Silence does not prove the process stopped. It may still hold the slot and write to the destination.
    - M5 needs a handover contract first: slot ownership transfer, a barrier on old commands, verified cleanup, and ETL state ownership.
15. **Measurements that would justify a richer policy.**
    - Per-pipeline WAL lag and decoding CPU on the source, worker memory and CPU per pipeline, and table-sync durations.
    - Observed slot counts versus declared demand.
    - Until those exist, count, profile and slot-quota constraints are what is known.

## Other decisions (M4)

- **The policy is a pure crate (`ro-scheduler`).** No I/O, no clock: tests and the benchmark call it directly.
- **Resources stay out of `PipelineDefinition`.** The worker protocol and definition equality are unchanged. A declaration is stored next to it and set once.
- **One unit per execution.** No invented CPU or memory weights.
- **Budgets come from configuration.** They are synchronized into the store at startup, with a revision hash. No hot reload.
- **Lowered budgets never evict.** They block new allocations only; existing bindings keep their quota and can restart (`m4_c19`, `m4_c20`).
- **Waiting reasons are kept in memory.** They are recomputed every pass. Only intent, bindings, reservations and queue positions are durable.
- **Manual binding of an unobserved worker is allowed.** Only the roster's declared capability lists are checked then; the worker checks its profiles again before it runs anything.

## Answers to M3 spec §15

1. **Remote adapter without leaking transport.**
   - Controller logic depends on `ro_protocol::WorkerApi` (describe, inventory, apply) and on domain types only.
   - The gRPC client (`GrpcWorker`) and the in-process `Agent` both implement it, and so does the faulty test transport.
   - Prost types stay inside `ro-protocol::convert`. The ETL runtime and `PipelineManager` are unchanged.
2. **Why polling is enough.**
   - Each poll returns a complete, bounded inventory, so a lost message is repaired by the next poll.
   - There is no stream state to resume. Commands are idempotent, so replay is safe.
   - Streaming would be justified by thousands of pipelines per worker, or by sub-second reaction needs, measured in M7.
3. **Six identities.**
   - Worker id: a stable roster name.
   - Endpoint: just an address. An answer under a different id is an identity conflict.
   - Incarnation: random per process start.
   - Assignment id: a random token per binding, stored in the catalog.
   - Run id: per execution, labelled `<incarnation>-<n>`.
   - Generation: a per-pipeline intent counter.
   - The command id is `assignment/incarnation/generation/intent`.
4. **Admission boundary.**
   - The agent holds the pipeline's ledger lock, then calls `manager.start`. The watermark advances only in that same critical section, and only if the start is admitted.
   - The lock order is always ledger, then manager.
5. **Replay vs capacity rejection.**
   - The watermark records `admitted_run`. A replay of an admitted generation answers `AlreadyApplied` with the same run.
   - A capacity rejection advances nothing, so the same generation can be admitted later.
6. **Stop for an absent pipeline.**
   - A newer `Stopped` command always advances the watermark, even with no run. That record is the barrier.
   - An older delayed start then gets `StaleGeneration`.
   - The controller sends this barrier whenever it has dispatched anything to the current incarnation (tests W08 and C08).
7. **Crash around dispatch.**
   - The dispatch row is committed before the RPC, and only if the intent, binding and authorized incarnation are still current.
   - It proves the controller *may* have sent the command. It does not prove delivery or admission.
   - After a crash, the controller re-observes and either replays the identical command (idempotent) or sees it applied (C06).
8. **Trust without synchronized clocks.**
   - Freshness uses the controller's own monotonic clock: the time the reply was received.
   - Worker timestamps are never compared with the controller's clock.
   - Any failed poll makes the observation untrustworthy at once. Stale after `3 x poll + 2 x rpc timeout`.
9. **Isolation between workers.**
   - Each worker has its own poller, reconciler, RPC permit pool and per-call deadline (C11).
10. **Failure seen during a partition.**
    - The worker keeps the terminal state and the watermark.
    - The controller records the failure before anything else happens for that pipeline. A start never follows an unrecorded failure of the same generation (C13).
11. **Inventory content and bounds.**
    - Each tracked pipeline carries its watermark (generation, intent, admitted run), status, last error and cleanup state.
    - The worker refuses new pipelines beyond `agent.max_pipelines`, and messages are capped at 4 MiB. Nothing is silently truncated.
12. **A new incarnation does not prove the old one stopped.**
    - The old process may be alive behind another network path, or on another host using the same endpoint.
    - Only the operator can check the host, process table or container runtime, so recovery needs `previous_process_terminated` plus a reason.
13. **Stop while unreachable.**
    - The API returns 202 with the new generation, while the observed state stays `unknown`.
    - Clients must read `desired_state` as intent, not as an outcome.
14. **Management-only network failure.**
    - The controller→worker-a RPC goes through a proxy (Toxiproxy locally, a TCP proxy in tests).
    - ETL connects directly to PostgreSQL and ClickHouse, so they are unaffected.
15. **What PostgreSQL guarantees, and what it does not.**
    - A logical slot can be active for only one connection. That is the real backstop against two executions of one pipeline.
    - Destination writes, table-sync state and ETL's state store are outside that guarantee, and delivery stays at-least-once.
16. **Measurements for M4/M5.**
    - Per-worker active executions versus capacity, time from intent to converged, and poll RTT.
    - Recovery frequency, how often recovery was uncertain, and per-pipeline WAL lag and memory.

## Other decisions (M3)

- **Static placement only.** The controller binds a pipeline only while it is stopped, and never rebinds it. Moving a pipeline is M5.
- **Each worker resolves its own secrets.** The controller needs only its store password, and never sees source or destination credentials.
- **Worker-reported definitions are checked.** A worker refuses a definition whose recorded scopes do not match its own profiles (`Invalid`).
- **First contact authorizes only an empty worker.** A worker that already runs pipelines but was never authorized needs recovery.
- **Recovery is never automatic, not even after a graceful restart.**
- **No toxiproxy in tests.** The E2E suite uses an in-process TCP proxy, so it needs no extra container.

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
