# Handover safety contract (Milestone 5)

This is the investigation M5 §4.2 asks for. It covers the pinned ETL and the
ClickHouse destination, and states what the orchestrator relies on before it
starts a pipeline on a new worker.

- **ETL revision:** `supabase/etl@35c8881d8affd0d3263488e6863d45bd00ee641c`.
- **Paths below** are relative to that checkout's `crates/` directory.
- **Scope:** the ClickHouse destination with the PostgreSQL state store. No
  other destination or store is supported for handover.

## 1. Findings

### Shutdown (§4.2 items 1, 8)

- `Pipeline::shutdown()` only cancels a token. `Pipeline::wait()` joins the
  apply worker, then the table-sync pool, then calls `destination.shutdown()`
  (`etl/src/pipeline.rs:316`, `:354-399`).
- The drain has a deadline, `shutdown_drain_timeout_ms` (default 30 s). At the
  deadline the workers are aborted.
- A forced drain and a clean drain both return `Ok(())`. The difference is
  only in a log field (`forced=`). The adapter cannot read it.
- If a worker returns `Err`, `destination.shutdown()` is skipped and the
  remaining tasks are aborted without being joined.

Result: an `Ok` from `wait()` does not prove a clean stop. See §2 rule 1.

### Destination writes (§4.2 items 2, 4, 6)

- ClickHouse `shutdown()` aborts its task registry
  (`etl-destinations/src/clickhouse/core.rs:2777-2786`). An in-flight copy
  `INSERT` is dropped on the client side.
- A dropped `INSERT` can still commit on the server. Cancelling the HTTP
  request does not cancel the server query.
- `async_insert=0` is forced (`etl-destinations/src/clickhouse/client.rs:655`).
  So a reported success means the rows are written, and nothing stays queued
  in the server's async buffer.
- Tables use `ReplacingMergeTree(_etl_version, _etl_deleted)`. Replays of the
  same change are collapsed. The current state is read from the
  `<table>__current` view (`FINAL WHERE _etl_deleted = 0`).

### Progress and state (§4.2 item 3)

- The apply checkpoint is stored after a durable destination write. So a write
  can commit before its progress: delivery is at-least-once, and replay is
  expected.
- A table becomes `Ready` once the checkpoint passes its `SyncDone` LSN.
- `FinishedCopy` is stored after the copy commits.
- State lives in `etl.replication_state`, `etl.replication_progress`,
  `etl.table_schemas` and `etl.destination_tables_metadata`.

### Table copy retry (§4.2 items 4, 5)

- A table whose state is `Init`, `DataSync` or `FinishedCopy` is re-copied
  after a restart.
- The re-copy first drops the destination table
  (`etl/src/replication/table_sync/mod.rs:195-217`).
- This is safe only if no old copy is still writing. A late `INSERT` from the
  old process into the dropped and re-created table would be wrong data. This
  is the main reason for the quiescence probe.

### Slots (§4.2 item 7)

- Apply slot: `supabase_etl_apply_<id>`. Table-sync slots:
  `supabase_etl_table_sync_<id>_<oid>`. Table-sync slots are removed by ETL
  once a table is synchronized, so a missing one is not an error.
- A slot held by another connection gives `ReplicationSlotInUse`. ETL retries
  it on a timer and then fails (`etl/src/runtime/error_policy.rs:205`).
- A missing apply slot is recreated. ETL only logs a warning when tables are
  already past their copy (`etl/src/runtime/apply/worker.rs:463-470`,
  `:617-647`). The changes between the old slot and the new one are lost
  silently.
- `Pipeline::start()` returns `Ok` before the slot is acquired.

## 2. Rules the orchestrator adds

1. **Effects unresolved.** The ETL adapter marks a run as "effects
   unresolved" when:
   - it ended with `Err` after start began, or
   - its drain took at least the deadline minus 500 ms (a likely forced drain).
   The worker reports this as `unresolved_effects` in the run status.
2. **Quiescence probe.** After the run's task has ended, the worker runs a
   read-only probe:
   - no active slot matches the apply name or `supabase_etl_table_sync_<id>_%`;
   - no ClickHouse query other than the probe is running on the pipeline's
     database (`system.processes`).
3. **Retired.** A retirement is `Retired` only when cleanup is confirmed, no
   effect is unresolved and the probe passes. Otherwise it is `Blocked`, and
   the barrier stays.
4. **Resume guard.** Before any start, the adapter refuses with
   `missing replication state` if a table is `SyncDone` or `Ready` but the
   apply slot is missing or has `wal_status = 'lost'`. This blocks the silent
   re-creation above. It never drops, creates or advances a slot.

## 3. Supported combinations

| Case | Supported | Evidence used |
| --- | --- | --- |
| Planned move, streaming (all tables `Ready`) | Yes | Retirement + probe |
| Planned move during initial copy | Yes, with re-copy | Retirement + probe; ETL drops and re-copies the unfinished table (E03) |
| Planned move of a stopped pipeline | Yes | Retirement (nothing ran) |
| Crash, operator verified quiet | Yes | Operator evidence (process, slots, destination, state store) |
| Crash, destination state unknown | No | Refused: the handover stays in `awaiting_evidence` |
| Missing or lost apply slot after sync | No | Refused: `MissingReplicationState` |

## 4. Answers to M5 §19

1. **Shutdown guarantee.** Workers are joined, then the destination shuts
   down. A forced drain looks the same as a clean one. See §1.
2. **Surviving effects.** A ClickHouse `INSERT` whose client was cancelled;
   a state-store write in flight when the process died; a source session the
   server has not noticed is gone yet.
3. **Evidence.** Planned: a correlated `Retired` tombstone (cleanup confirmed,
   nothing unresolved, probe passed). Crash: the process is verified gone and
   cannot restart, plus operator checks of slots, destination and state store.
   A process death alone is never enough.
4. **Slots do not fence.** Slot exclusivity stops two consumers of one slot.
   It does not stop a late destination `INSERT`, a table drop for re-copy or a
   state-store write.
5. **Separate identities.** Each answers a different question:
   - assignment generation: which placement is current;
   - intent generation: what the operator wants;
   - incarnation: which process;
   - run id: which attempt.
   Mixing them would let one kind of change hide another.
6. **A stop watermark is not enough.** A later Running intent raises the
   watermark again. The tombstone refuses every later start for that
   assignment, whatever its intent generation.
7. **Linearization point.** The worker installs the tombstone and requests the
   stop under the same ledger lock that admits starts.
8. **Tombstone bound.** `max_retired_assignments` (default 1024). When full,
   new retirements are refused with `HISTORY_FULL`. Tombstones are never
   evicted: restart the worker to start a new incarnation.
9. **Lost reply, then a new process.** The new process has no tombstone and
   has never run the assignment. Its incarnation does not match, so the
   controller never sends it the old assignment. The workflow waits for
   operator evidence.
10. **Single transactions.**
    - The request: one active handover per pipeline.
    - The target hold: the worker budget check plus the hold insert.
    - The retirement dispatch: the phase change plus the dispatch freeze.
    - The cutover: assignment history, the new assignment, the old unit
      released, the hold converted and the phase changed.
11. **No double release.** Release and failure writes are conditional on the
    assignment id and on no freeze. The cutover deletes the old unit itself.
12. **Stop or retry during a handover.** The intent commits as usual. Nothing
    is sent to the frozen origin. After cutover the latest intent applies to
    the new assignment only. A Stopped intent at cutover releases the hold
    instead of converting it.
13. **Hold first.** Stopping a healthy pipeline before knowing there is room
    elsewhere would cause an outage for nothing. The cost is one extra unit
    held on the target while the origin still runs.
14. **Target lost after retirement.** The workflow waits with
    `TargetUnreachable` or `TargetRecoveryRequired`. There is no retargeting
    in M5.
15. **Worker recovery during a handover.** Recovery moves holds to the new
    incarnation. It gives no authority to a frozen assignment, and the
    recovery response lists those pipelines.
16. **Resume, not re-snapshot.** The e2e tests check that the slot names and
    the count of copy-phase state rows are unchanged, and compare logical
    rows through the `__current` view.
17. **Automatic takeover.** It would need fencing in every effect path: the
    destination and the state store would have to reject writes from an old
    assignment generation. Nothing upstream does that today.
18. **Performance claims.** Only measured intervals of a named fixture.
    No RPO, RTO or exactly-once claims.
