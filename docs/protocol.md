# Worker protocol (`replication.worker.v1`)

The source of truth is [proto/worker/v1/worker.proto](../proto/worker/v1/worker.proto).
The workers serve it with Tonic.

## RPCs

| RPC | Purpose |
| --- | --- |
| `DescribeWorker` | Returns the worker id, incarnation, protocol version, capacity, draining flag and, since M4, the names of the source, destination and state profiles it can resolve (names only, no endpoints or secrets). |
| `ListExecutions` | Returns the complete inventory: one entry per tracked pipeline (watermark, status, last error, cleanup state), plus a sequence number. |
| `ApplyIntent` | Applies one idempotent command: pipeline, assignment id, assignment generation (M5), worker id, incarnation, generation, intent (running or stopped), command id and definition. |
| `RetireAssignment` | (M5, feature `retirement/v1`) Installs a permanent tombstone for one assignment and stops its run: pipeline, assignment id and generation, worker id, incarnation, handover id, command id and definition. |

## Rules

- **Version check.** Every request carries `protocol_version = 1`. Any other version gets `FAILED_PRECONDITION`.
- **Status codes.**
  - A malformed request gets `INVALID_ARGUMENT`.
  - An inventory over the limit gets `RESOURCE_EXHAUSTED`.
  - Message size is capped at 4 MiB.
- **Domain results** are `ApplyOutcome` values, not gRPC errors:

| Outcome | Meaning |
| --- | --- |
| `ACCEPTED` | Applied now. |
| `ALREADY_APPLIED` | Same generation seen before; returns the same run. |
| `CAPACITY_UNAVAILABLE` | No slot; retry the same generation later. |
| `WAITING_FOR_STOP` | The previous run is still stopping. |
| `STALE_GENERATION` | The worker already applied a newer intent. |
| `WRONG_TARGET` | Wrong worker id or incarnation. |
| `CONFLICT` | Different binding, definition or action for the same generation. |
| `CLEANUP_UNCONFIRMED` | The last run's cleanup is not confirmed; restart the worker. |
| `DRAINING` | The worker is shutting down; it refuses starts. |
| `INVALID` | The definition does not match this worker's profiles. |
| `ASSIGNMENT_RETIRED` | (M5) The assignment is retired on this incarnation; nothing runs. |

- **Retirement results** are `RetireOutcome` values:

| Outcome | Meaning |
| --- | --- |
| `RECOGNIZED` | The tombstone exists (new or replayed). Its state is in `retirement`. |
| `WRONG_TARGET` | Wrong worker id or incarnation. |
| `CONFLICT` | Same assignment with another handover, pipeline or definition. |
| `HISTORY_FULL` | `max_retired_assignments` reached. Restart the worker. |

- **Retirement states**, also listed in `ListExecutions.retirements`:
  - `RETIRING`: barrier installed, the run is stopping or being checked.
  - `RETIRED`: cleanup confirmed, no unresolved effect, quiescence probe passed.
  - `BLOCKED`: cleanup unconfirmed, an effect unresolved, or the probe failed. The barrier stays. A replay re-runs the probe.
- **Features.** `DescribeWorker` lists `features` (`retirement/v1`) and
  `max_retired_assignments`. The protocol version stays 1.

- **Deadlines.** The client sets one on every call (`rpc_timeout_ms`). A timeout means "outcome unknown": the controller re-reads the inventory before it replays anything.
- **Run ids.** They are per-incarnation counters, shown as `<incarnation>-<n>`.

## Multiple controllers (M6)

- The protocol is unchanged (version 1). Workers do not know how many controllers exist.
- Every `ApplyIntent` and `RetireAssignment` comes from an outbox row. The bytes are encoded once (`ro_protocol::wire`) and stored; every resend, by any replica, sends the same bytes.
- Encoding is deterministic: the messages have no map fields.
- The same command may arrive more than once, from different controllers, in any order. Generation order, stop barriers and tombstones make that safe, as in M3 and M5.
- `ListExecutions.sequence` grows on every snapshot of one incarnation. Controllers use it to order shared observations. Sequences of different incarnations are not compared.
