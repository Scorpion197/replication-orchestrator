# Worker protocol (`replication.worker.v1`)

The source of truth is [proto/worker/v1/worker.proto](../proto/worker/v1/worker.proto).
The workers serve it with Tonic.

## RPCs

| RPC | Purpose |
| --- | --- |
| `DescribeWorker` | Returns the worker id, incarnation, protocol version, capacity, draining flag and, since M4, the names of the source, destination and state profiles it can resolve (names only, no endpoints or secrets). |
| `ListExecutions` | Returns the complete inventory: one entry per tracked pipeline (watermark, status, last error, cleanup state), plus a sequence number. |
| `ApplyIntent` | Applies one idempotent command: pipeline, assignment id, worker id, incarnation, generation, intent (running or stopped), command id and definition. |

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

- **Deadlines.** The client sets one on every call (`rpc_timeout_ms`). A timeout means "outcome unknown": the controller re-reads the inventory before it replays anything.
- **Run ids.** They are per-incarnation counters, shown as `<incarnation>-<n>`.
