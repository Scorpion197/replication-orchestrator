# Queue or capacity saturation

## Symptoms

- `ReconciliationStalled`, `WorkerCapacityPressure` or `SourceQuotaPressure` fires.
- Pipelines show `waiting_for_capacity` or `waiting_for_source_budget`.

## Diagnose

- `GET /v1/scheduling/queue`: queued pipelines and their reasons.
- `GET /v1/source-budgets`: reserved and free slot units per source.
- `GET /v1/workers`: execution reservations and target holds per worker.
- `GET /v1/outbox`: pending, claimed and backing-off commands.
- Check for an uncertain reservation: a stop that is not yet confirmed keeps its unit.

## Allowed

- Add a compatible worker, or raise a budget in the configuration and adopt it.
- Stop or delete unneeded pipelines through the API.
- Drain a worker with `POST /v1/workers/{id}/drain` to move work off it.

## Prohibited

- Releasing a reservation whose stop is not confirmed.
- Lowering a budget below current reservations to force admission elsewhere.

## Verify

- The oldest pending age falls.
- Queued pipelines reach `converged`.
