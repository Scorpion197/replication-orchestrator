# Manual testing

Short checks of the main behaviours. Run every command from the repository root.

## Setup

- Wipe and start the stack: `./scripts/setup.sh`.
- Open one terminal for each process:
  - `./scripts/agent.sh a`, `./scripts/agent.sh b`, `./scripts/agent.sh c` (workers)
  - `./scripts/controllers.sh` (3 replicas on 8081-8083, proxy on 8080; prints the pids)
- Check:

```sh
./scripts/cp.sh controllers     # three replicas, recent heartbeats
./scripts/cp.sh workers         # three workers, reachable
```

- Logs: `/tmp/ro-worker-{a,b,c}.log`, `/tmp/ro-controller-{a,b,c}.log`, `/tmp/ro-proxy.log`.

## Replication

```sh
./scripts/cp.sh create orders; ./scripts/cp.sh start orders
./scripts/cp.sh status orders
./scripts/add-rows.sh
./scripts/counts.sh cp
```

- orders is placed on a worker and reaches `condition=converged`.
- Counts show `in sync`, including the added rows.
- `./scripts/cp.sh stop orders`, then `add-rows.sh`: orders is `NOT in sync`. Start it again: it catches up without a new copy.

## Idempotent requests

```sh
for p in 8081 8082 8083; do
  KEY=demo-1 BASE=http://127.0.0.1:$p ./scripts/cp.sh stop orders &
done; wait
```

- All three answer with the same body. Two print `replayed`. The generation goes up once.

## Controller crash

```sh
kill -KILL <controller-a pid>
./scripts/cp.sh start orders
./scripts/counts.sh cp
```

- The proxy drops controller-a within about 1 s. Another replica accepts the request.
- Replication never stops. Restart it with `./scripts/controllers.sh one a`: new incarnation, workers unchanged.

## Management partition

```sh
./scripts/partition.sh off
./scripts/cp.sh workers
./scripts/add-rows.sh; ./scripts/counts.sh cp
./scripts/partition.sh on
```

- worker-a becomes `unreachable`. Its pipelines show `observed=unknown` and stay on worker-a.
- Rows keep arriving: replication does not need the controllers.

## Planned handover

```sh
./scripts/cp.sh handover orders worker-b
./scripts/cp.sh handovers all
./scripts/slots.sh orders
```

- Phases end with `cutover_committed`, then `completed`.
- orders runs on worker-b with the same apply slot. Counts stay in sync.

## Crash recovery

- Run orders on worker-a and note its incarnation (`./scripts/cp.sh workers`).
- Kill it: `pkill -9 -f worker-a.toml`. Do not restart it yet.

```sh
./scripts/cp.sh handover orders worker-b recovery
./scripts/slots.sh orders        # must show active=f and no ClickHouse queries
./scripts/cp.sh evidence <handover-id> <old-incarnation>
```

- The handover waits in `awaiting_evidence` until you confirm every item.
- After confirmation it completes on worker-b with the same slot.
- Restart worker-a (`./scripts/agent.sh a`). It shows `recovery_required` until `./scripts/cp.sh recover worker-a <old> <new> "<reason>"`.

## Fault seams

```sh
RO_FAULT=after_claim=abort ./scripts/controllers.sh one a
```

- Test-only. The replica aborts right after claiming a command. Another replica resends the same command after `claim_ttl_ms`.
- Other seams: `before_send`, `after_send`, and `pause:<ms>` instead of `abort`.

## Observability

```sh
./scripts/observability.sh roles
./scripts/observability.sh collector   # separate terminal, :9470
./scripts/observability.sh up          # Prometheus :9090, Grafana :3000 (admin / grafana-dev-password)
./scripts/observability.sh check       # alert rules and their tests
curl -s localhost:9470/metrics | grep ro_collector_up
```

- Pause the orchestration database: `docker compose pause orchestration-db`.
- `ro_collector_up{group="catalog"}` becomes 0 and catalog values disappear. They never drop to zero.
- `./scripts/unpause.sh orchestration-db`: values come back.

## Chaos and benchmarks

```sh
./scripts/chaos.sh --only F21,F27      # no flag runs F01-F30
./scripts/bench.sh --only B01          # RO_REPS sets repetitions
cargo run -p ro-harness -- seeded --seeds 1-10
```

- Each scenario prints PASS, FAIL, INCONCLUSIVE or UNSUPPORTED.
- Evidence records go to `target/evidence/<run>/`.
- These suites pause containers and kill processes. Run one at a time.

## Alerts

What to check first. Never drop a slot, reset a checkpoint or edit the catalog to clear an alert.

| Alert | First checks |
| --- | --- |
| ControllerDegraded, ManagementUnavailable | `/readyz` on each replica; orchestration database health. Resend lost mutations with the same `Idempotency-Key`. |
| ReconciliationStalled, WorkerCapacityPressure, SourceQuotaPressure | `cp.sh queue`, `cp.sh budgets`, `cp.sh workers`, `cp.sh outbox`. |
| WorkerObservationStale | Network path and worker process. Move pipelines only with a handover. |
| HandoverBlocked | `cp.sh handover-status <id>`. Supply evidence or cancel. Blocked is a safe state. |
| WalDistanceIncreasing, SourceDiskCritical | `scripts/slots.sh <name>`: inactive slots, destination errors, disk headroom. |
| ReplicationErrors | Source, destination and state store health; `cp.sh status <name>`. |
| TelemetryMissing | Treat health as unknown. Check the API directly; restart the collector or Prometheus. |

## Reset

```sh
./scripts/reset.sh    # wipes data, slots and ETL state
```
