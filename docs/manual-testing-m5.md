# Manual testing: Milestone 5 (safe recovery and handover)

Each test lists commands, then what you should see.
Run the commands from the repository root.

## Setup (once)

- Same as M4: `./scripts/setup.sh`, then T1 to T5 from [manual-testing-m4.md](manual-testing-m4.md#setup-once).
- worker-a and worker-b both reach pg-east (`source-local`), so pipelines can move between them.
- Create and start one pipeline, and wait until it is in sync:

```sh
./scripts/cp.sh create orders; ./scripts/cp.sh start orders
./scripts/cp.sh status orders
./scripts/counts.sh cp
```

- Note the worker (`worker=`), the assignment generation (`agen=1`) and the run.
- If orders landed on worker-b, use worker-a as the target below instead.

## Test 1: planned move with writes during the gap

```sh
./scripts/cp.sh handover orders worker-b
./scripts/add-rows.sh
./scripts/cp.sh handovers all
./scripts/cp.sh status orders
./scripts/counts.sh cp
./scripts/slots.sh orders
```

- The handover returns HTTP 202 and a `handover_id`.
- Phases, in order: `waiting_for_target`, `target_reserved`, `retiring_origin`, `origin_safe`, `cutover_committed`, `completed`.
- orders ends on worker-b with `agen=2` and `origin=handover`, and is running.
- Counts are `in sync`, including the rows added during the move.
- `slots.sh`: the same apply slot as before, and `active=t` again.
- `./scripts/cp.sh handover-status <id>`: the evidence has `class=retirement` and `cleanup_confirmed=true`. The events list every phase.

## Test 2: move back (A to B to A)

```sh
./scripts/cp.sh handover orders worker-a
./scripts/cp.sh status orders
./scripts/cp.sh history orders
```

- orders runs on worker-a again, with `agen=3` and a new assignment id.
- `history` lists the two retired assignments.
- `./scripts/cp.sh workers`: worker-a still keeps the tombstone of its first assignment (`retirements` in `GET /v1/workers/worker-a`).

## Test 3: no capacity, then cancel

- Fill worker-b first: create and start `customers` and pin it there with `cp.sh assign customers worker-b` before its start. With limit 2 you need two pipelines on worker-b.

```sh
./scripts/cp.sh handover orders worker-b
./scripts/cp.sh handovers
./scripts/cp.sh cancel <handover-id>
```

- The handover waits in `waiting_for_target` with `blocker=WaitingForTargetCapacity`.
- orders keeps running on its worker. Nothing was stopped.
- `cancel` returns phase `cancelled`. Cancelling again gives the same answer.

## Test 4: management partition

```sh
./scripts/partition.sh off
./scripts/add-rows.sh && ./scripts/counts.sh cp
./scripts/cp.sh handover orders worker-b
./scripts/partition.sh on
./scripts/cp.sh handover orders worker-b
```

- Do this while orders runs on worker-a.
- During the partition, counts stay in sync: replication continues.
- The planned request returns HTTP 409: it needs a fresh view of the origin. Nothing moves on its own.
- After `partition.sh on`, the same request succeeds and completes.
- If the partition starts after the request, the handover waits with `blocker=OriginUnreachable`. It resumes by itself when the link is back.

## Test 5: crash recovery with evidence

- Run orders on worker-a. Note worker-a's incarnation in `./scripts/cp.sh workers`.
- Crash it: `pkill -9 -f worker-a.toml`. Do not restart it.

```sh
./scripts/cp.sh workers
./scripts/cp.sh handover orders worker-b recovery
./scripts/cp.sh handovers
./scripts/slots.sh orders
./scripts/cp.sh evidence <handover-id> <old-incarnation>
```

- worker-a becomes `unreachable`. orders stays bound to it.
- The handover reaches `awaiting_evidence`. orders shows `reason=handover_in_progress`.
- `slots.sh` must show `active=f` and a ClickHouse query count of 0 before you confirm.
- Answer `y` to every question. The handover goes to `origin_safe`, then completes on worker-b.
- Answer `n` to any question: nothing is sent and the handover keeps waiting.
- Restart worker-a afterwards (`./scripts/agent.sh a`) and recover it (`cp.sh recover`). It does not start orders again.

## Test 6: drain a worker

```sh
./scripts/cp.sh create customers; ./scripts/cp.sh assign customers worker-a; ./scripts/cp.sh start customers
./scripts/cp.sh drain worker-a "maintenance"
./scripts/cp.sh handovers all
./scripts/cp.sh workers
./scripts/cp.sh undrain worker-a
```

- `drain` lists every binding on worker-a, with a handover for each.
- All of them end on another worker. Counts stay in sync.
- `workers` shows worker-a in `MAINTENANCE` with no pipelines.
- A new pipeline started now is never placed on worker-a.
- After `undrain`, worker-a takes new work again. Moved pipelines do not come back.

## Test 7: missing replication state (sacrificial)

- Use a pipeline you can throw away, after its initial sync.
- Stop it and wait for `observed=stopped`.
- Drop its inactive apply slot: `docker compose exec source-postgres psql -U postgres -d source_db -c "SELECT pg_drop_replication_slot('supabase_etl_apply_cp_orders')"`
- Start it again.
- It fails with `missing replication state`. No new apply slot appears in `slots.sh`.
- Reset afterwards with `./scripts/reset.sh`.

## Notes

- Ending a handover early: only `cancel` before `retiring_origin`. After that it can only move forward or wait.
- A target that goes away after retirement leaves the handover waiting (`TargetUnreachable` or `TargetRecoveryRequired`). Bring it back, or recover it with `cp.sh recover`.
- Read-only PostgreSQL diagnostics: `./scripts/slots.sh <table>`. Nothing in M5 drops, advances or creates slots.

## Reset

- `./scripts/reset.sh` wipes all data and slots.
