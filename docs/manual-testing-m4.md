# Manual testing: Milestone 4 (automatic placement)

Each test lists commands, then what you should see.
Run the commands from the repository root.

## Setup (once)

- Wipe and start everything: `./scripts/setup.sh`
  - It prepares both source clusters: pg-east (`source-postgres`, :5440) and pg-west (`source-west`, :5443).
- Open 5 terminals:
  - T1: `./scripts/agent.sh a` (worker-a: pg-east only, limit 2)
  - T2: `./scripts/agent.sh b` (worker-b: both clusters, limit 2)
  - T3: `./scripts/agent.sh c` (worker-c: pg-west only, configured limit 1)
  - T4: `./scripts/controller.sh`
  - T5: your commands
- Budgets: pg-east 6 and pg-west 6 slot units. Every demo pipeline has one table, so it needs 2 units (1 apply + 1 table sync).
- Logs: `/tmp/ro-worker-{a,b,c}.log`, `/tmp/ro-controller.log`

## Test 1: workers and budgets

```sh
./scripts/cp.sh workers
./scripts/cp.sh budgets
```

- All three workers are `reachable`.
- `reserved=0/2` for a and b, `0/1` for c. worker-c reports 2 but is configured for 1.
- `sources=` lists what each worker can reach: a `source-local`, b both, c `source-west`.
- Both clusters show `budget=6 reserved=0`.

## Test 2: automatic placement

Start one pipeline at a time, and check `status` before the next one.

```sh
./scripts/cp.sh create orders;          ./scripts/cp.sh start orders
./scripts/cp.sh create customers;       ./scripts/cp.sh start customers
./scripts/cp.sh create orders west;     ./scripts/cp.sh start west-orders
./scripts/cp.sh status
./scripts/counts.sh cp
./scripts/counts.sh west
```

- Nobody calls `assign`. Every pipeline gets `origin=automatic` and `units=exec`.
- orders goes to worker-a (tie with b, broken by id).
- customers goes to worker-b (a would be 2/2, b 1/2).
- west-orders goes to worker-b. b and c tie at 100%, and the tie is broken by id. a cannot reach pg-west.
- Counts are `in sync` after a few seconds.
- `./scripts/cp.sh budgets`: pg-east reserved 4, pg-west reserved 2.

## Test 3: waiting for worker capacity

```sh
./scripts/cp.sh create customers west; ./scripts/cp.sh start west-customers
./scripts/cp.sh create events west;    ./scripts/cp.sh start west-events
./scripts/cp.sh status
./scripts/cp.sh queue
```

- west-customers goes to worker-c (b is full).
- west-events cannot go anywhere: b is 2/2 and c is 1/1. It shows `condition=waiting_for_capacity`, with no worker.
- `queue` lists it, with the reason for each worker.
- Free a unit: `./scripts/cp.sh stop west-orders`
- After a few seconds:
  - west-orders is `stopped` with `units=-`. Its binding stays on worker-b.
  - west-events is placed and runs without a new `start`.
  - `budgets`: pg-west is still reserved 6. Stopping does not free source quota.
- `./scripts/cp.sh start west-orders`: it waits on worker-b (`waiting_for_capacity`) and is not moved to another worker.

## Test 4: source budget exhausted, workers free

```sh
./scripts/cp.sh create events
./scripts/cp.sh start events
./scripts/cp.sh status events
```

- pg-east now has 6 reserved (orders, customers, events).
- Create one more east pipeline through the API (any unique id and namespace):

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/pipelines -H 'Content-Type: application/json' \
  -d '{"id":"orders2","etl_identity":"cp_orders2","source_profile":"source-local","publication":"orders_pub","destination_profile":"clickhouse-local","destination_namespace":"cp_orders2","state_profile":"etl-state-local","tables":1}'
./scripts/cp.sh start orders2
./scripts/cp.sh status orders2
```

- orders2 shows `condition=waiting_for_source_budget`, with detail `cluster pg-east has 0 free slot units; 2 required`.
- `./scripts/cp.sh stop events`: orders2 still waits. The stopped binding keeps its quota.
- A pg-west pipeline is not affected by this: Test 3 still places west work.

## Test 5: restart only the controller

- Note the run ids: `./scripts/cp.sh status`
- T4: Ctrl-C, then `./scripts/controller.sh`
- `status`: same workers, same run ids, same `units`.
- `queue`: the same waiting pipelines, with the same `pos`.
- `workers`: the reserved counts did not change.

## Test 6: management partition of worker-a

```sh
./scripts/partition.sh off
./scripts/cp.sh workers
./scripts/add-rows.sh && ./scripts/counts.sh cp
./scripts/cp.sh stop orders
./scripts/cp.sh status orders
```

- worker-a is `unreachable`, and its pipelines are `observed=unknown`.
- Counts stay in sync: replication continues.
- After the stop, orders still shows `units=exec`. Silence is not proof that it stopped.
- `./scripts/partition.sh on`: orders stops, then shows `units=-`. `budgets` still counts its quota.

## Test 7: lowered budgets

- T4: Ctrl-C. In `config/controller.toml`, set `managed_slot_budget = 2` for pg-west. Start the controller again with `./scripts/controller.sh --adopt-config`.
  - Since M6 a changed configuration must be adopted explicitly. Without the flag the controller starts unready with `config_mismatch` and changes nothing.
- `budgets`: pg-west shows `over_budget=True`. Nothing is stopped.
- A new west pipeline waits with `condition=waiting_for_source_budget` (reason `source_budget_exceeded`).
- An existing west binding can still be stopped and started again: it uses its own quota.
- Set the budget back to 6 and restart with `--adopt-config`: waiting west work is placed without a new `start`.

## Test 8: pipelines from M3 (only on an existing M3 catalog)

- Migrated pipelines keep their bindings (`origin=manual`).
- A pipeline that was running or had been dispatched keeps one unit (`units=exec`) until a fresh observation proves it stopped.
- They show `reason=resources_undeclared` and do not start until declared:

```sh
./scripts/cp.sh declare customers 2
```

- Declaring again with a different value returns HTTP 409.

## Notes

- `wait=` in `queue` compares the database clock with the controller clock. Keep them in sync.
- Read-only slot check per cluster: `docker compose exec source-west psql -U postgres -d source_db -c "SELECT slot_name, active FROM pg_replication_slots"`

## Reset

- `./scripts/reset.sh` wipes all data and slots.
