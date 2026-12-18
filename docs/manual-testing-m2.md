# Manual testing (Milestone 2: control plane)

> Superseded by [manual-testing-m3.md](manual-testing-m3.md): since M3 the controller no longer runs pipelines itself.

You need **two terminal windows**, both opened in the project folder.

- **Terminal A** runs the controller. You only start and stop it there.
- **Terminal B** is where you send commands and check data.

Three helper scripts do the work:

- `./scripts/cp.sh` talks to the API (`create`, `start`, `stop`, `retry`, `status`).
- `./scripts/counts.sh cp` compares row counts in PostgreSQL and ClickHouse.
  `in sync` means replication is working.
- `./scripts/add-rows.sh` adds 5 rows to each source table.

In `cp.sh status`:

- **desired** is what you asked for.
- **observed** is what is actually happening.
- **condition** says whether they match. `converged` means they do.

---

## Step 0: Setup (once)

Terminal B:

```sh
./scripts/setup.sh
```

You should see `Setup done.`

## Test 1: Create and start a pipeline

Terminal A:

```sh
./scripts/controller.sh
```

Terminal B:

```sh
./scripts/cp.sh create orders
./scripts/cp.sh status
```

- `HTTP 201`, `desired=stopped`. Creating a pipeline does not start it.

```sh
./scripts/cp.sh start orders
```

- `HTTP 202`, `"generation":2`. The request was saved; the work happens in the background.

Wait a few seconds:

```sh
./scripts/cp.sh status
./scripts/counts.sh cp
```

- `orders` is `observed=running condition=converged`.
- The `orders` line in `counts.sh` is `in sync`. Ignore the other two lines for now.

## Test 2: Repeated starts do nothing extra

Terminal B:

```sh
for i in 1 2 3 4 5 6 7 8 9 10; do ./scripts/cp.sh start orders & done; wait
./scripts/cp.sh status
```

- Every reply is `HTTP 200` with `"changed":false`.
- Generation is still `2`, and the run id did not change.

## Test 3: Capacity (only 2 pipelines may run at once)

Terminal B:

```sh
./scripts/cp.sh create customers
./scripts/cp.sh create events
./scripts/cp.sh start customers
./scripts/cp.sh start events
./scripts/cp.sh status
```

- `events` shows `condition=waiting_for_capacity`.

```sh
./scripts/cp.sh stop orders
./scripts/cp.sh status
```

- After a few seconds `orders` is `stopped` and `events` is `running`.

```sh
./scripts/add-rows.sh
./scripts/counts.sh cp
```

- `customers` and `events` are `in sync`.
- `orders` is `NOT in sync` because it is stopped.

## Test 4: The orchestration database goes down

Terminal B:

```sh
docker compose stop orchestration-db
./scripts/add-rows.sh
./scripts/counts.sh cp
```

- `customers` and `events` are still `in sync`. Replication does not need the controller's database.

```sh
./scripts/cp.sh status
./scripts/cp.sh stop customers
./scripts/cp.sh ready
```

- All three return `HTTP 503`. Nothing is accepted without being saved first.

```sh
docker compose start orchestration-db
```

Wait a few seconds:

```sh
./scripts/cp.sh status
```

- Same run ids as before: nothing was restarted.
- `customers` is still `desired=running`, because the failed stop was never saved.

## Test 5: Restart the controller

Terminal A: press **Ctrl-C**.

- It prints `shutdown report: clean=true`.

Terminal B:

```sh
./scripts/add-rows.sh
```

Terminal A:

```sh
./scripts/controller.sh
```

Terminal B, after a few seconds:

```sh
./scripts/cp.sh status
./scripts/counts.sh cp
```

- `customers` and `events` are `running` again, with new run ids, and `in sync`.
- `orders` stays `stopped`. The controller remembered what you asked for.

## Test 6: Crash and recover

Terminal B:

```sh
./scripts/add-rows.sh
pkill -9 -f "ro-controller run"
./scripts/add-rows.sh
```

Terminal A shows the controller died. Start it again:

```sh
./scripts/controller.sh
```

Terminal B, after about 20 seconds:

```sh
./scripts/counts.sh cp
```

- `customers` and `events` are `in sync`. Nothing was lost.

## Test 7: A failing pipeline is blocked until you retry

`events` uses its own state-store password (profile `etl-state-alt`). This
test breaks that password on purpose.

Terminal A: press **Ctrl-C**, then:

```sh
./scripts/controller.sh --break-alt-state
```

Terminal B, after a few seconds:

```sh
./scripts/cp.sh status
```

- `events` is `observed=failed condition=blocked reason=terminal_failure`.
- The detail line explains why: password authentication failed.
- `customers` is still `running`. Note the `events` generation (for example `2`).

Wait 10 seconds and check again. `events` was not retried automatically.

Now fix the password. Terminal A: **Ctrl-C**, then:

```sh
./scripts/controller.sh
```

Terminal B:

```sh
./scripts/cp.sh status
```

- `events` is **still blocked**. The failure was saved and survives a restart.

```sh
./scripts/cp.sh retry events 2      # use the generation you noted
./scripts/cp.sh status
./scripts/counts.sh cp
```

- `HTTP 202` with generation `3`. Then `events` is `running` and `in sync`.

```sh
./scripts/cp.sh retry events 2
```

- `HTTP 409`. An old retry cannot start another run.

Press **Ctrl-C** in Terminal A when done.

---

## The same commands with curl

`cp.sh` only wraps these:

```sh
BASE=http://127.0.0.1:8080
curl -s -X POST $BASE/v1/pipelines -H 'Content-Type: application/json' \
  -d '{"id":"orders","etl_identity":"cp_orders","source_profile":"source-local","publication":"orders_pub","destination_profile":"clickhouse-local","destination_namespace":"cp_orders","state_profile":"etl-state-local"}'
curl -s $BASE/v1/pipelines
curl -s $BASE/v1/pipelines/orders
curl -s -X POST $BASE/v1/pipelines/orders/start
curl -s -X POST $BASE/v1/pipelines/orders/stop
curl -s -X POST $BASE/v1/pipelines/events/retry -H 'Content-Type: application/json' -d '{"expected_generation":2}'
curl -s $BASE/healthz
curl -s $BASE/readyz
```

## Not testable by hand

Restarting only the API and reconciler while pipelines keep running happens
inside one process, so you cannot do it from a terminal. The automated tests
cover it: `ut17_component_restart_adopts_live_runs` and
`it05_management_restart_keeps_runs`.

## Start over from scratch

```sh
./scripts/setup.sh
```

## If something looks wrong

- Wait a few seconds and run the command again.
- Check the controller log: `tail -50 /tmp/ro-controller.log`
- Make sure only one controller is running: `pgrep -f "ro-controller run"`
