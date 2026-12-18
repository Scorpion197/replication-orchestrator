# Manual testing: Milestone 3 (controller + two workers)

Each test lists commands, then what you should see.
Run the commands from the repository root.

## Setup (once)

- Wipe and start everything: `./scripts/setup.sh`
- Open 4 terminals:
  - T1: `./scripts/agent.sh a` (worker-a)
  - T2: `./scripts/agent.sh b` (worker-b)
  - T3: `./scripts/controller.sh` (controller, API on :8080)
  - T4: your commands
- Each worker prints its incarnation, for example `worker worker-a incarnation 67df... listening on 127.0.0.1:50061`.
- Logs: `/tmp/ro-worker-a.log`, `/tmp/ro-worker-b.log`, `/tmp/ro-controller.log`

## Test 1: three pipelines on two workers

```sh
./scripts/cp.sh create orders
./scripts/cp.sh create customers
./scripts/cp.sh create events
./scripts/cp.sh assign orders worker-a
./scripts/cp.sh assign customers worker-a
./scripts/cp.sh assign events worker-b
./scripts/cp.sh start orders
./scripts/cp.sh start customers
./scripts/cp.sh start events
./scripts/cp.sh status
./scripts/cp.sh workers
./scripts/counts.sh cp
```

- `status`: each pipeline shows its worker, `observed=running` and `condition=converged`.
- Each run id starts with that worker's incarnation.
- `workers`: both are `reachable`, and worker-a shows `active=2/2`.
- `counts.sh cp`: all three are `in sync` after a few seconds.
- Run `./scripts/add-rows.sh`, then `counts.sh cp` again: still in sync.

## Test 2: a pipeline that is not bound to a worker does not run

```sh
./scripts/cp.sh create extra
./scripts/cp.sh start extra
./scripts/cp.sh status extra
```

- You get `condition=waiting_for_assignment`. Nothing runs anywhere.
- Moving an assigned pipeline is refused: `./scripts/cp.sh assign orders worker-b` returns HTTP 409.

## Test 3: restart only the controller

- Note the run ids: `./scripts/cp.sh status`
- T3: press Ctrl-C.
- Run `./scripts/add-rows.sh`, then `./scripts/counts.sh cp`: still in sync, because the workers kept replicating.
- T3: `./scripts/controller.sh`
- `./scripts/cp.sh status`: the run ids are the same as before, and nothing was restarted.

## Test 4: cut the management link to worker-a only

```sh
./scripts/partition.sh off
./scripts/cp.sh workers
./scripts/cp.sh status
```

- After a few seconds worker-a is `unreachable` and worker-b stays `reachable`.
- worker-a's pipelines show `observed=unknown`. They stay assigned to worker-a and are not moved.
- Run `./scripts/add-rows.sh`, then `./scripts/counts.sh cp`: still in sync. Replication goes on.
- worker-b is still manageable: `./scripts/cp.sh stop events`, then `./scripts/cp.sh start events`.
- `./scripts/cp.sh stop orders`: you get HTTP 202. Status stays `unknown`, not stopped.
- Run `./scripts/add-rows.sh`: orders still syncs, because the stop has not been delivered yet.
- `./scripts/partition.sh on`
- Within a few seconds orders shows `observed=stopped`.
- Run `./scripts/add-rows.sh`: orders is now `NOT in sync`.
- `./scripts/cp.sh start orders`: it catches up.

## Test 5: orchestration database down

```sh
docker compose stop orchestration-db
./scripts/add-rows.sh
./scripts/counts.sh cp
./scripts/cp.sh stop orders
./scripts/cp.sh ready
docker compose start orchestration-db
```

- Counts stay in sync: replication does not need the database.
- `stop` returns HTTP 503 `store_unavailable`, and nothing changes.
- `ready` returns HTTP 503 while the database is down.
- After `start`, `./scripts/cp.sh status` shows everything as before, with the same run ids.

## Test 6: kill and replace worker-a

- `./scripts/cp.sh workers`: note worker-a's `authorized=` incarnation (OLD).
- Kill it hard: `pkill -9 -f "worker-a.toml"`
- T1: `./scripts/agent.sh a` and note the new incarnation it prints (NEW).
- `./scripts/cp.sh workers`: worker-a shows `status=recovery_required`.
- `./scripts/cp.sh status`: worker-a's pipelines show `reason=worker_recovery_required`. Nothing starts.
- Run `./scripts/add-rows.sh`: worker-a's pipelines fall behind, while worker-b's stay in sync.
- Confirm the old process is really gone: `pgrep -fl worker-a.toml` lists only the new one.
- Authorize the new process:

```sh
./scripts/cp.sh recover worker-a <OLD> <NEW> "old pid killed, verified gone"
```

- You get HTTP 200 with `"changed":true`. Running the same command again gives `"changed":false`.
- `./scripts/cp.sh status`: the pipelines run again, with run ids that start with NEW.
- `./scripts/counts.sh cp`: they catch up. The initial copy is not repeated.

## Test 7: terminal failure and retry

- Restart worker-b with a broken password: in T2, press Ctrl-C, then run `./scripts/agent.sh b --break-alt-state`.
- Recover worker-b as in Test 6. A graceful restart is also a new incarnation.
- `events` uses the `etl-state-alt` profile, so it fails: `reason=terminal_failure`, `condition=blocked`.
- It is not retried automatically. Restarting the controller keeps it blocked.
- `./scripts/cp.sh retry events` tries once more and fails again with a new generation.

## Test 8: shutdown

- T3 Ctrl-C: the controller stops, and the workers keep replicating (`add-rows.sh`, then `counts.sh cp`).
- T1 or T2 Ctrl-C: the worker prints `shutdown report: clean=true`, and each pipeline shows `cleanup=Confirmed`.
- `./scripts/partition.sh` shows `enabled` (leave it on).

## Reset

- `./scripts/reset.sh` wipes all data and slots.
