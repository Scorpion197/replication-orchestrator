# Manual testing: Milestone 6 (highly available control plane)

Each test lists commands, then what you should see.
Run the commands from the repository root.

## Setup (once)

- Same stack as M4/M5: `./scripts/setup.sh`.
- Workers, one terminal each:
  - T1: `./scripts/agent.sh a`
  - T2: `./scripts/agent.sh b`
- Controllers, one terminal: `./scripts/controllers.sh`.
  - Starts `controller-a` (8081), `controller-b` (8082), `controller-c` (8083).
  - Starts the local proxy on 8080. It sends each connection to a replica whose `/readyz` is 200.
  - Do not also run `./scripts/controller.sh`: it uses port 8080 too.
  - The first start migrates the orchestration database to 0005. M5 dispatches and retirements become outbox commands.
- Check:

```sh
for p in 8081 8082 8083; do curl -s "http://127.0.0.1:$p/readyz"; echo; done
./scripts/cp.sh controllers
./scripts/cp.sh workers
```

- Every replica answers 200 with `"config":"ok"` and the same `config_revision`.
- `controllers` lists three replicas, each seen less than 2 s ago.
- Create and start one pipeline, and wait until it is in sync:

```sh
./scripts/cp.sh create orders; ./scripts/cp.sh start orders
./scripts/cp.sh status orders
./scripts/counts.sh cp
```

## Notes

- `cp.sh` sends an `Idempotency-Key` on every POST and PUT. Set `KEY=<value>` to resend the same request.
- A POST or PUT without the header gets HTTP 428 `idempotency_key_required`.
- To talk to one replica, set `BASE=http://127.0.0.1:8082`.
- Replica logs: `/tmp/ro-controller-a.log` (and `-b`, `-c`). Proxy log: `/tmp/ro-proxy.log`.

## Test 1: one key through three replicas

```sh
./scripts/cp.sh stop orders
for p in 8081 8082 8083; do
  KEY=orders-start-demo-1 BASE=http://127.0.0.1:$p ./scripts/cp.sh start orders &
done; wait
./scripts/cp.sh status orders
```

- All three answer 202 with the same body.
- Two of them print `replayed (key orders-start-demo-1)`.
- `gen=` went up by one, not three. There is one run.

```sh
./scripts/cp.sh stop orders
KEY=orders-start-demo-1 BASE=http://127.0.0.1:8082 ./scripts/cp.sh start orders
./scripts/cp.sh status orders
```

- The old key replays the old 202. `desired=stopped` stays: no new intent.

```sh
curl -s -X POST http://127.0.0.1:8080/v1/pipelines/orders/start \
  -H 'Idempotency-Key: orders-start-demo-1' -H 'Content-Type: application/json' \
  -d '{"expected_generation": 1}' -w '\nHTTP %{http_code}\n'
```

- HTTP 409 `idempotency_key_reused`: same key, different body.

```sh
curl -s -X POST http://127.0.0.1:8080/v1/pipelines/orders/start \
  -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' \
  -d '{"expected_generation": 1}' -w '\nHTTP %{http_code}\n'
```

- HTTP 409 `stale_intent`: the generation is no longer 1. Nothing changes.
- Start orders again with `./scripts/cp.sh start orders` for the next tests.

## Test 2: the outbox

```sh
./scripts/cp.sh outbox all
curl -s "http://127.0.0.1:8080/v1/outbox/events?command_id=<command_id>" | python3 -m json.tool
```

- Each start and stop is one `apply` command with `escaped=True` once claimed.
- `claimed_by` names the replica incarnation that sent it. Any replica may send it.
- The events show `claimed` then `result`.
- A settled command shows `state=resolved`. One never sent and no longer current shows `superseded_unsent`.

## Test 3: controller crash during work

```sh
./scripts/add-rows.sh
kill -KILL <controller-a pid>        # pids are printed by controllers.sh
./scripts/cp.sh controllers
./scripts/cp.sh stop orders
./scripts/cp.sh status orders
./scripts/counts.sh cp
```

- The proxy drops controller-a within about 1 s. The stop is accepted by b or c.
- orders stops. The rows added before the kill are in ClickHouse.
- controller-a stays listed with an old `seen=` and no `stopped=` time (it was killed).
- Restart it: `./scripts/controllers.sh one a` in a new terminal.
- It joins with a new incarnation. `./scripts/cp.sh workers` shows the same worker incarnations: no worker was re-initialized.

## Test 4: crash at a seam (deterministic)

- Stop controllers.sh (Ctrl-C). Start only controller-a, with a fault after the claim:

```sh
RO_FAULT=after_claim=abort ./scripts/controllers.sh one a
./scripts/cp.sh start orders      # BASE=http://127.0.0.1:8081
```

- controller-a exits (abort) right after it claimed the start, before sending.
- Start controller-b: `./scripts/controllers.sh one b`. At once, run `BASE=http://127.0.0.1:8082 ./scripts/cp.sh outbox`.
- One command: `state=claimed`, `attempt=1`, `escaped=True`, `claimed_by` controller-a's incarnation.
- About `claim_ttl_ms` (10 s) after the claim, controller-b claims the same command (`attempt=2`) and orders runs.
- The events list `claimed`, `claimed`, `result`. One command id, one run.
- Other seams: `before_send=abort`, `after_send=abort` (the worker got the command, the result is lost).
- With `after_send` the next replica replays the same command. The worker answers `ALREADY_APPLIED` with the same run.

## Test 5: paused controller and a newer stop

```sh
RO_FAULT=before_send=pause:60000 ./scripts/controllers.sh one a
./scripts/controllers.sh one b
./scripts/cp.sh stop orders; BASE=http://127.0.0.1:8081 ./scripts/cp.sh start orders
```

- If controller-a claims the start, it holds it for 60 s before sending.
- Check with `./scripts/cp.sh outbox`: the start shows `claimed_by` controller-a's incarnation.
- Before the 60 s end, stop through b: `BASE=http://127.0.0.1:8082 ./scripts/cp.sh stop orders`.
- When controller-a wakes, it sends its old start anyway: its expired claim proves nothing either way.
- The worker refuses it with `STALE_GENERATION`: the newer stop installed a barrier. controller-a's log shows the outcome.
- `outbox all`: the old start is `superseded`, still `escaped=True`. The stop is `resolved`. The late outcome is a `late_result` event of the old attempt.
- `status orders`: `desired=stopped`, no new run. The execution unit was released only after the stop was observed.
- If b claimed the start first instead, the start runs and the stop then stops it. Repeat the test.
- The automated version always hits the window: `e06` in `crates/controller/tests/m6.rs`.

## Test 6: configuration change

- With three replicas running, change `managed_slot_budget` in `config/controller.toml`.
- Restart controller-c only: Ctrl-C its terminal, then `./scripts/controllers.sh one c`.

```sh
curl -s http://127.0.0.1:8083/readyz; echo
BASE=http://127.0.0.1:8083 ./scripts/cp.sh stop orders
```

- `/readyz` is 503 with `config` naming both revisions. The stop gets HTTP 503 `config_mismatch`.
- a and b keep serving. The proxy does not send to c.
- Adopt explicitly: restart c with `./scripts/controllers.sh one c --adopt-config`.
- Now c is ready, and within about 2 s a and b report `config_mismatch` until they restart with the same file.
- Put the budget back and restart every replica with `--adopt-config` once.

## Test 7: handover while controllers fail

```sh
./scripts/cp.sh handover orders worker-b
./scripts/cp.sh handovers
```

- Kill one replica (`kill -KILL <pid>`) while the phase is `retiring_origin`, and another during `cutover_committed`.
- The remaining replica finishes the same handover: phases in order, ending at `completed`.
- `./scripts/cp.sh history orders`: one retired assignment, one new assignment (`agen=2`).
- `./scripts/counts.sh cp`: in sync.

## Test 8: all controllers stopped

```sh
# Ctrl-C controllers.sh
./scripts/add-rows.sh
./scripts/counts.sh cp
./scripts/controllers.sh
./scripts/cp.sh status orders
```

- Rows keep arriving in ClickHouse with no controller running.
- After the restart, orders shows the same run as before. Nothing was restarted.

## Test 9: orchestration database outage

```sh
docker compose stop orchestration-db
./scripts/cp.sh stop orders
./scripts/add-rows.sh; ./scripts/counts.sh cp
docker compose start orchestration-db
./scripts/cp.sh status orders
```

- During the outage every replica is unready. The proxy closes connections, so `cp.sh` fails to connect. No mutation is acknowledged.
- Replication continues: counts stay in sync.
- After the restart, orders still runs with the same run. The unacknowledged stop never happened.
- Do not use `docker compose down -v` here.

## Test 10: graceful shutdown of one replica

```sh
kill -TERM <controller-b pid>
./scripts/cp.sh controllers
./scripts/cp.sh status
```

- controller-b exits within a few seconds. Its log ends with `workers were not contacted`.
- `controllers` shows it with a `stopped=` time. Its claims were released, so others take them at once.
- No pipeline changed state and no run changed.

## Partitions

- `./scripts/partition.sh off` cuts the management link to worker-a for every replica. orders keeps replicating. Nothing moves automatically, even with three replicas. A pending handover waits.
- A single replica cut off from the database or from one worker is tested with in-test proxies:
  - `e07_e12` in `crates/controller/tests/e2e_m6.rs` (one replica loses the database).
  - `e08` in `crates/controller/tests/m6.rs` (one replica loses a worker and reports the shared observation).

## Reset

- `./scripts/reset.sh` wipes all data and slots.
