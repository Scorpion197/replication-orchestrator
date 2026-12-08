# Manual testing

You need **two terminal windows**, both opened in the project folder.

- **Terminal A** runs the worker. You type commands into it.
- **Terminal B** is for checking data.

The key command is `./scripts/counts.sh`. It shows, for each table, how many
rows are in PostgreSQL (the source) and how many are in ClickHouse (the
copy). `in sync` means replication is working.

---

## Step 0: Setup (once)

Terminal B:

```sh
./scripts/setup.sh
```

You should see `Setup done.`

## Test 1: Copy existing data

Terminal A:

```sh
./scripts/worker.sh
```

Then type in Terminal A:

```
start orders
start customers
start events
```

Wait about 10 seconds, then in Terminal B:

```sh
./scripts/counts.sh
```

All three lines say `in sync` (50, 30 and 40 rows).

## Test 2: New rows are copied

Terminal B:

```sh
./scripts/add-rows.sh
./scripts/counts.sh
```

Counts went up by 5, and all three lines are `in sync`.
(If not, wait a few seconds and run `counts.sh` again.)

## Test 3: Stop one pipeline, the others keep working

Terminal A:

```
stop customers
```

Terminal B:

```sh
./scripts/add-rows.sh
./scripts/counts.sh
```

- `orders` and `events` are `in sync`.
- `customers` is `NOT in sync` because it is stopped.

## Test 4: Restart it, it catches up

Terminal A:

```
start customers
```

Terminal B, after a few seconds:

```sh
./scripts/counts.sh
```

All three lines are `in sync` again. The missed rows were delivered.

## Test 5: Clean shutdown

Terminal A:

```
shutdown
```

It prints `shutdown report: clean=true` and exits.

## Test 6: Crash and recover

Terminal A, start the worker with all pipelines running:

```sh
./scripts/worker.sh --start all
```

Terminal B, add rows and immediately crash the worker:

```sh
./scripts/add-rows.sh
pkill -9 -f "ro-worker run"
./scripts/add-rows.sh
./scripts/counts.sh
```

Terminal A shows the worker died. The counts are `NOT in sync`.

Terminal A, start it again:

```sh
./scripts/worker.sh --start all
```

Terminal B, after a few seconds:

```sh
./scripts/counts.sh
```

All three lines are `in sync`. Nothing was lost.

Type `shutdown` in Terminal A when done.

---

## Useful worker commands (Terminal A)

| Command | What it does |
|---|---|
| `list` | Shows every pipeline and its state |
| `start <name>` | Starts a pipeline |
| `stop <name>` | Stops a pipeline |
| `shutdown` | Stops everything and exits |
| `help` | Shows all commands |

Pipeline names: `orders`, `customers`, `events`.

## Start over from scratch

```sh
./scripts/setup.sh
```

This deletes all data and restarts the databases.

## If something looks wrong

- Wait a few seconds and run `./scripts/counts.sh` again.
- Check the worker log: `tail -50 /tmp/ro-worker.log`
