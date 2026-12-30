# Benchmark report (M7, B01-B11)

Measured values only. Each number describes this machine and this stack on this day; none is a service level.

- Run: `RO_REPS=3 scripts/bench.sh --out target/evidence/bench-m7`, 2026-12-28 and 2026-12-29. Result: 11 PASS.
- Machine: Apple M1, 8 cores, 16 GB, macOS (Darwin 27.2.0 arm64), Docker Desktop. Every service shares the same CPU and disk.
- Build: debug. Code: `91407ac` plus the uncommitted M7 tree; rustc 1.100.1; ETL `35c8881`.
- Images: postgres 18.1, clickhouse-server 26.4, toxiproxy 2.12.0.
- Evidence: `target/evidence/bench-m7/<ID>/<ID>.json` holds every raw sample, the parameters and the verifier output.

## Method

- **Load is open loop.** Requests and transactions are scheduled at fixed times. Latency counts from the scheduled time, so a slow system cannot hide its own queueing. Drops, failures and timeouts are counted, never removed.
- **Visibility is measured with markers.** A marker row is committed, then ClickHouse is probed every 100 ms with one monotonic clock. Each sample has a last miss and a first hit, so visibility values are known to about 100 ms. Reported values are first-hit upper bounds.
- **Correctness is checked by the logical verifier**, not by row counts: every key and value against the seeded model, including deletes.
- **Statistics:** p50 needs 5 samples, p95 20, p99 100. Smaller sets are listed as values. With `RO_REPS=3`, per-run results are listed, not averaged.
- **Result kinds stay separate:** `real_etl` (real workers and ETL), `synthetic_catalog` (catalog records only, no runtime or slot).

## Parameters (defaults, override by environment)

| Benchmark | Parameters |
| --- | --- |
| all | `RO_REPS=3` repetitions where the scenario repeats |
| B01 | `RO_B01_ROWS=20000` seed rows, `RO_B01_RATE=20` tx/s, `RO_B01_SECONDS=30`; 1 marker/s |
| B02 | `RO_B02_ROWS=2000`, `RO_B02_RATE=10` tx/s per pipeline, `RO_B02_SECONDS=30` |
| B03 | `RO_B03_STAGE_SECONDS=10` per offered rate (50, 200, 500 req/s); 80% GET, 20% keyed stop |
| B04 | `RO_B04_RECORDS=1000`, `RO_B04_RATE=300` req/s, `RO_B04_SECONDS=15` |
| B06 | `RO_B06_STEP_SECONDS=20` per rate (10, 50, 100 tx/s) |
| B07 | `RO_B07_PAUSE_SECONDS=20` destination pause, `RO_B07_RATE=20` tx/s |
| B08 | `RO_B08_RATE=20` tx/s during the move |
| B09 | `RO_B09_SECONDS=30`, one replica killed with SIGKILL mid-run |
| B10 | `RO_B10_OUTAGE_SECONDS=20`, all replicas stopped |
| B11 | `RO_B11_RATE=50` tx/s, `RO_B11_SECONDS=30`, `RO_METRICS=on` vs `off` |

## Results

| ID | Kind | Topology | Measured | Verification | Status |
| --- | --- | --- | --- | --- | --- |
| B01 | real_etl | 1 controller, 1 worker, 1 pipeline, pg-east -> ClickHouse | sync values 5.5, 5.6, 5.6 s (n=3) ; CDC achieved values 20.0, 20.0, 20.0 tx/s (n=3) | 3 verifier run(s), 0 divergences | PASS |
| B02 | real_etl | 3 controllers, 3 workers (limit 2), 4 pipelines on pg-east and pg-west | aggregate 40.1 tx/s committed; marker visibility p50 227.4 / p95 337.9 / p99 350.0 ms (n=120) | 4 verifier run(s), 0 divergences | PASS |
| B03 | synthetic_catalog | 3 controllers (direct, rotating), 1 worker, synthetic records only | 100 records: up to 500 req/s achieved at 500.0 offered; 1000 records: up to 500 req/s achieved at 500.0 offered | none (control plane only) | PASS |
| B04 | synthetic_catalog | 1 vs 3 controllers, same load and catalog | p95 latency, 1 replica: values 22.1, 22.1, 26.3 ms (n=3) ; 3 replicas: values 24.9, 30.3, 30.9 ms (n=3) | none (control plane only) | PASS |
| B05 | real_etl | 3 controllers, 2 workers with limit 1, 4 pipelines | 2 admitted after 0.5s; next admitted 0.6s after the stop | not run (admission and resource timing only) | PASS |
| B06 | real_etl | 1 controller, 1 worker, 1 pipeline | 10/s -> values 10.0, 10.0, 10.0 tx/s (n=3) achieved, marker p95 values 333.7, 336.2, 337.8 ms (n=3); 50/s -> values 50.0, 50.0, 50.0 tx/s (n=3) achieved, marker p95 values 325.4, 326.8, 345.5 ms (n=3); 100/s -> values 100.0, 100.0, 100.0 tx/s (n=3) achieved, marker p95 values 325.1, 326.6, 338.1 ms (n=3) | 3 verifier run(s), 0 divergences | PASS |
| B07 | real_etl | 1 controller, 1 worker, 1 pipeline; clickhouse service paused | max retained Some(259624) bytes; full convergence Some(562.57675ms) after restore; same slot true; same run true | 1 verifier run(s), 0 divergences | PASS |
| B08 | real_etl | 3 controllers, 2 workers, 1 streaming pipeline A -> B | phases ["waiting_for_target", "retiring_origin", "cutover_committed", "completed"] in 1.3s; same slots true; max retained Some(17880) bytes | 1 verifier run(s), 0 divergences | PASS |
| B09 | real_etl | 3 controllers behind the proxy, 2 workers | API 600 ok / 0 failed / 0 timed out of 600; mutation converged in 0.4s; CDC markers p50 324.2 / p95 334.5 / p99 - ms (n=30) | 1 verifier run(s), 0 divergences | PASS |
| B10 | real_etl | 3 controllers, all stopped; 2 workers | API failed 207 + timed out 0 of 500; 20 markers committed during the outage became visible (p50 221.0 / p95 337.6 / p99 - ms (n=20)); management back 0.4s after restart | 1 verifier run(s), 0 divergences | PASS |
| B11 | real_etl | 1 controller, 1 worker, 1 pipeline; telemetry on (scraped every 5 s) vs RO_METRICS=off | worker CPU on values 1.8, 1.9, 1.9 s (n=3) vs off values 1.6, 1.7, 1.7 s (n=3); RSS on values 28528.0, 28800.0, 29040.0 kB (n=3) vs off values 26608.0, 26640.0, 26816.0 kB (n=3); marker p95 on values 327.0, 328.5, 332.9 ms (n=3) vs off values 329.4, 329.6, 331.6 ms (n=3) | not run (admission and resource timing only) | PASS |

## Reading the results

- **Data plane (B01, B02, B06).** Achieved CDC rate matched the offered rate at every step up to 100 tx/s. Marker visibility stayed around 220-340 ms. No step reached saturation, so these runs give no capacity limit.
- **Initial sync (B01).** 20,000 rows took 5.5-5.6 s over 3 runs.
- **Management API (B03, B04).** Achieved equalled offered up to the highest stage, 500 req/s, with no drops. The knee was not reached. Three replicas added a few ms to p95 (22-26 ms with 1 replica, 25-31 ms with 3), the cost of the shared store.
- **Admission (B05).** With both slots used, the next queued pipeline was admitted 0.6 s after a stop freed a unit.
- **Backlog (B07).** A 20 s destination pause retained about 254 KiB of WAL. After unpause it converged in about 0.56 s, with the same slot and the same run.
- **Relocation (B08).** A planned handover went through all phases in 1.3 s under load, with the same slot.
- **Controller faults (B09, B10).** Killing one replica failed no API request (600 of 600 ok through the proxy). With all replicas down, 207 of 500 API calls failed as expected, while all 20 markers committed during the outage reached ClickHouse. Management came back 0.4 s after restart.
- **Instrumentation (B11).** Metrics on vs off: worker CPU 1.8-1.9 s vs 1.6-1.7 s for the same work, RSS about 2 MB higher, marker p95 unchanged (327-333 vs 329-332 ms).

## Repeated run: B11

- The first B11 run spanned a system sleep (wall clock 23:48 to 10:43 for 276 s of test time). Its p95 values (up to 1.9 s) reflect the sleep, not the system.
- It was discarded and rerun alone under `caffeinate`. The table shows the rerun. No other benchmark overlapped a sleep: each ended within minutes of the previous one.

## Limitations

- Three repetitions on one laptop. Differences of a few percent are within run-to-run noise.
- Debug build. Release numbers would differ.
- Marker resolution is the 100 ms probe interval.
- B03 and B04 use catalog records without runtimes: they measure the API and the store, not replication.
- No benchmark found a saturation point. Higher rates were not run.
