# Source WAL growth

## Symptoms

- `WalDistanceIncreasing` or `SourceDiskCritical` fires.
- `ro_source_max_restart_distance_bytes` grows for one source.

## Diagnose

- Check that the collector is fresh: `ro_collector_up{group="source:<cluster>"} == 1`.
- List the managed slots on that cluster:
  `SELECT slot_name, active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) FROM pg_replication_slots WHERE slot_name LIKE 'supabase_etl_%';`
- Map each slot to its pipeline: an apply slot is named `supabase_etl_apply_<etl_identity>`.
- For each inactive slot, read the pipeline: `GET /v1/pipelines/{id}`. A stopped pipeline keeps its slot on purpose.
- For each active slot, check ETL errors (`etl_worker_errors_total`, `ro_worker_replication_errors_total`) and the destination.
- Check disk headroom on the source host. The local stack has no disk exporter.

## Allowed

- Reduce or stop the test write rate.
- Fix the destination or the network, then let ETL catch up.
- Start a stopped pipeline through the API if its data is still wanted.
- Delete a pipeline that is no longer wanted through its documented lifecycle, after confirming no data is needed.

## Prohibited

- Dropping or advancing any managed slot.
- Resetting a checkpoint or ETL table state.
- Raising `max_slot_wal_keep_size` without checking disk first.

## Verify

- The distance stops growing, then shrinks.
- `wal_status` stays `reserved` or `extended`, never `lost`.
- Run the logical verifier on the affected pipeline (`docs/benchmark-report.md`, Verifier).

## Escalate

- If `wal_status` is `unreserved` or `lost`, the required WAL may be gone. Stop. Do not restart the pipeline. Treat it as a data-loss incident.
