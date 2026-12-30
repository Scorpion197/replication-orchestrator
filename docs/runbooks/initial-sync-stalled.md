# Initial sync stalled

## Symptoms

- A table stays in `init` or `data_sync` for longer than its size explains.
- The destination row count does not grow.

## Diagnose

- Read the ETL table state: `SELECT table_id, state FROM etl.replication_state WHERE pipeline_id_v2 = '<etl_identity>' AND is_current;`
- Read the pipeline: `GET /v1/pipelines/{id}`. Check `observed_state`, `last_run_error` and `failure`.
- Check `etl_tables_total{state}` and `etl_worker_errors_total` on the worker.
- Check source, destination and state-store health separately.

## Allowed

- Fix the failing dependency and wait for ETL's own retry.
- After a terminal failure, use `POST /v1/pipelines/{id}/retry` once the cause is fixed.

## Prohibited

- Deleting ETL table state to force a new copy.
- Dropping the table-sync or apply slot.
- Moving the pipeline to another worker to "unstick" it. A move during the copy follows M5 rules only.

## Verify

- The table reaches `sync_done` or `ready`.
- The logical verifier reports no missing, unexpected or stale keys.
