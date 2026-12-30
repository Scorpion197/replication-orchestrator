# Destination or source outage

## Symptoms

- `ReplicationErrors` fires.
- Markers stop arriving in ClickHouse; `etl_clickhouse_insert_duration_seconds` grows.

## Diagnose

- Find which dependency fails: source (`pg_isready`, slot `active`), destination (ClickHouse `SELECT 1`), state store.
- Read the pipeline: `GET /v1/pipelines/{id}`. Check `last_run_error` and `failure`.
- Read ETL's acknowledged position: `SELECT flush_lsn FROM etl.replication_progress WHERE pipeline_id_v2 = '<etl_identity>';`
- Measured locally: while ClickHouse was paused, the acknowledged position did not advance (F21).

## Allowed

- Restore the dependency. ETL retries on its own.
- After a terminal failure, fix the cause, then `POST /v1/pipelines/{id}/retry`.

## Prohibited

- Inferring delivery from an active slot or a timeout.
- Resetting the checkpoint to skip a backlog.
- Creating a new apply slot for an existing pipeline identity.

## Verify

- Run the logical verifier: missing, unexpected and stale keys are all zero.
- A row count or a final marker alone is not enough.
