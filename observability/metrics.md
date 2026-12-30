# Metric inventory (M7)

Every metric the orchestrator exports. The source of truth is `ro_telemetry::CATALOG` (`crates/telemetry/src/lib.rs`); test T01 checks names, types, units and labels against it.

## Endpoints

| Process | Endpoint | Configuration |
| --- | --- | --- |
| Controller replica | `GET /metrics` on the API listener and on `controller.metrics_listen` | `--metrics-listen`; local `9451-9453` |
| Worker | `GET /metrics` on `agent.metrics_listen` | local `9461-9463` |
| Collector | `GET /metrics` on `collector.listen` | `ro-controller collect`; local `9470` |

- Scrape each process directly, never through the management proxy.
- `RO_METRICS=off` disables the recorder: `/metrics` answers 404 and every helper is a no-op.
- A metrics listener that cannot bind logs a warning. The process serves without it (F25).

## Rules

- Labels hold fixed, enumerated values. Identifiers never become labels: no pipeline, command, run, assignment, handover, incarnation, LSN, idempotency key, error text or credential.
- Identifiers go to logs and spans: `x-request-id`, `command_id`, `pipeline_id`, `incarnation`.
- Shared catalog state is exported once, by the collector. Controllers export only their own activity, so a sum over replicas never counts shared state three times.
- Catalog and source values exist only while their collection group is fresh. A failed or stale group exports only `ro_collector_*` series. Absent means unknown, never zero.
- Duration buckets: 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10 s. Retirement: 0.1 to 1800 s.
- Aggregate quantiles with `histogram_quantile` over summed `_bucket` rates. Never average quantiles.

## Catalog

| Name | Type | Unit | Owner | Labels | Meaning |
| --- | --- | --- | --- | --- | --- |
| `ro_http_requests_total` | counter | 1 | controller | `method`, `route`, `result` | HTTP requests handled by this replica, by route template and status class. |
| `ro_http_request_duration_seconds` | histogram | seconds | controller | `method`, `route` | Server-side HTTP request duration. |
| `ro_intent_mutations_total` | counter | 1 | controller | `operation`, `result` | Management mutations: committed, replayed, rejected, conflict, unavailable (outcome unknown). |
| `ro_reconcile_attempts_total` | counter | 1 | controller | `result` | Local reconciliation passes of one worker's pipelines. |
| `ro_reconcile_duration_seconds` | histogram | seconds | controller | `result` | Duration of one reconciliation pass. |
| `ro_store_transactions_total` | counter | 1 | controller | `operation`, `result` | Store transactions by operation and result (ok, error, unavailable). |
| `ro_store_transaction_duration_seconds` | histogram | seconds | controller | `operation` | Store transaction duration including retries. |
| `ro_store_retries_total` | counter | 1 | controller | `reason` | Whole-transaction retries: serialization, deadlock, unique_race. |
| `ro_dispatch_attempts_total` | counter | 1 | controller | `command_kind`, `result` | Outbox delivery attempts; not unique commands. |
| `ro_dispatch_duration_seconds` | histogram | seconds | controller | `command_kind` | Worker RPC duration of one attempt. |
| `ro_claim_reclaims_total` | counter | 1 | controller | `work_kind` | Claims of a command that was claimed before (attempt > 1). |
| `ro_observations_total` | counter | 1 | controller | `result` | Worker polls: accepted, stale, unexpected_incarnation, wrong_worker, transport_error, shared_stale, shared_rejected. |
| `ro_controller_ready` | gauge | 1 | controller | - | 1 when this replica's /readyz is 200. |
| `ro_controller_db_available` | gauge | 1 | controller | - | 1 when the last heartbeat to the store succeeded. |
| `ro_controller_config_compatible` | gauge | 1 | controller | - | 1 when this replica's configuration revision is the adopted one. |
| `ro_worker_runs` | gauge | 1 | worker | `state` | Local runtimes by lifecycle state, sampled at scrape (not catalog assignments). |
| `ro_worker_run_starts_total` | counter | 1 | worker | `result` | Local start requests: started, already_active, capacity, shutting_down, cleanup_unconfirmed, rejected, not_found. |
| `ro_worker_run_exits_total` | counter | 1 | worker | `class` | Run endings: stopped (expected) or a failure kind. |
| `ro_worker_retirement_duration_seconds` | histogram | seconds | worker | `outcome` | From retirement request to retired or blocked. |
| `ro_worker_command_results_total` | counter | 1 | worker | `command_kind`, `result` | Commands handled, by outcome (duplicates are already_applied, stale are stale_generation). |
| `ro_worker_replication_errors_total` | counter | 1 | worker | `category` | Run failures by error category (config, secret, source, destination, engine, panic, cancel). |
| `ro_catalog_pipelines` | gauge | 1 | collector | `desired`, `condition` | Pipelines by desired state and durable condition. |
| `ro_catalog_pending_work` | gauge | 1 | collector | `work_kind` | Pending durable work: command_ready, command_claimed, command_awaiting, admission_queue, handover_active. |
| `ro_catalog_oldest_pending_seconds` | gauge | seconds | collector | `work_kind` | Age of the oldest pending item; 0 only for an observed empty queue. |
| `ro_catalog_handover_workflows` | gauge | 1 | collector | `phase`, `blocker` | Active handovers by phase and blocker code. |
| `ro_catalog_oldest_handover_seconds` | gauge | seconds | collector | `phase` | Oldest time in the current phase, per active phase. |
| `ro_catalog_worker_capacity_units` | gauge | units | collector | `worker` | Configured execution limit per roster worker. |
| `ro_catalog_worker_execution_reserved_units` | gauge | units | collector | `worker` | Durable execution reservations per worker. |
| `ro_catalog_worker_target_hold_units` | gauge | units | collector | `worker` | Durable handover target holds per worker. |
| `ro_catalog_source_quota_units` | gauge | units | collector | `source` | Configured slot budget per source cluster. |
| `ro_catalog_source_reserved_units` | gauge | units | collector | `source` | Durable source reservations per source cluster. |
| `ro_catalog_worker_observations` | gauge | 1 | collector | `freshness` | Roster workers by shared observation freshness: fresh, stale, missing, blocked. |
| `ro_catalog_terminal_blockers` | gauge | 1 | collector | `reason` | Blocked items: terminal_failure and dispatch_frozen pipelines, worker_recovery_required workers. |
| `ro_source_slots` | gauge | 1 | collector | `source`, `kind`, `activity`, `health` | Managed logical slots by kind (apply, table_sync), activity and WAL status. |
| `ro_source_expected_slots_missing` | gauge | 1 | collector | `source` | Apply slots of pipelines observed running whose slot is not found. |
| `ro_source_max_restart_distance_bytes` | gauge | bytes | collector | `source` | Largest current-WAL to restart_lsn distance among managed slots. |
| `ro_source_max_flush_distance_bytes` | gauge | bytes | collector | `source` | Largest current-WAL to confirmed_flush_lsn distance among managed slots. |
| `ro_source_wal_generation_bytes_total` | counter | bytes | collector | `source` | Current WAL position in bytes; its rate is WAL generation. Resets when the source lineage changes. |
| `ro_collector_up` | gauge | 1 | collector | `group` | 1 when the group's last collection succeeded and is fresh. |
| `ro_collector_last_success_timestamp_seconds` | gauge | seconds | collector | `group` | Unix time of the last successful collection. |
| `ro_collector_snapshot_age_seconds` | gauge | seconds | collector | `group` | Age of the snapshot behind the exported values. |
| `ro_collector_collection_duration_seconds` | gauge | seconds | collector | `group` | Duration of the last collection attempt. |
| `ro_collector_errors_total` | counter | 1 | collector | `group`, `class` | Failed collections by error class (timeout, unavailable, permission, unsupported, lineage, other). |

Process metrics come from `metrics-process` on every process: `process_cpu_seconds_total`, `process_resident_memory_bytes`, `process_open_fds` and related.

## Label values

- `route`: API route templates such as `/v1/pipelines/{id}`, at most 27.
- `result` (HTTP): `2xx`, `3xx`, `4xx`, `5xx`, `other`. Other `result` labels: the fixed lists in each meaning.
- `operation` (mutations): 11 names, `create` to `undrain`. `operation` (store): 11 names, `mutation` to `statement`.
- `worker`, `source`: roster workers and configured source clusters. Bounded by configuration, not traffic.
- `group`: `catalog` and one `source:<cluster>` per configured cluster.
- `class` (collector): `timeout`, `unavailable`, `permission`, `unsupported`, `lineage`, `other`.

## Cardinality

Upper bounds per process. `W` = roster workers, `S` = source clusters, `H` = 15 series per histogram label set (12 buckets, `+Inf`, `_sum`, `_count`).

| Process | Bound | Reference deployment (W=3, S=2) |
| --- | --- | --- |
| Controller | HTTP 5x27x5 + 5x27xH; mutations 11x5; reconcile 4 + 4H; store 11x3 + 11H + 3; dispatch 2x15 + 2H; observations 8; reclaims 5; 3 gauges | about 2,800 if every method and route is hit; about 400 in practice |
| Worker | runs 6; starts 7; exits 7; retirement 2H; commands 2x15; errors 7 | about 90 |
| Collector | pipelines 2x7; pending 2x5; handovers 8 phases x blockers + 8; workers 3W; sources 2S; observations 4; blockers 3; slots Sx2x2x5; source gauges 4S; freshness 5x(1+S) | about 140 |

No series count grows with pipelines, commands or requests. T02 records 1,000 distinct identifiers and finds one series.

## Upstream ETL metrics

The worker's recorder also exports the pinned ETL engine's metrics (rev `35c8881`), unchanged, under their own names.

| Spec signal | Upstream metric | Notes |
| --- | --- | --- |
| Table sync states | `etl_tables_total{state}` | |
| Decoded and processed events | `etl_events_received_total`, `etl_events_processed_total` | |
| Destination apply duration | `etl_clickhouse_insert_duration_seconds`, `etl_destination_batch_write_duration_seconds` | |
| WAL lag | `etl_replication_wal_lag_bytes{worker_type, replication_path}` | `-1` means unavailable; dashboards filter it |
| Errors | `etl_worker_errors_total` | |
| Slot creation | `etl_replication_slot_creation_duration_seconds` | |

- Exception to the label rule: upstream labels include `pipeline_id` (the ETL identity) and, for ClickHouse, `table`. They are bounded per worker by `max_pipelines` and by the tables of each publication. Changing them needs an upstream fork.
- Source disk headroom has no exporter here. `SourceDiskCritical` expects `ro_source_disk_available_bytes` from a host collector and stays silent without one: UNSUPPORTED locally.
- OpenTelemetry export is not implemented. Spans appear in logs (`RO_LOG_FORMAT=json`) with the same correlation fields.
