//! Metric names. Counters end in `_total`, durations in `_seconds`, sizes in `_bytes`.

pub const HTTP_REQUESTS_TOTAL: &str = "ro_http_requests_total";
pub const HTTP_REQUEST_DURATION_SECONDS: &str = "ro_http_request_duration_seconds";
pub const INTENT_MUTATIONS_TOTAL: &str = "ro_intent_mutations_total";
pub const RECONCILE_ATTEMPTS_TOTAL: &str = "ro_reconcile_attempts_total";
pub const RECONCILE_DURATION_SECONDS: &str = "ro_reconcile_duration_seconds";
pub const STORE_TRANSACTIONS_TOTAL: &str = "ro_store_transactions_total";
pub const STORE_TRANSACTION_DURATION_SECONDS: &str = "ro_store_transaction_duration_seconds";
pub const STORE_RETRIES_TOTAL: &str = "ro_store_retries_total";
pub const DISPATCH_ATTEMPTS_TOTAL: &str = "ro_dispatch_attempts_total";
pub const DISPATCH_DURATION_SECONDS: &str = "ro_dispatch_duration_seconds";
pub const CLAIM_RECLAIMS_TOTAL: &str = "ro_claim_reclaims_total";
pub const OBSERVATIONS_TOTAL: &str = "ro_observations_total";
pub const CONTROLLER_READY: &str = "ro_controller_ready";
pub const CONTROLLER_DB_AVAILABLE: &str = "ro_controller_db_available";
pub const CONTROLLER_CONFIG_COMPATIBLE: &str = "ro_controller_config_compatible";

pub const WORKER_RUNS: &str = "ro_worker_runs";
pub const WORKER_RUN_STARTS_TOTAL: &str = "ro_worker_run_starts_total";
pub const WORKER_RUN_EXITS_TOTAL: &str = "ro_worker_run_exits_total";
pub const WORKER_RETIREMENT_DURATION_SECONDS: &str = "ro_worker_retirement_duration_seconds";
pub const WORKER_COMMAND_RESULTS_TOTAL: &str = "ro_worker_command_results_total";
pub const WORKER_REPLICATION_ERRORS_TOTAL: &str = "ro_worker_replication_errors_total";

pub const CATALOG_PIPELINES: &str = "ro_catalog_pipelines";
pub const CATALOG_PENDING_WORK: &str = "ro_catalog_pending_work";
pub const CATALOG_OLDEST_PENDING_SECONDS: &str = "ro_catalog_oldest_pending_seconds";
pub const CATALOG_HANDOVER_WORKFLOWS: &str = "ro_catalog_handover_workflows";
pub const CATALOG_OLDEST_HANDOVER_SECONDS: &str = "ro_catalog_oldest_handover_seconds";
pub const CATALOG_WORKER_CAPACITY_UNITS: &str = "ro_catalog_worker_capacity_units";
pub const CATALOG_WORKER_EXECUTION_RESERVED_UNITS: &str =
    "ro_catalog_worker_execution_reserved_units";
pub const CATALOG_WORKER_TARGET_HOLD_UNITS: &str = "ro_catalog_worker_target_hold_units";
pub const CATALOG_SOURCE_QUOTA_UNITS: &str = "ro_catalog_source_quota_units";
pub const CATALOG_SOURCE_RESERVED_UNITS: &str = "ro_catalog_source_reserved_units";
pub const CATALOG_WORKER_OBSERVATIONS: &str = "ro_catalog_worker_observations";
pub const CATALOG_TERMINAL_BLOCKERS: &str = "ro_catalog_terminal_blockers";

pub const SOURCE_SLOTS: &str = "ro_source_slots";
pub const SOURCE_EXPECTED_SLOTS_MISSING: &str = "ro_source_expected_slots_missing";
pub const SOURCE_MAX_RESTART_DISTANCE_BYTES: &str = "ro_source_max_restart_distance_bytes";
pub const SOURCE_MAX_FLUSH_DISTANCE_BYTES: &str = "ro_source_max_flush_distance_bytes";
pub const SOURCE_WAL_GENERATION_BYTES_TOTAL: &str = "ro_source_wal_generation_bytes_total";

pub const COLLECTOR_UP: &str = "ro_collector_up";
pub const COLLECTOR_LAST_SUCCESS_TIMESTAMP_SECONDS: &str =
    "ro_collector_last_success_timestamp_seconds";
pub const COLLECTOR_SNAPSHOT_AGE_SECONDS: &str = "ro_collector_snapshot_age_seconds";
pub const COLLECTOR_COLLECTION_DURATION_SECONDS: &str = "ro_collector_collection_duration_seconds";
pub const COLLECTOR_ERRORS_TOTAL: &str = "ro_collector_errors_total";
