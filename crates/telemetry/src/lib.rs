//! Shared metric conventions for controllers, workers and the collector.
//!
//! Every metric is declared once in [`CATALOG`] with its type, unit, owner and
//! labels. Label values passed to the helpers are `&'static str`, so callers
//! cannot put ids, error text or URLs into a series by accident. The one
//! exception, the HTTP route, takes the axum route template.
//!
//! Metrics are diagnostic. Nothing in the control or data plane reads them.

use std::{sync::OnceLock, time::Duration};

use metrics::Label;
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};

pub mod names;
pub mod server;

pub use names::*;

/// Buckets for request, RPC and transaction durations (seconds).
pub const DURATION_BUCKETS: &[f64] =
    &[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

/// Buckets for workflow durations such as retirement (seconds).
pub const WORKFLOW_BUCKETS: &[f64] =
    &[0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Counter,
    Gauge,
    Histogram,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    Controller,
    Worker,
    Collector,
}

/// One documented metric.
#[derive(Debug, Clone, Copy)]
pub struct MetricDef {
    pub name: &'static str,
    pub kind: Kind,
    /// `seconds`, `bytes`, `units` (budget units) or `1` (a count or flag).
    pub unit: &'static str,
    pub owner: Owner,
    pub labels: &'static [&'static str],
    pub help: &'static str,
}

/// Label keys a metric may use. Ids, error text and URLs are not among them.
pub const ALLOWED_LABELS: &[&str] = &[
    "method",
    "route",
    "result",
    "operation",
    "reason",
    "command_kind",
    "work_kind",
    "state",
    "class",
    "category",
    "outcome",
    "group",
    "phase",
    "blocker",
    "desired",
    "condition",
    "freshness",
    "worker",
    "source",
    "kind",
    "activity",
    "health",
];

/// Label keys that must never appear on a fleet-wide metric.
pub const FORBIDDEN_LABELS: &[&str] = &[
    "pipeline_id",
    "command_id",
    "run_id",
    "assignment_id",
    "handover_id",
    "incarnation",
    "trace_id",
    "lsn",
    "error",
    "message",
    "url",
];

/// The per-process exporter.
#[derive(Debug)]
pub struct Telemetry {
    handle: PrometheusHandle,
    process: metrics_process::Collector,
}

impl Telemetry {
    /// The Prometheus text exposition, with fresh process metrics.
    pub fn render(&self) -> String {
        self.process.collect();
        self.handle.render()
    }
}

static GLOBAL: OnceLock<Option<Telemetry>> = OnceLock::new();

/// Installs the global recorder once. `RO_METRICS=off` leaves metrics
/// disabled: every helper is then a no-op and `/metrics` answers 404.
/// Upstream ETL metrics go to the same recorder.
pub fn install() -> Option<&'static Telemetry> {
    GLOBAL
        .get_or_init(|| {
            if std::env::var("RO_METRICS").is_ok_and(|v| v.eq_ignore_ascii_case("off")) {
                return None;
            }
            let recorder = PrometheusBuilder::new()
                .set_buckets_for_metric(
                    Matcher::Full(WORKER_RETIREMENT_DURATION_SECONDS.into()),
                    WORKFLOW_BUCKETS,
                )
                .and_then(|b| {
                    b.set_buckets_for_metric(Matcher::Suffix("_seconds".into()), DURATION_BUCKETS)
                })
                .ok()?
                .build_recorder();
            let handle = recorder.handle();
            metrics::set_global_recorder(recorder).ok()?;
            let process = metrics_process::Collector::default();
            process.describe();
            describe_all();
            Some(Telemetry { handle, process })
        })
        .as_ref()
}

/// The installed exporter, if any.
pub fn global() -> Option<&'static Telemetry> {
    GLOBAL.get().and_then(Option::as_ref)
}

fn describe_all() {
    for m in CATALOG {
        let unit = match m.unit {
            "seconds" => Some(metrics::Unit::Seconds),
            "bytes" => Some(metrics::Unit::Bytes),
            _ => None,
        };
        match (m.kind, unit) {
            (Kind::Counter, Some(u)) => metrics::describe_counter!(m.name, u, m.help),
            (Kind::Counter, None) => metrics::describe_counter!(m.name, m.help),
            (Kind::Gauge, Some(u)) => metrics::describe_gauge!(m.name, u, m.help),
            (Kind::Gauge, None) => metrics::describe_gauge!(m.name, m.help),
            (Kind::Histogram, Some(u)) => metrics::describe_histogram!(m.name, u, m.help),
            (Kind::Histogram, None) => metrics::describe_histogram!(m.name, m.help),
        }
    }
}

fn labels(pairs: &[(&'static str, &'static str)]) -> Vec<Label> {
    pairs.iter().map(|(k, v)| Label::from_static_parts(k, v)).collect()
}

/// Adds one to a counter.
pub fn inc(name: &'static str, pairs: &[(&'static str, &'static str)]) {
    metrics::counter!(name, labels(pairs)).increment(1);
}

/// Records a duration in seconds.
pub fn observe(name: &'static str, pairs: &[(&'static str, &'static str)], elapsed: Duration) {
    metrics::histogram!(name, labels(pairs)).record(elapsed.as_secs_f64());
}

/// Sets a gauge.
pub fn set(name: &'static str, pairs: &[(&'static str, &'static str)], value: f64) {
    metrics::gauge!(name, labels(pairs)).set(value);
}

/// One HTTP request. `route` is the matched route template (bounded by the
/// router), or `unmatched`.
pub fn http_request(method: &'static str, route: &str, status: u16, elapsed: Duration) {
    let route = route.to_owned();
    let result = status_class(status);
    metrics::counter!(HTTP_REQUESTS_TOTAL, "method" => method, "route" => route.clone(), "result" => result)
        .increment(1);
    metrics::histogram!(HTTP_REQUEST_DURATION_SECONDS, "method" => method, "route" => route)
        .record(elapsed.as_secs_f64());
}

/// `2xx`, `4xx`, `5xx` or `other`.
pub fn status_class(status: u16) -> &'static str {
    match status {
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

/// A bounded HTTP method label.
pub fn method_label(method: &str) -> &'static str {
    match method {
        "GET" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        _ => "other",
    }
}

/// Maps free error text to a fixed class. The text itself is never a label.
pub fn error_class(text: &str) -> &'static str {
    let t = text.to_ascii_lowercase();
    if t.contains("timed out") || t.contains("timeout") || t.contains("deadline") {
        "timeout"
    } else if t.contains("connect") || t.contains("unavailable") || t.contains("transport") {
        "unavailable"
    } else if t.contains("permission") || t.contains("denied") || t.contains("read-only") {
        "permission"
    } else if t.contains("unsupported") || t.contains("does not exist") {
        "unsupported"
    } else {
        "other"
    }
}

/// The documented metric catalog (see `observability/metrics.md`).
pub const CATALOG: &[MetricDef] = &[
    // Controller.
    def(
        HTTP_REQUESTS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["method", "route", "result"],
        "HTTP requests handled by this replica, by route template and status class.",
    ),
    def(
        HTTP_REQUEST_DURATION_SECONDS,
        Kind::Histogram,
        "seconds",
        Owner::Controller,
        &["method", "route"],
        "Server-side HTTP request duration.",
    ),
    def(
        INTENT_MUTATIONS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["operation", "result"],
        "Management mutations: committed, replayed, rejected, conflict, unavailable (outcome unknown).",
    ),
    def(
        RECONCILE_ATTEMPTS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["result"],
        "Local reconciliation passes of one worker's pipelines.",
    ),
    def(
        RECONCILE_DURATION_SECONDS,
        Kind::Histogram,
        "seconds",
        Owner::Controller,
        &["result"],
        "Duration of one reconciliation pass.",
    ),
    def(
        STORE_TRANSACTIONS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["operation", "result"],
        "Store transactions by operation and result (ok, error, unavailable).",
    ),
    def(
        STORE_TRANSACTION_DURATION_SECONDS,
        Kind::Histogram,
        "seconds",
        Owner::Controller,
        &["operation"],
        "Store transaction duration including retries.",
    ),
    def(
        STORE_RETRIES_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["reason"],
        "Whole-transaction retries: serialization, deadlock, unique_race.",
    ),
    def(
        DISPATCH_ATTEMPTS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["command_kind", "result"],
        "Outbox delivery attempts; not unique commands.",
    ),
    def(
        DISPATCH_DURATION_SECONDS,
        Kind::Histogram,
        "seconds",
        Owner::Controller,
        &["command_kind"],
        "Worker RPC duration of one attempt.",
    ),
    def(
        CLAIM_RECLAIMS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["work_kind"],
        "Claims of a command that was claimed before (attempt > 1).",
    ),
    def(
        OBSERVATIONS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Controller,
        &["result"],
        "Worker polls: accepted, stale, unexpected_incarnation, wrong_worker, transport_error, shared_stale, shared_rejected.",
    ),
    def(
        CONTROLLER_READY,
        Kind::Gauge,
        "1",
        Owner::Controller,
        &[],
        "1 when this replica's /readyz is 200.",
    ),
    def(
        CONTROLLER_DB_AVAILABLE,
        Kind::Gauge,
        "1",
        Owner::Controller,
        &[],
        "1 when the last heartbeat to the store succeeded.",
    ),
    def(
        CONTROLLER_CONFIG_COMPATIBLE,
        Kind::Gauge,
        "1",
        Owner::Controller,
        &[],
        "1 when this replica's configuration revision is the adopted one.",
    ),
    // Worker.
    def(
        WORKER_RUNS,
        Kind::Gauge,
        "1",
        Owner::Worker,
        &["state"],
        "Local runtimes by lifecycle state, sampled at scrape (not catalog assignments).",
    ),
    def(
        WORKER_RUN_STARTS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Worker,
        &["result"],
        "Local start requests: started, already_active, capacity, shutting_down, cleanup_unconfirmed, rejected, not_found.",
    ),
    def(
        WORKER_RUN_EXITS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Worker,
        &["class"],
        "Run endings: stopped (expected) or a failure kind.",
    ),
    def(
        WORKER_RETIREMENT_DURATION_SECONDS,
        Kind::Histogram,
        "seconds",
        Owner::Worker,
        &["outcome"],
        "From retirement request to retired or blocked.",
    ),
    def(
        WORKER_COMMAND_RESULTS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Worker,
        &["command_kind", "result"],
        "Commands handled, by outcome (duplicates are already_applied, stale are stale_generation).",
    ),
    def(
        WORKER_REPLICATION_ERRORS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Worker,
        &["category"],
        "Run failures by error category (config, secret, source, destination, engine, panic, cancel).",
    ),
    // Collector: catalog (one consistent snapshot).
    def(
        CATALOG_PIPELINES,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["desired", "condition"],
        "Pipelines by desired state and durable condition.",
    ),
    def(
        CATALOG_PENDING_WORK,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["work_kind"],
        "Pending durable work: command_ready, command_claimed, command_awaiting, admission_queue, handover_active.",
    ),
    def(
        CATALOG_OLDEST_PENDING_SECONDS,
        Kind::Gauge,
        "seconds",
        Owner::Collector,
        &["work_kind"],
        "Age of the oldest pending item; 0 only for an observed empty queue.",
    ),
    def(
        CATALOG_HANDOVER_WORKFLOWS,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["phase", "blocker"],
        "Active handovers by phase and blocker code.",
    ),
    def(
        CATALOG_OLDEST_HANDOVER_SECONDS,
        Kind::Gauge,
        "seconds",
        Owner::Collector,
        &["phase"],
        "Oldest time in the current phase, per active phase.",
    ),
    def(
        CATALOG_WORKER_CAPACITY_UNITS,
        Kind::Gauge,
        "units",
        Owner::Collector,
        &["worker"],
        "Configured execution limit per roster worker.",
    ),
    def(
        CATALOG_WORKER_EXECUTION_RESERVED_UNITS,
        Kind::Gauge,
        "units",
        Owner::Collector,
        &["worker"],
        "Durable execution reservations per worker.",
    ),
    def(
        CATALOG_WORKER_TARGET_HOLD_UNITS,
        Kind::Gauge,
        "units",
        Owner::Collector,
        &["worker"],
        "Durable handover target holds per worker.",
    ),
    def(
        CATALOG_SOURCE_QUOTA_UNITS,
        Kind::Gauge,
        "units",
        Owner::Collector,
        &["source"],
        "Configured slot budget per source cluster.",
    ),
    def(
        CATALOG_SOURCE_RESERVED_UNITS,
        Kind::Gauge,
        "units",
        Owner::Collector,
        &["source"],
        "Durable source reservations per source cluster.",
    ),
    def(
        CATALOG_WORKER_OBSERVATIONS,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["freshness"],
        "Roster workers by shared observation freshness: fresh, stale, missing, blocked.",
    ),
    def(
        CATALOG_TERMINAL_BLOCKERS,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["reason"],
        "Blocked items: terminal_failure and dispatch_frozen pipelines, worker_recovery_required workers.",
    ),
    // Collector: source diagnostics, per source cluster.
    def(
        SOURCE_SLOTS,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["source", "kind", "activity", "health"],
        "Managed logical slots by kind (apply, table_sync), activity and WAL status.",
    ),
    def(
        SOURCE_EXPECTED_SLOTS_MISSING,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["source"],
        "Apply slots of pipelines observed running whose slot is not found.",
    ),
    def(
        SOURCE_MAX_RESTART_DISTANCE_BYTES,
        Kind::Gauge,
        "bytes",
        Owner::Collector,
        &["source"],
        "Largest current-WAL to restart_lsn distance among managed slots.",
    ),
    def(
        SOURCE_MAX_FLUSH_DISTANCE_BYTES,
        Kind::Gauge,
        "bytes",
        Owner::Collector,
        &["source"],
        "Largest current-WAL to confirmed_flush_lsn distance among managed slots.",
    ),
    def(
        SOURCE_WAL_GENERATION_BYTES_TOTAL,
        Kind::Counter,
        "bytes",
        Owner::Collector,
        &["source"],
        "Current WAL position in bytes; its rate is WAL generation. Resets when the source lineage changes.",
    ),
    // Collector: freshness of each group.
    def(
        COLLECTOR_UP,
        Kind::Gauge,
        "1",
        Owner::Collector,
        &["group"],
        "1 when the group's last collection succeeded and is fresh.",
    ),
    def(
        COLLECTOR_LAST_SUCCESS_TIMESTAMP_SECONDS,
        Kind::Gauge,
        "seconds",
        Owner::Collector,
        &["group"],
        "Unix time of the last successful collection.",
    ),
    def(
        COLLECTOR_SNAPSHOT_AGE_SECONDS,
        Kind::Gauge,
        "seconds",
        Owner::Collector,
        &["group"],
        "Age of the snapshot behind the exported values.",
    ),
    def(
        COLLECTOR_COLLECTION_DURATION_SECONDS,
        Kind::Gauge,
        "seconds",
        Owner::Collector,
        &["group"],
        "Duration of the last collection attempt.",
    ),
    def(
        COLLECTOR_ERRORS_TOTAL,
        Kind::Counter,
        "1",
        Owner::Collector,
        &["group", "class"],
        "Failed collections by error class (timeout, unavailable, permission, unsupported, lineage, other).",
    ),
];

const fn def(
    name: &'static str,
    kind: Kind,
    unit: &'static str,
    owner: Owner,
    labels: &'static [&'static str],
    help: &'static str,
) -> MetricDef {
    MetricDef { name, kind, unit, owner, labels, help }
}

/// The catalog entry for `name`.
pub fn lookup(name: &str) -> Option<&'static MetricDef> {
    CATALOG.iter().find(|m| m.name == name)
}

#[cfg(test)]
mod tests;
