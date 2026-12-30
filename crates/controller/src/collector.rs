//! The read-only diagnostic collector (`ro-controller collect`).
//!
//! One process per orchestration store exports the shared catalog gauges, so
//! they are not counted once per controller replica. It also reads slot and
//! WAL positions from each configured source cluster.
//!
//! Freshness rule: a group's values are exported only when its latest
//! collection succeeded and is younger than `stale_after_ms`. Otherwise only
//! `ro_collector_*` series appear for it, so a failed read is never a zero.
//! Nothing here writes to any database or changes any state.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ro_common::{LifecycleState, Secret, SecretResolver};
use ro_store::diag::{self, CatalogSnapshot, DiagError, SourceSnapshot};
use ro_telemetry as t;
use sqlx::{PgPool, postgres::PgConnectOptions};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::{AppConfig, CollectorSettings};

/// A collected snapshot.
#[derive(Debug, Clone, PartialEq)]
pub enum Data {
    Catalog(CatalogSnapshot),
    Source(SourceSnapshot),
}

/// What the collector knows about one group.
#[derive(Debug, Default)]
pub struct GroupState {
    /// The latest successful snapshot, when it was taken (monotonic) and its
    /// Unix time.
    pub last_ok: Option<(Data, Instant, f64)>,
    /// Whether the latest attempt succeeded.
    pub latest_ok: bool,
    pub last_duration: Option<Duration>,
    pub errors: BTreeMap<&'static str, u64>,
    /// System identifier of a source cluster, once known.
    pub lineage: Option<String>,
}

impl GroupState {
    /// Records one attempt.
    pub fn record(&mut self, result: Result<Data, DiagError>, took: Duration, at: Instant) {
        self.last_duration = Some(took);
        let result = result.and_then(|data| self.check_lineage(data));
        match result {
            Ok(data) => {
                self.latest_ok = true;
                self.last_ok = Some((data, at, unix_now()));
            }
            Err(err) => {
                self.latest_ok = false;
                *self.errors.entry(err.class).or_default() += 1;
            }
        }
    }

    /// A source answering with another system identifier is another
    /// lineage: positions are not comparable, so this collection is refused
    /// and the next one starts the new lineage.
    fn check_lineage(&mut self, data: Data) -> Result<Data, DiagError> {
        let Data::Source(snapshot) = &data else { return Ok(data) };
        let Some(id) = snapshot.system_identifier.clone() else { return Ok(data) };
        match self.lineage.replace(id.clone()) {
            Some(old) if old != id => {
                self.last_ok = None;
                Err(DiagError::new("lineage", "source system identifier changed"))
            }
            _ => Ok(data),
        }
    }

    /// The snapshot, if the latest attempt succeeded and it is fresh.
    pub fn fresh(&self, now: Instant, stale_after: Duration) -> Option<&Data> {
        match &self.last_ok {
            Some((data, at, _)) if self.latest_ok && now.duration_since(*at) <= stale_after => {
                Some(data)
            }
            _ => None,
        }
    }
}

fn unix_now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

/// Prometheus text output.
#[derive(Debug, Default)]
struct Out {
    text: String,
    declared: BTreeSet<&'static str>,
}

impl Out {
    fn sample(&mut self, name: &'static str, labels: &[(&str, &str)], value: f64) {
        if self.declared.insert(name)
            && let Some(m) = t::lookup(name)
        {
            let kind = match m.kind {
                t::Kind::Counter => "counter",
                t::Kind::Gauge => "gauge",
                t::Kind::Histogram => "histogram",
            };
            let _ = writeln!(self.text, "# HELP {name} {}", m.help);
            let _ = writeln!(self.text, "# TYPE {name} {kind}");
        }
        let labels: Vec<String> =
            labels.iter().map(|(k, v)| format!("{k}=\"{}\"", escape(v))).collect();
        if labels.is_empty() {
            let _ = writeln!(self.text, "{name} {value}");
        } else {
            let _ = writeln!(self.text, "{name}{{{}}} {value}", labels.join(","));
        }
    }
}

fn escape(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

fn n(v: u64) -> f64 {
    v as f64
}

/// Renders every group. `groups` holds `catalog` and `source:<cluster>`.
pub fn render(
    groups: &BTreeMap<String, GroupState>,
    now: Instant,
    stale_after: Duration,
) -> String {
    let mut out = Out::default();
    for (name, g) in groups {
        let up = g.fresh(now, stale_after).is_some();
        out.sample(t::COLLECTOR_UP, &[("group", name)], f64::from(u8::from(up)));
        if let Some((_, at, unix)) = &g.last_ok {
            out.sample(t::COLLECTOR_LAST_SUCCESS_TIMESTAMP_SECONDS, &[("group", name)], *unix);
            let age = now.duration_since(*at).as_secs_f64();
            out.sample(t::COLLECTOR_SNAPSHOT_AGE_SECONDS, &[("group", name)], age);
        }
        if let Some(d) = g.last_duration {
            out.sample(
                t::COLLECTOR_COLLECTION_DURATION_SECONDS,
                &[("group", name)],
                d.as_secs_f64(),
            );
        }
        for (class, count) in &g.errors {
            out.sample(t::COLLECTOR_ERRORS_TOTAL, &[("group", name), ("class", class)], n(*count));
        }
    }
    let catalog = groups.get("catalog").and_then(|g| g.fresh(now, stale_after));
    if let Some(Data::Catalog(c)) = catalog {
        render_catalog(&mut out, c);
    }
    for (name, g) in groups {
        let Some(cluster) = name.strip_prefix("source:") else { continue };
        if let Some(Data::Source(s)) = g.fresh(now, stale_after) {
            let expected = match catalog {
                Some(Data::Catalog(c)) => Some(c),
                _ => None,
            };
            render_source(&mut out, cluster, s, expected);
        }
    }
    out.text
}

fn render_catalog(out: &mut Out, c: &CatalogSnapshot) {
    for ((desired, condition), count) in &c.pipelines {
        out.sample(
            t::CATALOG_PIPELINES,
            &[("desired", desired), ("condition", condition)],
            n(*count),
        );
    }
    for (kind, (count, oldest)) in &c.pending {
        out.sample(t::CATALOG_PENDING_WORK, &[("work_kind", kind)], n(*count));
        // Zero only for an observed empty queue.
        let age = if *count == 0 { 0.0 } else { oldest.unwrap_or(0.0).max(0.0) };
        out.sample(t::CATALOG_OLDEST_PENDING_SECONDS, &[("work_kind", kind)], age);
    }
    for ((phase, blocker), count) in &c.handovers {
        out.sample(
            t::CATALOG_HANDOVER_WORKFLOWS,
            &[("phase", phase), ("blocker", blocker)],
            n(*count),
        );
    }
    for (phase, age) in &c.oldest_handover {
        out.sample(t::CATALOG_OLDEST_HANDOVER_SECONDS, &[("phase", phase)], *age);
    }
    for (worker, (limit, reserved, holds)) in &c.workers {
        out.sample(t::CATALOG_WORKER_CAPACITY_UNITS, &[("worker", worker)], n(*limit));
        out.sample(t::CATALOG_WORKER_EXECUTION_RESERVED_UNITS, &[("worker", worker)], n(*reserved));
        out.sample(t::CATALOG_WORKER_TARGET_HOLD_UNITS, &[("worker", worker)], n(*holds));
    }
    for (source, (budget, reserved)) in &c.sources {
        out.sample(t::CATALOG_SOURCE_QUOTA_UNITS, &[("source", source)], n(*budget));
        out.sample(t::CATALOG_SOURCE_RESERVED_UNITS, &[("source", source)], n(*reserved));
    }
    for (freshness, count) in &c.observations {
        out.sample(t::CATALOG_WORKER_OBSERVATIONS, &[("freshness", freshness)], n(*count));
    }
    for (reason, count) in &c.blockers {
        out.sample(t::CATALOG_TERMINAL_BLOCKERS, &[("reason", reason)], n(*count));
    }
}

fn slot_kind(name: &str) -> &'static str {
    if name.starts_with("supabase_etl_apply_") { "apply" } else { "table_sync" }
}

/// One cluster's series. `catalog` gives the expected apply slots; without a
/// fresh catalog, missing slots are unknown and not exported.
fn render_source(
    out: &mut Out,
    cluster: &str,
    s: &SourceSnapshot,
    catalog: Option<&CatalogSnapshot>,
) {
    let mut categories: BTreeMap<(&str, &str, String), u64> = BTreeMap::new();
    for slot in &s.slots {
        let activity = if slot.active { "active" } else { "inactive" };
        let health = slot.wal_status.clone().unwrap_or_else(|| "unknown".into());
        *categories.entry((slot_kind(&slot.slot_name), activity, health)).or_default() += 1;
    }
    for ((kind, activity, health), count) in &categories {
        out.sample(
            t::SOURCE_SLOTS,
            &[("source", cluster), ("kind", kind), ("activity", activity), ("health", health)],
            n(*count),
        );
    }
    if let Some(c) = catalog {
        let present: BTreeSet<&str> = s.slots.iter().map(|x| x.slot_name.as_str()).collect();
        // Only apply slots are expected: table-sync slots are removed by ETL
        // once their table is synchronized.
        let missing = c
            .observed_running
            .iter()
            .filter(|(cl, _)| cl == cluster)
            .filter(|(_, etl)| !present.contains(format!("supabase_etl_apply_{etl}").as_str()))
            .count();
        out.sample(t::SOURCE_EXPECTED_SLOTS_MISSING, &[("source", cluster)], missing as f64);
    }
    // Only valid distances; none valid means unknown, not zero.
    if let Some(max) = s.slots.iter().filter_map(|x| x.restart_distance).filter(|d| *d >= 0).max() {
        out.sample(t::SOURCE_MAX_RESTART_DISTANCE_BYTES, &[("source", cluster)], max as f64);
    }
    if let Some(max) = s.slots.iter().filter_map(|x| x.flush_distance).filter(|d| *d >= 0).max() {
        out.sample(t::SOURCE_MAX_FLUSH_DISTANCE_BYTES, &[("source", cluster)], max as f64);
    }
    if let Some(position) = s.wal_position.filter(|p| *p >= 0) {
        out.sample(t::SOURCE_WAL_GENERATION_BYTES_TOTAL, &[("source", cluster)], position as f64);
    }
}

/// Configuration problems of the collector section.
pub fn validate(config: &AppConfig) -> Vec<String> {
    let Some(c) = &config.collector else {
        return vec!["no [collector] section in the configuration".into()];
    };
    let mut issues = Vec::new();
    if c.interval_ms < 500 || c.timeout_ms == 0 || c.timeout_ms >= c.interval_ms {
        issues.push("collector: need interval_ms >= 500 and 0 < timeout_ms < interval_ms".into());
    }
    if c.stale_after_ms < c.interval_ms {
        issues.push("collector.stale_after_ms must be at least interval_ms".into());
    }
    for (cluster, s) in &c.sources {
        match config.source_clusters.get(cluster) {
            None => issues.push(format!("collector.sources.{cluster}: unknown source cluster")),
            Some(cl) if !cl.profiles.contains(&s.profile) => issues.push(format!(
                "collector.sources.{cluster}.profile: {} is not a profile of that cluster",
                s.profile
            )),
            Some(_) => {}
        }
    }
    issues
}

type Shared = Arc<Mutex<BTreeMap<String, GroupState>>>;

/// Runs the collector until cancelled.
pub async fn run(
    config: &AppConfig,
    secrets: &dyn SecretResolver,
    cancel: CancellationToken,
) -> Result<(), String> {
    let settings: &CollectorSettings = config.collector.as_ref().ok_or("no [collector] section")?;
    ro_store::diag::set_inventory_decoder(running_in_inventory);
    let resolve = |r: &Option<ro_common::SecretRef>| -> Result<Option<Secret>, String> {
        r.as_ref().map(|r| secrets.resolve(r).map_err(|e| e.to_string())).transpose()
    };
    let store = &config.store;
    let mut options = PgConnectOptions::new()
        .host(&store.host)
        .port(store.port)
        .database(&store.database)
        .username(&settings.store_user);
    if let Some(p) = resolve(&settings.store_password)? {
        options = options.password(p.expose());
    }
    let catalog_pool = diag::pool(options, settings.timeout_ms);
    let mut sources: Vec<(String, PgPool)> = Vec::new();
    for (cluster, s) in &settings.sources {
        let profile =
            config.profiles.source.get(&s.profile).ok_or_else(|| {
                format!("collector.sources.{cluster}: unknown profile {}", s.profile)
            })?;
        let mut options = PgConnectOptions::new()
            .host(&profile.host)
            .port(profile.port)
            .database(&profile.database)
            .username(&s.user);
        if let Some(p) = resolve(&s.password)? {
            options = options.password(p.expose());
        }
        sources.push((cluster.clone(), diag::pool(options, settings.timeout_ms)));
    }
    let shared: Shared = Arc::default();
    {
        let mut g = shared.lock().unwrap_or_else(PoisonError::into_inner);
        g.insert("catalog".into(), GroupState::default());
        for (cluster, _) in &sources {
            g.insert(format!("source:{cluster}"), GroupState::default());
        }
    }
    let listener = TcpListener::bind(settings.listen)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", settings.listen))?;
    info!(listen = %settings.listen, sources = sources.len(), "collector serving /metrics");
    let stale_after = Duration::from_millis(settings.stale_after_ms);
    tokio::spawn(serve(listener, Arc::clone(&shared), stale_after, cancel.clone()));
    let timeout = Duration::from_millis(settings.timeout_ms);
    let interval = Duration::from_millis(settings.interval_ms);
    loop {
        collect(&shared, "catalog", timeout, async {
            diag::catalog(&catalog_pool, settings.timeout_ms).await.map(Data::Catalog)
        })
        .await;
        for (cluster, pool) in &sources {
            collect(&shared, &format!("source:{cluster}"), timeout, async {
                diag::source(pool, settings.timeout_ms).await.map(Data::Source)
            })
            .await;
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(interval) => {}
        }
    }
}

async fn collect(
    shared: &Shared,
    group: &str,
    timeout: Duration,
    work: impl Future<Output = Result<Data, DiagError>>,
) {
    let started = Instant::now();
    let result = match tokio::time::timeout(timeout + Duration::from_millis(250), work).await {
        Ok(result) => result,
        Err(_) => Err(DiagError::new("timeout", "collection exceeded its timeout")),
    };
    if let Err(err) = &result {
        warn!(group, class = err.class, detail = %err.detail, "collection failed; values withheld");
    }
    let mut g = shared.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(state) = g.get_mut(group) {
        state.record(result, started.elapsed(), Instant::now());
    }
}

async fn serve(
    listener: TcpListener,
    shared: Shared,
    stale_after: Duration,
    cancel: CancellationToken,
) {
    let render: ro_telemetry::server::Render = Arc::new(move || {
        let g = shared.lock().unwrap_or_else(PoisonError::into_inner);
        Some(render(&g, Instant::now(), stale_after))
    });
    ro_telemetry::server::serve(listener, render, cancel).await;
}

fn running_in_inventory(bytes: &[u8]) -> Option<Vec<String>> {
    let inventory = ro_protocol::wire::decode_inventory(bytes).ok()?;
    Some(
        inventory
            .executions
            .iter()
            .filter(|e| e.status.as_ref().is_some_and(|s| s.state == LifecycleState::Running))
            .map(|e| e.pipeline_id.as_str().to_owned())
            .collect(),
    )
}

#[cfg(test)]
mod tests;
