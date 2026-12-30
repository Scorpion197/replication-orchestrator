use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::Path,
    time::Duration,
};

use ro_common::{
    ConfigError, ConfigIssue, PostgresEndpoint, RuntimeOptions, SecretRef, validate_endpoint,
};
pub use ro_common::{DestinationProfile, ProfilesConfig};
use ro_store::StoreSettings;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    #[serde(default)]
    pub controller: ControllerSettings,
    pub store: StoreSettings,
    /// Static roster of the worker processes this controller manages.
    #[serde(default)]
    pub workers: Vec<RosterEntry>,
    /// Applied to new pipelines that do not specify `options`.
    #[serde(default)]
    pub pipeline_defaults: RuntimeOptions,
    /// Used to validate new definitions; workers resolve the same names locally.
    #[serde(default)]
    pub profiles: ProfilesConfig,
    /// Canonical source clusters: the scope of a managed slot budget. Several
    /// source profiles (databases, users) can resolve to one cluster.
    #[serde(default)]
    pub source_clusters: BTreeMap<String, SourceCluster>,
    #[serde(default)]
    pub scheduler: SchedulerSettings,
    /// The read-only diagnostic collector (`ro-controller collect`). Not part
    /// of the configuration revision: it holds no authority.
    #[serde(default)]
    pub collector: Option<CollectorSettings>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorSettings {
    pub listen: SocketAddr,
    #[serde(default = "default_collect_interval")]
    pub interval_ms: u64,
    /// Per query; also the connection timeout.
    #[serde(default = "default_collect_timeout")]
    pub timeout_ms: u64,
    /// Values older than this are not exported.
    #[serde(default = "default_collect_stale")]
    pub stale_after_ms: u64,
    /// A read-only role on the orchestration database.
    pub store_user: String,
    #[serde(default)]
    pub store_password: Option<SecretRef>,
    /// Source clusters to inspect, by cluster id.
    #[serde(default)]
    pub sources: BTreeMap<String, CollectorSource>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorSource {
    /// A source profile of the cluster: host, port and database come from it.
    pub profile: String,
    /// A monitoring role (pg_monitor), not the replication user.
    pub user: String,
    #[serde(default)]
    pub password: Option<SecretRef>,
}

fn default_collect_interval() -> u64 {
    5_000
}

fn default_collect_timeout() -> u64 {
    2_000
}

fn default_collect_stale() -> u64 {
    15_000
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceCluster {
    /// Logical slot units the orchestrator may reserve on this cluster. A
    /// planning quota, not observed slot occupancy.
    pub managed_slot_budget: u32,
    /// Source profiles that resolve to this cluster.
    pub profiles: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerSettings {
    /// Pause between scheduling passes (a pass also runs on new intents).
    #[serde(default = "default_scheduler_interval")]
    pub interval_ms: u64,
    /// Waiting pipelines considered per pass; a cursor rotates through longer queues.
    #[serde(default = "default_scan_limit")]
    pub scan_limit: usize,
    /// Placement transactions committed per pass at most.
    #[serde(default = "default_max_placements")]
    pub max_placements_per_pass: usize,
}

fn default_scheduler_interval() -> u64 {
    1_000
}
fn default_scan_limit() -> usize {
    1_000
}
fn default_max_placements() -> usize {
    16
}

impl Default for SchedulerSettings {
    fn default() -> Self {
        Self {
            interval_ms: default_scheduler_interval(),
            scan_limit: default_scan_limit(),
            max_placements_per_pass: default_max_placements(),
        }
    }
}

impl SchedulerSettings {
    pub fn interval(&self) -> Duration {
        Duration::from_millis(self.interval_ms)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RosterEntry {
    pub id: String,
    /// gRPC endpoint, e.g. `http://127.0.0.1:50061`. Not an identity.
    pub endpoint: String,
    /// Configured execution limit; the effective one is also capped by the
    /// worker's own reported limit.
    pub max_executions: u32,
    /// Declared capabilities, intersected with what the worker reports. When
    /// absent, the reported profiles are used as they are.
    #[serde(default)]
    pub sources: Option<Vec<String>>,
    #[serde(default)]
    pub destinations: Option<Vec<String>>,
    #[serde(default)]
    pub states: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerSettings {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    #[serde(default = "default_interval")]
    pub reconcile_interval_ms: u64,
    /// Actions run concurrently for one worker's pipelines.
    #[serde(default = "default_concurrency")]
    pub action_concurrency: usize,
    #[serde(default = "default_backoff_initial")]
    pub backoff_initial_ms: u64,
    #[serde(default = "default_backoff_max")]
    pub backoff_max_ms: u64,
    #[serde(default = "default_startup_timeout")]
    pub startup_timeout_ms: u64,
    #[serde(default = "default_component_stop")]
    pub component_stop_timeout_ms: u64,
    /// Interval between polls of a reachable worker.
    #[serde(default = "default_poll_interval")]
    pub poll_interval_ms: u64,
    /// Deadline of one control RPC (not of ETL startup or shutdown).
    #[serde(default = "default_rpc_timeout")]
    pub rpc_timeout_ms: u64,
    /// Consecutive failed polls before a worker is reported unreachable.
    #[serde(default = "default_unreachable_after")]
    pub unreachable_after: u32,
    #[serde(default = "default_rpc_concurrency")]
    pub rpc_concurrency_per_worker: usize,
    /// First retry delay after a failed poll; doubles up to `poll_backoff_max_ms`.
    #[serde(default = "default_poll_backoff_initial")]
    pub poll_backoff_initial_ms: u64,
    #[serde(default = "default_poll_backoff_max")]
    pub poll_backoff_max_ms: u64,
    /// Interval between handover coordinator passes.
    #[serde(default = "default_handover_interval")]
    pub handover_interval_ms: u64,
    /// Handovers advanced concurrently in one pass.
    #[serde(default = "default_concurrency")]
    pub handover_concurrency: usize,
    /// Name of this replica in diagnostics; each boot also gets a fresh
    /// incarnation. Defaults to `controller`.
    #[serde(default)]
    pub replica_id: Option<String>,
    /// Internal Prometheus endpoint (`GET /metrics`). Scrape each replica
    /// here, not through the management proxy.
    #[serde(default)]
    pub metrics_listen: Option<SocketAddr>,
    /// How long a delivery claim excludes other senders. Longer than an RPC.
    #[serde(default = "default_claim_ttl")]
    pub claim_ttl_ms: u64,
    /// Controller heartbeat and shared-observation refresh.
    #[serde(default = "default_heartbeat")]
    pub heartbeat_interval_ms: u64,
    /// Outbox supersession sweep.
    #[serde(default = "default_outbox_interval")]
    pub outbox_interval_ms: u64,
    /// Mutations without an `Idempotency-Key` header are refused with 428.
    #[serde(default = "default_true")]
    pub require_idempotency_key: bool,
}

fn default_claim_ttl() -> u64 {
    10_000
}
fn default_heartbeat() -> u64 {
    2_000
}
fn default_outbox_interval() -> u64 {
    5_000
}
fn default_true() -> bool {
    true
}

fn default_handover_interval() -> u64 {
    1_000
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}
fn default_interval() -> u64 {
    2_000
}
fn default_concurrency() -> usize {
    4
}
fn default_backoff_initial() -> u64 {
    500
}
fn default_backoff_max() -> u64 {
    15_000
}
fn default_startup_timeout() -> u64 {
    60_000
}
fn default_component_stop() -> u64 {
    10_000
}
fn default_poll_interval() -> u64 {
    2_000
}
fn default_rpc_timeout() -> u64 {
    2_000
}
fn default_unreachable_after() -> u32 {
    3
}
fn default_rpc_concurrency() -> usize {
    4
}
fn default_poll_backoff_initial() -> u64 {
    250
}
fn default_poll_backoff_max() -> u64 {
    10_000
}

impl Default for ControllerSettings {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            reconcile_interval_ms: default_interval(),
            action_concurrency: default_concurrency(),
            backoff_initial_ms: default_backoff_initial(),
            backoff_max_ms: default_backoff_max(),
            startup_timeout_ms: default_startup_timeout(),
            component_stop_timeout_ms: default_component_stop(),
            poll_interval_ms: default_poll_interval(),
            rpc_timeout_ms: default_rpc_timeout(),
            unreachable_after: default_unreachable_after(),
            rpc_concurrency_per_worker: default_rpc_concurrency(),
            poll_backoff_initial_ms: default_poll_backoff_initial(),
            poll_backoff_max_ms: default_poll_backoff_max(),
            handover_interval_ms: default_handover_interval(),
            handover_concurrency: default_concurrency(),
            replica_id: None,
            metrics_listen: None,
            claim_ttl_ms: default_claim_ttl(),
            heartbeat_interval_ms: default_heartbeat(),
            outbox_interval_ms: default_outbox_interval(),
            require_idempotency_key: true,
        }
    }
}

impl ControllerSettings {
    pub fn reconcile_interval(&self) -> Duration {
        Duration::from_millis(self.reconcile_interval_ms)
    }

    pub fn backoff(&self, consecutive_failures: u32) -> Duration {
        let factor = 1u64 << consecutive_failures.saturating_sub(1).min(16);
        Duration::from_millis(
            self.backoff_initial_ms.saturating_mul(factor).min(self.backoff_max_ms),
        )
    }

    pub fn component_stop_timeout(&self) -> Duration {
        Duration::from_millis(self.component_stop_timeout_ms)
    }

    pub fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.poll_interval_ms)
    }

    pub fn handover_interval(&self) -> Duration {
        Duration::from_millis(self.handover_interval_ms)
    }

    pub fn rpc_timeout(&self) -> Duration {
        Duration::from_millis(self.rpc_timeout_ms)
    }

    pub fn claim_ttl(&self) -> Duration {
        Duration::from_millis(self.claim_ttl_ms)
    }

    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms)
    }

    pub fn outbox_interval(&self) -> Duration {
        Duration::from_millis(self.outbox_interval_ms)
    }

    pub fn replica_name(&self) -> &str {
        self.replica_id.as_deref().unwrap_or("controller")
    }

    /// An observation older than this is not acted on.
    pub fn stale_after(&self) -> Duration {
        Duration::from_millis(self.poll_interval_ms * 3 + self.rpc_timeout_ms * 2)
    }

    /// Delay before the next poll after `failures` consecutive failures, with
    /// up to 20% jitter so workers recovering together are not polled in lockstep.
    pub fn poll_backoff(&self, failures: u32) -> Duration {
        let factor = 1u64 << failures.saturating_sub(1).min(16);
        let base =
            self.poll_backoff_initial_ms.saturating_mul(factor).min(self.poll_backoff_max_ms);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::from(d.subsec_nanos()));
        Duration::from_millis(base + base * (nanos % 200) / 1000)
    }
}

impl AppConfig {
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(text).map_err(|err| {
            ConfigError::new(vec![ConfigIssue::new("<document>", err.message().to_owned())])
        })?;
        config.validate()?;
        Ok(config)
    }

    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|err| {
            ConfigError::new(vec![ConfigIssue::new(
                "<file>",
                format!("cannot read {}: {err}", path.display()),
            )])
        })?;
        Self::from_toml_str(&text)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut issues = Vec::new();
        let c = &self.controller;
        let mut check = |ok: bool, path: &str, message: &str| {
            if !ok {
                issues.push(ConfigIssue::new(path, message));
            }
        };
        check(
            (100..=60_000).contains(&c.reconcile_interval_ms),
            "controller.reconcile_interval_ms",
            "must be between 100 and 60000",
        );
        check(
            (50..=60_000).contains(&c.handover_interval_ms),
            "controller.handover_interval_ms",
            "must be between 50 and 60000",
        );
        check(
            (1..=64).contains(&c.handover_concurrency),
            "controller.handover_concurrency",
            "must be between 1 and 64",
        );
        check(
            (1..=64).contains(&c.action_concurrency),
            "controller.action_concurrency",
            "must be between 1 and 64",
        );
        check(
            c.backoff_initial_ms >= 10 && c.backoff_initial_ms <= c.backoff_max_ms,
            "controller.backoff_initial_ms",
            "must be at least 10 and not above backoff_max_ms",
        );
        check(c.backoff_max_ms <= 300_000, "controller.backoff_max_ms", "must be at most 300000");
        check(c.startup_timeout_ms >= 1_000, "controller.startup_timeout_ms", "must be >= 1000");
        check(
            c.component_stop_timeout_ms >= 100,
            "controller.component_stop_timeout_ms",
            "must be >= 100",
        );
        check(
            (50..=60_000).contains(&c.poll_interval_ms),
            "controller.poll_interval_ms",
            "must be between 50 and 60000",
        );
        check(
            (50..=60_000).contains(&c.rpc_timeout_ms),
            "controller.rpc_timeout_ms",
            "must be between 50 and 60000",
        );
        check(
            c.claim_ttl_ms > c.rpc_timeout_ms * 2 && c.claim_ttl_ms <= 300_000,
            "controller.claim_ttl_ms",
            "must exceed twice rpc_timeout_ms and be at most 300000",
        );
        check(
            (100..=60_000).contains(&c.heartbeat_interval_ms),
            "controller.heartbeat_interval_ms",
            "must be between 100 and 60000",
        );
        check(
            (100..=600_000).contains(&c.outbox_interval_ms),
            "controller.outbox_interval_ms",
            "must be between 100 and 600000",
        );
        check(
            c.replica_id.as_deref().is_none_or(valid_worker_id),
            "controller.replica_id",
            "must be 1-63 characters of [a-z0-9_-], starting with a letter or digit",
        );
        check(
            (1..=100).contains(&c.unreachable_after),
            "controller.unreachable_after",
            "must be between 1 and 100",
        );
        check(
            (1..=64).contains(&c.rpc_concurrency_per_worker),
            "controller.rpc_concurrency_per_worker",
            "must be between 1 and 64",
        );
        check(
            c.poll_backoff_initial_ms >= 10 && c.poll_backoff_initial_ms <= c.poll_backoff_max_ms,
            "controller.poll_backoff_initial_ms",
            "must be at least 10 and not above poll_backoff_max_ms",
        );
        check(
            c.poll_backoff_max_ms <= 300_000,
            "controller.poll_backoff_max_ms",
            "must be at most 300000",
        );
        let s = &self.store;
        check(
            (100..=60_000).contains(&s.connect_timeout_ms),
            "store.connect_timeout_ms",
            "must be between 100 and 60000",
        );
        check(
            (100..=60_000).contains(&s.statement_timeout_ms),
            "store.statement_timeout_ms",
            "must be between 100 and 60000",
        );
        check(
            (1..=64).contains(&s.max_connections),
            "store.max_connections",
            "must be between 1 and 64",
        );
        check(
            (50..=60_000).contains(&self.scheduler.interval_ms),
            "scheduler.interval_ms",
            "must be between 50 and 60000",
        );
        check(
            (1..=100_000).contains(&self.scheduler.scan_limit),
            "scheduler.scan_limit",
            "must be between 1 and 100000",
        );
        check(
            (1..=1_000).contains(&self.scheduler.max_placements_per_pass),
            "scheduler.max_placements_per_pass",
            "must be between 1 and 1000",
        );
        let store_endpoint = PostgresEndpoint {
            host: s.host.clone(),
            port: s.port,
            database: s.database.clone(),
            user: s.user.clone(),
            password: s.password.clone(),
        };
        issues.extend(validate_endpoint("store", &store_endpoint));
        issues.extend(validate_roster(&self.workers, &self.profiles));
        issues.extend(validate_clusters(&self.source_clusters, &self.profiles));
        issues.extend(self.profiles.validate());
        if issues.is_empty() { Ok(()) } else { Err(ConfigError::new(issues)) }
    }

    /// The cluster a source profile resolves to, if any.
    pub fn source_cluster(&self, profile: &str) -> Option<&str> {
        self.source_clusters
            .iter()
            .find(|(_, c)| c.profiles.iter().any(|p| p == profile))
            .map(|(id, _)| id.as_str())
    }

    /// Fingerprint of everything replicas must agree on: roster, profiles,
    /// source clusters and budgets. Secret values are not part of it.
    pub fn config_revision(&self) -> String {
        let roster: Vec<String> = self
            .workers
            .iter()
            .map(|w| {
                format!(
                    "{}|{}|{}|{:?}|{:?}|{:?}",
                    w.id, w.endpoint, w.max_executions, w.sources, w.destinations, w.states
                )
            })
            .collect();
        let clusters: Vec<String> = self
            .source_clusters
            .iter()
            .map(|(id, c)| format!("{id}|{}|{:?}", c.managed_slot_budget, c.profiles))
            .collect();
        // FNV-1a over a canonical rendering: stable across runs and builds.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let text = format!("{roster:?}{clusters:?}{:?}", self.profiles);
        for byte in text.bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        format!("{hash:016x}")
    }

    /// Budgets as configured, with the configuration revision.
    pub fn budgets(&self) -> ro_store::Budgets {
        let sources: BTreeMap<String, u32> = self
            .source_clusters
            .iter()
            .map(|(id, c)| (id.clone(), c.managed_slot_budget))
            .collect();
        let workers: BTreeMap<String, u32> =
            self.workers.iter().map(|w| (w.id.clone(), w.max_executions)).collect();
        ro_store::Budgets { revision: self.config_revision(), sources, workers }
    }

    /// Secrets the controller itself needs. Profile secrets are resolved only
    /// by workers: the controller never connects to sources or destinations.
    pub fn secret_refs(&self) -> Vec<(String, &SecretRef)> {
        self.store.password.iter().map(|r| ("store".to_owned(), r)).collect()
    }
}

/// Roster ids and endpoints must be unique. An endpoint is not an identity,
/// but two entries sharing one would make the identities ambiguous.
fn validate_roster(workers: &[RosterEntry], profiles: &ProfilesConfig) -> Vec<ConfigIssue> {
    let mut issues = Vec::new();
    let mut ids = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    for (i, worker) in workers.iter().enumerate() {
        let path = format!("workers[{i}]");
        if !valid_worker_id(&worker.id) {
            issues.push(ConfigIssue::new(
                format!("{path}.id"),
                "must be 1-63 characters of [a-z0-9_-], starting with a letter or digit",
            ));
        }
        if !ids.insert(worker.id.clone()) {
            issues.push(ConfigIssue::new(format!("{path}.id"), "duplicate worker id"));
        }
        if !(1..=10_000).contains(&worker.max_executions) {
            issues.push(ConfigIssue::new(
                format!("{path}.max_executions"),
                "must be between 1 and 10000",
            ));
        }
        let lists = [
            ("sources", &worker.sources, profiles.source.keys().collect::<BTreeSet<_>>()),
            ("destinations", &worker.destinations, profiles.destination.keys().collect()),
            ("states", &worker.states, profiles.state.keys().collect()),
        ];
        for (field, list, known) in lists {
            for name in list.iter().flatten() {
                if !known.contains(name) {
                    issues.push(ConfigIssue::new(
                        format!("{path}.{field}"),
                        format!("unknown profile {name}"),
                    ));
                }
            }
        }
        match url::Url::parse(&worker.endpoint) {
            Ok(url) if matches!(url.scheme(), "http" | "https") && url.host_str().is_some() => {
                let key = format!(
                    "{}:{}",
                    url.host_str().unwrap_or_default().to_ascii_lowercase(),
                    url.port_or_known_default().unwrap_or_default()
                );
                if !endpoints.insert(key) {
                    issues.push(ConfigIssue::new(
                        format!("{path}.endpoint"),
                        "another worker already uses this endpoint",
                    ));
                }
            }
            _ => issues.push(ConfigIssue::new(
                format!("{path}.endpoint"),
                "must be an http:// or https:// URL with a host",
            )),
        }
    }
    issues
}

/// Every cluster has a valid id and only known profiles; a source profile
/// belongs to at most one cluster, so its quota scope is unambiguous.
fn validate_clusters(
    clusters: &BTreeMap<String, SourceCluster>,
    profiles: &ProfilesConfig,
) -> Vec<ConfigIssue> {
    let mut issues = Vec::new();
    let mut owner: BTreeMap<&str, &str> = BTreeMap::new();
    for (id, cluster) in clusters {
        let path = format!("source_clusters.{id}");
        if !valid_worker_id(id) {
            issues.push(ConfigIssue::new(
                path.clone(),
                "cluster id must be 1-63 characters of [a-z0-9_-]",
            ));
        }
        if cluster.managed_slot_budget > 100_000 {
            issues.push(ConfigIssue::new(
                format!("{path}.managed_slot_budget"),
                "must be at most 100000",
            ));
        }
        for profile in &cluster.profiles {
            if !profiles.source.contains_key(profile) {
                issues.push(ConfigIssue::new(
                    format!("{path}.profiles"),
                    format!("unknown source profile {profile}"),
                ));
            }
            if let Some(other) = owner.insert(profile, id) {
                issues.push(ConfigIssue::new(
                    format!("{path}.profiles"),
                    format!("source profile {profile} already belongs to cluster {other}"),
                ));
            }
        }
    }
    issues
}

/// 1-63 characters of `[a-z0-9_-]`, starting with a letter or digit.
pub fn valid_worker_id(id: &str) -> bool {
    id.len() <= 63
        && id.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
[store]
host = "localhost"
port = 5442
database = "orchestration"
user = "orchestrator"
password = { env = "RO_ORCH_PASSWORD" }

[profiles.source.source-local]
host = "localhost"
port = 5440
database = "source_db"
user = "replicator"
password = { env = "RO_SOURCE_PASSWORD" }

[profiles.state.etl-state-local]
host = "localhost"
port = 5441
database = "etl_state"
user = "etl_state"

[profiles.destination.clickhouse-local]
type = "clickhouse"
url = "http://localhost:8124"
user = "orchestrator"
password = { env = "RO_CLICKHOUSE_PASSWORD" }

[source_clusters.pg-east]
managed_slot_budget = 6
profiles = ["source-local"]

[[workers]]
id = "worker-a"
endpoint = "http://127.0.0.1:50061"
max_executions = 2

[[workers]]
id = "worker-b"
endpoint = "http://127.0.0.1:50062"
max_executions = 3
sources = ["source-local"]
"#;

    #[test]
    fn parses_defaults_profiles_and_roster() {
        let config = AppConfig::from_toml_str(BASE).unwrap();
        assert_eq!(config.controller.listen, default_listen());
        assert_eq!(config.profiles.source.len(), 1);
        assert_eq!(config.workers.len(), 2);
        assert_eq!(config.secret_refs().len(), 1, "only the store password");
        assert_eq!(config.controller.backoff(1), Duration::from_millis(500));
        assert_eq!(config.controller.backoff(30), Duration::from_millis(15_000));
        let backoff = config.controller.poll_backoff(30);
        assert!(backoff >= Duration::from_secs(10) && backoff <= Duration::from_secs(12));
    }

    #[test]
    fn rejects_inline_secrets_and_bad_settings() {
        let text = BASE.replace(r#"{ env = "RO_ORCH_PASSWORD" }"#, r#""hunter2""#)
            + "\n[controller]\naction_concurrency = 0\n";
        let err = AppConfig::from_toml_str(&text).unwrap_err().to_string();
        assert!(err.contains("inline credentials"), "{err}");
        assert!(err.contains("controller.action_concurrency"), "{err}");
        assert!(!err.contains("hunter2"), "{err}");
    }

    // C19: duplicate roster ids and endpoints are refused at load time.
    #[test]
    fn rejects_ambiguous_roster() {
        let text = BASE.replace("worker-b", "worker-a").replace("50062", "50061");
        let err = AppConfig::from_toml_str(&text).unwrap_err().to_string();
        assert!(err.contains("duplicate worker id"), "{err}");
        assert!(err.contains("already uses this endpoint"), "{err}");
        let text = BASE.replace("http://127.0.0.1:50062", "127.0.0.1:50062");
        let err = AppConfig::from_toml_str(&text).unwrap_err().to_string();
        assert!(err.contains("workers[1].endpoint"), "{err}");
    }

    #[test]
    fn source_clusters_and_capabilities_are_validated() {
        let config = AppConfig::from_toml_str(BASE).unwrap();
        assert_eq!(config.source_cluster("source-local"), Some("pg-east"));
        assert_eq!(config.source_cluster("nope"), None);
        let budgets = config.budgets();
        assert_eq!(budgets.sources["pg-east"], 6);
        assert_eq!(budgets.workers["worker-b"], 3);
        let mut changed = config.clone();
        changed.workers[0].max_executions = 5;
        assert_ne!(changed.budgets().revision, budgets.revision);

        let text = BASE.replace("max_executions = 3", "max_executions = 0")
            + "\n[source_clusters.pg-west]\nmanaged_slot_budget = 2\n\
               profiles = [\"source-local\", \"ghost\"]\n";
        let text = text.replace(r#"sources = ["source-local"]"#, r#"sources = ["ghost"]"#);
        let err = AppConfig::from_toml_str(&text).unwrap_err().to_string();
        assert!(err.contains("workers[1].max_executions"), "{err}");
        assert!(err.contains("workers[1].sources"), "{err}");
        assert!(err.contains("already belongs to cluster"), "{err}");
        assert!(err.contains("unknown source profile ghost"), "{err}");
    }
}
