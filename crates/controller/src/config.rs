use std::{collections::BTreeSet, net::SocketAddr, path::Path, time::Duration};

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
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RosterEntry {
    pub id: String,
    /// gRPC endpoint, e.g. `http://127.0.0.1:50061`. Not an identity.
    pub endpoint: String,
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

    pub fn rpc_timeout(&self) -> Duration {
        Duration::from_millis(self.rpc_timeout_ms)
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
        let store_endpoint = PostgresEndpoint {
            host: s.host.clone(),
            port: s.port,
            database: s.database.clone(),
            user: s.user.clone(),
            password: s.password.clone(),
        };
        issues.extend(validate_endpoint("store", &store_endpoint));
        issues.extend(validate_roster(&self.workers));
        issues.extend(self.profiles.validate());
        if issues.is_empty() { Ok(()) } else { Err(ConfigError::new(issues)) }
    }

    /// Secrets the controller itself needs. Profile secrets are resolved only
    /// by workers: the controller never connects to sources or destinations.
    pub fn secret_refs(&self) -> Vec<(String, &SecretRef)> {
        self.store.password.iter().map(|r| ("store".to_owned(), r)).collect()
    }
}

/// Roster ids and endpoints must be unique. An endpoint is not an identity,
/// but two entries sharing one would make the identities ambiguous.
fn validate_roster(workers: &[RosterEntry]) -> Vec<ConfigIssue> {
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

[[workers]]
id = "worker-a"
endpoint = "http://127.0.0.1:50061"

[[workers]]
id = "worker-b"
endpoint = "http://127.0.0.1:50062"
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
}
