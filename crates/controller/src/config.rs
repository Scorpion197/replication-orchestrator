use std::{collections::BTreeMap, net::SocketAddr, path::Path, time::Duration};

use ro_common::{
    ClickHouseDestination, ClickHouseEngine, Config, ConfigError, ConfigIssue, PostgresEndpoint,
    RuntimeOptions, SecretRef, WorkerSettings, validate_clickhouse, validate_endpoint,
};
use ro_store::StoreSettings;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    #[serde(default)]
    pub controller: ControllerSettings,
    pub store: StoreSettings,
    #[serde(default)]
    pub worker: WorkerSettings,
    /// Applied to new pipelines that do not specify `options`.
    #[serde(default)]
    pub pipeline_defaults: RuntimeOptions,
    #[serde(default)]
    pub profiles: ProfilesConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerSettings {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    #[serde(default = "default_interval")]
    pub reconcile_interval_ms: u64,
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
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfilesConfig {
    #[serde(default)]
    pub source: BTreeMap<String, PostgresEndpoint>,
    #[serde(default)]
    pub state: BTreeMap<String, PostgresEndpoint>,
    #[serde(default)]
    pub destination: BTreeMap<String, DestinationProfile>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DestinationProfile {
    Clickhouse {
        url: String,
        user: String,
        #[serde(default)]
        password: Option<SecretRef>,
        #[serde(default)]
        engine: ClickHouseEngine,
    },
}

impl DestinationProfile {
    pub fn clickhouse(&self, database: &str) -> ClickHouseDestination {
        let Self::Clickhouse { url, user, password, engine } = self;
        ClickHouseDestination {
            url: url.clone(),
            database: database.to_owned(),
            user: user.clone(),
            password: password.clone(),
            engine: *engine,
        }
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
        let mut issues =
            match (Config { worker: self.worker.clone(), pipelines: Vec::new() }).validate() {
                Ok(()) => Vec::new(),
                Err(err) => err.issues,
            };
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

        for (kind, profiles) in [("source", &self.profiles.source), ("state", &self.profiles.state)]
        {
            for (name, endpoint) in profiles {
                let path = format!("profiles.{kind}.{name}");
                check_profile_name(&mut issues, &path, name);
                issues.extend(validate_endpoint(&path, endpoint));
            }
        }
        for (name, profile) in &self.profiles.destination {
            let path = format!("profiles.destination.{name}");
            check_profile_name(&mut issues, &path, name);
            issues.extend(
                validate_clickhouse(&path, &profile.clickhouse("namespace"))
                    .into_iter()
                    .filter(|i| !i.path.ends_with(".database")),
            );
        }
        if issues.is_empty() { Ok(()) } else { Err(ConfigError::new(issues)) }
    }

    /// Every secret reference the configuration may need at runtime.
    pub fn secret_refs(&self) -> Vec<(String, &SecretRef)> {
        let mut refs = Vec::new();
        if let Some(r) = &self.store.password {
            refs.push(("store".to_owned(), r));
        }
        for (kind, profiles) in [("source", &self.profiles.source), ("state", &self.profiles.state)]
        {
            for (name, endpoint) in profiles {
                if let Some(r) = &endpoint.password {
                    refs.push((format!("profiles.{kind}.{name}"), r));
                }
            }
        }
        for (name, DestinationProfile::Clickhouse { password, .. }) in &self.profiles.destination {
            if let Some(r) = password {
                refs.push((format!("profiles.destination.{name}"), r));
            }
        }
        refs
    }
}

fn check_profile_name(issues: &mut Vec<ConfigIssue>, path: &str, name: &str) {
    let ok = !name.is_empty()
        && name.len() <= 63
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        issues
            .push(ConfigIssue::new(path, "profile names must be 1-63 characters of [A-Za-z0-9_-]"));
    }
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
"#;

    #[test]
    fn parses_defaults_and_profiles() {
        let config = AppConfig::from_toml_str(BASE).unwrap();
        assert_eq!(config.controller.listen, default_listen());
        assert_eq!(config.profiles.source.len(), 1);
        assert_eq!(config.secret_refs().len(), 3);
        assert_eq!(config.controller.backoff(1), Duration::from_millis(500));
        assert_eq!(config.controller.backoff(30), Duration::from_millis(15_000));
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
}
