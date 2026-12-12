use std::{collections::HashMap, fmt};

use crate::{
    config::{ClickHouseDestination, Config, DestinationConfig, PostgresEndpoint},
    secret::SecretRef,
};

const MAX_ACTIVE_EXECUTIONS_LIMIT: usize = 1024;
const MAX_STOP_GRACE_MS: u64 = 60 * 60 * 1000;
const MAX_ABORT_TIMEOUT_MS: u64 = 60 * 1000;
const MAX_PG_IDENTIFIER_LEN: usize = 63;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigIssue {
    pub path: String,
    pub message: String,
}

impl ConfigIssue {
    pub fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self { path: path.into(), message: message.into() }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct ConfigError {
    pub issues: Vec<ConfigIssue>,
}

impl ConfigError {
    pub fn new(issues: Vec<ConfigIssue>) -> Self {
        Self { issues }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid configuration ({} issue(s))", self.issues.len())?;
        for issue in &self.issues {
            write!(f, "\n  - {}: {}", issue.path, issue.message)?;
        }
        Ok(())
    }
}

struct Issues(Vec<ConfigIssue>);

impl Issues {
    fn push(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.0.push(ConfigIssue::new(path, message));
    }
}

pub(crate) fn validate(config: &Config) -> Result<(), ConfigError> {
    let mut issues = Issues(Vec::new());
    let worker = &config.worker;

    if worker.max_active_executions == 0
        || worker.max_active_executions > MAX_ACTIVE_EXECUTIONS_LIMIT
    {
        issues.push(
            "worker.max_active_executions",
            format!("must be between 1 and {MAX_ACTIVE_EXECUTIONS_LIMIT}"),
        );
    }
    let grace = worker.shutdown.stop_grace_period_ms;
    if grace == 0 || grace > MAX_STOP_GRACE_MS {
        issues.push(
            "worker.shutdown.stop_grace_period_ms",
            format!("must be between 1 and {MAX_STOP_GRACE_MS}"),
        );
    }
    let abort = worker.shutdown.abort_timeout_ms;
    if abort == 0 || abort > MAX_ABORT_TIMEOUT_MS {
        issues.push(
            "worker.shutdown.abort_timeout_ms",
            format!("must be between 1 and {MAX_ABORT_TIMEOUT_MS}"),
        );
    }

    let mut ids: HashMap<&str, usize> = HashMap::new();
    let mut slots: HashMap<String, &str> = HashMap::new();
    let mut state_keys: HashMap<String, &str> = HashMap::new();
    let mut targets: HashMap<String, &str> = HashMap::new();

    for (index, spec) in config.pipelines.iter().enumerate() {
        let id = spec.id.as_str();
        let p = format!("pipeline[{id}]");

        if let Some(first) = ids.insert(id, index) {
            issues.push(
                format!("pipeline[{index}].id"),
                format!("duplicate pipeline id {id:?} (first defined at pipeline[{first}])"),
            );
            continue;
        }

        check_identifier(&mut issues, &format!("{p}.publication"), &spec.publication);
        check_endpoint(&mut issues, &format!("{p}.source"), &spec.source);
        check_endpoint(&mut issues, &format!("{p}.state_store"), &spec.state_store);
        match &spec.destination {
            DestinationConfig::Clickhouse(ch) => {
                check_clickhouse(&mut issues, &format!("{p}.destination"), ch);
            }
        }

        let options = &spec.options;
        for (name, value) in [
            ("max_table_sync_workers", options.max_table_sync_workers.map(u64::from)),
            (
                "max_copy_connections_per_table",
                options.max_copy_connections_per_table.map(u64::from),
            ),
            (
                "table_error_retry_max_attempts",
                options.table_error_retry_max_attempts.map(u64::from),
            ),
            ("batch_max_fill_ms", options.batch_max_fill_ms),
        ] {
            if value == Some(0) {
                issues.push(format!("{p}.options.{name}"), "must be greater than 0");
            }
        }
        let thresholds =
            options.memory_backpressure.as_ref().and_then(|m| m.effective_thresholds());
        if let Some((activate, resume)) = thresholds
            && !(activate > 0.0 && activate <= 1.0 && (0.0..activate).contains(&resume))
        {
            issues.push(
                format!("{p}.options.memory_backpressure"),
                "thresholds must satisfy 0 <= resume_threshold < activate_threshold <= 1",
            );
        }
        let drain = options.effective_shutdown_drain_timeout_ms();
        if drain >= grace {
            issues.push(
                format!("{p}.options.shutdown_drain_timeout_ms"),
                format!(
                    "ETL drain budget ({drain} ms) must be lower than \
                     worker.shutdown.stop_grace_period_ms ({grace} ms), leaving time for \
                     destination teardown before forced cancellation"
                ),
            );
        }

        let etl_id = spec.etl_pipeline_id.as_str();
        let slot_key = format!("{}#{etl_id}", spec.source.cluster_key());
        if let Some(other) = slots.insert(slot_key, id) {
            issues.push(
                format!("{p}.etl_pipeline_id"),
                format!(
                    "conflicts with pipeline {other:?}: both use ETL identity {etl_id:?} on \
                     source cluster {} (replication slot {} would be shared)",
                    spec.source.cluster_key(),
                    spec.etl_pipeline_id.apply_slot_name()
                ),
            );
        }
        let state_key = format!("{}#{etl_id}", spec.state_store.database_key());
        if let Some(other) = state_keys.insert(state_key, id) {
            issues.push(
                format!("{p}.etl_pipeline_id"),
                format!(
                    "conflicts with pipeline {other:?}: both use ETL identity {etl_id:?} in \
                     state store {} (durable ETL state would be shared)",
                    spec.state_store.database_key()
                ),
            );
        }
        let target = spec.destination.target_key();
        if let Some(other) = targets.insert(target.clone(), id) {
            issues.push(
                format!("{p}.destination"),
                format!(
                    "overlaps pipeline {other:?}: both write to {target}; each pipeline needs \
                     an isolated destination database"
                ),
            );
        }
    }

    if issues.0.is_empty() { Ok(()) } else { Err(ConfigError::new(issues.0)) }
}

pub fn validate_endpoint(path: &str, endpoint: &PostgresEndpoint) -> Vec<ConfigIssue> {
    let mut issues = Issues(Vec::new());
    check_endpoint(&mut issues, path, endpoint);
    issues.0
}

pub fn validate_clickhouse(path: &str, destination: &ClickHouseDestination) -> Vec<ConfigIssue> {
    let mut issues = Issues(Vec::new());
    check_clickhouse(&mut issues, path, destination);
    issues.0
}

fn check_identifier(issues: &mut Issues, path: &str, value: &str) {
    if value.trim().is_empty() {
        issues.push(path, "must not be empty");
    } else if value.len() > MAX_PG_IDENTIFIER_LEN {
        issues.push(path, format!("must be at most {MAX_PG_IDENTIFIER_LEN} bytes"));
    }
}

fn check_host(issues: &mut Issues, path: &str, host: &str) {
    if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c == '/' || c == '@') {
        issues.push(path, "must be a non-empty host name or address");
    }
}

fn check_secret(issues: &mut Issues, path: &str, secret: Option<&SecretRef>) {
    match secret {
        None => {}
        Some(SecretRef::Inline(_)) => issues.push(
            path,
            "inline credentials are not allowed; reference an environment variable: \
             { env = \"VAR_NAME\" }",
        ),
        Some(SecretRef::Env { env }) => {
            let valid = env.bytes().next().is_some_and(|b| b.is_ascii_uppercase() || b == b'_')
                && env.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
            if !valid {
                issues.push(path, format!("invalid environment variable name {env:?}"));
            }
        }
    }
}

fn check_endpoint(issues: &mut Issues, path: &str, endpoint: &PostgresEndpoint) {
    check_host(issues, &format!("{path}.host"), &endpoint.host);
    if endpoint.port == 0 {
        issues.push(format!("{path}.port"), "must be between 1 and 65535");
    }
    check_identifier(issues, &format!("{path}.database"), &endpoint.database);
    check_identifier(issues, &format!("{path}.user"), &endpoint.user);
    check_secret(issues, &format!("{path}.password"), endpoint.password.as_ref());
}

fn check_clickhouse(issues: &mut Issues, path: &str, ch: &ClickHouseDestination) {
    match url::Url::parse(&ch.url) {
        Err(err) => issues.push(format!("{path}.url"), format!("not a valid URL: {err}")),
        Ok(url) => {
            if !matches!(url.scheme(), "http" | "https") {
                issues.push(format!("{path}.url"), "scheme must be http or https");
            }
            if url.host_str().is_none_or(str::is_empty) {
                issues.push(format!("{path}.url"), "must include a host");
            }
            if !url.username().is_empty() || url.password().is_some() {
                issues.push(
                    format!("{path}.url"),
                    "must not embed credentials; use `user` and `password = { env = ... }`",
                );
            }
            if url.path() != "/" || url.query().is_some() {
                issues.push(format!("{path}.url"), "must not contain a path or query");
            }
        }
    }
    let db = &ch.database;
    if db.is_empty()
        || db.len() > 206
        || !db.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        issues.push(format!("{path}.database"), "must be a plain identifier [A-Za-z0-9_]");
    }
    if ch.user.trim().is_empty() {
        issues.push(format!("{path}.user"), "must not be empty");
    }
    check_secret(issues, &format!("{path}.password"), ch.password.as_ref());
}

#[cfg(test)]
mod tests {
    use crate::config::Config;

    fn pipeline(id: &str, etl: &str, ch_db: &str, source_host: &str) -> String {
        format!(
            r#"
[[pipeline]]
id = "{id}"
etl_pipeline_id = "{etl}"
publication = "{id}_pub"
[pipeline.source]
host = "{source_host}"
port = 5432
database = "source_db"
user = "replicator"
password = {{ env = "SRC_PW" }}
[pipeline.state_store]
host = "state"
database = "etl_state"
user = "etl_state"
password = {{ env = "STATE_PW" }}
[pipeline.destination]
type = "clickhouse"
url = "http://ch:8123"
database = "{ch_db}"
user = "default"
"#
        )
    }

    fn worker() -> &'static str {
        "[worker]\nmax_active_executions = 4\n"
    }

    #[test]
    fn valid_config_loads() {
        let text = format!(
            "{}{}{}",
            worker(),
            pipeline("orders", "ro_orders", "d_orders", "src"),
            pipeline("customers", "ro_customers", "d_customers", "src")
        );
        let config = Config::from_toml_str(&text).unwrap();
        assert_eq!(config.pipelines.len(), 2);
        assert_eq!(config.worker.max_active_executions, 4);
        assert_eq!(config.worker.shutdown.stop_grace_period_ms, 45_000);
    }

    #[test]
    fn duplicate_ids_rejected() {
        let text = format!(
            "{}{}{}",
            worker(),
            pipeline("orders", "ro_a", "d_a", "src"),
            pipeline("orders", "ro_b", "d_b", "src")
        );
        let err = Config::from_toml_str(&text).unwrap_err();
        assert!(err.to_string().contains("duplicate pipeline id \"orders\""), "{err}");
    }

    #[test]
    fn slot_and_state_conflicts_rejected() {
        let text = format!(
            "{}{}{}",
            worker(),
            pipeline("a", "ro_same", "d_a", "src"),
            pipeline("b", "ro_same", "d_b", "SRC")
        );
        let err = Config::from_toml_str(&text).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("replication slot supabase_etl_apply_ro_same"), "{msg}");
        assert!(msg.contains("durable ETL state would be shared"), "{msg}");
    }

    #[test]
    fn overlapping_destinations_rejected() {
        let text = format!(
            "{}{}{}",
            worker(),
            pipeline("a", "ro_a", "same_db", "src"),
            pipeline("b", "ro_b", "same_db", "src")
        );
        let err = Config::from_toml_str(&text).unwrap_err();
        assert!(err.to_string().contains("isolated destination database"), "{err}");
    }

    #[test]
    fn malformed_settings_rejected_and_all_reported() {
        let text = r#"
[worker]
max_active_executions = 0
[worker.shutdown]
stop_grace_period_ms = 1000
abort_timeout_ms = 0

[[pipeline]]
id = "orders"
etl_pipeline_id = "ro_orders"
publication = ""
[pipeline.source]
host = ""
port = 0
database = "src"
user = "replicator"
password = "plain-text-password"
[pipeline.state_store]
host = "state"
database = "etl_state"
user = "etl_state"
password = { env = "lower_case" }
[pipeline.destination]
type = "clickhouse"
url = "http://admin:pw@ch:8123/path"
database = "bad-name"
user = "default"
"#;
        let err = Config::from_toml_str(text).unwrap_err();
        let msg = err.to_string();
        for needle in [
            "worker.max_active_executions",
            "worker.shutdown.abort_timeout_ms",
            "pipeline[orders].publication",
            "pipeline[orders].source.host",
            "pipeline[orders].source.port",
            "inline credentials are not allowed",
            "invalid environment variable name",
            "must not embed credentials",
            "must not contain a path",
            "pipeline[orders].destination.database",
            "ETL drain budget (30000 ms) must be lower",
        ] {
            assert!(msg.contains(needle), "missing {needle:?} in:\n{msg}");
        }
        assert!(!msg.contains("plain-text-password") && !msg.contains("admin:pw"), "{msg}");
    }

    #[test]
    fn parse_errors_are_reported() {
        let err = Config::from_toml_str("[worker]\nunknown = 1\n").unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
        let bad_id = format!("{}{}", worker(), pipeline("Bad Id", "ro_x", "d", "src"));
        let err = Config::from_toml_str(&bad_id).unwrap_err();
        assert!(err.to_string().contains("invalid pipeline id"), "{err}");
        let bad_etl = format!("{}{}", worker(), pipeline("x", "ro-x", "d", "src"));
        let err = Config::from_toml_str(&bad_etl).unwrap_err();
        assert!(err.to_string().contains("invalid ETL pipeline id"), "{err}");
    }
}
