use std::{path::Path, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    id::{EtlPipelineId, PipelineId},
    secret::SecretRef,
    validate::{ConfigError, ConfigIssue},
};

pub const DEFAULT_MAX_ACTIVE_EXECUTIONS: usize = 8;
pub const DEFAULT_STOP_GRACE_PERIOD_MS: u64 = 45_000;
pub const DEFAULT_ABORT_TIMEOUT_MS: u64 = 5_000;
pub const ETL_DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub worker: WorkerSettings,
    #[serde(default, rename = "pipeline")]
    pub pipelines: Vec<PipelineSpec>,
}

impl Config {
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let config: Config = toml::from_str(text).map_err(|err| {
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
        crate::validate::validate(self)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerSettings {
    #[serde(default = "default_max_active")]
    pub max_active_executions: usize,
    #[serde(default)]
    pub shutdown: ShutdownPolicy,
}

impl Default for WorkerSettings {
    fn default() -> Self {
        Self { max_active_executions: default_max_active(), shutdown: ShutdownPolicy::default() }
    }
}

fn default_max_active() -> usize {
    DEFAULT_MAX_ACTIVE_EXECUTIONS
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShutdownPolicy {
    #[serde(default = "default_stop_grace")]
    pub stop_grace_period_ms: u64,
    #[serde(default = "default_abort_timeout")]
    pub abort_timeout_ms: u64,
}

impl ShutdownPolicy {
    pub fn stop_grace_period(&self) -> Duration {
        Duration::from_millis(self.stop_grace_period_ms)
    }

    pub fn abort_timeout(&self) -> Duration {
        Duration::from_millis(self.abort_timeout_ms)
    }

    pub fn worker_shutdown_bound(&self) -> Duration {
        self.stop_grace_period() + self.abort_timeout() + Duration::from_secs(1)
    }
}

impl Default for ShutdownPolicy {
    fn default() -> Self {
        Self {
            stop_grace_period_ms: default_stop_grace(),
            abort_timeout_ms: default_abort_timeout(),
        }
    }
}

fn default_stop_grace() -> u64 {
    DEFAULT_STOP_GRACE_PERIOD_MS
}

fn default_abort_timeout() -> u64 {
    DEFAULT_ABORT_TIMEOUT_MS
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineSpec {
    pub id: PipelineId,
    pub etl_pipeline_id: EtlPipelineId,
    pub publication: String,
    pub source: PostgresEndpoint,
    pub state_store: PostgresEndpoint,
    pub destination: DestinationConfig,
    #[serde(default)]
    pub options: RuntimeOptions,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresEndpoint {
    pub host: String,
    #[serde(default = "default_pg_port")]
    pub port: u16,
    pub database: String,
    pub user: String,
    #[serde(default)]
    pub password: Option<SecretRef>,
}

fn default_pg_port() -> u16 {
    5432
}

impl PostgresEndpoint {
    pub fn cluster_key(&self) -> String {
        format!("{}:{}", self.host.to_ascii_lowercase(), self.port)
    }

    pub fn database_key(&self) -> String {
        format!("{}/{}", self.cluster_key(), self.database)
    }

    pub fn describe(&self) -> String {
        format!("postgres://{}@{}/{}", self.user, self.cluster_key(), self.database)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DestinationConfig {
    Clickhouse(ClickHouseDestination),
}

impl DestinationConfig {
    pub fn target_key(&self) -> String {
        match self {
            Self::Clickhouse(ch) => ch.target_key(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseDestination {
    pub url: String,
    pub database: String,
    pub user: String,
    #[serde(default)]
    pub password: Option<SecretRef>,
    #[serde(default)]
    pub engine: ClickHouseEngine,
}

impl ClickHouseDestination {
    pub fn target_key(&self) -> String {
        match url::Url::parse(&self.url) {
            Ok(url) => format!(
                "{}://{}:{}/{}",
                url.scheme(),
                url.host_str().unwrap_or_default().to_ascii_lowercase(),
                url.port_or_known_default().unwrap_or_default(),
                self.database
            ),
            Err(_) => format!("{}/{}", self.url, self.database),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseEngine {
    #[default]
    ReplacingMergeTree,
    MergeTree,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_table_sync_workers: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_copy_connections_per_table: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_max_fill_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shutdown_drain_timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_error_retry_delay_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_error_retry_max_attempts: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_backpressure: Option<MemoryBackpressure>,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryBackpressure {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activate_threshold: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_threshold: Option<f32>,
}

fn default_true() -> bool {
    true
}

pub const ETL_DEFAULT_BACKPRESSURE_THRESHOLDS: (f32, f32) = (0.85, 0.75);

impl MemoryBackpressure {
    pub fn effective_thresholds(&self) -> Option<(f32, f32)> {
        self.enabled.then(|| {
            let (activate, resume) = ETL_DEFAULT_BACKPRESSURE_THRESHOLDS;
            (self.activate_threshold.unwrap_or(activate), self.resume_threshold.unwrap_or(resume))
        })
    }
}

impl RuntimeOptions {
    pub fn effective_shutdown_drain_timeout_ms(&self) -> u64 {
        self.shutdown_drain_timeout_ms.unwrap_or(ETL_DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS)
    }
}
