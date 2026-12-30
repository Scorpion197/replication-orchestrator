use std::{net::SocketAddr, path::Path};

use ro_common::{Config, ConfigError, ConfigIssue, ProfilesConfig, WorkerSettings};
use serde::Deserialize;

/// Configuration of a worker in managed mode (`ro-worker serve`). It names
/// no pipelines: those arrive as commands from the controller.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedConfig {
    pub agent: AgentConfig,
    #[serde(default)]
    pub worker: WorkerSettings,
    #[serde(default)]
    pub profiles: ProfilesConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    /// Stable logical name; must match the controller's roster entry.
    pub id: String,
    pub listen: SocketAddr,
    /// Internal Prometheus endpoint (`GET /metrics`); off when absent.
    #[serde(default)]
    pub metrics_listen: Option<SocketAddr>,
    #[serde(default = "default_max_pipelines")]
    pub max_pipelines: usize,
    /// Retirement tombstones kept for this process's whole life. When full,
    /// new retirements are refused until the worker restarts.
    #[serde(default = "default_max_retired")]
    pub max_retired_assignments: usize,
}

fn default_max_pipelines() -> usize {
    256
}

fn default_max_retired() -> usize {
    1024
}

/// Worker ids: 1-63 characters of `[a-z0-9_-]`, starting with a letter or digit.
pub fn valid_worker_id(id: &str) -> bool {
    id.len() <= 63
        && id.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

impl ManagedConfig {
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
        if !valid_worker_id(&self.agent.id) {
            issues.push(ConfigIssue::new(
                "agent.id",
                "must be 1-63 characters of [a-z0-9_-], starting with a letter or digit",
            ));
        }
        if !(1..=4096).contains(&self.agent.max_pipelines) {
            issues.push(ConfigIssue::new("agent.max_pipelines", "must be between 1 and 4096"));
        }
        if !(1..=65_536).contains(&self.agent.max_retired_assignments) {
            issues.push(ConfigIssue::new(
                "agent.max_retired_assignments",
                "must be between 1 and 65536",
            ));
        }
        issues.extend(self.profiles.validate());
        if issues.is_empty() { Ok(()) } else { Err(ConfigError::new(issues)) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_validates() {
        let ok = ManagedConfig::from_toml_str(
            "[agent]\nid = \"worker-a\"\nlisten = \"127.0.0.1:50061\"\n",
        )
        .unwrap();
        assert_eq!(ok.agent.max_pipelines, 256);
        let err = ManagedConfig::from_toml_str(
            "[agent]\nid = \"Worker A\"\nlisten = \"127.0.0.1:1\"\nmax_pipelines = 0\n",
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("agent.id") && err.contains("agent.max_pipelines"), "{err}");
    }
}
