use ro_common::{
    Config, ConfigIssue, EtlPipelineId, PipelineDefinition, PipelineId, PipelineSpec,
    ProfilesConfig, RuntimeOptions, WorkerSettings, profiles::scopes,
};
use serde::Deserialize;

use crate::config::AppConfig;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePipeline {
    pub id: String,
    pub etl_identity: String,
    pub source_profile: String,
    pub publication: String,
    pub destination_profile: String,
    pub destination_namespace: String,
    pub state_profile: String,
    #[serde(default)]
    pub options: Option<RuntimeOptions>,
    /// Declared logical slot units. Exactly one of `slot_demand` and `tables`.
    #[serde(default)]
    pub slot_demand: Option<u32>,
    /// Tables in the publication: demand is one apply slot plus the table-sync
    /// slots that can exist at once.
    #[serde(default)]
    pub tables: Option<u32>,
    /// Optional check: must match the cluster the source profile maps to.
    #[serde(default)]
    pub source_cluster_id: Option<String>,
}

/// Validates new definitions against the controller's copy of the profiles.
/// Workers resolve the same names against their own copies when they execute.
#[derive(Debug, Clone)]
pub struct Profiles {
    profiles: ProfilesConfig,
    defaults: RuntimeOptions,
}

impl Profiles {
    pub fn new(profiles: ProfilesConfig, defaults: RuntimeOptions) -> Self {
        Self { profiles, defaults }
    }

    pub fn from_config(config: &AppConfig) -> Self {
        Self::new(config.profiles.clone(), config.pipeline_defaults.clone())
    }

    pub fn define(&self, request: CreatePipeline) -> Result<PipelineDefinition, Vec<ConfigIssue>> {
        let mut issues = Vec::new();
        let id = PipelineId::new(request.id)
            .map_err(|e| issues.push(ConfigIssue::new("id", e.to_string())))
            .ok();
        let etl_pipeline_id = EtlPipelineId::new(request.etl_identity)
            .map_err(|e| issues.push(ConfigIssue::new("etl_identity", e.to_string())))
            .ok();
        for (field, name, known) in [
            (
                "source_profile",
                &request.source_profile,
                self.profiles.source.contains_key(&request.source_profile),
            ),
            (
                "state_profile",
                &request.state_profile,
                self.profiles.state.contains_key(&request.state_profile),
            ),
            (
                "destination_profile",
                &request.destination_profile,
                self.profiles.destination.contains_key(&request.destination_profile),
            ),
        ] {
            if !known {
                issues.push(ConfigIssue::new(field, format!("unknown profile {name:?}")));
            }
        }
        let (Some(id), Some(etl_pipeline_id)) = (id, etl_pipeline_id) else {
            return Err(issues);
        };
        if !issues.is_empty() {
            return Err(issues);
        }
        let mut definition = PipelineDefinition {
            id,
            etl_pipeline_id,
            publication: request.publication,
            source_profile: request.source_profile,
            source_scope: String::new(),
            state_profile: request.state_profile,
            state_scope: String::new(),
            destination_profile: request.destination_profile,
            destination_scope: String::new(),
            destination_namespace: request.destination_namespace,
            options: request.options.unwrap_or_else(|| self.defaults.clone()),
        };
        let spec = self
            .profiles
            .build(&definition)
            .map_err(|e| vec![ConfigIssue::new("<profiles>", e)])?;
        let prefix = format!("pipeline[{}].", definition.id);
        Config { worker: WorkerSettings::default(), pipelines: vec![spec.clone()] }
            .validate()
            .map_err(|err| {
                err.issues
                    .into_iter()
                    .map(|i| {
                        let path = i.path.strip_prefix(&prefix).unwrap_or(&i.path);
                        ConfigIssue::new(api_path(path), i.message)
                    })
                    .collect::<Vec<_>>()
            })?;
        let (source, state, destination) = scopes(&spec);
        definition.source_scope = source;
        definition.state_scope = state;
        definition.destination_scope = destination;
        Ok(definition)
    }

    /// The executable spec for a stored definition, resolved against the
    /// controller's profiles; fails if a profile is missing or moved.
    pub fn spec_for(&self, definition: &PipelineDefinition) -> Result<PipelineSpec, String> {
        self.profiles.spec_for(definition)
    }
}

fn api_path(path: &str) -> String {
    if path == "destination.database" {
        return "destination_namespace".to_owned();
    }
    for (prefix, field) in [
        ("source.", "source_profile"),
        ("state_store.", "state_profile"),
        ("destination.", "destination_profile"),
    ] {
        if let Some(rest) = path.strip_prefix(prefix) {
            return format!("{field}.{rest}");
        }
    }
    path.to_owned()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use ro_common::{DestinationProfile, PostgresEndpoint, SecretRef};

    pub fn profiles() -> Profiles {
        let pg = |port, db: &str, user: &str, env: &str| PostgresEndpoint {
            host: "localhost".into(),
            port,
            database: db.into(),
            user: user.into(),
            password: Some(SecretRef::env(env)),
        };
        let mut config = ProfilesConfig::default();
        config.source.insert("source-local".into(), pg(5440, "source_db", "replicator", "SRC_PW"));
        config.state.insert("etl-state-local".into(), pg(5441, "etl_state", "etl_state", "ST_PW"));
        config.destination.insert(
            "clickhouse-local".into(),
            DestinationProfile::Clickhouse {
                url: "http://localhost:8124".into(),
                user: "orchestrator".into(),
                password: Some(SecretRef::env("CH_PW")),
                engine: Default::default(),
            },
        );
        let defaults =
            RuntimeOptions { shutdown_drain_timeout_ms: Some(1_000), ..Default::default() };
        Profiles::new(config, defaults)
    }

    pub fn request(id: &str) -> CreatePipeline {
        CreatePipeline {
            id: id.into(),
            etl_identity: format!("ro_{}", id.replace('-', "_")),
            source_profile: "source-local".into(),
            publication: format!("{id}_pub"),
            destination_profile: "clickhouse-local".into(),
            destination_namespace: format!("demo_{}", id.replace('-', "_")),
            state_profile: "etl-state-local".into(),
            options: None,
            slot_demand: Some(2),
            tables: None,
            source_cluster_id: None,
        }
    }

    #[test]
    fn defines_scopes_and_defaults() {
        let d = profiles().define(request("orders")).unwrap();
        assert_eq!(d.source_scope, "localhost:5440");
        assert_eq!(d.state_scope, "localhost:5441/etl_state");
        assert_eq!(d.destination_scope, "http://localhost:8124");
        assert_eq!(d.options.shutdown_drain_timeout_ms, Some(1_000));
        assert!(profiles().spec_for(&d).is_ok());
    }

    #[test]
    fn reports_every_issue_without_secrets() {
        let mut bad = request("orders");
        bad.id = "Bad Id".into();
        bad.etl_identity = "users-01".into();
        bad.source_profile = "nope".into();
        let issues = profiles().define(bad).unwrap_err();
        let paths: Vec<_> = issues.iter().map(|i| i.path.as_str()).collect();
        assert_eq!(paths, ["id", "etl_identity", "source_profile"]);

        let mut bad = request("orders");
        bad.publication = String::new();
        bad.destination_namespace = "bad-name".into();
        let issues = profiles().define(bad).unwrap_err();
        let paths: Vec<_> = issues.iter().map(|i| i.path.as_str()).collect();
        assert_eq!(paths, ["publication", "destination_namespace"]);
    }

    #[test]
    fn changed_profile_blocks_execution() {
        let d = profiles().define(request("orders")).unwrap();
        let mut moved = d.clone();
        moved.source_scope = "elsewhere:5432".into();
        assert!(profiles().spec_for(&moved).unwrap_err().contains("now resolves to"));
        moved.source_profile = "gone".into();
        assert!(profiles().spec_for(&moved).unwrap_err().contains("not configured"));
    }
}
