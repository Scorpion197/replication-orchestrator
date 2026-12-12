use ro_common::{
    Config, ConfigIssue, DestinationConfig, EtlPipelineId, PipelineId, PipelineSpec,
    RuntimeOptions, WorkerSettings,
};
use ro_store::PipelineDefinition;
use serde::Deserialize;

use crate::config::{AppConfig, ProfilesConfig};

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
}

/// Turns profile names into connection settings. Credentials stay as
/// references and are resolved only when an execution starts.
#[derive(Debug, Clone)]
pub struct Profiles {
    profiles: ProfilesConfig,
    defaults: RuntimeOptions,
    worker: WorkerSettings,
}

impl Profiles {
    pub fn new(profiles: ProfilesConfig, defaults: RuntimeOptions, worker: WorkerSettings) -> Self {
        Self { profiles, defaults, worker }
    }

    pub fn from_config(config: &AppConfig) -> Self {
        Self::new(config.profiles.clone(), config.pipeline_defaults.clone(), config.worker.clone())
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
        let spec = self.build(&definition).map_err(|e| vec![ConfigIssue::new("<profiles>", e)])?;
        let prefix = format!("pipeline[{}].", definition.id);
        Config { worker: self.worker.clone(), pipelines: vec![spec.clone()] }.validate().map_err(
            |err| {
                err.issues
                    .into_iter()
                    .map(|i| {
                        let path = i.path.strip_prefix(&prefix).unwrap_or(&i.path);
                        ConfigIssue::new(api_path(path), i.message)
                    })
                    .collect::<Vec<_>>()
            },
        )?;
        let (source, state, destination) = scopes(&spec);
        definition.source_scope = source;
        definition.state_scope = state;
        definition.destination_scope = destination;
        Ok(definition)
    }

    /// The executable spec for a stored definition; fails if a profile was
    /// removed or now points somewhere other than the recorded scope.
    pub fn spec_for(&self, definition: &PipelineDefinition) -> Result<PipelineSpec, String> {
        let spec = self.build(definition)?;
        let (source, state, destination) = scopes(&spec);
        for (profile, recorded, current) in [
            (&definition.source_profile, &definition.source_scope, source),
            (&definition.state_profile, &definition.state_scope, state),
            (&definition.destination_profile, &definition.destination_scope, destination),
        ] {
            if *recorded != current {
                return Err(format!(
                    "profile {profile:?} now resolves to {current} but the pipeline was created \
                     against {recorded}; restore the profile or create a new pipeline"
                ));
            }
        }
        Ok(spec)
    }

    fn build(&self, d: &PipelineDefinition) -> Result<PipelineSpec, String> {
        let missing = |kind: &str, name: &str| format!("{kind} profile {name:?} is not configured");
        let source = self
            .profiles
            .source
            .get(&d.source_profile)
            .ok_or_else(|| missing("source", &d.source_profile))?;
        let state = self
            .profiles
            .state
            .get(&d.state_profile)
            .ok_or_else(|| missing("state", &d.state_profile))?;
        let destination = self
            .profiles
            .destination
            .get(&d.destination_profile)
            .ok_or_else(|| missing("destination", &d.destination_profile))?;
        Ok(PipelineSpec {
            id: d.id.clone(),
            etl_pipeline_id: d.etl_pipeline_id.clone(),
            publication: d.publication.clone(),
            source: source.clone(),
            state_store: state.clone(),
            destination: DestinationConfig::Clickhouse(
                destination.clickhouse(&d.destination_namespace),
            ),
            options: d.options.clone(),
        })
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

/// Canonical (slot, ETL state, destination) scopes used for catalog uniqueness.
/// They are administrative: two different host names for one server are not detected.
fn scopes(spec: &PipelineSpec) -> (String, String, String) {
    let DestinationConfig::Clickhouse(ch) = &spec.destination;
    let destination = match url::Url::parse(&ch.url) {
        Ok(url) => format!(
            "{}://{}:{}",
            url.scheme(),
            url.host_str().unwrap_or_default().to_ascii_lowercase(),
            url.port_or_known_default().unwrap_or_default()
        ),
        Err(_) => ch.url.clone(),
    };
    (spec.source.cluster_key(), spec.state_store.database_key(), destination)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::config::DestinationProfile;
    use ro_common::{PostgresEndpoint, SecretRef};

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
        Profiles::new(config, defaults, WorkerSettings::default())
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
