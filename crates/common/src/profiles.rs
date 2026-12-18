use std::collections::BTreeMap;

use serde::Deserialize;

use crate::{
    ClickHouseDestination, ClickHouseEngine, DestinationConfig, EtlPipelineId, PipelineId,
    PipelineSpec, PostgresEndpoint, RuntimeOptions, SecretRef,
};

/// Named connection profiles. The controller and every worker load their own
/// copy; a stored definition records which location each name resolved to.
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

/// Immutable replication identity of a pipeline. Scopes are the canonical
/// locations the named profiles resolved to when the pipeline was created.
#[derive(Debug, Clone, PartialEq)]
pub struct PipelineDefinition {
    pub id: PipelineId,
    pub etl_pipeline_id: EtlPipelineId,
    pub publication: String,
    pub source_profile: String,
    pub source_scope: String,
    pub state_profile: String,
    pub state_scope: String,
    pub destination_profile: String,
    pub destination_scope: String,
    pub destination_namespace: String,
    pub options: RuntimeOptions,
}

/// Canonical (slot, ETL state, destination) scopes. They are administrative:
/// two different host names for one server are not detected.
pub fn scopes(spec: &PipelineSpec) -> (String, String, String) {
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

impl ProfilesConfig {
    /// Builds the executable spec without checking the recorded scopes.
    pub fn build(&self, d: &PipelineDefinition) -> Result<PipelineSpec, String> {
        let missing = |kind: &str, name: &str| format!("{kind} profile {name:?} is not configured");
        let source = self
            .source
            .get(&d.source_profile)
            .ok_or_else(|| missing("source", &d.source_profile))?;
        let state =
            self.state.get(&d.state_profile).ok_or_else(|| missing("state", &d.state_profile))?;
        let destination = self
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

    /// The executable spec for a stored definition; fails if a profile is
    /// missing or now points somewhere other than the recorded scope.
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

    pub fn secret_refs(&self) -> Vec<(String, &SecretRef)> {
        let mut refs = Vec::new();
        for (kind, profiles) in [("source", &self.source), ("state", &self.state)] {
            for (name, endpoint) in profiles {
                if let Some(r) = &endpoint.password {
                    refs.push((format!("profiles.{kind}.{name}"), r));
                }
            }
        }
        for (name, DestinationProfile::Clickhouse { password, .. }) in &self.destination {
            if let Some(r) = password {
                refs.push((format!("profiles.destination.{name}"), r));
            }
        }
        refs
    }

    pub fn validate(&self) -> Vec<crate::ConfigIssue> {
        let mut issues = Vec::new();
        for (kind, profiles) in [("source", &self.source), ("state", &self.state)] {
            for (name, endpoint) in profiles {
                let path = format!("profiles.{kind}.{name}");
                check_name(&mut issues, &path, name);
                issues.extend(crate::validate_endpoint(&path, endpoint));
            }
        }
        for (name, profile) in &self.destination {
            let path = format!("profiles.destination.{name}");
            check_name(&mut issues, &path, name);
            issues.extend(
                crate::validate_clickhouse(&path, &profile.clickhouse("namespace"))
                    .into_iter()
                    .filter(|i| !i.path.ends_with(".database")),
            );
        }
        issues
    }
}

fn check_name(issues: &mut Vec<crate::ConfigIssue>, path: &str, name: &str) {
    if !is_name(name) {
        issues.push(crate::ConfigIssue::new(
            path,
            "profile names must be 1-63 characters of [A-Za-z0-9_-]",
        ));
    }
}

/// 1-63 characters of `[A-Za-z0-9_-]`.
pub fn is_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
