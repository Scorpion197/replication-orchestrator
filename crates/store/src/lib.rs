use std::{fmt, future::Future};

use chrono::{DateTime, Utc};
use ro_common::{EtlPipelineId, PipelineId, RuntimeOptions};
use serde::{Deserialize, Serialize};

#[cfg(feature = "mem")]
pub mod mem;
mod pg;

pub use pg::{PgStore, StoreSettings};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredState {
    Running,
    Stopped,
}

impl DesiredState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "running" => Some(Self::Running),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

impl fmt::Display for DesiredState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureMarker {
    pub generation: u64,
    pub run: String,
    pub kind: String,
    pub message: String,
    pub cleanup_confirmed: bool,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PipelineRecord {
    pub definition: PipelineDefinition,
    pub desired: DesiredState,
    pub generation: u64,
    pub failure: Option<FailureMarker>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl PipelineRecord {
    pub fn id(&self) -> &PipelineId {
        &self.definition.id
    }

    /// The current generation has a durable terminal failure.
    pub fn is_blocked(&self) -> bool {
        self.desired == DesiredState::Running
            && self.failure.as_ref().is_some_and(|f| f.generation == self.generation)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Created {
    New(PipelineRecord),
    Existing(PipelineRecord),
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntentChange {
    pub record: PipelineRecord,
    pub changed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityConflict {
    Id,
    SlotNamespace,
    StateNamespace,
    DestinationTarget,
}

impl fmt::Display for IdentityConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Id => "a different pipeline with this id already exists",
            Self::SlotNamespace => {
                "another pipeline already uses this ETL identity on the same source cluster"
            }
            Self::StateNamespace => {
                "another pipeline already uses this ETL identity in the same ETL state store"
            }
            Self::DestinationTarget => {
                "another pipeline already writes to this destination namespace"
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryRejection {
    NotDesiredRunning,
    StaleGeneration { current: u64 },
    NotBlocked,
}

impl fmt::Display for RetryRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotDesiredRunning => f.write_str("desired state is not running"),
            Self::StaleGeneration { current } => {
                write!(f, "expected generation is stale; current generation is {current}")
            }
            Self::NotBlocked => f.write_str("current generation has no recorded terminal failure"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("pipeline {0} not found")]
    NotFound(PipelineId),
    #[error("identity conflict: {0}")]
    Conflict(IdentityConflict),
    #[error("retry rejected: {0}")]
    RetryRejected(RetryRejection),
    #[error("orchestration store unavailable: {0}")]
    Unavailable(String),
    #[error("orchestration store error: {0}")]
    Internal(String),
}

/// Durable catalog and intent. Every mutation is a single atomic statement;
/// Ok means it committed.
pub trait Catalog: Clone + Send + Sync + fmt::Debug + 'static {
    fn create(
        &self,
        definition: PipelineDefinition,
    ) -> impl Future<Output = Result<Created, StoreError>> + Send;

    fn get(
        &self,
        id: &PipelineId,
    ) -> impl Future<Output = Result<PipelineRecord, StoreError>> + Send;

    /// Ordered by id.
    fn list(&self) -> impl Future<Output = Result<Vec<PipelineRecord>, StoreError>> + Send;

    /// Bumps the generation only when the desired state actually changes.
    fn set_desired(
        &self,
        id: &PipelineId,
        desired: DesiredState,
    ) -> impl Future<Output = Result<IntentChange, StoreError>> + Send;

    /// Accepted only for the blocked current generation; at most once per generation.
    fn retry(
        &self,
        id: &PipelineId,
        expected_generation: u64,
    ) -> impl Future<Output = Result<PipelineRecord, StoreError>> + Send;

    /// Conditional on the marker's generation still being the current Running
    /// intent. Returns whether the marker is durable for that generation.
    fn record_failure(
        &self,
        id: &PipelineId,
        marker: &FailureMarker,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    fn ping(&self) -> impl Future<Output = Result<(), StoreError>> + Send;
}
