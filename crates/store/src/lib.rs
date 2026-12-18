use std::{fmt, future::Future};

use chrono::{DateTime, Utc};
pub use ro_common::PipelineDefinition;
use ro_common::PipelineId;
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

    pub fn parse(value: &str) -> Option<Self> {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureMarker {
    pub generation: u64,
    pub run: String,
    pub kind: String,
    pub message: String,
    pub cleanup_confirmed: bool,
    pub at: DateTime<Utc>,
}

/// Static binding of a pipeline to one configured worker. Immutable once set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub worker_id: String,
    /// Correlates commands with this binding; not a fencing token.
    pub assignment_id: String,
    pub assigned_at: DateTime<Utc>,
}

/// The latest command that may have been sent for a pipeline. Recorded before
/// sending: it proves a command may have escaped, not that it arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dispatch {
    pub worker_id: String,
    pub incarnation: String,
    pub generation: u64,
    pub intent: DesiredState,
    pub command_id: String,
    pub dispatched_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PipelineRecord {
    pub definition: PipelineDefinition,
    pub desired: DesiredState,
    pub generation: u64,
    pub failure: Option<FailureMarker>,
    pub assignment: Option<Assignment>,
    pub dispatch: Option<Dispatch>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// The worker process identity authorized to receive commands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRecord {
    pub id: String,
    pub authorized_incarnation: String,
    pub authorized_at: DateTime<Utc>,
    pub previous_incarnation: Option<String>,
    pub recovery_reason: Option<String>,
    pub recovered_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovery {
    pub worker_id: String,
    pub expected_incarnation: String,
    pub replacement_incarnation: String,
    pub reason: String,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignRejection {
    AssignedElsewhere { worker_id: String },
    NotStopped,
}

impl fmt::Display for AssignRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AssignedElsewhere { worker_id } => write!(
                f,
                "the pipeline is already bound to worker {worker_id}; bindings are immutable"
            ),
            Self::NotStopped => f.write_str(
                "only a pipeline with desired state stopped can be bound; stop it first",
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryRejection {
    NeverAuthorized,
    StaleExpected { current: String },
}

impl fmt::Display for RecoveryRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NeverAuthorized => f.write_str("the worker has no authorized incarnation yet"),
            Self::StaleExpected { current } => {
                write!(f, "expected incarnation is stale; the authorized incarnation is {current}")
            }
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
    #[error("assignment rejected: {0}")]
    AssignRejected(AssignRejection),
    #[error("recovery rejected: {0}")]
    RecoveryRejected(RecoveryRejection),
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

    /// Binds a stopped, unbound pipeline to a worker. Replaying the same
    /// binding is a no-op; any other change is rejected.
    fn assign(
        &self,
        id: &PipelineId,
        worker_id: &str,
        assignment_id: &str,
    ) -> impl Future<Output = Result<IntentChange, StoreError>> + Send;

    /// Records the command about to be sent. Conditional on it still matching
    /// the current intent, binding and authorized incarnation; `false` means
    /// stale and nothing may be sent.
    fn record_dispatch(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        dispatch: &Dispatch,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    fn workers(&self) -> impl Future<Output = Result<Vec<WorkerRecord>, StoreError>> + Send;

    /// First authorization only: returns the existing record unchanged if
    /// the worker was already authorized.
    fn authorize_worker(
        &self,
        worker_id: &str,
        incarnation: &str,
    ) -> impl Future<Output = Result<WorkerRecord, StoreError>> + Send;

    /// Replaces the authorized incarnation if it is still the expected one.
    /// Returns whether it changed; an identical replay is a no-op.
    fn recover_worker(
        &self,
        recovery: &Recovery,
    ) -> impl Future<Output = Result<(WorkerRecord, bool), StoreError>> + Send;

    fn ping(&self) -> impl Future<Output = Result<(), StoreError>> + Send;
}
