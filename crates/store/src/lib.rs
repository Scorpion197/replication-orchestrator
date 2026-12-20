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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssignmentOrigin {
    Manual,
    Automatic,
}

impl AssignmentOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Automatic => "automatic",
        }
    }
}

/// Static binding of a pipeline to one configured worker. Immutable once set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub worker_id: String,
    /// Correlates commands with this binding; not a fencing token.
    pub assignment_id: String,
    pub assigned_at: DateTime<Utc>,
    pub origin: AssignmentOrigin,
}

/// Declared replication resources. Set once; a planning upper bound, not an
/// observed slot count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Resources {
    pub source_cluster_id: String,
    pub slot_demand: u32,
    /// How the demand was derived, e.g. "1 apply + 2 table-sync (declared tables)".
    pub basis: String,
}

/// Source quota held by a binding for its whole life.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceReservation {
    pub source_cluster_id: String,
    pub slot_demand: u32,
    pub reserved_at: DateTime<Utc>,
}

/// One admitted, possibly in-flight execution on the bound worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionReservation {
    pub worker_id: String,
    pub incarnation: String,
    pub generation: u64,
    /// placement, admission or migrated.
    pub origin: String,
    pub reserved_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuePosition {
    pub seq: u64,
    pub queued_at: DateTime<Utc>,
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
    pub resources: Option<Resources>,
    pub source_reservation: Option<SourceReservation>,
    pub execution_reservation: Option<ExecutionReservation>,
    /// Decision metadata of an automatic placement.
    pub placement: Option<serde_json::Value>,
    pub queue: Option<QueuePosition>,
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

/// Budgets as configured, synchronized into the store at controller startup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Budgets {
    pub revision: String,
    pub sources: std::collections::BTreeMap<String, u32>,
    pub workers: std::collections::BTreeMap<String, u32>,
}

/// An automatic initial placement: binding, source quota and execution unit
/// in one transaction.
#[derive(Debug, Clone, PartialEq)]
pub struct Placement {
    pub pipeline_id: PipelineId,
    pub expected_generation: u64,
    pub worker_id: String,
    pub assignment_id: String,
    pub incarnation: String,
    /// The worker's freshly reported limit; the configured one is in the store.
    pub reported_limit: u32,
    pub decision: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum AllocationRejection {
    /// Intent, binding, block or declaration changed since the decision.
    Stale {
        message: String,
    },
    NotAuthorized,
    NotConfigured {
        message: String,
    },
    NoWorkerCapacity {
        reserved: u32,
        limit: u32,
    },
    NoSourceQuota {
        source_cluster_id: String,
        reserved: u32,
        budget: u32,
        required: u32,
    },
}

impl fmt::Display for AllocationRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale { message } | Self::NotConfigured { message } => f.write_str(message),
            Self::NotAuthorized => f.write_str("the target incarnation is not authorized"),
            Self::NoWorkerCapacity { reserved, limit } => {
                write!(f, "worker has {reserved} of {limit} execution units reserved")
            }
            Self::NoSourceQuota { source_cluster_id, reserved, budget, required } => write!(
                f,
                "source {source_cluster_id} has {reserved} of {budget} slot units reserved; \
                 {required} more required"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum PlaceOutcome {
    Placed(Box<PipelineRecord>),
    Rejected(AllocationRejection),
}

/// Execution admission of an already-bound pipeline on its own worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub worker_id: String,
    pub incarnation: String,
    pub generation: u64,
    pub reported_limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmitOutcome {
    Reserved,
    /// The binding already holds its one unit (now tied to this generation).
    AlreadyReserved,
    Rejected(AllocationRejection),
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
    MissingResources,
    Allocation(AllocationRejection),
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
            Self::MissingResources => f.write_str(
                "the pipeline has no resource declaration; declare its slot demand first",
            ),
            Self::Allocation(r) => r.fmt(f),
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
    #[error("resource declaration rejected: {0}")]
    ResourcesRejected(String),
    #[error("orchestration store unavailable: {0}")]
    Unavailable(String),
    #[error("orchestration store error: {0}")]
    Internal(String),
}

/// Durable catalog and intent. Every mutation is a single atomic statement;
/// Ok means it committed.
pub trait Catalog: Clone + Send + Sync + fmt::Debug + 'static {
    /// An identical replay (same definition and resources) returns `Existing`.
    fn create(
        &self,
        definition: PipelineDefinition,
        resources: Option<Resources>,
    ) -> impl Future<Output = Result<Created, StoreError>> + Send;

    fn get(
        &self,
        id: &PipelineId,
    ) -> impl Future<Output = Result<PipelineRecord, StoreError>> + Send;

    /// Ordered by id.
    fn list(&self) -> impl Future<Output = Result<Vec<PipelineRecord>, StoreError>> + Send;

    /// Bumps the generation only when the desired state actually changes. A new
    /// running intent takes a new queue position; a replay keeps it.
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

    /// Manual binding of a stopped, unbound, declared pipeline, with its
    /// source quota. Replaying the same binding is a no-op; any other change
    /// is rejected.
    fn assign(
        &self,
        id: &PipelineId,
        worker_id: &str,
        assignment_id: &str,
    ) -> impl Future<Output = Result<IntentChange, StoreError>> + Send;

    /// Records the command about to be sent. Conditional on it still matching
    /// the current intent, binding and authorized incarnation, and for a start
    /// on a matching execution reservation; `false` means stale and nothing
    /// may be sent.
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

    /// Declares resources of an undeclared pipeline once. A bound pipeline gets
    /// its source reservation now, even beyond budget: it is an existing
    /// commitment, surfaced as over-budget rather than refused.
    fn declare_resources(
        &self,
        id: &PipelineId,
        resources: &Resources,
    ) -> impl Future<Output = Result<IntentChange, StoreError>> + Send;

    /// Makes the stored budgets match the configuration.
    fn sync_budgets(
        &self,
        budgets: &Budgets,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    fn budgets(&self) -> impl Future<Output = Result<Budgets, StoreError>> + Send;

    /// Automatic initial placement. Locks the source budget, then the worker
    /// budget, then the pipeline, rechecks everything and commits binding,
    /// source reservation and execution reservation together.
    fn place(
        &self,
        placement: &Placement,
    ) -> impl Future<Output = Result<PlaceOutcome, StoreError>> + Send;

    /// Reserves the one execution unit of a bound pipeline on its worker.
    fn admit(
        &self,
        admission: &Admission,
    ) -> impl Future<Output = Result<AdmitOutcome, StoreError>> + Send;

    /// Releases the execution unit if `generation` is still current and either
    /// desired stopped or durably blocked at it. Returns whether it released.
    fn release_execution(
        &self,
        id: &PipelineId,
        generation: u64,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    fn ping(&self) -> impl Future<Output = Result<(), StoreError>> + Send;
}
