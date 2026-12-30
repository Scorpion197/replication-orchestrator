use std::{fmt, future::Future};

use chrono::{DateTime, Utc};
pub use ro_common::PipelineDefinition;
use ro_common::PipelineId;
use serde::{Deserialize, Serialize};

mod coordination;
pub mod diag;
mod handover;
#[cfg(feature = "mem")]
pub mod mem;
mod pg;

pub use coordination::*;
pub use handover::*;

pub use pg::{PgStore, StoreSettings, transaction_retries};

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
    /// Created by a handover cutover.
    Handover,
}

impl AssignmentOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Automatic => "automatic",
            Self::Handover => "handover",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "automatic" => Self::Automatic,
            "handover" => Self::Handover,
            _ => Self::Manual,
        }
    }
}

/// The current binding of a pipeline to one worker. Changed only by a
/// handover cutover, which retires it and creates a new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub worker_id: String,
    /// Correlates commands with this binding; never reused. Not a fencing token.
    pub assignment_id: String,
    /// Placement revision: 1 for the first binding, +1 per cutover.
    pub generation: u64,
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
    /// Active handover, if any: its target hold counts against the target.
    pub handover: Option<ActiveHandover>,
    /// Set by a handover from the moment retirement may have been sent (or
    /// the origin was frozen for recovery): no dispatch or admission at all.
    pub dispatch_frozen_by: Option<String>,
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
    /// Controller-side maintenance (drain): no new placement or admission.
    pub maintenance: bool,
    pub maintenance_since: Option<DateTime<Utc>>,
    pub maintenance_reason: Option<String>,
    /// Sticky: another incarnation answered for this worker. No commands,
    /// placement or admission until an explicit recovery clears it.
    pub blocked_incarnation: Option<String>,
    pub blocked_at: Option<DateTime<Utc>>,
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
    /// Configuration revision the decision was computed with.
    pub config_revision: String,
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
    /// The worker is under controller-side maintenance (draining).
    Maintenance,
}

impl fmt::Display for AllocationRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale { message } | Self::NotConfigured { message } => f.write_str(message),
            Self::NotAuthorized => f.write_str("the target incarnation is not authorized"),
            Self::Maintenance => f.write_str("the worker is under maintenance (draining)"),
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
    pub config_revision: String,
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
    #[error("handover {0} not found")]
    HandoverNotFound(String),
    #[error("handover rejected: {0}")]
    HandoverRejected(HandoverRejection),
    #[error("intent rejected: expected generation {expected}, current generation is {current}")]
    StaleIntent { expected: u64, current: u64 },
    #[error("the idempotency key was already used with a different request")]
    IdempotencyConflict,
    #[error("command conflict: {0}")]
    CommandConflict(String),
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
    /// intent of the same assignment. Returns whether the marker is durable
    /// for that generation.
    fn record_failure(
        &self,
        id: &PipelineId,
        assignment_id: &str,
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

    /// Releases the execution unit if `generation` is still current under the
    /// same assignment, no handover froze it, and it is desired stopped or
    /// durably blocked. Returns whether it released.
    fn release_execution(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        generation: u64,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Commits a handover request, or returns the one with the same request
    /// id (`false`). At most one active handover per pipeline.
    fn request_handover(
        &self,
        request: &HandoverRequest,
    ) -> impl Future<Output = Result<(HandoverRecord, bool), StoreError>> + Send;

    fn handover(&self, id: &str)
    -> impl Future<Output = Result<HandoverRecord, StoreError>> + Send;

    /// Newest first.
    fn handovers(
        &self,
        active_only: bool,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<HandoverRecord>, StoreError>> + Send;

    fn handover_events(
        &self,
        id: &str,
    ) -> impl Future<Output = Result<Vec<HandoverEvent>, StoreError>> + Send;

    /// Reserves one non-executing unit on the target. Locks the target's
    /// budget row, then the pipeline, then the handover.
    fn reserve_target(
        &self,
        reservation: &TargetReservation,
    ) -> impl Future<Output = Result<HandoverRecord, StoreError>> + Send;

    /// Phase transitions that change no assignment (see [`Advance`]).
    fn advance_handover(
        &self,
        id: &str,
        revision: Option<u64>,
        step: &Advance,
    ) -> impl Future<Output = Result<HandoverRecord, StoreError>> + Send;

    /// Retires the origin assignment and creates the next one on the target,
    /// converting the hold into the execution unit, in one transaction.
    fn cutover(
        &self,
        cutover: &Cutover,
    ) -> impl Future<Output = Result<HandoverRecord, StoreError>> + Send;

    /// Records the latest reason a handover cannot advance; no-op if unchanged.
    fn set_handover_blocker(
        &self,
        id: &str,
        blocker: Option<(&str, &str)>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Retired assignments of a pipeline, oldest first.
    fn assignment_history(
        &self,
        id: &PipelineId,
    ) -> impl Future<Output = Result<Vec<HistoricalAssignment>, StoreError>> + Send;

    /// Turns controller-side maintenance on or off. Returns the record and
    /// whether it changed.
    fn set_maintenance(
        &self,
        worker_id: &str,
        on: bool,
        reason: &str,
    ) -> impl Future<Output = Result<(WorkerRecord, bool), StoreError>> + Send;

    fn ping(&self) -> impl Future<Output = Result<(), StoreError>> + Send;

    // ---- Milestone 6: coordination between controller replicas ----

    /// Applies one management mutation bound to an idempotency key, in one
    /// transaction with the key's record. A repeated key with the same
    /// fingerprint returns the stored response; another fingerprint is
    /// `IdempotencyConflict`. Rejections store nothing.
    fn mutate(
        &self,
        key: &RequestKey,
        mutation: Mutation,
        respond: impl Fn(&Applied) -> (u16, serde_json::Value) + Send + Sync,
    ) -> impl Future<Output = Result<Keyed, StoreError>> + Send;

    /// Unkeyed form of [`Catalog::mutate`].
    fn apply(&self, mutation: Mutation)
    -> impl Future<Output = Result<Applied, StoreError>> + Send;

    /// The stored response for this key, if a mutation with it committed.
    /// Another fingerprint is `IdempotencyConflict`.
    fn stored_response(
        &self,
        key: &RequestKey,
    ) -> impl Future<Output = Result<Option<StoredResponse>, StoreError>> + Send;

    /// Replaces the summary stored at commit with the full response sent.
    /// Nothing happens for a key without a committed mutation.
    fn record_response(
        &self,
        key: &RequestKey,
        status: u16,
        body: &serde_json::Value,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Inserts the logical command or returns the existing one. A different
    /// payload for an existing one with a payload is `CommandConflict`.
    fn prepare_command(
        &self,
        command: &NewCommand,
    ) -> impl Future<Output = Result<CommandRecord, StoreError>> + Send;

    /// Revalidates authority and claims one attempt (see [`Claim`]).
    fn claim_command(
        &self,
        claim: &Claim,
    ) -> impl Future<Output = Result<ClaimOutcome, StoreError>> + Send;

    /// Records an attempt's result. Applies only to the latest attempt
    /// while it is still claimed; an older one is kept as an event only.
    fn finish_attempt(
        &self,
        result: &AttemptResult,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Marks awaiting commands whose effect was observed as resolved.
    fn resolve_commands(
        &self,
        command_ids: &[String],
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// Marks commands that no longer match current authority as superseded.
    fn supersede_stale_commands(&self) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// Newest first.
    fn commands(
        &self,
        pipeline: Option<&PipelineId>,
        pending_only: bool,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<CommandRecord>, StoreError>> + Send;

    fn command_events(
        &self,
        command_id: &str,
    ) -> impl Future<Output = Result<Vec<CommandEvent>, StoreError>> + Send;

    fn outbox_stats(&self) -> impl Future<Output = Result<OutboxStats, StoreError>> + Send;

    /// Expires this controller's claims at once (graceful shutdown). The
    /// commands stay possibly escaped.
    fn release_claims(
        &self,
        controller: &str,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// Stores the snapshot if it is from the authorized, unblocked
    /// incarnation and newer than the stored one.
    fn publish_observation(
        &self,
        report: &ObservationReport,
    ) -> impl Future<Output = Result<ObservationOutcome, StoreError>> + Send;

    fn observations(
        &self,
    ) -> impl Future<Output = Result<Vec<SharedObservation>, StoreError>> + Send;

    /// Sets the sticky recovery blocker, once, if `incarnation` is not the
    /// authorized one. Returns whether the worker is now blocked.
    fn block_worker(
        &self,
        worker_id: &str,
        incarnation: &str,
        controller: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    fn register_controller(
        &self,
        boot: &ControllerBoot,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    fn heartbeat_controller(
        &self,
        incarnation: &str,
        stopped: bool,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Most recently seen first.
    fn controllers(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<ControllerRecord>, StoreError>> + Send;

    /// Compares with the adopted configuration; stores it (and its budgets)
    /// if none is adopted yet or `replace` is set.
    fn adopt_config(
        &self,
        adoption: &ConfigAdoption,
    ) -> impl Future<Output = Result<ConfigOutcome, StoreError>> + Send;
}
