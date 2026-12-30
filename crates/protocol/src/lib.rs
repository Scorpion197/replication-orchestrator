//! The controller-to-worker protocol (`replication.worker.v1`).
//!
//! Domain code uses the plain types and the [`WorkerApi`] trait defined here;
//! only this crate knows about Protobuf and Tonic.

mod client;
mod convert;
mod server;
pub mod wire;

use std::{fmt, future::Future, time::SystemTime};

use ro_common::{PipelineDefinition, PipelineId, PipelineStatus, RunId};

pub use client::GrpcWorker;
pub use server::{Service, serve, service};

#[allow(clippy::all, missing_debug_implementations)]
pub mod pb {
    tonic::include_proto!("replication.worker.v1");
}

pub const PROTOCOL_VERSION: u32 = 1;

/// Feature a worker must report before it may be a handover origin.
pub const FEATURE_RETIREMENT: &str = "retirement/v1";

/// Upper bound for any protocol message, in bytes.
pub const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Intent {
    Running,
    Stopped,
}

impl fmt::Display for Intent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerInfo {
    pub worker_id: String,
    pub incarnation: String,
    pub protocol_version: u32,
    pub active_executions: usize,
    pub max_active_executions: usize,
    pub unconfirmed_tasks: usize,
    pub draining: bool,
    pub started_at: SystemTime,
    pub profiles: WorkerProfiles,
    /// Optional capabilities, e.g. [`FEATURE_RETIREMENT`].
    pub features: std::collections::BTreeSet<String>,
    pub max_retired_assignments: usize,
}

impl WorkerInfo {
    pub fn supports(&self, feature: &str) -> bool {
        self.features.contains(feature)
    }
}

/// Profile names a worker can resolve. Names only, never secrets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerProfiles {
    pub source: std::collections::BTreeSet<String>,
    pub destination: std::collections::BTreeSet<String>,
    pub state: std::collections::BTreeSet<String>,
}

/// The newest intent a worker incarnation has recognized for a pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermark {
    pub generation: u64,
    pub intent: Intent,
    pub admitted_run: Option<RunId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Execution {
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub watermark: Watermark,
    /// `None` until the runtime knows the pipeline.
    pub status: Option<PipelineStatus>,
}

/// A complete snapshot; incomplete inventories are never produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inventory {
    pub worker_id: String,
    pub incarnation: String,
    pub sequence: u64,
    pub executions: Vec<Execution>,
    /// Every retirement this incarnation recognized, oldest first.
    pub retirements: Vec<Retirement>,
}

impl Inventory {
    pub fn get(&self, id: &PipelineId) -> Option<&Execution> {
        self.executions.iter().find(|e| &e.pipeline_id == id)
    }

    pub fn retirement(&self, assignment_id: &str) -> Option<&Retirement> {
        self.retirements.iter().find(|r| r.assignment_id == assignment_id)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntentCommand {
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub worker_id: String,
    pub incarnation: String,
    pub generation: u64,
    pub intent: Intent,
    pub command_id: String,
    pub definition: PipelineDefinition,
    /// Placement revision of `assignment_id`.
    pub assignment_generation: u64,
}

impl IntentCommand {
    /// Deterministic, so a replay after a controller restart reuses it.
    pub fn command_id_for(
        assignment_id: &str,
        incarnation: &str,
        generation: u64,
        intent: Intent,
    ) -> String {
        format!("{assignment_id}/{incarnation}/{generation}/{intent}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Accepted,
    AlreadyApplied,
    CapacityUnavailable,
    WaitingForStop,
    StaleGeneration,
    WrongTarget,
    Conflict,
    CleanupUnconfirmed,
    Draining,
    Invalid,
    /// The assignment was retired in this incarnation and can never run again.
    AssignmentRetired,
}

impl ApplyOutcome {
    /// A bounded metric label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::AlreadyApplied => "already_applied",
            Self::CapacityUnavailable => "capacity_unavailable",
            Self::WaitingForStop => "waiting_for_stop",
            Self::StaleGeneration => "stale_generation",
            Self::WrongTarget => "wrong_target",
            Self::Conflict => "conflict",
            Self::CleanupUnconfirmed => "cleanup_unconfirmed",
            Self::Draining => "draining",
            Self::Invalid => "invalid",
            Self::AssignmentRetired => "assignment_retired",
        }
    }
}

impl fmt::Display for ApplyOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyResult {
    pub outcome: ApplyOutcome,
    pub message: String,
    pub worker_id: String,
    pub incarnation: String,
    pub command_id: String,
    pub execution: Option<Execution>,
}

/// Permanently retires one assignment in one worker incarnation.
#[derive(Debug, Clone, PartialEq)]
pub struct RetireCommand {
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub assignment_generation: u64,
    pub worker_id: String,
    pub incarnation: String,
    pub handover_id: String,
    pub command_id: String,
    pub definition: PipelineDefinition,
}

impl RetireCommand {
    pub fn command_id_for(handover_id: &str, assignment_id: &str, incarnation: &str) -> String {
        format!("retire/{handover_id}/{assignment_id}/{incarnation}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetirementState {
    /// Barrier installed; the run is still stopping or being verified.
    Retiring,
    /// No run left; the last one ended cleanly and the quiescence probe passed.
    Retired,
    /// Barrier installed, but cleanup or an external effect is unresolved.
    Blocked,
}

impl fmt::Display for RetirementState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Retiring => "retiring",
            Self::Retired => "retired",
            Self::Blocked => "blocked",
        })
    }
}

/// A worker's tombstone for one assignment: its barrier and evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retirement {
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub assignment_generation: u64,
    pub handover_id: String,
    pub command_id: String,
    pub state: RetirementState,
    pub last_run: Option<RunId>,
    pub cleanup_confirmed: bool,
    pub unresolved_effects: Option<String>,
    pub detail: String,
    pub recognized_at: SystemTime,
    pub completed_at: Option<SystemTime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetireOutcome {
    Recognized,
    WrongTarget,
    Conflict,
    HistoryFull,
}

impl RetireOutcome {
    /// A bounded metric label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Recognized => "recognized",
            Self::WrongTarget => "wrong_target",
            Self::Conflict => "conflict",
            Self::HistoryFull => "history_full",
        }
    }
}

impl fmt::Display for RetireOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireResult {
    pub outcome: RetireOutcome,
    pub message: String,
    pub worker_id: String,
    pub incarnation: String,
    pub retirement: Option<Retirement>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    /// Transport failure, timeout or unreadable reply: the request may or
    /// may not have taken effect.
    #[error("worker unavailable (outcome unknown): {0}")]
    Unavailable(String),
    /// Refused before it could take effect.
    #[error("request rejected: {0}")]
    Rejected(String),
    #[error("incompatible protocol: {0}")]
    Incompatible(String),
    /// The worker refused to return a truncated inventory.
    #[error("inventory exceeds the worker's limit: {0}")]
    TooLarge(String),
}

/// The management operations a worker offers. Implemented by the worker
/// agent itself, by the gRPC client, and by test transports.
pub trait WorkerApi: Clone + Send + Sync + fmt::Debug + 'static {
    fn describe(&self) -> impl Future<Output = Result<WorkerInfo, CallError>> + Send;
    fn inventory(&self) -> impl Future<Output = Result<Inventory, CallError>> + Send;
    fn apply(
        &self,
        command: IntentCommand,
    ) -> impl Future<Output = Result<ApplyResult, CallError>> + Send;
    fn retire(
        &self,
        command: RetireCommand,
    ) -> impl Future<Output = Result<RetireResult, CallError>> + Send;
}
