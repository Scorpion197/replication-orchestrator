//! The controller-to-worker protocol (`replication.worker.v1`).
//!
//! Domain code uses the plain types and the [`WorkerApi`] trait defined here;
//! only this crate knows about Protobuf and Tonic.

mod client;
mod convert;
mod server;

use std::{fmt, future::Future, time::SystemTime};

use ro_common::{PipelineDefinition, PipelineId, PipelineStatus, RunId};

pub use client::GrpcWorker;
pub use server::{Service, serve, service};

#[allow(clippy::all, missing_debug_implementations)]
pub mod pb {
    tonic::include_proto!("replication.worker.v1");
}

pub const PROTOCOL_VERSION: u32 = 1;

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
}

impl Inventory {
    pub fn get(&self, id: &PipelineId) -> Option<&Execution> {
        self.executions.iter().find(|e| &e.pipeline_id == id)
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
}
