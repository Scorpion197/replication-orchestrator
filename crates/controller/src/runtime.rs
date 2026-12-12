use std::{fmt, sync::Arc};

use ro_common::{PipelineId, PipelineSpec, PipelineStatus, RunId};
use ro_replication::ReplicationRuntime;
use ro_worker::{ManagerError, PipelineManager, StopOutcome, WorkerStatus};
use tokio::sync::watch;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeError {
    #[error("runtime observation unavailable: {0}")]
    Unavailable(String),
    #[error(transparent)]
    Rejected(#[from] ManagerError),
}

/// What the controller may ask of the worker runtime. Local in M2; the same
/// operations would become remote calls once workers are separate processes.
pub trait Runtime: Clone + Send + Sync + fmt::Debug + 'static {
    /// Idempotent: an already registered pipeline keeps its spec.
    fn register(&self, spec: PipelineSpec) -> Result<(), RuntimeError>;
    /// `None`: the runtime has no execution for this pipeline.
    fn observe(&self, id: &PipelineId) -> Result<Option<PipelineStatus>, RuntimeError>;
    fn capacity(&self) -> Result<WorkerStatus, RuntimeError>;
    fn start(&self, id: &PipelineId, generation: u64) -> Result<RunId, RuntimeError>;
    fn stop(&self, id: &PipelineId) -> Result<StopOutcome, RuntimeError>;
    /// Ties a live run to a newer generation so its outcome is attributed correctly.
    fn adopt(&self, id: &PipelineId, run_id: RunId, generation: u64) -> Result<bool, RuntimeError>;
    fn changes(&self) -> watch::Receiver<u64>;
    /// Run identity that stays unique across process restarts.
    fn run_label(&self, run_id: RunId) -> String;
}

#[derive(Debug)]
pub struct LocalRuntime<R: ReplicationRuntime> {
    manager: PipelineManager<R>,
    incarnation: Arc<str>,
}

impl<R: ReplicationRuntime> Clone for LocalRuntime<R> {
    fn clone(&self) -> Self {
        Self { manager: self.manager.clone(), incarnation: Arc::clone(&self.incarnation) }
    }
}

impl<R: ReplicationRuntime> LocalRuntime<R> {
    pub fn new(manager: PipelineManager<R>, incarnation: impl Into<Arc<str>>) -> Self {
        Self { manager, incarnation: incarnation.into() }
    }

    pub fn manager(&self) -> &PipelineManager<R> {
        &self.manager
    }
}

impl<R: ReplicationRuntime> Runtime for LocalRuntime<R> {
    fn register(&self, spec: PipelineSpec) -> Result<(), RuntimeError> {
        self.manager.register(spec).map(|_| ()).map_err(RuntimeError::from)
    }

    fn observe(&self, id: &PipelineId) -> Result<Option<PipelineStatus>, RuntimeError> {
        match self.manager.status(id) {
            Ok(status) => Ok(Some(status)),
            Err(ManagerError::NotFound(_)) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    fn capacity(&self) -> Result<WorkerStatus, RuntimeError> {
        Ok(self.manager.worker_status())
    }

    fn start(&self, id: &PipelineId, generation: u64) -> Result<RunId, RuntimeError> {
        Ok(self.manager.start_for_generation(id, generation)?.run_id)
    }

    fn stop(&self, id: &PipelineId) -> Result<StopOutcome, RuntimeError> {
        Ok(self.manager.stop(id)?)
    }

    fn adopt(&self, id: &PipelineId, run_id: RunId, generation: u64) -> Result<bool, RuntimeError> {
        Ok(self.manager.assign_generation(id, run_id, generation))
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.manager.subscribe()
    }

    fn run_label(&self, run_id: RunId) -> String {
        format!("{}-{run_id}", self.incarnation)
    }
}

/// Short identifier for this process, used to qualify run ids.
pub fn new_incarnation() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mixed = (nanos as u64) ^ (u64::from(std::process::id()) << 40);
    format!("{:010x}", mixed & 0xff_ffff_ffff)
}
