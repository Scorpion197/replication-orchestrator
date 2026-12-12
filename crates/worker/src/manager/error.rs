use ro_common::{CleanupState, ConfigError, ErrorReport, LifecycleState, PipelineId, RunId};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ManagerError {
    #[error("pipeline {0} not found")]
    NotFound(PipelineId),
    #[error("pipeline {id} already has an active execution ({state})")]
    AlreadyActive { id: PipelineId, state: LifecycleState },
    #[error("worker capacity exhausted: {limit} execution slot(s) in use")]
    CapacityExhausted { limit: usize },
    #[error("worker is shutting down; new starts are rejected")]
    ShuttingDown,
    #[error(
        "pipeline {id}: cleanup of the previous execution is unconfirmed; restart the worker \
         process before starting it again"
    )]
    CleanupUnconfirmed { id: PipelineId },
    #[error("pipeline definition rejected: {0}")]
    Rejected(ConfigError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartAccepted {
    pub run_id: RunId,
    pub attempt: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    Requested { run_id: RunId },
    AlreadyStopping { run_id: RunId },
    AlreadyStopped,
    StoppedBeforeStart,
    NotActive,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WaitError {
    #[error(transparent)]
    Manager(#[from] ManagerError),
    #[error("timed out waiting for pipeline {id}; last state {last_state}")]
    Timeout { id: PipelineId, last_state: LifecycleState },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShutdownOutcome {
    pub id: PipelineId,
    pub run_id: RunId,
    pub final_state: LifecycleState,
    pub cleanup: CleanupState,
    pub error: Option<ErrorReport>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShutdownReport {
    pub outcomes: Vec<ShutdownOutcome>,
    pub unconfirmed_tasks: usize,
    pub timed_out: bool,
}

impl ShutdownReport {
    pub fn is_clean(&self) -> bool {
        !self.timed_out
            && self.unconfirmed_tasks == 0
            && self.outcomes.iter().all(|o| {
                o.final_state == LifecycleState::Stopped && o.cleanup == CleanupState::Confirmed
            })
    }
}
