use std::{fmt, time::SystemTime};

use serde::Serialize;

use crate::id::{EtlPipelineId, PipelineId, RunId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum LifecycleState {
    Pending,
    Starting,
    Running,
    Stopping,
    Stopped,
    Failed,
}

impl LifecycleState {
    pub fn is_active(self) -> bool {
        matches!(self, Self::Starting | Self::Running | Self::Stopping)
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }

    pub fn can_transition_to(self, next: Self) -> bool {
        use LifecycleState::{Failed, Pending, Running, Starting, Stopped, Stopping};
        matches!(
            (self, next),
            (Pending, Starting | Stopped)
                | (Starting, Running | Stopping | Failed)
                | (Running, Stopping | Failed)
                | (Stopping, Stopped | Failed)
                | (Stopped | Failed, Starting)
        )
    }
}

impl fmt::Display for LifecycleState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum FailureKind {
    StartupFailed,
    ExecutionError,
    UnexpectedCompletion,
    Panicked,
    ShutdownError,
    ForcedCancellation,
}

impl FailureKind {
    pub const ALL: [Self; 6] = [
        Self::StartupFailed,
        Self::ExecutionError,
        Self::UnexpectedCompletion,
        Self::Panicked,
        Self::ShutdownError,
        Self::ForcedCancellation,
    ];

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.to_string() == value)
    }
}

impl fmt::Display for FailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CleanupState {
    Confirmed,
    Unconfirmed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ErrorReport {
    pub kind: FailureKind,
    pub message: String,
    pub run_id: RunId,
    pub at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunInfo {
    pub run_id: RunId,
    pub attempt: u64,
    pub started_at: SystemTime,
    pub ready_at: Option<SystemTime>,
    pub ended_at: Option<SystemTime>,
    pub stop_requested: bool,
    pub generation: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PipelineStatus {
    pub id: PipelineId,
    pub etl_pipeline_id: EtlPipelineId,
    pub state: LifecycleState,
    pub run: Option<RunInfo>,
    pub last_error: Option<ErrorReport>,
    pub cleanup: CleanupState,
    /// The last run ended, but the runtime could not establish that all of
    /// its external effects completed (forced drain, error exit).
    pub unresolved_effects: Option<String>,
    pub version: u64,
}

impl fmt::Display for PipelineStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} state={} etl_id={}", self.id, self.state, self.etl_pipeline_id)?;
        if let Some(run) = &self.run {
            write!(f, " run={} attempt={}", run.run_id, run.attempt)?;
        }
        if self.cleanup == CleanupState::Unconfirmed {
            f.write_str(" cleanup=UNCONFIRMED")?;
        }
        if let Some(err) = &self.last_error {
            write!(f, " last_error=[run {} {}: {}]", err.run_id, err.kind, err.message)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::LifecycleState::*;

    #[test]
    fn documented_transitions() {
        assert!(Pending.can_transition_to(Starting));
        assert!(Pending.can_transition_to(Stopped));
        assert!(Starting.can_transition_to(Stopping));
        assert!(Failed.can_transition_to(Starting));
        assert!(!Running.can_transition_to(Starting));
        assert!(!Stopping.can_transition_to(Running));
        assert!(!Stopped.can_transition_to(Running));
        assert!(!Pending.can_transition_to(Running));
    }
}
