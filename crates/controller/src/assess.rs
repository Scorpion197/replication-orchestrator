use chrono::{DateTime, Utc};
use ro_common::{CleanupState, LifecycleState, PipelineStatus, RunId};
use ro_store::{DesiredState, FailureMarker, PipelineRecord};
use ro_worker::WorkerStatus;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedState {
    Pending,
    Starting,
    Running,
    Stopping,
    Stopped,
    Failed,
    Unknown,
}

impl From<LifecycleState> for ObservedState {
    fn from(state: LifecycleState) -> Self {
        match state {
            LifecycleState::Pending => Self::Pending,
            LifecycleState::Starting => Self::Starting,
            LifecycleState::Running => Self::Running,
            LifecycleState::Stopping => Self::Stopping,
            LifecycleState::Stopped => Self::Stopped,
            LifecycleState::Failed => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Condition {
    Converged,
    Pending,
    WaitingForCapacity,
    Blocked,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    None,
    Start,
    Stop,
    Adopt(RunId),
    RecordFailure(FailureMarker),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assessment {
    pub observed: ObservedState,
    pub condition: Condition,
    pub reason: &'static str,
    pub detail: Option<String>,
    pub action: Action,
}

#[derive(Debug, Clone, Copy)]
pub enum Observation<'a> {
    Unavailable,
    Absent,
    Present(&'a PipelineStatus),
}

#[derive(Debug)]
pub struct Inputs<'a> {
    pub record: &'a PipelineRecord,
    pub observation: Observation<'a>,
    pub worker: Option<WorkerStatus>,
    /// Why the stored definition cannot currently be executed, if it cannot.
    pub definition_error: Option<&'a str>,
}

fn a(
    observed: ObservedState,
    condition: Condition,
    reason: &'static str,
    action: Action,
) -> Assessment {
    Assessment { observed, condition, reason, detail: None, action }
}

impl Assessment {
    fn with(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

/// Compares committed intent with one runtime observation. Pure: the API
/// uses it to report status, the reconciler to choose an action.
pub fn assess(input: &Inputs<'_>, run_label: impl Fn(RunId) -> String) -> Assessment {
    use Condition as C;
    use LifecycleState as L;
    let record = input.record;
    let generation = record.generation;

    let status = match input.observation {
        Observation::Unavailable => {
            return a(
                ObservedState::Unknown,
                C::Unknown,
                "runtime_observation_unavailable",
                Action::None,
            )
            .with("no trustworthy observation; no action is taken until one is available");
        }
        Observation::Absent => None,
        Observation::Present(status) => Some(status),
    };
    let state = status.map_or(L::Stopped, |s| s.state);
    let observed = ObservedState::from(state);
    let cleanup_confirmed = status.is_none_or(|s| s.cleanup == CleanupState::Confirmed);
    let run = status.and_then(|s| s.run.as_ref());

    if record.desired == DesiredState::Stopped {
        return match state {
            L::Starting | L::Running => a(observed, C::Pending, "stop_pending", Action::Stop),
            L::Stopping => a(observed, C::Pending, "stopping", Action::None),
            L::Pending | L::Stopped => a(observed, C::Converged, "stopped", Action::None),
            L::Failed if cleanup_confirmed => {
                a(observed, C::Converged, "stopped_after_failure", Action::None)
            }
            L::Failed => a(observed, C::Blocked, "cleanup_unconfirmed", Action::None)
                .with("the last execution's cleanup was not confirmed; restart the process"),
        };
    }

    match state {
        L::Starting | L::Running => {
            let condition = if state == L::Running { C::Converged } else { C::Pending };
            let reason = if state == L::Running { "running" } else { "starting" };
            let run = run.expect("active execution has a run");
            if run.generation != Some(generation) && !run.stop_requested {
                return a(observed, condition, reason, Action::Adopt(run.run_id));
            }
            a(observed, condition, reason, Action::None)
        }
        L::Stopping => a(observed, C::Pending, "previous_run_stopping", Action::None)
            .with("waiting for the previous execution to finish before starting again"),
        L::Failed if run.is_some_and(|r| r.generation == Some(generation)) => {
            let status = status.expect("failed state is observed");
            let durable = record.is_blocked();
            let mut out = a(
                observed,
                C::Blocked,
                if durable { "terminal_failure" } else { "terminal_failure_not_recorded" },
                Action::None,
            );
            if !durable {
                out.action = Action::RecordFailure(marker(status, generation, &run_label));
            }
            let message = status.last_error.as_ref().map_or_else(
                || "execution failed".to_owned(),
                |e| format!("{}: {}", e.kind, e.message),
            );
            out.with(format!("{message}; retry required"))
        }
        _ if record.is_blocked() => {
            let failure = record.failure.as_ref().expect("blocked has a failure");
            a(observed, C::Blocked, "terminal_failure", Action::None)
                .with(format!("{}: {}; retry required", failure.kind, failure.message))
        }
        _ if !cleanup_confirmed => a(observed, C::Blocked, "cleanup_unconfirmed", Action::None)
            .with("the previous execution's cleanup was not confirmed; restart the process"),
        _ if input.definition_error.is_some() => {
            a(observed, C::Blocked, "definition_unavailable", Action::None)
                .with(input.definition_error.unwrap_or_default())
        }
        _ => match input.worker {
            Some(w) if w.shutting_down => {
                a(observed, C::Pending, "worker_shutting_down", Action::None)
            }
            Some(w) if w.active_executions >= w.max_active_executions => {
                a(observed, C::WaitingForCapacity, "worker_capacity_exhausted", Action::None)
            }
            None => a(observed, C::Unknown, "runtime_observation_unavailable", Action::None),
            Some(_) => a(observed, C::Pending, "start_pending", Action::Start),
        },
    }
}

fn marker(
    status: &PipelineStatus,
    generation: u64,
    run_label: &impl Fn(RunId) -> String,
) -> FailureMarker {
    let run_id = status.run.as_ref().map(|r| r.run_id).unwrap_or(RunId(0));
    let (kind, message, at) = match &status.last_error {
        Some(e) => (e.kind.to_string(), e.message.clone(), DateTime::<Utc>::from(e.at)),
        None => ("Unknown".to_owned(), "execution failed".to_owned(), Utc::now()),
    };
    FailureMarker {
        generation,
        run: run_label(run_id),
        kind,
        message,
        cleanup_confirmed: status.cleanup == CleanupState::Confirmed,
        at,
    }
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use ro_common::{ErrorReport, FailureKind, RunInfo};

    use super::*;
    use crate::profiles::tests::{profiles, request};

    fn record(desired: DesiredState, generation: u64) -> PipelineRecord {
        PipelineRecord {
            definition: profiles().define(request("orders")).unwrap(),
            desired,
            generation,
            failure: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    fn status(state: LifecycleState, run_generation: u64) -> PipelineStatus {
        let record = record(DesiredState::Running, 1);
        PipelineStatus {
            id: record.definition.id.clone(),
            etl_pipeline_id: record.definition.etl_pipeline_id.clone(),
            state,
            run: Some(RunInfo {
                run_id: RunId(7),
                attempt: 1,
                started_at: SystemTime::now(),
                ready_at: None,
                ended_at: None,
                stop_requested: false,
                generation: Some(run_generation),
            }),
            last_error: (state == LifecycleState::Failed).then(|| ErrorReport {
                kind: FailureKind::StartupFailed,
                message: "boom".into(),
                run_id: RunId(7),
                at: SystemTime::now(),
            }),
            cleanup: CleanupState::Confirmed,
            version: 1,
        }
    }

    fn worker(active: usize) -> Option<WorkerStatus> {
        Some(WorkerStatus {
            active_executions: active,
            max_active_executions: 2,
            unconfirmed_tasks: 0,
            shutting_down: false,
        })
    }

    fn run(record: &PipelineRecord, obs: Observation<'_>, active: usize) -> Assessment {
        assess(
            &Inputs { record, observation: obs, worker: worker(active), definition_error: None },
            |r| format!("x-{r}"),
        )
    }

    #[test]
    fn decision_table() {
        use DesiredState::{Running as R, Stopped as S};
        use LifecycleState as L;
        let present = |s: &PipelineStatus| run(&record(R, 3), Observation::Present(s), 1);

        assert_eq!(run(&record(R, 3), Observation::Absent, 0).action, Action::Start);
        assert_eq!(
            run(&record(R, 3), Observation::Absent, 2).condition,
            Condition::WaitingForCapacity
        );
        assert_eq!(present(&status(L::Starting, 3)).action, Action::None);
        assert_eq!(present(&status(L::Running, 3)).condition, Condition::Converged);
        assert_eq!(present(&status(L::Running, 2)).action, Action::Adopt(RunId(7)));
        assert_eq!(present(&status(L::Stopping, 2)).reason, "previous_run_stopping");
        assert_eq!(present(&status(L::Stopped, 2)).action, Action::Start);
        assert_eq!(present(&status(L::Failed, 2)).action, Action::Start);
        let failed = present(&status(L::Failed, 3));
        assert_eq!(failed.condition, Condition::Blocked);
        assert!(
            matches!(failed.action, Action::RecordFailure(ref m) if m.generation == 3 && m.run == "x-7")
        );
        assert_eq!(run(&record(R, 3), Observation::Unavailable, 0).condition, Condition::Unknown);

        let stopped = |s: &PipelineStatus| run(&record(S, 4), Observation::Present(s), 1);
        assert_eq!(stopped(&status(L::Running, 3)).action, Action::Stop);
        assert_eq!(stopped(&status(L::Starting, 3)).action, Action::Stop);
        assert_eq!(stopped(&status(L::Stopping, 3)).action, Action::None);
        assert_eq!(stopped(&status(L::Stopped, 3)).condition, Condition::Converged);
        assert_eq!(stopped(&status(L::Failed, 3)).condition, Condition::Converged);
        let mut dirty = status(L::Failed, 3);
        dirty.cleanup = CleanupState::Unconfirmed;
        assert_eq!(stopped(&dirty).condition, Condition::Blocked);
        assert_eq!(run(&record(S, 4), Observation::Absent, 0).condition, Condition::Converged);
    }

    #[test]
    fn durable_block_and_unconfirmed_cleanup_prevent_starts() {
        let mut blocked = record(DesiredState::Running, 3);
        blocked.failure = Some(FailureMarker {
            generation: 3,
            run: "x-1".into(),
            kind: "StartupFailed".into(),
            message: "boom".into(),
            cleanup_confirmed: true,
            at: Utc::now(),
        });
        let out = run(&blocked, Observation::Absent, 0);
        assert_eq!(
            (out.condition, out.reason, out.action),
            (Condition::Blocked, "terminal_failure", Action::None)
        );

        let fresh = record(DesiredState::Running, 3);
        let mut dirty = status(LifecycleState::Failed, 2);
        dirty.cleanup = CleanupState::Unconfirmed;
        let out = run(&fresh, Observation::Present(&dirty), 0);
        assert_eq!((out.reason, out.action), ("cleanup_unconfirmed", Action::None));

        let out = assess(
            &Inputs {
                record: &fresh,
                observation: Observation::Absent,
                worker: worker(0),
                definition_error: Some("profile gone"),
            },
            |r| r.to_string(),
        );
        assert_eq!((out.reason, out.action), ("definition_unavailable", Action::None));
    }
}
