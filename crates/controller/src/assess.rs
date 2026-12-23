use chrono::{DateTime, Utc};
use ro_common::{CleanupState, LifecycleState, PipelineStatus, RunId};
use ro_protocol::{Execution, Intent, WorkerInfo};
use ro_store::{DesiredState, FailureMarker, PipelineRecord};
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
    WaitingForAssignment,
    WaitingForSourceBudget,
    Blocked,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    None,
    /// Send this intent at the record's generation to the bound worker.
    Dispatch(Intent),
    RecordFailure(FailureMarker),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assessment {
    pub observed: ObservedState,
    pub condition: Condition,
    pub reason: &'static str,
    pub detail: Option<String>,
    pub action: Action,
    /// The execution unit can be released: ordered evidence shows nothing of
    /// this generation runs and no start can still arrive.
    pub release: bool,
}

/// What the controller currently knows about the pipeline's worker.
#[derive(Debug, Clone, Copy)]
pub enum Placement<'a> {
    Unassigned,
    /// No trustworthy observation (unreachable, stale, not yet observed).
    Unobserved {
        reason: &'static str,
        detail: &'a str,
    },
    /// Reachable, but the responding process may not receive commands.
    Blocked {
        reason: &'static str,
        detail: &'a str,
    },
    /// Fresh, verified inventory of the authorized incarnation.
    Observed {
        incarnation: &'a str,
        info: &'a WorkerInfo,
        execution: Option<&'a Execution>,
    },
}

#[derive(Debug)]
pub struct Inputs<'a> {
    pub record: &'a PipelineRecord,
    pub placement: Placement<'a>,
    /// Why the stored definition cannot currently be executed, if it cannot.
    pub definition_error: Option<&'a str>,
    /// Why new starts are withheld (resources, worker accounting). Never
    /// blocks stops.
    pub start_blocker: Option<(&'static str, &'a str)>,
}

pub fn run_label(incarnation: &str, run_id: RunId) -> String {
    format!("{incarnation}-{run_id}")
}

fn a(
    observed: ObservedState,
    condition: Condition,
    reason: &'static str,
    action: Action,
) -> Assessment {
    Assessment { observed, condition, reason, detail: None, action, release: false }
}

impl Assessment {
    fn with(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    fn releasing(mut self) -> Self {
        self.release = true;
        self
    }
}

/// Compares committed intent with one observation. Pure: the API uses it to
/// report status, the reconciler to choose an action.
pub fn assess(input: &Inputs<'_>) -> Assessment {
    let mut out = assess_intent(input);
    // A handover owns this assignment from the moment retirement may have
    // been sent: no start, stop or release from ordinary reconciliation.
    if let Some(handover) = &input.record.dispatch_frozen_by {
        out.action = Action::None;
        out.release = false;
        out.condition = Condition::Pending;
        out.reason = "handover_in_progress";
        out.detail = Some(format!(
            "handover {handover} is retiring this assignment; the workflow owns it until cutover"
        ));
    }
    out
}

fn assess_intent(input: &Inputs<'_>) -> Assessment {
    use Condition as C;
    let record = input.record;
    let (incarnation, info, execution) = match input.placement {
        Placement::Unassigned => {
            return if record.desired == DesiredState::Running && record.is_blocked() {
                a(ObservedState::Failed, C::Blocked, "terminal_failure", Action::None)
            } else if record.desired == DesiredState::Running {
                a(
                    ObservedState::Pending,
                    C::WaitingForAssignment,
                    "waiting_for_placement",
                    Action::None,
                )
                .with("queued for automatic placement; nothing executes until it is placed")
            } else {
                a(ObservedState::Stopped, C::Converged, "stopped_unassigned", Action::None)
            };
        }
        Placement::Unobserved { reason, detail } => {
            return a(ObservedState::Unknown, C::Unknown, reason, Action::None).with(detail);
        }
        Placement::Blocked { reason, detail } => {
            return a(ObservedState::Unknown, C::Blocked, reason, Action::None).with(detail);
        }
        Placement::Observed { incarnation, info, execution } => (incarnation, info, execution),
    };
    let known = execution.map_or(0, |e| e.watermark.generation);
    if known > record.generation {
        return a(ObservedState::Unknown, C::Blocked, "worker_ahead_of_catalog", Action::None)
            .with(format!(
                "the worker has applied generation {known}, newer than the catalog's {}",
                record.generation
            ));
    }
    let status = execution.and_then(|e| e.status.as_ref());
    match record.desired {
        DesiredState::Stopped => stopped(record, incarnation, execution, status, known),
        DesiredState::Running => running(input, incarnation, info, execution, status, known),
    }
}

fn stopped(
    record: &PipelineRecord,
    incarnation: &str,
    execution: Option<&Execution>,
    status: Option<&PipelineStatus>,
    known: u64,
) -> Assessment {
    use Condition as C;
    use LifecycleState as L;
    let state = status.map_or(L::Stopped, |s| s.state);
    // Registered but never started is stopped from the operator's point of view.
    let observed =
        if state == L::Pending { ObservedState::Stopped } else { ObservedState::from(state) };
    if known < record.generation {
        // Without a dispatch to this incarnation no start can be in flight.
        let dispatched = record.dispatch.as_ref().is_some_and(|d| d.incarnation == incarnation);
        if execution.is_none() && !dispatched {
            return a(observed, C::Converged, "stopped", Action::None).releasing();
        }
        let reason = if state.is_active() { "stop_pending" } else { "stop_barrier_pending" };
        return a(observed, C::Pending, reason, Action::Dispatch(Intent::Stopped));
    }
    let stop_requested = status.and_then(|s| s.run.as_ref()).is_some_and(|r| r.stop_requested);
    match state {
        L::Starting | L::Running if !stop_requested => {
            a(observed, C::Pending, "stop_pending", Action::Dispatch(Intent::Stopped))
        }
        L::Starting | L::Running | L::Stopping => a(observed, C::Pending, "stopping", Action::None),
        L::Pending | L::Stopped if status.is_none_or(|s| s.cleanup == CleanupState::Confirmed) => {
            a(observed, C::Converged, "stopped", Action::None).releasing()
        }
        L::Pending | L::Stopped => a(observed, C::Converged, "stopped", Action::None),
        L::Failed if status.is_none_or(|s| s.cleanup == CleanupState::Confirmed) => {
            a(observed, C::Converged, "stopped_after_failure", Action::None).releasing()
        }
        L::Failed => a(observed, C::Blocked, "cleanup_unconfirmed", Action::None)
            .with("the last execution's cleanup was not confirmed; restart the worker process"),
    }
}

fn running(
    input: &Inputs<'_>,
    incarnation: &str,
    info: &WorkerInfo,
    execution: Option<&Execution>,
    status: Option<&PipelineStatus>,
    known: u64,
) -> Assessment {
    use Condition as C;
    use LifecycleState as L;
    let record = input.record;
    let generation = record.generation;
    let state = status.map_or(L::Stopped, |s| s.state);
    let observed = ObservedState::from(state);
    let run = status.and_then(|s| s.run.as_ref());
    let behind = known < generation;
    let cleanup_confirmed = status.is_none_or(|s| s.cleanup == CleanupState::Confirmed);

    match state {
        L::Starting | L::Running => {
            let run = run.expect("active execution has a run");
            if run.generation == Some(generation) {
                return if state == L::Running {
                    a(observed, C::Converged, "running", Action::None)
                } else {
                    a(observed, C::Pending, "starting", Action::None)
                };
            }
            if behind {
                // The worker adopts a live compatible run instead of restarting it.
                return a(observed, C::Pending, "adopt_pending", Action::Dispatch(Intent::Running));
            }
            a(observed, C::Pending, "starting", Action::None)
        }
        L::Stopping => {
            let action = if behind { Action::Dispatch(Intent::Running) } else { Action::None };
            a(observed, C::Pending, "previous_run_stopping", action)
                .with("waiting for the previous execution to finish before starting again")
        }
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
                out.action = Action::RecordFailure(marker(status, generation, incarnation));
            } else if status.cleanup == CleanupState::Confirmed {
                out.release = true;
            }
            let message = status.last_error.as_ref().map_or_else(
                || "execution failed".to_owned(),
                |e| format!("{}: {}", e.kind, e.message),
            );
            out.with(format!("{message}; retry required"))
        }
        _ if record.is_blocked() => {
            let failure = record.failure.as_ref().expect("blocked has a failure");
            let out = a(observed, C::Blocked, "terminal_failure", Action::None)
                .with(format!("{}: {}; retry required", failure.kind, failure.message));
            if failure.cleanup_confirmed && cleanup_confirmed { out.releasing() } else { out }
        }
        _ if !cleanup_confirmed => a(observed, C::Blocked, "cleanup_unconfirmed", Action::None)
            .with("the previous execution's cleanup was not confirmed; restart the worker process"),
        _ if input.definition_error.is_some() => {
            a(observed, C::Blocked, "definition_unavailable", Action::None)
                .with(input.definition_error.unwrap_or_default())
        }
        _ if input.start_blocker.is_some() => {
            let (reason, detail) = input.start_blocker.unwrap_or_default();
            a(observed, scheduling_condition(reason), reason, Action::None).with(detail)
        }
        _ if info.draining => a(observed, C::Pending, "worker_draining", Action::None)
            .with("the worker is shutting down and refuses new starts"),
        _ if !behind && execution.is_some_and(|e| e.watermark.admitted_run.is_some()) => {
            let run = execution.and_then(|e| e.watermark.admitted_run).expect("checked");
            a(observed, C::Pending, "admitted_run_ended", Action::None).with(format!(
                "run {} of this generation ended without a stop intent; it is not restarted \
                 automatically",
                run_label(incarnation, run)
            ))
        }
        _ if info.active_executions >= info.max_active_executions => {
            a(observed, C::WaitingForCapacity, "worker_capacity_exhausted", Action::None)
        }
        _ => a(observed, C::Pending, "start_pending", Action::Dispatch(Intent::Running)),
    }
}

fn scheduling_condition(reason: &str) -> Condition {
    crate::scheduling::condition_for(reason)
}

fn marker(status: &PipelineStatus, generation: u64, incarnation: &str) -> FailureMarker {
    let run_id = status.run.as_ref().map(|r| r.run_id).unwrap_or(RunId(0));
    let (kind, message, at) = match &status.last_error {
        Some(e) => (e.kind.to_string(), e.message.clone(), DateTime::<Utc>::from(e.at)),
        None => ("Unknown".to_owned(), "execution failed".to_owned(), Utc::now()),
    };
    FailureMarker {
        generation,
        run: run_label(incarnation, run_id),
        kind,
        message,
        cleanup_confirmed: status.cleanup == CleanupState::Confirmed,
        at,
    }
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use ro_common::{ErrorReport, FailureKind, PipelineId, RunInfo};
    use ro_protocol::Watermark;
    use ro_store::{Assignment, Dispatch};

    use super::*;
    use crate::profiles::tests::{profiles, request};

    fn record(desired: DesiredState, generation: u64) -> PipelineRecord {
        PipelineRecord {
            definition: profiles().define(request("orders")).unwrap(),
            desired,
            generation,
            failure: None,
            assignment: Some(Assignment {
                worker_id: "w".into(),
                assignment_id: "as".into(),
                generation: 1,
                assigned_at: Utc::now(),
                origin: ro_store::AssignmentOrigin::Manual,
            }),
            dispatch: None,
            resources: None,
            source_reservation: None,
            execution_reservation: None,
            placement: None,
            queue: None,
            handover: None,
            dispatch_frozen_by: None,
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
                stop_requested: state == LifecycleState::Stopping,
                generation: Some(run_generation),
            }),
            last_error: (state == LifecycleState::Failed).then(|| ErrorReport {
                kind: FailureKind::StartupFailed,
                message: "boom".into(),
                run_id: RunId(7),
                at: SystemTime::now(),
            }),
            cleanup: CleanupState::Confirmed,
            unresolved_effects: None,
            version: 1,
        }
    }

    fn info(active: usize) -> WorkerInfo {
        WorkerInfo {
            worker_id: "w".into(),
            incarnation: "inc".into(),
            protocol_version: 1,
            active_executions: active,
            max_active_executions: 2,
            unconfirmed_tasks: 0,
            draining: false,
            started_at: SystemTime::now(),
            profiles: Default::default(),
            features: Default::default(),
            max_retired_assignments: 64,
        }
    }

    fn exec(
        known: u64,
        intent: Intent,
        admitted: bool,
        status: Option<PipelineStatus>,
    ) -> Execution {
        Execution {
            pipeline_id: PipelineId::new("orders").unwrap(),
            assignment_id: "as".into(),
            watermark: Watermark {
                generation: known,
                intent,
                admitted_run: admitted.then_some(RunId(7)),
            },
            status,
        }
    }

    fn run(record: &PipelineRecord, execution: Option<&Execution>, active: usize) -> Assessment {
        let info = info(active);
        assess(&Inputs {
            record,
            placement: Placement::Observed { incarnation: "inc", info: &info, execution },
            definition_error: None,
            start_blocker: None,
        })
    }

    #[test]
    fn decision_table() {
        use DesiredState::{Running as R, Stopped as S};
        use Intent::{Running as IR, Stopped as IS};
        use LifecycleState as L;
        let dispatch = |i| Action::Dispatch(i);

        // Running intent.
        assert_eq!(run(&record(R, 3), None, 0).action, dispatch(IR));
        assert_eq!(run(&record(R, 3), None, 2).condition, Condition::WaitingForCapacity);
        let e = exec(3, IR, true, Some(status(L::Starting, 3)));
        assert_eq!(run(&record(R, 3), Some(&e), 1).action, Action::None);
        let e = exec(3, IR, true, Some(status(L::Running, 3)));
        assert_eq!(run(&record(R, 3), Some(&e), 1).condition, Condition::Converged);
        let e = exec(2, IR, true, Some(status(L::Running, 2)));
        assert_eq!(run(&record(R, 3), Some(&e), 1).action, dispatch(IR));
        let e = exec(2, IS, false, Some(status(L::Stopping, 1)));
        let out = run(&record(R, 3), Some(&e), 1);
        assert_eq!((out.reason, out.action), ("previous_run_stopping", dispatch(IR)));
        let e = exec(3, IR, false, Some(status(L::Stopping, 1)));
        assert_eq!(run(&record(R, 3), Some(&e), 1).action, Action::None);
        // Same generation, nothing admitted yet (capacity was full): replay.
        let e = exec(3, IR, false, Some(status(L::Stopped, 1)));
        assert_eq!(run(&record(R, 3), Some(&e), 0).action, dispatch(IR));
        // Admitted run of this generation ended on its own: not restarted.
        let e = exec(3, IR, true, Some(status(L::Stopped, 3)));
        assert_eq!(run(&record(R, 3), Some(&e), 0).reason, "admitted_run_ended");
        let e = exec(3, IR, true, Some(status(L::Failed, 3)));
        let failed = run(&record(R, 3), Some(&e), 0);
        assert_eq!(failed.condition, Condition::Blocked);
        assert!(
            matches!(failed.action, Action::RecordFailure(ref m) if m.generation == 3 && m.run == "inc-7")
        );
        let e = exec(2, IR, true, Some(status(L::Failed, 2)));
        assert_eq!(run(&record(R, 3), Some(&e), 0).action, dispatch(IR));

        // Stopped intent.
        assert_eq!(run(&record(S, 4), None, 0).condition, Condition::Converged);
        let mut sent = record(S, 4);
        sent.dispatch = Some(Dispatch {
            worker_id: "w".into(),
            incarnation: "inc".into(),
            generation: 3,
            intent: DesiredState::Running,
            command_id: "c".into(),
            dispatched_at: Utc::now(),
        });
        let out = run(&sent, None, 0);
        assert_eq!((out.reason, out.action), ("stop_barrier_pending", dispatch(IS)));
        let e = exec(3, IR, true, Some(status(L::Running, 3)));
        assert_eq!(run(&record(S, 4), Some(&e), 1).action, dispatch(IS));
        let e = exec(4, IS, false, Some(status(L::Stopping, 3)));
        assert_eq!(run(&record(S, 4), Some(&e), 1).reason, "stopping");
        let e = exec(4, IS, false, Some(status(L::Stopped, 3)));
        assert_eq!(run(&record(S, 4), Some(&e), 0).condition, Condition::Converged);
        let mut dirty = status(L::Failed, 3);
        dirty.cleanup = CleanupState::Unconfirmed;
        let e = exec(4, IS, false, Some(dirty));
        assert_eq!(run(&record(S, 4), Some(&e), 0).condition, Condition::Blocked);

        // A worker ahead of the catalog is never acted on.
        let e = exec(9, IR, true, Some(status(L::Running, 9)));
        assert_eq!(run(&record(R, 3), Some(&e), 1).reason, "worker_ahead_of_catalog");
    }

    #[test]
    fn placement_without_trustworthy_observation_takes_no_action() {
        let mut unassigned = record(DesiredState::Running, 2);
        unassigned.assignment = None;
        let out = assess(&Inputs {
            record: &unassigned,
            placement: Placement::Unassigned,
            definition_error: None,
            start_blocker: None,
        });
        assert_eq!((out.condition, out.action), (Condition::WaitingForAssignment, Action::None));
        for placement in [
            Placement::Unobserved { reason: "worker_unreachable", detail: "x" },
            Placement::Blocked { reason: "worker_recovery_required", detail: "x" },
        ] {
            for desired in [DesiredState::Running, DesiredState::Stopped] {
                let out = assess(&Inputs {
                    record: &record(desired, 2),
                    placement,
                    definition_error: None,
                    start_blocker: None,
                });
                assert_eq!(out.action, Action::None);
                assert_eq!(out.observed, ObservedState::Unknown);
            }
        }
    }

    #[test]
    fn durable_block_and_unconfirmed_cleanup_prevent_starts() {
        let mut blocked = record(DesiredState::Running, 3);
        blocked.failure = Some(FailureMarker {
            generation: 3,
            run: "inc-1".into(),
            kind: "StartupFailed".into(),
            message: "boom".into(),
            cleanup_confirmed: true,
            at: Utc::now(),
        });
        let out = run(&blocked, None, 0);
        assert_eq!(
            (out.condition, out.reason, out.action),
            (Condition::Blocked, "terminal_failure", Action::None)
        );
        let mut dirty = status(LifecycleState::Failed, 2);
        dirty.cleanup = CleanupState::Unconfirmed;
        let e = exec(2, Intent::Running, true, Some(dirty));
        let out = run(&record(DesiredState::Running, 3), Some(&e), 0);
        assert_eq!((out.reason, out.action), ("cleanup_unconfirmed", Action::None));
        let info = info(0);
        let out = assess(&Inputs {
            record: &record(DesiredState::Running, 3),
            placement: Placement::Observed { incarnation: "inc", info: &info, execution: None },
            definition_error: Some("profile gone"),
            start_blocker: None,
        });
        assert_eq!((out.reason, out.action), ("definition_unavailable", Action::None));
    }

    // C10 and the release half of the decision table.
    #[test]
    fn execution_units_are_released_only_on_ordered_evidence() {
        use DesiredState::{Running as R, Stopped as S};
        use Intent::{Running as IR, Stopped as IS};
        use LifecycleState as L;
        // Stopped, never dispatched to this incarnation: nothing can arrive.
        assert!(run(&record(S, 4), None, 0).release);
        // Stopped, but a start was dispatched: barrier first.
        let mut sent = record(S, 4);
        sent.dispatch = Some(Dispatch {
            worker_id: "w".into(),
            incarnation: "inc".into(),
            generation: 3,
            intent: DesiredState::Running,
            command_id: "c".into(),
            dispatched_at: Utc::now(),
        });
        assert!(!run(&sent, None, 0).release);
        // Stop recognized at this generation and the run is gone.
        let e = exec(4, IS, false, Some(status(L::Stopped, 3)));
        assert!(run(&record(S, 4), Some(&e), 0).release);
        let e = exec(4, IS, false, Some(status(L::Stopping, 3)));
        assert!(!run(&record(S, 4), Some(&e), 1).release);
        let mut dirty = status(L::Failed, 3);
        dirty.cleanup = CleanupState::Unconfirmed;
        let e = exec(4, IS, false, Some(dirty.clone()));
        assert!(!run(&record(S, 4), Some(&e), 0).release, "uncertain cleanup keeps the unit");
        // Running intent: never released while it may run.
        let e = exec(3, IR, true, Some(status(L::Running, 3)));
        assert!(!run(&record(R, 3), Some(&e), 1).release);
        assert!(!run(&record(R, 3), None, 0).release);
        // Terminal failure: only once durable and cleanly cleaned up.
        let e = exec(3, IR, true, Some(status(L::Failed, 3)));
        assert!(!run(&record(R, 3), Some(&e), 0).release, "marker not durable yet");
        let mut blocked = record(R, 3);
        blocked.failure = Some(FailureMarker {
            generation: 3,
            run: "inc-7".into(),
            kind: "StartupFailed".into(),
            message: "boom".into(),
            cleanup_confirmed: true,
            at: Utc::now(),
        });
        assert!(run(&blocked, Some(&e), 0).release);
        dirty.run.as_mut().unwrap().generation = Some(3);
        let e = exec(3, IR, true, Some(dirty));
        assert!(!run(&blocked, Some(&e), 0).release, "uncertain cleanup keeps the unit");
    }

    #[test]
    fn start_blockers_withhold_starts_but_not_stops() {
        let info = info(0);
        let blocked = |desired| {
            assess(&Inputs {
                record: &record(desired, 3),
                placement: Placement::Observed { incarnation: "inc", info: &info, execution: None },
                definition_error: None,
                start_blocker: Some(("resources_undeclared", "declare it")),
            })
        };
        let out = blocked(DesiredState::Running);
        assert_eq!((out.reason, out.action), ("resources_undeclared", Action::None));
        assert_eq!(out.condition, Condition::Blocked);
        let e = exec(2, Intent::Running, true, Some(status(LifecycleState::Running, 2)));
        let out = assess(&Inputs {
            record: &record(DesiredState::Stopped, 3),
            placement: Placement::Observed { incarnation: "inc", info: &info, execution: Some(&e) },
            definition_error: None,
            start_blocker: Some(("resources_undeclared", "declare it")),
        });
        assert_eq!(out.action, Action::Dispatch(Intent::Stopped));
    }
}
