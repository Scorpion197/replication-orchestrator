use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::SystemTime,
};

use ro_common::{
    CleanupState, LifecycleState, PipelineDefinition, PipelineId, ProfilesConfig, RunId,
};
use ro_protocol::{
    ApplyOutcome, ApplyResult, CallError, Execution, FEATURE_RETIREMENT, Intent, IntentCommand,
    Inventory, PROTOCOL_VERSION, RetireCommand, RetireOutcome, RetireResult, Retirement,
    RetirementState, Watermark, WorkerApi, WorkerInfo, WorkerProfiles,
};
use ro_replication::ReplicationRuntime;
use tracing::{info, warn};

use crate::{ManagerError, PipelineManager, StopOutcome};

#[derive(Debug, Clone)]
pub struct AgentSettings {
    pub worker_id: String,
    /// Most pipelines this process will track; bounds the inventory.
    pub max_pipelines: usize,
    /// Retirement tombstones kept for the whole incarnation; never evicted.
    pub max_retired_assignments: usize,
}

/// The managed-mode front of one worker process. Applies remote intents to
/// the local [`PipelineManager`] in generation order.
#[derive(Debug)]
pub struct Agent<R: ReplicationRuntime> {
    inner: Arc<Inner<R>>,
}

impl<R: ReplicationRuntime> Clone for Agent<R> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

#[derive(Debug)]
struct Inner<R: ReplicationRuntime> {
    manager: PipelineManager<R>,
    profiles: ProfilesConfig,
    settings: AgentSettings,
    incarnation: String,
    started_at: SystemTime,
    // Taken before the manager's lock, never the other way round.
    ledger: Mutex<Ledger>,
}

#[derive(Debug, Default)]
struct Ledger {
    entries: BTreeMap<PipelineId, Entry>,
    /// Retired assignments, oldest first. A tombstone is the barrier: no
    /// start for its assignment is admitted again in this incarnation.
    retirements: Vec<Tombstone>,
    sequence: u64,
    draining: bool,
}

#[derive(Debug)]
struct Entry {
    assignment_id: String,
    assignment_generation: u64,
    definition: PipelineDefinition,
    watermark: Watermark,
    /// Last run admitted or adopted under this assignment.
    last_run: Option<RunId>,
}

#[derive(Debug)]
struct Tombstone {
    record: Retirement,
    /// A verification task is running for it.
    verifying: bool,
}

impl Ledger {
    fn tombstone(&self, assignment_id: &str) -> Option<&Tombstone> {
        self.retirements.iter().find(|t| t.record.assignment_id == assignment_id)
    }

    fn tombstone_mut(&mut self, assignment_id: &str) -> Option<&mut Tombstone> {
        self.retirements.iter_mut().find(|t| t.record.assignment_id == assignment_id)
    }

    /// Highest assignment generation retired for this pipeline.
    fn retired_generation(&self, id: &PipelineId) -> u64 {
        self.retirements
            .iter()
            .filter(|t| &t.record.pipeline_id == id)
            .map(|t| t.record.assignment_generation)
            .max()
            .unwrap_or(0)
    }
}

/// Fresh for every process start.
pub fn new_incarnation() -> String {
    let nanos =
        SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    format!("{:012x}{:04x}", nanos & 0xffff_ffff_ffff, std::process::id() & 0xffff)
}

impl<R: ReplicationRuntime> Agent<R> {
    pub fn new(
        manager: PipelineManager<R>,
        profiles: ProfilesConfig,
        settings: AgentSettings,
        incarnation: impl Into<String>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                manager,
                profiles,
                settings,
                incarnation: incarnation.into(),
                started_at: SystemTime::now(),
                ledger: Mutex::new(Ledger::default()),
            }),
        }
    }

    pub fn worker_id(&self) -> &str {
        &self.inner.settings.worker_id
    }

    pub fn incarnation(&self) -> &str {
        &self.inner.incarnation
    }

    pub fn manager(&self) -> &PipelineManager<R> {
        &self.inner.manager
    }

    /// Refuses new starts from now on; stops and observation still work.
    pub fn begin_drain(&self) {
        self.inner.ledger().draining = true;
        info!("worker draining: new starts are refused");
    }

    pub fn info(&self) -> WorkerInfo {
        let draining = self.inner.ledger().draining;
        let status = self.inner.manager.worker_status();
        WorkerInfo {
            worker_id: self.inner.settings.worker_id.clone(),
            incarnation: self.inner.incarnation.clone(),
            protocol_version: PROTOCOL_VERSION,
            active_executions: status.active_executions,
            max_active_executions: status.max_active_executions,
            unconfirmed_tasks: status.unconfirmed_tasks,
            draining: draining || status.shutting_down,
            started_at: self.inner.started_at,
            features: [FEATURE_RETIREMENT.to_owned()].into(),
            max_retired_assignments: self.inner.settings.max_retired_assignments,
            profiles: WorkerProfiles {
                source: self.inner.profiles.source.keys().cloned().collect(),
                destination: self.inner.profiles.destination.keys().cloned().collect(),
                state: self.inner.profiles.state.keys().cloned().collect(),
            },
        }
    }

    pub fn snapshot(&self) -> Result<Inventory, CallError> {
        let mut ledger = self.inner.ledger();
        if ledger.entries.len() > self.inner.settings.max_pipelines {
            return Err(CallError::TooLarge(format!(
                "{} pipelines tracked, limit {}",
                ledger.entries.len(),
                self.inner.settings.max_pipelines
            )));
        }
        ledger.sequence += 1;
        let executions =
            ledger.entries.iter().map(|(id, entry)| self.inner.execution(id, entry)).collect();
        Ok(Inventory {
            worker_id: self.inner.settings.worker_id.clone(),
            incarnation: self.inner.incarnation.clone(),
            sequence: ledger.sequence,
            executions,
            retirements: ledger.retirements.iter().map(|t| t.record.clone()).collect(),
        })
    }

    pub fn apply_command(&self, command: IntentCommand) -> ApplyResult {
        let (outcome, message, execution) = self.inner.apply(&command);
        ro_telemetry::inc(
            ro_telemetry::WORKER_COMMAND_RESULTS_TOTAL,
            &[("command_kind", "apply"), ("result", outcome.label())],
        );
        let level_warn = matches!(
            outcome,
            ApplyOutcome::WrongTarget | ApplyOutcome::Conflict | ApplyOutcome::Invalid
        );
        if level_warn {
            warn!(pipeline_id = %command.pipeline_id, command_id = %command.command_id,
                generation = command.generation, intent = %command.intent, %outcome, %message,
                "command refused");
        } else {
            info!(pipeline_id = %command.pipeline_id, command_id = %command.command_id,
                generation = command.generation, intent = %command.intent, %outcome, "command applied");
        }
        ApplyResult {
            outcome,
            message,
            worker_id: self.inner.settings.worker_id.clone(),
            incarnation: self.inner.incarnation.clone(),
            command_id: command.command_id,
            execution,
        }
    }

    /// Installs the retirement barrier for one assignment, stops its run and
    /// verifies completion in the background. Replays return the same record.
    pub fn retire_command(&self, command: RetireCommand) -> RetireResult {
        let (outcome, message, retirement, verify) = self.inner.retire(&command);
        ro_telemetry::inc(
            ro_telemetry::WORKER_COMMAND_RESULTS_TOTAL,
            &[("command_kind", "retire"), ("result", outcome.label())],
        );
        if verify {
            let inner = Arc::clone(&self.inner);
            let assignment = command.assignment_id.clone();
            tokio::spawn(async move { inner.verify_retirement(&assignment).await });
        }
        if outcome == RetireOutcome::Recognized {
            info!(pipeline_id = %command.pipeline_id, assignment_id = %command.assignment_id,
                handover_id = %command.handover_id, command_id = %command.command_id,
                state = %retirement.as_ref().map_or("-".into(), |r| r.state.to_string()),
                "retirement recognized");
        } else {
            warn!(pipeline_id = %command.pipeline_id, assignment_id = %command.assignment_id,
                handover_id = %command.handover_id, %outcome, %message, "retirement refused");
        }
        RetireResult {
            outcome,
            message,
            worker_id: self.inner.settings.worker_id.clone(),
            incarnation: self.inner.incarnation.clone(),
            retirement,
        }
    }
}

type Applied = (ApplyOutcome, String, Option<Execution>);

impl<R: ReplicationRuntime> Inner<R> {
    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn execution(&self, id: &PipelineId, entry: &Entry) -> Execution {
        Execution {
            pipeline_id: id.clone(),
            assignment_id: entry.assignment_id.clone(),
            watermark: entry.watermark,
            status: self.manager.status(id).ok(),
        }
    }

    fn apply(&self, c: &IntentCommand) -> Applied {
        use ApplyOutcome as O;
        if c.worker_id != self.settings.worker_id || c.incarnation != self.incarnation {
            return (
                O::WrongTarget,
                format!(
                    "addressed to {}/{}, this is {}/{}",
                    c.worker_id, c.incarnation, self.settings.worker_id, self.incarnation
                ),
                None,
            );
        }
        let mut ledger = self.ledger();
        let id = &c.pipeline_id;
        if ledger.tombstone(&c.assignment_id).is_some() {
            return (
                O::AssignmentRetired,
                format!("assignment {} was retired in this incarnation", c.assignment_id),
                None,
            );
        }
        let retired = ledger.retired_generation(id);
        if c.assignment_generation <= retired {
            return (
                O::AssignmentRetired,
                format!(
                    "assignment generation {} is not newer than retired generation {retired}",
                    c.assignment_generation
                ),
                None,
            );
        }
        if ledger.draining && c.intent == Intent::Running {
            return (O::Draining, "worker is draining; new starts are refused".into(), None);
        }
        if let Some(entry) = ledger.entries.get(id) {
            if entry.assignment_id != c.assignment_id {
                // A newer assignment may replace one that was retired here and
                // whose run is over; anything else is a conflict.
                let replaceable = ledger.tombstone(&entry.assignment_id).is_some()
                    && c.assignment_generation > entry.assignment_generation
                    && entry.definition == c.definition
                    && self.manager.status(id).is_ok_and(|s| {
                        !s.state.is_active() && s.cleanup == CleanupState::Confirmed
                    });
                if !replaceable {
                    return (
                        O::Conflict,
                        "pipeline is known under another assignment".into(),
                        None,
                    );
                }
                info!(pipeline_id = %id, previous = %entry.assignment_id,
                    assignment_id = %c.assignment_id, "newer assignment replaces a retired one");
                ledger.entries.insert(id.clone(), fresh_entry(c));
            }
            let entry = ledger.entries.get(id).expect("present");
            if entry.definition != c.definition {
                return (
                    O::Conflict,
                    "definition differs from the one already applied".into(),
                    None,
                );
            }
        } else {
            if ledger.entries.len() >= self.settings.max_pipelines {
                return (O::Invalid, "worker pipeline limit reached".into(), None);
            }
            let spec = match self.profiles.spec_for(&c.definition) {
                Ok(spec) => spec,
                Err(reason) => return (O::Invalid, reason, None),
            };
            if let Err(err) = self.manager.register(spec) {
                return (O::Invalid, err.to_string(), None);
            }
            ledger.entries.insert(id.clone(), fresh_entry(c));
        }
        let entry = ledger.entries.get_mut(id).expect("present");
        let (outcome, message) = self.advance(id, entry, c);
        let execution = self.execution(id, entry);
        (outcome, message, Some(execution))
    }

    fn advance(
        &self,
        id: &PipelineId,
        entry: &mut Entry,
        c: &IntentCommand,
    ) -> (ApplyOutcome, String) {
        use ApplyOutcome as O;
        let mark = entry.watermark;
        if c.generation < mark.generation {
            return (
                O::StaleGeneration,
                format!("generation {} superseded by {}", c.generation, mark.generation),
            );
        }
        if c.generation == mark.generation {
            if c.intent != mark.intent {
                return (
                    O::Conflict,
                    format!("generation {} is already {}", mark.generation, mark.intent),
                );
            }
            return match c.intent {
                Intent::Stopped => {
                    self.request_stop(id);
                    (O::AlreadyApplied, String::new())
                }
                Intent::Running if mark.admitted_run.is_some() => {
                    (O::AlreadyApplied, String::new())
                }
                Intent::Running => self.admit(id, entry, c.generation, true),
            };
        }
        entry.watermark =
            Watermark { generation: c.generation, intent: c.intent, admitted_run: None };
        match c.intent {
            Intent::Stopped => {
                self.request_stop(id);
                (O::Accepted, String::new())
            }
            Intent::Running => self.admit(id, entry, c.generation, false),
        }
    }

    fn request_stop(&self, id: &PipelineId) {
        let active = self
            .manager
            .status(id)
            .is_ok_and(|s| matches!(s.state, LifecycleState::Starting | LifecycleState::Running));
        if active {
            match self.manager.stop(id) {
                Ok(StopOutcome::Requested { run_id }) => {
                    info!(pipeline_id = %id, %run_id, "stop requested")
                }
                Ok(_) => {}
                Err(err) => warn!(pipeline_id = %id, error = %err, "stop request failed"),
            }
        }
    }

    /// Admits at most one run for the watermark generation.
    fn admit(
        &self,
        id: &PipelineId,
        entry: &mut Entry,
        generation: u64,
        replay: bool,
    ) -> (ApplyOutcome, String) {
        use ApplyOutcome as O;
        let accepted = if replay { O::AlreadyApplied } else { O::Accepted };
        if let Ok(status) = self.manager.status(id) {
            match (status.state, status.run.as_ref()) {
                (LifecycleState::Starting | LifecycleState::Running, Some(run))
                    if !run.stop_requested =>
                {
                    self.manager.assign_generation(id, run.run_id, generation);
                    entry.watermark.admitted_run = Some(run.run_id);
                    entry.last_run = Some(run.run_id);
                    return (accepted, format!("adopted live run {}", run.run_id));
                }
                (LifecycleState::Stopping, _) => {
                    return (O::WaitingForStop, "previous run is still stopping".into());
                }
                _ => {}
            }
        }
        match self.manager.start_for_generation(id, generation) {
            Ok(started) => {
                entry.watermark.admitted_run = Some(started.run_id);
                entry.last_run = Some(started.run_id);
                (O::Accepted, format!("run {} admitted", started.run_id))
            }
            Err(ManagerError::CapacityExhausted { limit }) => {
                (O::CapacityUnavailable, format!("all {limit} execution slots in use"))
            }
            Err(ManagerError::ShuttingDown) => (O::Draining, "worker is shutting down".into()),
            Err(ManagerError::CleanupUnconfirmed { .. }) => (
                O::CleanupUnconfirmed,
                "cleanup of the previous run is unconfirmed; restart the worker process".into(),
            ),
            Err(ManagerError::AlreadyActive { .. }) => {
                (O::WaitingForStop, "previous run is still active".into())
            }
            Err(err) => (O::Invalid, err.to_string()),
        }
    }
}

fn fresh_entry(c: &IntentCommand) -> Entry {
    Entry {
        assignment_id: c.assignment_id.clone(),
        assignment_generation: c.assignment_generation,
        definition: c.definition.clone(),
        // Generation 0 precedes every real intent.
        watermark: Watermark { generation: 0, intent: Intent::Stopped, admitted_run: None },
        last_run: None,
    }
}

type Retired = (RetireOutcome, String, Option<Retirement>, bool);

impl<R: ReplicationRuntime> Inner<R> {
    fn retire(&self, c: &RetireCommand) -> Retired {
        use RetireOutcome as O;
        if c.worker_id != self.settings.worker_id || c.incarnation != self.incarnation {
            let m = format!(
                "addressed to {}/{}, this is {}/{}",
                c.worker_id, c.incarnation, self.settings.worker_id, self.incarnation
            );
            return (O::WrongTarget, m, None, false);
        }
        let mut ledger = self.ledger();
        if let Some(t) = ledger.tombstone_mut(&c.assignment_id) {
            if t.record.handover_id != c.handover_id || t.record.pipeline_id != c.pipeline_id {
                let m = format!("assignment already retired by handover {}", t.record.handover_id);
                return (O::Conflict, m, Some(t.record.clone()), false);
            }
            // A failed probe may be retried; a barrier is never lifted.
            let verify = t.record.state == RetirementState::Blocked
                && t.record.cleanup_confirmed
                && t.record.unresolved_effects.is_none()
                && !t.verifying;
            if verify {
                t.verifying = true;
                t.record.state = RetirementState::Retiring;
            }
            return (O::Recognized, String::new(), Some(t.record.clone()), verify);
        }
        if ledger.retirements.len() >= self.settings.max_retired_assignments {
            let m = format!(
                "{} retirements recorded, the limit for this incarnation; restart the worker",
                ledger.retirements.len()
            );
            return (O::HistoryFull, m, None, false);
        }
        let now = SystemTime::now();
        let mut record = Retirement {
            pipeline_id: c.pipeline_id.clone(),
            assignment_id: c.assignment_id.clone(),
            assignment_generation: c.assignment_generation,
            handover_id: c.handover_id.clone(),
            command_id: c.command_id.clone(),
            state: RetirementState::Retired,
            last_run: None,
            cleanup_confirmed: true,
            unresolved_effects: None,
            detail: "the assignment never ran in this incarnation".into(),
            recognized_at: now,
            completed_at: Some(now),
        };
        let current =
            ledger.entries.get(&c.pipeline_id).filter(|e| e.assignment_id == c.assignment_id);
        let verify = match current {
            Some(entry) if entry.definition != c.definition => {
                return (
                    O::Conflict,
                    "definition differs from the assignment's".into(),
                    None,
                    false,
                );
            }
            Some(entry) => {
                record.last_run = entry.last_run;
                if entry.last_run.is_some() {
                    record.state = RetirementState::Retiring;
                    record.detail = "stopping the assignment's run".into();
                    record.completed_at = None;
                    // Under the ledger lock: a start admitted before this is
                    // covered, every later one is refused by the tombstone.
                    self.request_stop(&c.pipeline_id);
                    true
                } else {
                    false
                }
            }
            None => false,
        };
        info!(pipeline_id = %c.pipeline_id, assignment_id = %c.assignment_id,
            handover_id = %c.handover_id, last_run = ?record.last_run,
            "retirement barrier installed");
        ledger.retirements.push(Tombstone { record: record.clone(), verifying: verify });
        (O::Recognized, String::new(), Some(record), verify)
    }

    /// Waits for the assignment's run to end, then checks the cleanup report
    /// and the runtime's quiescence probe. Only both together retire it.
    async fn verify_retirement(&self, assignment_id: &str) {
        let Some(id) = self.ledger().tombstone(assignment_id).map(|t| t.record.pipeline_id.clone())
        else {
            return;
        };
        let mut changes = self.manager.subscribe();
        let status = loop {
            changes.borrow_and_update();
            match self.manager.status(&id) {
                Ok(s) if s.state.is_active() => {}
                Ok(s) => break Some(s),
                Err(_) => break None,
            }
            if changes.changed().await.is_err() {
                break None;
            }
        };
        let (state, detail, cleanup, unresolved) = match status {
            None => {
                (RetirementState::Blocked, "pipeline status unavailable".to_owned(), false, None)
            }
            Some(s) if s.cleanup == CleanupState::Unconfirmed => (
                RetirementState::Blocked,
                "the run's cleanup is unconfirmed; restart the worker process".to_owned(),
                false,
                None,
            ),
            Some(s) if s.unresolved_effects.is_some() => {
                let reason = s.unresolved_effects.clone().unwrap_or_default();
                (
                    RetirementState::Blocked,
                    format!("external effects unresolved: {reason}"),
                    true,
                    Some(reason),
                )
            }
            Some(_) => match self.manager.verify_quiescence(&id).await {
                Ok(detail) => (RetirementState::Retired, detail, true, None),
                Err(reason) => {
                    (RetirementState::Blocked, format!("quiescence probe: {reason}"), true, None)
                }
            },
        };
        let mut ledger = self.ledger();
        if let Some(t) = ledger.tombstone_mut(assignment_id) {
            t.verifying = false;
            t.record.state = state;
            t.record.detail = detail;
            t.record.cleanup_confirmed = cleanup;
            t.record.unresolved_effects = unresolved;
            t.record.completed_at = Some(SystemTime::now());
            let elapsed = t.record.recognized_at.elapsed().unwrap_or_default();
            let outcome = if state == RetirementState::Retired { "retired" } else { "blocked" };
            ro_telemetry::observe(
                ro_telemetry::WORKER_RETIREMENT_DURATION_SECONDS,
                &[("outcome", outcome)],
                elapsed,
            );
            if state == RetirementState::Retired {
                info!(pipeline_id = %id, %assignment_id, "assignment retired; quiescence verified");
            } else {
                warn!(pipeline_id = %id, %assignment_id, detail = %t.record.detail,
                    "retirement blocked; the barrier stays");
            }
        }
    }
}

impl<R: ReplicationRuntime> WorkerApi for Agent<R> {
    async fn describe(&self) -> Result<WorkerInfo, CallError> {
        Ok(self.info())
    }

    async fn inventory(&self) -> Result<Inventory, CallError> {
        self.snapshot()
    }

    async fn apply(&self, command: IntentCommand) -> Result<ApplyResult, CallError> {
        Ok(self.apply_command(command))
    }

    async fn retire(&self, command: RetireCommand) -> Result<RetireResult, CallError> {
        Ok(self.retire_command(command))
    }
}
