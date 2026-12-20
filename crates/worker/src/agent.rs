use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::SystemTime,
};

use ro_common::{LifecycleState, PipelineDefinition, PipelineId, ProfilesConfig};
use ro_protocol::{
    ApplyOutcome, ApplyResult, CallError, Execution, Intent, IntentCommand, Inventory,
    PROTOCOL_VERSION, Watermark, WorkerApi, WorkerInfo, WorkerProfiles,
};
use ro_replication::ReplicationRuntime;
use tracing::{info, warn};

use crate::{ManagerError, PipelineManager, StopOutcome};

#[derive(Debug, Clone)]
pub struct AgentSettings {
    pub worker_id: String,
    /// Most pipelines this process will track; bounds the inventory.
    pub max_pipelines: usize,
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
    sequence: u64,
    draining: bool,
}

#[derive(Debug)]
struct Entry {
    assignment_id: String,
    definition: PipelineDefinition,
    watermark: Watermark,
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
        })
    }

    pub fn apply_command(&self, command: IntentCommand) -> ApplyResult {
        let (outcome, message, execution) = self.inner.apply(&command);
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
        if ledger.draining && c.intent == Intent::Running {
            return (O::Draining, "worker is draining; new starts are refused".into(), None);
        }
        let id = &c.pipeline_id;
        if let Some(entry) = ledger.entries.get(id) {
            if entry.assignment_id != c.assignment_id {
                return (O::Conflict, "pipeline is known under another assignment".into(), None);
            }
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
            ledger.entries.insert(
                id.clone(),
                Entry {
                    assignment_id: c.assignment_id.clone(),
                    definition: c.definition.clone(),
                    // Generation 0 precedes every real intent.
                    watermark: Watermark {
                        generation: 0,
                        intent: Intent::Stopped,
                        admitted_run: None,
                    },
                },
            );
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
}
