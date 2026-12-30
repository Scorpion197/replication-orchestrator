mod error;
mod supervisor;

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime},
};

pub use error::{
    ManagerError, ShutdownOutcome, ShutdownReport, StartAccepted, StopOutcome, WaitError,
};
use ro_common::{
    CleanupState, Config, ConfigError, ErrorReport, FailureKind, LifecycleState, PipelineId,
    PipelineSpec, PipelineStatus, RunId, RunInfo, WorkerSettings,
};
use ro_replication::{EffectsReport, Phase, ReplicationRuntime};
use supervisor::Termination;
use tokio::sync::watch;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{Instrument, error, info, info_span, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerStatus {
    pub active_executions: usize,
    pub max_active_executions: usize,
    pub unconfirmed_tasks: usize,
    pub shutting_down: bool,
}

#[derive(Debug)]
pub struct PipelineManager<R: ReplicationRuntime> {
    inner: Arc<Inner<R>>,
}

impl<R: ReplicationRuntime> Clone for PipelineManager<R> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

#[derive(Debug)]
struct Inner<R> {
    runtime: R,
    settings: WorkerSettings,
    // Single lock for all lifecycle state; never held across .await.
    state: Mutex<State>,
    supervisors: TaskTracker,
    changes: watch::Sender<u64>,
}

#[derive(Debug)]
struct State {
    pipelines: BTreeMap<PipelineId, Entry>,
    active: usize,
    unconfirmed_tasks: usize,
    shutting_down: bool,
    shutdown_targets: Vec<(PipelineId, RunId)>,
    next_run_id: u64,
    version: u64,
}

#[derive(Debug)]
struct Entry {
    spec: Arc<PipelineSpec>,
    state: LifecycleState,
    attempts: u64,
    run: Option<RunInfo>,
    token: Option<CancellationToken>,
    last_error: Option<ErrorReport>,
    cleanup: CleanupState,
    effects: EffectsReport,
    version: u64,
}

impl Entry {
    fn snapshot(&self) -> PipelineStatus {
        PipelineStatus {
            id: self.spec.id.clone(),
            etl_pipeline_id: self.spec.etl_pipeline_id.clone(),
            state: self.state,
            run: self.run.clone(),
            last_error: self.last_error.clone(),
            cleanup: self.cleanup,
            unresolved_effects: if self.state.is_active() { None } else { self.effects.get() },
            version: self.version,
        }
    }

    fn current_run_id(&self) -> Option<RunId> {
        self.run.as_ref().filter(|_| self.state.is_active()).map(|r| r.run_id)
    }

    fn request_stop(&mut self) -> bool {
        if !matches!(self.state, LifecycleState::Starting | LifecycleState::Running) {
            return false;
        }
        self.state = LifecycleState::Stopping;
        if let Some(run) = self.run.as_mut() {
            run.stop_requested = true;
        }
        if let Some(token) = &self.token {
            token.cancel();
        }
        true
    }
}

impl State {
    fn bump(&mut self, id: &PipelineId) -> u64 {
        self.version += 1;
        let version = self.version;
        if let Some(entry) = self.pipelines.get_mut(id) {
            entry.version = version;
        }
        version
    }
}

fn new_entry(spec: PipelineSpec) -> Entry {
    Entry {
        spec: Arc::new(spec),
        state: LifecycleState::Pending,
        attempts: 0,
        run: None,
        token: None,
        last_error: None,
        cleanup: CleanupState::Confirmed,
        effects: EffectsReport::default(),
        version: 0,
    }
}

fn transition(entry: &mut Entry, next: LifecycleState) {
    let current = entry.state;
    assert!(
        current.can_transition_to(next),
        "invalid lifecycle transition {current} -> {next} for pipeline {}",
        entry.spec.id
    );
    entry.state = next;
}

impl<R: ReplicationRuntime> PipelineManager<R> {
    pub fn new(
        runtime: R,
        settings: WorkerSettings,
        pipelines: Vec<PipelineSpec>,
    ) -> Result<Self, ConfigError> {
        let config = Config { worker: settings, pipelines };
        config.validate()?;
        let Config { worker: settings, pipelines } = config;
        let pipelines =
            pipelines.into_iter().map(|spec| (spec.id.clone(), new_entry(spec))).collect();
        let state = State {
            pipelines,
            active: 0,
            unconfirmed_tasks: 0,
            shutting_down: false,
            shutdown_targets: Vec::new(),
            next_run_id: 1,
            version: 0,
        };
        let (changes, _) = watch::channel(0);
        Ok(Self {
            inner: Arc::new(Inner {
                runtime,
                settings,
                state: Mutex::new(state),
                supervisors: TaskTracker::new(),
                changes,
            }),
        })
    }

    pub fn register(&self, spec: PipelineSpec) -> Result<bool, ManagerError> {
        let mut st = self.inner.lock();
        if st.pipelines.contains_key(&spec.id) {
            return Ok(false);
        }
        let mut pipelines: Vec<PipelineSpec> =
            st.pipelines.values().map(|e| PipelineSpec::clone(&e.spec)).collect();
        pipelines.push(spec);
        Config { worker: self.inner.settings.clone(), pipelines: pipelines.clone() }
            .validate()
            .map_err(ManagerError::Rejected)?;
        let spec = pipelines.pop().expect("pushed above");
        let id = spec.id.clone();
        info!(pipeline_id = %id, etl_pipeline_id = %spec.etl_pipeline_id, "pipeline registered");
        st.pipelines.insert(id.clone(), new_entry(spec));
        let version = st.bump(&id);
        drop(st);
        self.inner.changes.send_replace(version);
        Ok(true)
    }

    pub fn start(&self, id: &PipelineId) -> Result<StartAccepted, ManagerError> {
        self.start_run(id, None)
    }

    pub fn start_for_generation(
        &self,
        id: &PipelineId,
        generation: u64,
    ) -> Result<StartAccepted, ManagerError> {
        self.start_run(id, Some(generation))
    }

    pub fn assign_generation(&self, id: &PipelineId, run_id: RunId, generation: u64) -> bool {
        let mut st = self.inner.lock();
        let Some(entry) = st.pipelines.get_mut(id) else { return false };
        if entry.current_run_id() != Some(run_id) {
            return false;
        }
        if let Some(run) = entry.run.as_mut() {
            run.generation = Some(generation);
        }
        let version = st.bump(id);
        drop(st);
        self.inner.changes.send_replace(version);
        true
    }

    fn start_run(
        &self,
        id: &PipelineId,
        generation: Option<u64>,
    ) -> Result<StartAccepted, ManagerError> {
        let result = self.start_run_inner(id, generation);
        let label = match &result {
            Ok(_) => "started",
            Err(ManagerError::NotFound(_)) => "not_found",
            Err(ManagerError::AlreadyActive { .. }) => "already_active",
            Err(ManagerError::CapacityExhausted { .. }) => "capacity",
            Err(ManagerError::ShuttingDown) => "shutting_down",
            Err(ManagerError::CleanupUnconfirmed { .. }) => "cleanup_unconfirmed",
            Err(_) => "rejected",
        };
        ro_telemetry::inc(ro_telemetry::WORKER_RUN_STARTS_TOTAL, &[("result", label)]);
        result
    }

    fn start_run_inner(
        &self,
        id: &PipelineId,
        generation: Option<u64>,
    ) -> Result<StartAccepted, ManagerError> {
        let inner = &self.inner;
        let mut st = inner.lock();
        let limit = inner.settings.max_active_executions;
        let active = st.active;
        let shutting_down = st.shutting_down;
        let run_id = RunId(st.next_run_id);

        let entry = st.pipelines.get_mut(id).ok_or_else(|| ManagerError::NotFound(id.clone()))?;
        if entry.state.is_active() {
            return Err(ManagerError::AlreadyActive { id: id.clone(), state: entry.state });
        }
        if shutting_down {
            return Err(ManagerError::ShuttingDown);
        }
        if entry.cleanup == CleanupState::Unconfirmed {
            return Err(ManagerError::CleanupUnconfirmed { id: id.clone() });
        }
        if active >= limit {
            return Err(ManagerError::CapacityExhausted { limit });
        }

        transition(entry, LifecycleState::Starting);
        entry.attempts += 1;
        let attempt = entry.attempts;
        let token = CancellationToken::new();
        entry.token = Some(token.clone());
        let effects = EffectsReport::default();
        entry.effects = effects.clone();
        entry.run = Some(RunInfo {
            run_id,
            attempt,
            started_at: SystemTime::now(),
            ready_at: None,
            ended_at: None,
            stop_requested: false,
            generation,
        });
        let spec = Arc::clone(&entry.spec);
        st.next_run_id += 1;
        st.active += 1;
        let version = st.bump(id);

        let span = info_span!(
            "pipeline",
            pipeline_id = %id,
            run_id = %run_id,
            etl_pipeline_id = %spec.etl_pipeline_id
        );
        span.in_scope(|| {
            if attempt > 1 {
                info!(attempt, "restart accepted; reusing ETL identity and durable state");
            } else {
                info!(attempt, "start accepted");
            }
        });
        // Spawned under the lock so a concurrent shutdown cannot miss it.
        inner.supervisors.spawn(
            supervisor::supervise(Arc::clone(inner), id.clone(), run_id, spec, token, effects)
                .instrument(span),
        );
        drop(st);
        inner.changes.send_replace(version);
        Ok(StartAccepted { run_id, attempt })
    }

    pub fn stop(&self, id: &PipelineId) -> Result<StopOutcome, ManagerError> {
        let inner = &self.inner;
        let mut st = inner.lock();
        let entry = st.pipelines.get_mut(id).ok_or_else(|| ManagerError::NotFound(id.clone()))?;
        let outcome = match entry.state {
            LifecycleState::Pending => {
                transition(entry, LifecycleState::Stopped);
                StopOutcome::StoppedBeforeStart
            }
            LifecycleState::Starting | LifecycleState::Running => {
                let run_id = entry.current_run_id().expect("active entry has a run");
                entry.request_stop();
                info!(pipeline_id = %id, %run_id, "stop requested");
                StopOutcome::Requested { run_id }
            }
            LifecycleState::Stopping => StopOutcome::AlreadyStopping {
                run_id: entry.current_run_id().expect("active entry has a run"),
            },
            LifecycleState::Stopped => StopOutcome::AlreadyStopped,
            LifecycleState::Failed => StopOutcome::NotActive,
        };
        if matches!(outcome, StopOutcome::StoppedBeforeStart | StopOutcome::Requested { .. }) {
            let version = st.bump(id);
            drop(st);
            inner.changes.send_replace(version);
        }
        Ok(outcome)
    }

    /// Runs the runtime's read-only quiescence probe for this pipeline.
    pub async fn verify_quiescence(&self, id: &PipelineId) -> Result<String, String> {
        let spec = {
            let st = self.inner.lock();
            match st.pipelines.get(id) {
                Some(entry) => Arc::clone(&entry.spec),
                None => return Err(format!("pipeline {id} is not registered")),
            }
        };
        self.inner.runtime.verify_quiescence(spec).await
    }

    pub fn status(&self, id: &PipelineId) -> Result<PipelineStatus, ManagerError> {
        let st = self.inner.lock();
        st.pipelines.get(id).map(Entry::snapshot).ok_or_else(|| ManagerError::NotFound(id.clone()))
    }

    pub fn list(&self) -> Vec<PipelineStatus> {
        self.inner.lock().pipelines.values().map(Entry::snapshot).collect()
    }

    pub fn worker_status(&self) -> WorkerStatus {
        let st = self.inner.lock();
        WorkerStatus {
            active_executions: st.active,
            max_active_executions: self.inner.settings.max_active_executions,
            unconfirmed_tasks: st.unconfirmed_tasks,
            shutting_down: st.shutting_down,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.inner.changes.subscribe()
    }

    pub async fn wait_for(
        &self,
        id: &PipelineId,
        deadline: Duration,
        predicate: impl Fn(&PipelineStatus) -> bool,
    ) -> Result<PipelineStatus, WaitError> {
        let mut changes = self.subscribe();
        let wait = async {
            loop {
                changes.borrow_and_update();
                let status = self.status(id)?;
                if predicate(&status) {
                    return Ok(status);
                }
                if changes.changed().await.is_err() {
                    return Ok(status);
                }
            }
        };
        match tokio::time::timeout(deadline, wait).await {
            Ok(result) => result,
            Err(_) => Err(WaitError::Timeout {
                id: id.clone(),
                last_state: self.status(id).map(|s| s.state).unwrap_or(LifecycleState::Failed),
            }),
        }
    }

    pub async fn shutdown(&self) -> ShutdownReport {
        let inner = &self.inner;
        {
            let mut st = inner.lock();
            if !st.shutting_down {
                st.shutting_down = true;
                let mut targets = Vec::new();
                for (id, entry) in &mut st.pipelines {
                    if let Some(run_id) = entry.current_run_id() {
                        entry.request_stop();
                        targets.push((id.clone(), run_id));
                    }
                }
                info!(active = targets.len(), "worker shutdown started; new starts rejected");
                st.shutdown_targets = targets;
                st.version += 1;
                let version = st.version;
                for (id, _) in st.shutdown_targets.clone() {
                    if let Some(entry) = st.pipelines.get_mut(&id) {
                        entry.version = version;
                    }
                }
                inner.changes.send_replace(version);
            }
        }
        inner.supervisors.close();
        let bound = inner.settings.shutdown.worker_shutdown_bound();
        let timed_out = tokio::time::timeout(bound, inner.supervisors.wait()).await.is_err();
        if timed_out {
            error!(
                bound_ms = bound.as_millis() as u64,
                "supervisors still running at shutdown deadline"
            );
        }

        let st = inner.lock();
        let outcomes = st
            .shutdown_targets
            .iter()
            .filter_map(|(id, run_id)| {
                let entry = st.pipelines.get(id)?;
                let error = entry.last_error.clone().filter(|e| e.run_id == *run_id);
                let same_run = entry.run.as_ref().is_some_and(|r| r.run_id == *run_id);
                Some(ShutdownOutcome {
                    id: id.clone(),
                    run_id: *run_id,
                    final_state: if same_run { entry.state } else { LifecycleState::Failed },
                    cleanup: entry.cleanup,
                    error,
                })
            })
            .collect();
        ShutdownReport { outcomes, unconfirmed_tasks: st.unconfirmed_tasks, timed_out }
    }
}

impl<R> Inner<R> {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn mark_running(&self, id: &PipelineId, run_id: RunId) {
        let mut st = self.lock();
        let Some(entry) = st.pipelines.get_mut(id) else { return };
        if entry.current_run_id() != Some(run_id) {
            warn!("stale readiness report ignored");
            return;
        }
        if let Some(run) = entry.run.as_mut() {
            run.ready_at = Some(SystemTime::now());
        }
        if entry.state == LifecycleState::Starting {
            transition(entry, LifecycleState::Running);
            info!("execution ready; pipeline running");
        } else {
            info!(state = %entry.state, "execution ready, but a stop is already in progress");
        }
        let version = st.bump(id);
        drop(st);
        self.changes.send_replace(version);
    }

    fn finish(&self, id: &PipelineId, run_id: RunId, termination: Termination) {
        let grace = self.settings.shutdown.stop_grace_period();
        let mut st = self.lock();
        let Some(entry) = st.pipelines.get_mut(id) else { return };
        // Reports from an older run must not touch the current one.
        if entry.current_run_id() != Some(run_id) {
            warn!("stale completion report ignored");
            return;
        }
        let stop_requested = entry.run.as_ref().is_some_and(|r| r.stop_requested);

        let category = match &termination {
            Termination::Returned(Err(err)) => Some(match err.kind {
                ro_replication::ErrorKind::Config => "config",
                ro_replication::ErrorKind::Secret => "secret",
                ro_replication::ErrorKind::Source => "source",
                ro_replication::ErrorKind::Destination => "destination",
                ro_replication::ErrorKind::Engine => "engine",
            }),
            Termination::Panicked(_) => Some("panic"),
            Termination::Aborted { .. } => Some("cancel"),
            Termination::Returned(Ok(())) => None,
        };
        if let Some(category) = category {
            ro_telemetry::inc(
                ro_telemetry::WORKER_REPLICATION_ERRORS_TOTAL,
                &[("category", category)],
            );
        }
        let (next, failure, cleanup, joined) = match termination {
            Termination::Returned(Ok(())) if stop_requested => {
                (LifecycleState::Stopped, None, CleanupState::Confirmed, true)
            }
            Termination::Returned(Ok(())) => (
                LifecycleState::Failed,
                Some((
                    FailureKind::UnexpectedCompletion,
                    "execution returned successfully without a stop request".to_owned(),
                )),
                CleanupState::Confirmed,
                true,
            ),
            Termination::Returned(Err(err)) => {
                let kind = match err.phase {
                    Phase::Startup => FailureKind::StartupFailed,
                    Phase::Execution => FailureKind::ExecutionError,
                    Phase::Shutdown => FailureKind::ShutdownError,
                };
                (
                    LifecycleState::Failed,
                    Some((kind, err.to_string())),
                    CleanupState::Confirmed,
                    true,
                )
            }
            Termination::Panicked(message) => (
                LifecycleState::Failed,
                Some((
                    FailureKind::Panicked,
                    format!("execution task panicked: {message}; engine cleanup not confirmed"),
                )),
                CleanupState::Unconfirmed,
                true,
            ),
            Termination::Aborted { confirmed } => (
                LifecycleState::Failed,
                Some((
                    FailureKind::ForcedCancellation,
                    if confirmed {
                        format!(
                            "did not stop within the {grace:?} grace period; task aborted, ETL \
                             drain and destination teardown not confirmed"
                        )
                    } else {
                        format!(
                            "did not stop within the {grace:?} grace period and did not \
                             terminate after abort; task abandoned and still holds a capacity slot"
                        )
                    },
                )),
                CleanupState::Unconfirmed,
                confirmed,
            ),
        };

        transition(entry, next);
        entry.token = None;
        entry.cleanup = cleanup;
        let now = SystemTime::now();
        if let Some(run) = entry.run.as_mut() {
            run.ended_at = Some(now);
        }
        let class = match &failure {
            None => "stopped",
            Some((FailureKind::StartupFailed, _)) => "startup_failed",
            Some((FailureKind::ExecutionError, _)) => "execution_error",
            Some((FailureKind::UnexpectedCompletion, _)) => "unexpected_completion",
            Some((FailureKind::Panicked, _)) => "panicked",
            Some((FailureKind::ShutdownError, _)) => "shutdown_error",
            Some((FailureKind::ForcedCancellation, _)) => "forced_cancellation",
        };
        ro_telemetry::inc(ro_telemetry::WORKER_RUN_EXITS_TOTAL, &[("class", class)]);
        match &failure {
            None => info!("execution stopped cleanly"),
            Some((kind, message)) => {
                error!(failure = %kind, error = %message, cleanup = ?cleanup, "execution failed");
            }
        }
        if let Some((kind, message)) = failure {
            entry.last_error = Some(ErrorReport { kind, message, run_id, at: now });
        }
        if joined {
            st.active -= 1;
        } else {
            st.unconfirmed_tasks += 1;
        }
        let version = st.bump(id);
        drop(st);
        self.changes.send_replace(version);
    }
}
