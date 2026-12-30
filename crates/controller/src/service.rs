use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use chrono::{DateTime, Utc};
use ro_common::{
    CleanupState, ConfigIssue, LifecycleState, PipelineId, PipelineStatus, RuntimeOptions,
};
use ro_protocol::{Execution, Intent, PROTOCOL_VERSION, WorkerApi};
use ro_store::{
    Applied, AssignmentOrigin, Catalog, ConfigAdoption, ConfigOutcome, Created, DesiredState,
    Keyed, Mutation, PipelineRecord, Recovery, RequestKey, StoreError, StoredResponse,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::{
    assess::{Action, Assessment, Condition, Inputs, ObservedState, Placement, assess, run_label},
    config::ControllerSettings,
    fleet::{Connectivity, Fleet, Verification, WorkerSlot, WorkerState},
    membership::SharedObservations,
    outbox::Faults,
    profiles::{CreatePipeline, Profiles},
    scheduling::{self, PlacementConfig, ResourceRequest, Waits},
};

tokio::task_local! {
    /// Idempotency key of the API request being handled, if any.
    pub(crate) static REQUEST: RequestKey;
}

/// State shared between the API and the reconcilers of one control-plane instance.
#[derive(Debug, Default)]
pub struct Health {
    pub reconciler_running: AtomicBool,
    pub scheduler_running: AtomicBool,
    pub accepting: AtomicBool,
    /// Why this replica may not mutate: its configuration differs from the
    /// adopted one. `None` when compatible.
    config_problem: Mutex<Option<String>>,
    notes: Mutex<HashMap<PipelineId, String>>,
}

impl Health {
    pub fn set_config_problem(&self, problem: Option<String>) {
        *self.config_problem.lock().unwrap_or_else(PoisonError::into_inner) = problem;
    }

    pub fn config_problem(&self) -> Option<String> {
        self.config_problem.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Remembers why a worker last refused a command for this pipeline.
    pub fn note(&self, id: &PipelineId, message: Option<String>) {
        let mut notes = self.notes.lock().unwrap_or_else(PoisonError::into_inner);
        match message {
            Some(m) => notes.insert(id.clone(), m),
            None => notes.remove(id),
        };
    }

    fn note_for(&self, id: &PipelineId) -> Option<String> {
        self.notes.lock().unwrap_or_else(PoisonError::into_inner).get(id).cloned()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    #[error("invalid pipeline definition")]
    Invalid(Vec<ConfigIssue>),
    #[error("invalid resource declaration")]
    InvalidResources(Vec<ConfigIssue>),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("retry rejected: {0}")]
    RetryPrecondition(&'static str),
    #[error("worker {0} is not in the roster")]
    UnknownWorker(String),
    #[error("recovery rejected: {0}")]
    RecoveryPrecondition(String),
    #[error("worker observation unavailable: {0}")]
    WorkerUnavailable(String),
    #[error("incompatible worker: {0}")]
    Incompatible(String),
    #[error("control plane is shutting down")]
    ShuttingDown,
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("handover rejected: {0}")]
    HandoverPrecondition(String),
    #[error("configuration mismatch: {0}")]
    ConfigMismatch(String),
    /// Not an error: the request's key already committed; answer with this.
    #[error("replayed response")]
    Replayed(StoredResponse),
}

#[derive(Debug)]
pub struct Controller<S, W> {
    pub store: S,
    pub fleet: Fleet<W>,
    pub profiles: Arc<Profiles>,
    pub settings: ControllerSettings,
    pub health: Arc<Health>,
    /// Bumped on every committed intent change; wakes the reconcilers.
    pub intents: watch::Sender<u64>,
    pub placement: PlacementConfig,
    /// Latest scheduling and admission waits, for status only.
    pub waits: Waits,
    /// Fresh for every boot; the identity in claims, events and diagnostics.
    pub incarnation: String,
    pub replica_id: String,
    pub shared: SharedObservations,
    pub faults: Faults,
    tokens: AtomicU64,
}

#[derive(Debug, Serialize)]
pub struct IntentView {
    pub id: PipelineId,
    pub desired_state: DesiredState,
    pub generation: u64,
    pub changed: bool,
}

#[derive(Debug, Serialize)]
pub struct PipelineView {
    pub id: PipelineId,
    pub etl_identity: String,
    pub source_profile: String,
    pub publication: String,
    pub destination_profile: String,
    pub destination_namespace: String,
    pub state_profile: String,
    pub options: RuntimeOptions,
    pub desired_state: DesiredState,
    pub generation: u64,
    pub assignment: Option<AssignmentView>,
    pub observed_state: ObservedState,
    pub condition: Condition,
    pub reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Whether `observed_state` and `run` come from a fresh, verified observation.
    pub observation_fresh: bool,
    /// The replica whose shared observation this status uses, when this
    /// replica's own observation of the worker is not fresh.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_via: Option<String>,
    pub observed_incarnation: Option<String>,
    pub last_observed_at: Option<DateTime<Utc>>,
    /// From the last observation, when the current one is not trustworthy.
    /// Historical: it does not prove the execution is still in that state.
    pub last_known_state: Option<ObservedState>,
    pub watermark: Option<WatermarkView>,
    pub run: Option<RunView>,
    pub last_known_run: Option<RunView>,
    pub last_run_error: Option<RunErrorView>,
    pub failure: Option<FailureView>,
    pub dispatch: Option<DispatchView>,
    pub scheduling: SchedulingView,
    /// Active handover, if any.
    pub handover: Option<ActiveHandoverView>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct ActiveHandoverView {
    pub handover_id: String,
    pub phase: ro_store::HandoverPhase,
    /// Ordinary dispatch to the current assignment is frozen.
    pub dispatch_frozen: bool,
    pub target_hold: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AssignmentView {
    pub worker_id: String,
    pub assignment_id: String,
    /// 1 for the first binding, +1 per handover cutover.
    pub assignment_generation: u64,
    pub assigned_at: DateTime<Utc>,
    pub origin: AssignmentOrigin,
    pub authorized_incarnation: Option<String>,
    /// Decision metadata of an automatic placement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement: Option<serde_json::Value>,
}

/// Placement and admission status. Logical quota units, not measured slots.
#[derive(Debug, Serialize)]
pub struct SchedulingView {
    /// Stable reason code, e.g. waiting_for_source_budget or converged.
    pub condition: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub source_cluster_id: Option<String>,
    pub slot_demand: Option<u32>,
    pub slot_demand_basis: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub required_slot_units: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available_slot_units: Option<u32>,
    pub source_reserved: bool,
    pub execution_reserved: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_reservation: Option<ReservationView>,
    pub queue_position: Option<u64>,
    pub queued_at: Option<DateTime<Utc>>,
    /// Age of the current wait reason, when waiting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_since: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct ReservationView {
    pub worker_id: String,
    pub incarnation: String,
    pub generation: u64,
    pub origin: String,
    pub reserved_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct SourceBudgetView {
    pub cluster_id: String,
    pub profiles: Vec<String>,
    pub managed_slot_budget: u32,
    pub reserved_slot_units: u32,
    pub available_slot_units: u32,
    pub over_budget: bool,
    pub bindings: usize,
    pub revision: String,
}

#[derive(Debug, Serialize)]
pub struct QueueEntryView {
    pub id: PipelineId,
    pub generation: u64,
    pub queue_position: Option<u64>,
    pub queued_at: Option<DateTime<Utc>>,
    pub wait_age_ms: Option<u64>,
    /// Bound worker when waiting for admission; `None` when waiting for placement.
    pub worker_id: Option<String>,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct QueueView {
    pub total: usize,
    pub limit: usize,
    pub entries: Vec<QueueEntryView>,
}

#[derive(Debug, Serialize)]
pub struct WatermarkView {
    pub generation: u64,
    pub intent: String,
    pub admitted_run: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DispatchView {
    pub generation: u64,
    pub intent: DesiredState,
    pub incarnation: String,
    pub command_id: String,
    pub dispatched_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct RunView {
    pub run_id: String,
    pub generation: Option<u64>,
    pub attempt: u64,
    pub started_at: DateTime<Utc>,
    pub ready_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub stop_requested: bool,
    pub cleanup: &'static str,
}

#[derive(Debug, Serialize)]
pub struct RunErrorView {
    pub run_id: String,
    pub kind: String,
    pub message: String,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct FailureView {
    pub generation: u64,
    pub run_id: String,
    pub kind: String,
    pub message: String,
    pub cleanup: &'static str,
    pub at: DateTime<Utc>,
    /// Whether it blocks the current generation.
    pub blocking: bool,
}

#[derive(Debug, Serialize)]
pub struct WorkerView {
    pub id: String,
    pub endpoint: String,
    /// Combined summary: unknown, reachable, suspect, unreachable, stale,
    /// draining, identity_conflict, incompatible or recovery_required.
    pub status: &'static str,
    pub connectivity: Connectivity,
    /// Why the responding process may not receive commands, if it may not.
    pub condition: Option<String>,
    pub authorized_incarnation: Option<String>,
    pub observed_incarnation: Option<String>,
    pub protocol_version: Option<u32>,
    pub capacity: Option<CapacityView>,
    pub draining: Option<bool>,
    pub observation_fresh: bool,
    pub last_observed_at: Option<DateTime<Utc>>,
    pub observation_age_ms: Option<u64>,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
    pub executions: Option<usize>,
    pub assigned_pipelines: Vec<PipelineId>,
    pub recovery: Option<RecoveryView>,
    pub budget: WorkerBudgetView,
    /// Controller-side maintenance (drain); distinct from `draining`, which
    /// is the worker process shutting down.
    pub maintenance: bool,
    pub maintenance_since: Option<DateTime<Utc>>,
    pub maintenance_reason: Option<String>,
    /// Pipelines holding a handover target unit here.
    pub target_holds: Vec<PipelineId>,
    /// Retirement tombstones reported by the current incarnation.
    pub retirements: Option<usize>,
    pub features: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct WorkerBudgetView {
    pub configured_limit: u32,
    /// Last fresh report; `None` when not freshly observed.
    pub reported_limit: Option<u32>,
    /// min(configured, reported); 0 without a fresh report.
    pub effective_limit: u32,
    pub reserved_executions: u32,
    pub over_budget: bool,
    /// Why no new work is placed or admitted here, if none is.
    pub placement_blocker: Option<&'static str>,
    /// Live executions without a matching reservation.
    pub inconsistent: Option<String>,
    pub capabilities: CapabilitiesView,
}

#[derive(Debug, Serialize)]
pub struct CapabilitiesView {
    pub sources: Vec<String>,
    pub destinations: Vec<String>,
    pub states: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct CapacityView {
    pub active_executions: usize,
    pub max_active_executions: usize,
    pub unconfirmed_tasks: usize,
}

#[derive(Debug, Serialize)]
pub struct RecoveryView {
    pub previous_incarnation: String,
    pub reason: Option<String>,
    pub recovered_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoverRequest {
    pub expected_incarnation: String,
    pub replacement_incarnation: String,
    /// The operator's attestation that the previous process has exited.
    pub previous_process_terminated: bool,
    pub reason: String,
    /// Required when the previous incarnation's last state is unknown or uncertain.
    #[serde(default)]
    pub acknowledge_uncertainty: bool,
}

#[derive(Debug, Serialize)]
pub struct RecoverView {
    pub worker_id: String,
    pub authorized_incarnation: String,
    pub previous_incarnation: Option<String>,
    pub changed: bool,
    /// clean, uncertain or unknown: what was known about the previous process.
    pub previous_state: &'static str,
    pub notes: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct AssignView {
    pub id: PipelineId,
    pub worker_id: String,
    pub assignment_id: String,
    pub changed: bool,
}

fn ts(t: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(t)
}

/// Assesses one record against its worker's latest observation.
pub fn assess_record(
    record: &PipelineRecord,
    worker: Option<&WorkerState>,
    stale_after: Duration,
    definition_error: Option<&str>,
    start_blocker: Option<(&'static str, &str)>,
) -> Assessment {
    let detail: String;
    let placement = match (&record.assignment, worker) {
        (None, _) => Placement::Unassigned,
        (Some(_), None) => Placement::Blocked {
            reason: "worker_not_in_roster",
            detail: "the bound worker is not in this controller's roster",
        },
        (Some(_), Some(st)) if !st.latest_ok || st.inventory.is_none() || st.info.is_none() => {
            detail = format!(
                "no trustworthy observation of the worker{}; its executions may still be running",
                st.last_error.as_ref().map_or_else(String::new, |e| format!(" ({e})"))
            );
            let reason = if st.connectivity == Connectivity::Unknown {
                "worker_not_yet_observed"
            } else {
                "worker_unreachable"
            };
            Placement::Unobserved { reason, detail: &detail }
        }
        (Some(_), Some(st)) => match &st.verification {
            Verification::IdentityConflict(m) => {
                Placement::Blocked { reason: "worker_identity_conflict", detail: m }
            }
            Verification::Incompatible(m) => {
                Placement::Blocked { reason: "worker_protocol_incompatible", detail: m }
            }
            Verification::RecoveryRequired { reason, .. } => {
                Placement::Blocked { reason: "worker_recovery_required", detail: reason }
            }
            Verification::Pending(m) => {
                Placement::Unobserved { reason: "worker_not_authorized", detail: m }
            }
            Verification::Verified if !st.trustworthy(stale_after) => Placement::Unobserved {
                reason: "observation_stale",
                detail: "the latest observation is too old to act on",
            },
            Verification::Verified => {
                let info = st.info.as_ref().expect("checked");
                let inventory = st.inventory.as_ref().expect("checked");
                // Only the current assignment's execution counts; a retired
                // one on the same worker is history.
                let current = record.assignment.as_ref().map(|a| a.assignment_id.as_str());
                Placement::Observed {
                    incarnation: &info.incarnation,
                    info,
                    execution: inventory
                        .get(record.id())
                        .filter(|e| Some(e.assignment_id.as_str()) == current),
                }
            }
        },
    };
    assess(&Inputs { record, placement, definition_error, start_blocker })
}

fn run_view(incarnation: &str, s: &PipelineStatus) -> Option<RunView> {
    s.run.as_ref().map(|r| RunView {
        run_id: run_label(incarnation, r.run_id),
        generation: r.generation,
        attempt: r.attempt,
        started_at: ts(r.started_at),
        ready_at: r.ready_at.map(ts),
        ended_at: r.ended_at.map(ts),
        stop_requested: r.stop_requested,
        cleanup: match s.cleanup {
            CleanupState::Confirmed => "confirmed",
            CleanupState::Unconfirmed => "unconfirmed",
        },
    })
}

impl<S: Catalog, W: WorkerApi> Controller<S, W> {
    pub fn new(
        store: S,
        fleet: Fleet<W>,
        profiles: Arc<Profiles>,
        settings: ControllerSettings,
    ) -> Self {
        let health = Health::default();
        health.accepting.store(true, Ordering::SeqCst);
        let (intents, _) = watch::channel(0);
        let replica_id = settings.replica_name().to_owned();
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() & 0xffff_ffff_ffff);
        let n = BOOTS.fetch_add(1, Ordering::Relaxed);
        let incarnation =
            format!("{replica_id}-{nanos:012x}{:04x}{n:x}", std::process::id() & 0xffff);
        for slot in fleet.slots() {
            slot.set_observer(&incarnation);
        }
        Self {
            store,
            fleet,
            profiles,
            settings,
            health: Arc::new(health),
            intents,
            placement: PlacementConfig::default(),
            waits: Waits::default(),
            incarnation,
            replica_id,
            shared: SharedObservations::default(),
            faults: Faults::from_env(),
            tokens: AtomicU64::new(0),
        }
    }

    pub fn with_placement(mut self, placement: PlacementConfig) -> Self {
        self.placement = placement;
        self
    }

    /// Wakes the reconcilers and the scheduler.
    pub fn wake(&self) {
        self.intent_committed();
    }

    pub(crate) fn accepting(&self) -> Result<(), ServiceError> {
        if !self.health.accepting.load(Ordering::SeqCst) {
            return Err(ServiceError::ShuttingDown);
        }
        match self.health.config_problem() {
            Some(problem) => Err(ServiceError::ConfigMismatch(problem)),
            None => Ok(()),
        }
    }

    /// Commits one management mutation; with the request's idempotency key
    /// when there is one. A key that already committed answers `Replayed`.
    pub(crate) async fn commit(&self, mutation: Mutation) -> Result<Applied, ServiceError> {
        let operation = mutation_name(&mutation);
        let result = match REQUEST.try_with(Clone::clone) {
            Ok(key) => match self.store.mutate(&key, mutation, summary).await {
                Ok(Keyed::Applied(applied)) => Ok(*applied),
                Ok(Keyed::Replayed(stored)) => Err(ServiceError::Replayed(stored)),
                Err(err) => Err(err.into()),
            },
            Err(_) => self.store.apply(mutation).await.map_err(Into::into),
        };
        let outcome = match &result {
            Ok(_) => "committed",
            Err(ServiceError::Replayed(_)) => "replayed",
            Err(ServiceError::Store(StoreError::Unavailable(_))) => "unavailable",
            Err(ServiceError::Store(
                StoreError::StaleIntent { .. } | StoreError::IdempotencyConflict,
            )) => "conflict",
            Err(_) => "rejected",
        };
        ro_telemetry::inc(
            ro_telemetry::INTENT_MUTATIONS_TOTAL,
            &[("operation", operation), ("result", outcome)],
        );
        if outcome == "unavailable" {
            warn!(operation, "mutation outcome unknown: the store did not confirm the commit");
        }
        result
    }

    /// Adopts this replica's configuration as the shared one, or checks that
    /// it matches. On a mismatch the replica stays unready and mutates nothing.
    pub async fn adopt_config(&self, replace: bool) -> Result<ConfigOutcome, StoreError> {
        let adoption = ConfigAdoption {
            budgets: self.placement.budgets.clone(),
            protocol_version: PROTOCOL_VERSION,
            controller: self.incarnation.clone(),
            replace,
        };
        let outcome = self.store.adopt_config(&adoption).await?;
        let revision = &adoption.budgets.revision;
        match &outcome {
            ConfigOutcome::Adopted => {
                info!(%revision, replace, "configuration adopted; budgets synchronized");
                self.health.set_config_problem(None);
            }
            ConfigOutcome::Matches => {
                if self.health.config_problem().is_some() {
                    info!(%revision, "configuration matches the adopted one again");
                }
                self.health.set_config_problem(None);
            }
            ConfigOutcome::Mismatch { stored_revision, stored_protocol } => {
                let problem = format!(
                    "local configuration revision {revision} (protocol {PROTOCOL_VERSION}) differs \
                     from the adopted revision {stored_revision} (protocol {stored_protocol}); use \
                     the shared configuration, or restart one replica with --adopt-config"
                );
                if self.health.config_problem().as_ref() != Some(&problem) {
                    error!(%problem, "configuration mismatch; this replica will not mutate");
                }
                self.health.set_config_problem(Some(problem));
            }
        }
        Ok(outcome)
    }

    /// `true` while this replica must not perform authoritative mutations.
    pub fn config_blocked(&self) -> bool {
        self.health.config_problem().is_some()
    }

    /// The local observation, or a fresher shared one published by another
    /// replica. Shared observations are used for status only, never to act.
    pub fn observed(&self, slot: &WorkerSlot<W>) -> WorkerState {
        let local = slot.state();
        let stale_after = self.settings.stale_after();
        if local.trustworthy(stale_after)
            || !matches!(local.verification, Verification::Verified | Verification::Pending(_))
        {
            return local;
        }
        self.shared.state_for(&slot.id, &local, stale_after).unwrap_or(local)
    }

    fn intent_committed(&self) {
        self.intents.send_modify(|v| *v += 1);
    }

    fn worker_state(&self, record: &PipelineRecord) -> Option<WorkerState> {
        let assignment = record.assignment.as_ref()?;
        self.fleet.get(&assignment.worker_id).map(|slot| self.observed(slot))
    }

    pub fn assess(&self, record: &PipelineRecord, worker: Option<&WorkerState>) -> Assessment {
        let definition_error = self.profiles.spec_for(&record.definition).err();
        let blocker = self.placement.resource_blocker(record);
        assess_record(
            record,
            worker,
            self.settings.stale_after(),
            definition_error.as_deref(),
            blocker.as_ref().map(|(code, m)| (*code, m.as_str())),
        )
    }

    pub async fn create(
        &self,
        request: CreatePipeline,
    ) -> Result<(bool, PipelineView), ServiceError> {
        self.accepting()?;
        let resource_request = ResourceRequest {
            slot_demand: request.slot_demand,
            tables: request.tables,
            source_cluster_id: request.source_cluster_id.clone(),
        };
        let definition = self.profiles.define(request).map_err(ServiceError::Invalid)?;
        let resources = self
            .placement
            .resources(&definition.source_profile, &definition.options, &resource_request)
            .map_err(ServiceError::InvalidResources)?;
        let applied =
            self.commit(Mutation::Create { definition, resources: Some(resources) }).await?;
        let (created, record) = match applied {
            Applied::Created(Created::New(record)) => (true, record),
            Applied::Created(Created::Existing(record)) => (false, record),
            other => return Err(unexpected(&other)),
        };
        if created {
            let r = record.resources.as_ref();
            info!(pipeline_id = %record.id(), generation = record.generation,
                source_cluster_id = r.map_or("-", |r| r.source_cluster_id.as_str()),
                slot_demand = r.map_or(0, |r| r.slot_demand),
                "pipeline created (desired stopped, unassigned)");
        }
        Ok((created, self.view(record)))
    }

    /// Declares resources of a pipeline created before M4. Set once.
    pub async fn declare_resources(
        &self,
        id: &PipelineId,
        request: ResourceRequest,
    ) -> Result<PipelineView, ServiceError> {
        self.accepting()?;
        let current = self.store.get(id).await?;
        let d = &current.definition;
        let resources = self
            .placement
            .resources(&d.source_profile, &d.options, &request)
            .map_err(ServiceError::InvalidResources)?;
        let change = match self
            .commit(Mutation::Declare { id: id.clone(), resources: resources.clone() })
            .await?
        {
            Applied::Declared(change) => change,
            other => return Err(unexpected(&other)),
        };
        if change.changed {
            info!(pipeline_id = %id, source_cluster_id = %resources.source_cluster_id,
                slot_demand = resources.slot_demand,
                bound = change.record.assignment.is_some(), "resources declared");
            self.intent_committed();
        }
        Ok(self.view(change.record))
    }

    pub async fn source_budgets(&self) -> Result<Vec<SourceBudgetView>, ServiceError> {
        let records = self.store.list().await?;
        let snapshots = scheduling::source_snapshots(&self.placement, &records);
        Ok(snapshots
            .into_iter()
            .map(|s| SourceBudgetView {
                profiles: self
                    .placement
                    .clusters
                    .get(&s.cluster_id)
                    .map(|c| c.profiles.clone())
                    .unwrap_or_default(),
                bindings: records
                    .iter()
                    .filter(|r| {
                        r.source_reservation
                            .as_ref()
                            .is_some_and(|sr| sr.source_cluster_id == s.cluster_id)
                    })
                    .count(),
                managed_slot_budget: s.budget,
                reserved_slot_units: s.reserved,
                available_slot_units: s.available(),
                over_budget: s.over_budget(),
                revision: self.placement.budgets.revision.clone(),
                cluster_id: s.cluster_id,
            })
            .collect())
    }

    /// Running intents not executing yet: unbound ones waiting for placement and
    /// bound ones without an execution reservation. Queue order.
    pub async fn queue(&self, limit: usize) -> Result<QueueView, ServiceError> {
        let records = self.store.list().await?;
        let mut waiting: Vec<&PipelineRecord> = records
            .iter()
            .filter(|r| {
                r.desired == DesiredState::Running
                    && !r.is_blocked()
                    && (r.assignment.is_none() || r.execution_reservation.is_none())
            })
            .collect();
        waiting.sort_by(|a, b| scheduling::queue_key(a).cmp(&scheduling::queue_key(b)));
        let now = Utc::now();
        let entries = waiting
            .iter()
            .take(limit)
            .map(|r| {
                let wait = self.waits.get(r.id(), r.generation);
                let reason = wait.as_ref().map_or_else(
                    || {
                        if r.assignment.is_none() {
                            "waiting_for_placement"
                        } else {
                            "start_pending"
                        }
                        .to_owned()
                    },
                    |w| w.code.to_owned(),
                );
                QueueEntryView {
                    id: r.id().clone(),
                    generation: r.generation,
                    queue_position: r.queue.map(|q| q.seq),
                    queued_at: r.queue.map(|q| q.queued_at),
                    wait_age_ms: r.queue.map(|q| {
                        u64::try_from((now - q.queued_at).num_milliseconds()).unwrap_or(0)
                    }),
                    worker_id: r.assignment.as_ref().map(|a| a.worker_id.clone()),
                    reason,
                    message: wait.map(|w| w.message),
                }
            })
            .collect();
        Ok(QueueView { total: waiting.len(), limit, entries })
    }

    pub async fn get(&self, id: &PipelineId) -> Result<PipelineView, ServiceError> {
        Ok(self.view(self.store.get(id).await?))
    }

    pub async fn list(&self) -> Result<Vec<PipelineView>, ServiceError> {
        Ok(self.store.list().await?.into_iter().map(|r| self.view(r)).collect())
    }

    pub async fn set_desired(
        &self,
        id: &PipelineId,
        desired: DesiredState,
    ) -> Result<IntentView, ServiceError> {
        self.set_desired_expected(id, desired, None).await
    }

    /// With `expected_generation`, the change commits only if the pipeline is
    /// still at that generation: a delayed request cannot override newer intent.
    pub async fn set_desired_expected(
        &self,
        id: &PipelineId,
        desired: DesiredState,
        expected_generation: Option<u64>,
    ) -> Result<IntentView, ServiceError> {
        self.accepting()?;
        let m = Mutation::SetDesired { id: id.clone(), desired, expected_generation };
        let change = match self.commit(m).await? {
            Applied::Intent(change) => change,
            other => return Err(unexpected(&other)),
        };
        let record = &change.record;
        if change.changed {
            info!(pipeline_id = %id, desired = %desired, generation = record.generation,
                worker_id = record.assignment.as_ref().map_or("-", |a| a.worker_id.as_str()),
                "intent committed");
            self.intent_committed();
        }
        Ok(IntentView {
            id: id.clone(),
            desired_state: record.desired,
            generation: record.generation,
            changed: change.changed,
        })
    }

    pub async fn retry(
        &self,
        id: &PipelineId,
        expected_generation: u64,
    ) -> Result<IntentView, ServiceError> {
        self.accepting()?;
        let current = self.store.get(id).await?;
        if let Some(state) = self.worker_state(&current) {
            let stale_after = self.settings.stale_after();
            if !state.trustworthy(stale_after) {
                return Err(ServiceError::WorkerUnavailable(
                    "the bound worker has no trustworthy observation; retry later".into(),
                ));
            }
            let status =
                state.inventory.as_ref().and_then(|i| i.get(id)).and_then(|e| e.status.as_ref());
            if let Some(status) = status {
                if status.state.is_active() {
                    return Err(ServiceError::RetryPrecondition("an execution is still active"));
                }
                if status.cleanup == CleanupState::Unconfirmed {
                    return Err(ServiceError::RetryPrecondition(
                        "cleanup of the failed execution is unconfirmed; restart the worker first",
                    ));
                }
            }
        }
        let record =
            match self.commit(Mutation::Retry { id: id.clone(), expected_generation }).await? {
                Applied::Retried(record) => record,
                other => return Err(unexpected(&other)),
            };
        info!(pipeline_id = %id, generation = record.generation, "retry committed");
        self.intent_committed();
        Ok(IntentView {
            id: id.clone(),
            desired_state: record.desired,
            generation: record.generation,
            changed: true,
        })
    }

    pub async fn assign(
        &self,
        id: &PipelineId,
        worker_id: &str,
    ) -> Result<AssignView, ServiceError> {
        self.accepting()?;
        if self.fleet.get(worker_id).is_none() {
            return Err(ServiceError::UnknownWorker(worker_id.to_owned()));
        }
        let token = self.new_assignment_id(id, worker_id);
        let current = self.store.get(id).await?;
        if current.assignment.is_none() {
            self.check_compatible(&current, worker_id)?;
        }
        let m = Mutation::Assign {
            id: id.clone(),
            worker_id: worker_id.to_owned(),
            assignment_id: token,
        };
        let change = match self.commit(m).await? {
            Applied::Assigned(change) => change,
            other => return Err(unexpected(&other)),
        };
        let assignment = change.record.assignment.clone().expect("assigned");
        if change.changed {
            info!(pipeline_id = %id, %worker_id, assignment_id = %assignment.assignment_id,
                origin = "manual", "pipeline bound to worker; source quota reserved");
            self.intent_committed();
        }
        Ok(AssignView {
            id: id.clone(),
            worker_id: assignment.worker_id,
            assignment_id: assignment.assignment_id,
            changed: change.changed,
        })
    }

    /// A manual binding needs a verified worker that resolves every profile.
    pub(crate) fn check_compatible(
        &self,
        record: &PipelineRecord,
        worker_id: &str,
    ) -> Result<(), ServiceError> {
        let slot = self
            .fleet
            .get(worker_id)
            .ok_or_else(|| ServiceError::UnknownWorker(worker_id.to_owned()))?;
        let state = slot.state();
        let account =
            scheduling::worker_account(&self.placement, worker_id, &state, &[], Duration::MAX);
        if state.verification != Verification::Verified || state.info.is_none() {
            // Not observed yet: only the roster's declared lists can be checked.
            // The worker re-checks its profiles before it executes anything.
            let entry = self.placement.roster.get(worker_id);
            let d = &record.definition;
            let missing: Vec<String> = [
                ("source", &d.source_profile, entry.and_then(|e| e.sources.as_ref())),
                (
                    "destination",
                    &d.destination_profile,
                    entry.and_then(|e| e.destinations.as_ref()),
                ),
                ("state", &d.state_profile, entry.and_then(|e| e.states.as_ref())),
            ]
            .into_iter()
            .filter(|(_, p, list)| list.is_some_and(|l| !l.contains(p)))
            .map(|(kind, p, _)| format!("{kind}:{p}"))
            .collect();
            return if missing.is_empty() {
                Ok(())
            } else {
                Err(ServiceError::Incompatible(format!(
                    "worker {worker_id} is not configured for {}",
                    missing.join(", ")
                )))
            };
        }
        let d = &record.definition;
        let request = ro_scheduler::Request {
            pipeline_id: d.id.to_string(),
            source_profile: d.source_profile.clone(),
            destination_profile: d.destination_profile.clone(),
            state_profile: d.state_profile.clone(),
            source_cluster_id: None,
            slot_demand: 1,
        };
        let mut worker = account.snapshot;
        worker.blocker = None;
        worker.effective_limit = u32::MAX;
        match ro_scheduler::reject(&request, &worker) {
            Some(ro_scheduler::Rejection::MissingProfiles { profiles }) => {
                Err(ServiceError::Incompatible(format!(
                    "worker {worker_id} cannot resolve {}",
                    profiles.join(", ")
                )))
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn new_assignment_id(&self, id: &PipelineId, worker_id: &str) -> String {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() & 0xffff_ffff_ffff);
        let n = self.tokens.fetch_add(1, Ordering::Relaxed);
        format!("{id}@{worker_id}-{nanos:012x}{n:x}")
    }

    pub async fn workers(&self) -> Vec<WorkerView> {
        let records = self.store.workers().await.ok();
        let pipelines = self.store.list().await.ok();
        self.fleet
            .slots()
            .map(|slot| {
                let mut assigned = Vec::new();
                let mut holds = Vec::new();
                for record in pipelines.iter().flatten() {
                    if record.assignment.as_ref().is_some_and(|a| a.worker_id == slot.id) {
                        assigned.push(record.id().clone());
                    }
                    if record
                        .handover
                        .as_ref()
                        .and_then(|h| h.hold.as_ref())
                        .is_some_and(|h| h.worker_id == slot.id)
                    {
                        holds.push(record.id().clone());
                    }
                }
                let record = records.as_ref().and_then(|r| r.iter().find(|w| w.id == slot.id));
                let state = self.observed(slot);
                let account = scheduling::worker_account(
                    &self.placement,
                    &slot.id,
                    &state,
                    pipelines.as_deref().unwrap_or_default(),
                    self.settings.stale_after(),
                );
                let budget = WorkerBudgetView {
                    configured_limit: account.configured_limit,
                    reported_limit: account.reported_limit,
                    effective_limit: account.snapshot.effective_limit,
                    reserved_executions: account.snapshot.reserved,
                    over_budget: account.snapshot.reserved > account.snapshot.effective_limit
                        && account.reported_limit.is_some(),
                    placement_blocker: account
                        .snapshot
                        .blocker
                        .as_ref()
                        .map(scheduling::blocker_code),
                    inconsistent: account.inconsistent,
                    capabilities: CapabilitiesView {
                        sources: account.snapshot.sources.into_iter().collect(),
                        destinations: account.snapshot.destinations.into_iter().collect(),
                        states: account.snapshot.states.into_iter().collect(),
                    },
                };
                let mut view =
                    self.worker_view(&slot.id, &slot.endpoint, &state, record, assigned, budget);
                view.target_holds = holds;
                view
            })
            .collect()
    }

    pub async fn worker(&self, id: &str) -> Result<WorkerView, ServiceError> {
        self.workers()
            .await
            .into_iter()
            .find(|w| w.id == id)
            .ok_or_else(|| ServiceError::UnknownWorker(id.to_owned()))
    }

    fn worker_view(
        &self,
        id: &str,
        endpoint: &str,
        st: &WorkerState,
        record: Option<&ro_store::WorkerRecord>,
        assigned_pipelines: Vec<PipelineId>,
        budget: WorkerBudgetView,
    ) -> WorkerView {
        let stale_after = self.settings.stale_after();
        let condition = match &st.verification {
            Verification::Verified => None,
            Verification::Pending(m)
            | Verification::IdentityConflict(m)
            | Verification::Incompatible(m) => Some(m.clone()),
            Verification::RecoveryRequired { reason, .. } => Some(reason.clone()),
        };
        WorkerView {
            id: id.to_owned(),
            endpoint: endpoint.to_owned(),
            status: st.status(stale_after),
            connectivity: st.connectivity,
            condition,
            authorized_incarnation: record
                .map(|r| r.authorized_incarnation.clone())
                .or_else(|| st.authorized.clone()),
            observed_incarnation: st.info.as_ref().map(|i| i.incarnation.clone()),
            protocol_version: st.info.as_ref().map(|i| i.protocol_version),
            capacity: st.info.as_ref().map(|i| CapacityView {
                active_executions: i.active_executions,
                max_active_executions: i.max_active_executions,
                unconfirmed_tasks: i.unconfirmed_tasks,
            }),
            draining: st.info.as_ref().map(|i| i.draining),
            observation_fresh: st.trustworthy(stale_after),
            last_observed_at: st.received_wall,
            observation_age_ms: st.age().map(|a| a.as_millis() as u64),
            consecutive_failures: st.consecutive_failures,
            last_error: st.last_error.clone(),
            executions: st.inventory.as_ref().map(|i| i.executions.len()),
            assigned_pipelines,
            recovery: record.and_then(|r| {
                r.previous_incarnation.as_ref().map(|p| RecoveryView {
                    previous_incarnation: p.clone(),
                    reason: r.recovery_reason.clone(),
                    recovered_at: r.recovered_at,
                })
            }),
            budget,
            maintenance: record.is_some_and(|r| r.maintenance),
            maintenance_since: record.and_then(|r| r.maintenance_since),
            maintenance_reason: record.and_then(|r| r.maintenance_reason.clone()),
            target_holds: Vec::new(),
            retirements: st.inventory.as_ref().map(|i| i.retirements.len()),
            features: st
                .info
                .as_ref()
                .map(|i| i.features.iter().cloned().collect())
                .unwrap_or_default(),
        }
    }

    /// Authorizes a replacement process for a worker after the operator has
    /// verified that the previous one exited. Never automatic.
    pub async fn recover(
        &self,
        worker_id: &str,
        request: RecoverRequest,
    ) -> Result<RecoverView, ServiceError> {
        self.accepting()?;
        let slot = self
            .fleet
            .get(worker_id)
            .ok_or_else(|| ServiceError::UnknownWorker(worker_id.into()))?;
        let fail = |m: &str| Err(ServiceError::RecoveryPrecondition(m.to_owned()));
        if !request.previous_process_terminated {
            return fail(
                "verify that the previous process has exited, then set previous_process_terminated",
            );
        }
        if request.reason.trim().is_empty() {
            return fail("reason is required");
        }
        if request.expected_incarnation == request.replacement_incarnation {
            return fail("expected and replacement incarnations are the same");
        }
        let current = self.store.workers().await?.into_iter().find(|w| w.id == worker_id);
        if let Some(w) = &current {
            let replay = w.authorized_incarnation == request.replacement_incarnation
                && w.previous_incarnation.as_deref() == Some(request.expected_incarnation.as_str());
            if replay {
                return Ok(RecoverView {
                    worker_id: worker_id.to_owned(),
                    authorized_incarnation: w.authorized_incarnation.clone(),
                    previous_incarnation: w.previous_incarnation.clone(),
                    changed: false,
                    previous_state: "clean",
                    notes: vec!["already recovered; nothing changed".into()],
                });
            }
        }
        let st = slot.state();
        let (Some(info), Some(inventory), true) = (&st.info, &st.inventory, st.latest_ok) else {
            return fail(
                "the worker is not reachable; recovery needs a fresh observation of the replacement",
            );
        };
        if info.worker_id != worker_id {
            return fail("the endpoint answers as a different worker id");
        }
        if info.incarnation != request.replacement_incarnation {
            return Err(ServiceError::RecoveryPrecondition(format!(
                "the worker currently answers as incarnation {}, not {}",
                info.incarnation, request.replacement_incarnation
            )));
        }
        if !inventory.executions.is_empty() {
            return fail("the replacement already reports executions; it must start empty");
        }
        let records = self.store.list().await?;
        let (previous_state, mut notes) =
            previous_state(&st, &request.expected_incarnation, &records);
        for r in &records {
            let bound = r.assignment.as_ref().is_some_and(|a| a.worker_id == worker_id);
            if let (true, Some(h)) = (bound, &r.dispatch_frozen_by) {
                notes.push(format!(
                    "{}: frozen by handover {h}; this recovery gives it no new authority",
                    r.id()
                ));
            }
        }
        if previous_state != "clean" && !request.acknowledge_uncertainty {
            return Err(ServiceError::RecoveryPrecondition(format!(
                "the previous incarnation's last state is {previous_state}: {}; review it and \
                 resend with acknowledge_uncertainty=true",
                notes.join("; ")
            )));
        }
        let m = Mutation::Recover(Recovery {
            worker_id: worker_id.to_owned(),
            expected_incarnation: request.expected_incarnation.clone(),
            replacement_incarnation: request.replacement_incarnation.clone(),
            reason: request.reason.clone(),
        });
        let (record, changed) = match self.commit(m).await? {
            Applied::Recovered(record, changed) => (record, changed),
            other => return Err(unexpected(&other)),
        };
        if changed {
            warn!(%worker_id, previous = %request.expected_incarnation,
                replacement = %request.replacement_incarnation, reason = %request.reason,
                previous_state, "operator recovery: replacement incarnation authorized");
            slot.poll_now.notify_one();
            self.intent_committed();
        }
        Ok(RecoverView {
            worker_id: worker_id.to_owned(),
            authorized_incarnation: record.authorized_incarnation,
            previous_incarnation: record.previous_incarnation,
            changed,
            previous_state,
            notes,
        })
    }

    pub async fn ready(&self) -> (bool, serde_json::Value) {
        let store = self.store.ping().await;
        let reconciler = self.health.reconciler_running.load(Ordering::SeqCst);
        let scheduler = self.health.scheduler_running.load(Ordering::SeqCst);
        let accepting = self.health.accepting.load(Ordering::SeqCst);
        let config = self.health.config_problem();
        let ready = store.is_ok() && reconciler && accepting && config.is_none();
        let stale_after = self.settings.stale_after();
        let workers: BTreeMap<&str, &str> =
            self.fleet.slots().map(|s| (s.id.as_str(), s.state().status(stale_after))).collect();
        let body = serde_json::json!({
            "ready": ready,
            "store": if store.is_ok() { "ok" } else { "unavailable" },
            "reconciler": if reconciler { "running" } else { "stopped" },
            "scheduler": if scheduler { "running" } else { "stopped" },
            "accepting_requests": accepting,
            "config": config.as_deref().unwrap_or("ok"),
            "config_revision": self.placement.budgets.revision,
            "replica_id": self.replica_id,
            "incarnation": self.incarnation,
            "workers": workers,
        });
        (ready, body)
    }

    pub fn view(&self, record: PipelineRecord) -> PipelineView {
        let id = record.id().clone();
        let worker = self.worker_state(&record);
        let mut assessment = self.assess(&record, worker.as_ref());
        let wait = self.waits.get(&id, record.generation);
        let waiting_to_start = assessment.action == Action::Dispatch(Intent::Running)
            || assessment.reason == "waiting_for_placement";
        let mut scheduling_reason = assessment.reason.to_owned();
        if let Some(w) = wait.as_ref().filter(|_| waiting_to_start) {
            assessment.condition = w.condition();
            assessment.reason = w.code;
            assessment.detail = Some(w.message.clone());
            scheduling_reason = w.code.to_owned();
        }
        if let Some(note) = self.health.note_for(&id) {
            let detail = assessment.detail.take().map_or(String::new(), |d| format!("{d}; "));
            assessment.detail = Some(format!("{detail}worker refused the last command: {note}"));
        }
        let fresh = assessment.observed != ObservedState::Unknown
            && worker.as_ref().is_some_and(|w| w.trustworthy(self.settings.stale_after()));
        let cached: Option<(&str, &Execution)> = worker.as_ref().and_then(|w| {
            let inventory = w.inventory.as_ref()?;
            Some((inventory.incarnation.as_str(), inventory.get(&id)?))
        });
        let status = cached.and_then(|(_, e)| e.status.as_ref());
        let incarnation = cached.map_or("", |(i, _)| i);
        let run = status.and_then(|s| run_view(incarnation, s));
        let last_known_state = (!fresh && record.assignment.is_some())
            .then(|| status.map(|s| ObservedState::from(s.state)))
            .flatten();
        let last_run_error = status.and_then(|s| s.last_error.as_ref()).map(|e| RunErrorView {
            run_id: run_label(incarnation, e.run_id),
            kind: e.kind.to_string(),
            message: e.message.clone(),
            at: ts(e.at),
        });
        let watermark = cached.map(|(i, e)| WatermarkView {
            generation: e.watermark.generation,
            intent: e.watermark.intent.to_string(),
            admitted_run: e.watermark.admitted_run.map(|r| run_label(i, r)),
        });
        let blocked = record.is_blocked();
        let failure = record.failure.as_ref().map(|f| FailureView {
            generation: f.generation,
            run_id: f.run.clone(),
            kind: f.kind.clone(),
            message: f.message.clone(),
            cleanup: if f.cleanup_confirmed { "confirmed" } else { "unconfirmed" },
            at: f.at,
            blocking: blocked,
        });
        let handover = record.handover.as_ref().map(|h| ActiveHandoverView {
            handover_id: h.id.clone(),
            phase: h.phase,
            dispatch_frozen: record.dispatch_frozen_by.is_some(),
            target_hold: h.hold.as_ref().map(|x| format!("{}/{}", x.worker_id, x.incarnation)),
        });
        let assignment = record.assignment.as_ref().map(|a| AssignmentView {
            worker_id: a.worker_id.clone(),
            assignment_id: a.assignment_id.clone(),
            assignment_generation: a.generation,
            assigned_at: a.assigned_at,
            origin: a.origin,
            authorized_incarnation: worker.as_ref().and_then(|w| w.authorized.clone()),
            placement: record.placement.clone(),
        });
        let wait = wait.filter(|_| waiting_to_start);
        let scheduling = SchedulingView {
            condition: scheduling_reason,
            message: wait.as_ref().map(|w| w.message.clone()),
            source_cluster_id: record.resources.as_ref().map(|r| r.source_cluster_id.clone()),
            slot_demand: record.resources.as_ref().map(|r| r.slot_demand),
            slot_demand_basis: record.resources.as_ref().map(|r| r.basis.clone()),
            required_slot_units: wait.as_ref().and_then(|w| w.required_slot_units),
            available_slot_units: wait.as_ref().and_then(|w| w.available_slot_units),
            source_reserved: record.source_reservation.is_some(),
            execution_reserved: record.execution_reservation.is_some(),
            execution_reservation: record.execution_reservation.as_ref().map(|e| ReservationView {
                worker_id: e.worker_id.clone(),
                incarnation: e.incarnation.clone(),
                generation: e.generation,
                origin: e.origin.clone(),
                reserved_at: e.reserved_at,
            }),
            queue_position: record.queue.map(|q| q.seq),
            queued_at: record.queue.map(|q| q.queued_at),
            waiting_since: wait.as_ref().map(|w| w.since),
        };
        let dispatch = record.dispatch.as_ref().map(|d| DispatchView {
            generation: d.generation,
            intent: d.intent,
            incarnation: d.incarnation.clone(),
            command_id: d.command_id.clone(),
            dispatched_at: d.dispatched_at,
        });
        let d = record.definition;
        PipelineView {
            id: d.id,
            etl_identity: d.etl_pipeline_id.to_string(),
            source_profile: d.source_profile,
            publication: d.publication,
            destination_profile: d.destination_profile,
            destination_namespace: d.destination_namespace,
            state_profile: d.state_profile,
            options: d.options,
            desired_state: record.desired,
            generation: record.generation,
            assignment,
            observed_state: assessment.observed,
            condition: assessment.condition,
            reason: assessment.reason,
            detail: assessment.detail,
            observation_fresh: fresh,
            observed_via: worker.as_ref().and_then(|w| w.observed_by.clone()),
            observed_incarnation: worker
                .as_ref()
                .and_then(|w| w.info.as_ref())
                .map(|i| i.incarnation.clone()),
            last_observed_at: worker.as_ref().and_then(|w| w.received_wall),
            last_known_state,
            watermark,
            run: if fresh { run } else { None },
            last_known_run: if fresh {
                None
            } else {
                status.and_then(|s| run_view(incarnation, s))
            },
            last_run_error,
            failure,
            dispatch,
            scheduling,
            handover,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

/// What the controller last saw of the incarnation being replaced.
fn previous_state(
    st: &WorkerState,
    expected: &str,
    records: &[PipelineRecord],
) -> (&'static str, Vec<String>) {
    let Some(inventory) = st.authorized_inventory.as_ref().filter(|i| i.incarnation == expected)
    else {
        return (
            "unknown",
            vec![format!(
                "this controller has no observation of incarnation {expected} (it may have \
                 restarted since); terminal outcomes it did not record are unknown"
            )],
        );
    };
    let mut notes = Vec::new();
    for execution in &inventory.executions {
        let Some(status) = &execution.status else { continue };
        if status.cleanup == CleanupState::Unconfirmed {
            notes.push(format!(
                "{}: cleanup of the last run was unconfirmed",
                execution.pipeline_id
            ));
        }
        if status.state == LifecycleState::Failed {
            let recorded = records.iter().any(|r| {
                r.id() == &execution.pipeline_id
                    && r.failure.as_ref().is_some_and(|f| {
                        Some(f.generation) == status.run.as_ref().and_then(|run| run.generation)
                    })
            });
            if !recorded {
                notes.push(format!(
                    "{}: a terminal failure was observed but never recorded",
                    execution.pipeline_id
                ));
            }
        }
    }
    if notes.is_empty() {
        let active = inventory
            .executions
            .iter()
            .filter(|e| e.status.as_ref().is_some_and(|s| s.state.is_active()))
            .count();
        notes.push(format!(
            "{active} execution(s) were active when last observed; eligible pipelines resume from \
             durable ETL state"
        ));
        ("clean", notes)
    } else {
        ("uncertain", notes)
    }
}

static BOOTS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn unexpected(applied: &Applied) -> ServiceError {
    ServiceError::Store(StoreError::Unavailable(format!("unexpected mutation result {applied:?}")))
}

/// What is stored with an idempotency key in the commit transaction. The API
/// replaces it with the full response once that is sent; a replay after a
/// crash in between answers with this summary and the original status.
fn summary(applied: &Applied) -> (u16, serde_json::Value) {
    use serde_json::json;
    let intent = |r: &PipelineRecord, changed: bool| {
        json!({ "id": r.id(), "desired_state": r.desired, "generation": r.generation,
                "changed": changed })
    };
    match applied {
        Applied::Created(Created::New(r)) => (201, json!({ "id": r.id(), "created": true })),
        Applied::Created(Created::Existing(r)) => (200, json!({ "id": r.id(), "created": false })),
        Applied::Intent(c) => (if c.changed { 202 } else { 200 }, intent(&c.record, c.changed)),
        Applied::Retried(r) => (202, intent(r, true)),
        Applied::Assigned(c) | Applied::Declared(c) => (
            200,
            json!({ "id": c.record.id(), "changed": c.changed,
                    "worker_id": c.record.assignment.as_ref().map(|a| &a.worker_id),
                    "assignment_id": c.record.assignment.as_ref().map(|a| &a.assignment_id) }),
        ),
        Applied::Recovered(w, changed) => (
            200,
            json!({ "worker_id": w.id, "authorized_incarnation": w.authorized_incarnation,
                    "changed": changed }),
        ),
        Applied::Handover(h, created) => (
            if *created { 202 } else { 200 },
            json!({ "handover_id": h.id, "phase": h.phase, "revision": h.revision }),
        ),
        Applied::Advanced(h) => {
            (200, json!({ "handover_id": h.id, "phase": h.phase, "revision": h.revision }))
        }
        Applied::Maintenance(w, changed) => (
            if w.maintenance { 202 } else { 200 },
            json!({ "worker_id": w.id, "maintenance": w.maintenance, "changed": changed }),
        ),
    }
}

pub(crate) fn desired(intent: Intent) -> DesiredState {
    match intent {
        Intent::Running => DesiredState::Running,
        Intent::Stopped => DesiredState::Stopped,
    }
}

fn mutation_name(mutation: &Mutation) -> &'static str {
    match mutation {
        Mutation::Create { .. } => "create",
        Mutation::SetDesired { desired: DesiredState::Running, .. } => "start",
        Mutation::SetDesired { .. } => "stop",
        Mutation::Retry { .. } => "retry",
        Mutation::Assign { .. } => "assign",
        Mutation::Declare { .. } => "declare_resources",
        Mutation::Recover(_) => "recover_worker",
        Mutation::RequestHandover(_) => "request_handover",
        Mutation::AdvanceHandover { .. } => "advance_handover",
        Mutation::Maintenance { on: true, .. } => "drain",
        Mutation::Maintenance { .. } => "undrain",
    }
}
