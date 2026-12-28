use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::Utc;
use ro_common::PipelineId;

use crate::{
    ActiveHandover, Admission, AdmitOutcome, Advance, AllocationRejection, Applied,
    AssignRejection, Assignment, AssignmentOrigin, AttemptResult, Budgets, Catalog, Claim,
    ClaimOutcome, CommandEvent, CommandKind, CommandRecord, CommandState, ConfigAdoption,
    ConfigOutcome, ControllerBoot, ControllerRecord, Created, Cutover, DesiredState, Dispatch,
    ExecutionReservation, FailureMarker, HandoverEvent, HandoverOrigin, HandoverPhase,
    HandoverRecord, HandoverRejection, HandoverRequest, HistoricalAssignment, IdentityConflict,
    IntentChange, Keyed, Mutation, NewCommand, ObservationOutcome, ObservationReport, OutboxStats,
    PipelineDefinition, PipelineRecord, PlaceOutcome, Placement, QueuePosition, Recovery,
    RecoveryRejection, RequestKey, Resources, SharedObservation, SourceReservation, StoreError,
    StoredResponse, TargetHold, TargetReservation, WorkerRecord, handover,
    pg::{assign_outcome, declare_outcome, recovery_outcome, retry_rejection},
};

/// Same semantics as the PostgreSQL store, plus fault injection.
#[derive(Debug, Clone, Default)]
pub struct MemStore {
    inner: Arc<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    rows: Mutex<BTreeMap<PipelineId, PipelineRecord>>,
    workers: Mutex<BTreeMap<String, WorkerRecord>>,
    /// Held across every allocation, like the budget row locks in PostgreSQL.
    budgets: Mutex<Budgets>,
    /// Taken after `budgets` and before `workers` and `rows`.
    handovers: Mutex<BTreeMap<String, HandoverRecord>>,
    events: Mutex<Vec<(String, HandoverEvent)>>,
    history: Mutex<Vec<(PipelineId, HistoricalAssignment)>>,
    queue_seq: AtomicUsize,
    /// Taken after `rows`.
    commands: Mutex<BTreeMap<String, CommandRecord>>,
    command_events: Mutex<Vec<(String, CommandEvent)>>,
    observations: Mutex<BTreeMap<String, (SharedObservation, Instant)>>,
    controllers: Mutex<BTreeMap<String, (ControllerRecord, Instant)>>,
    config: Mutex<Option<(String, u32)>>,
    /// Serializes keyed requests, like the request row lock in PostgreSQL.
    requests: tokio::sync::Mutex<BTreeMap<(String, String), (String, StoredResponse)>>,
    fail_reads: AtomicBool,
    fail_writes: AtomicBool,
    failure_writes: AtomicUsize,
}

impl MemStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fail_reads(&self, fail: bool) {
        self.inner.fail_reads.store(fail, Ordering::SeqCst);
    }

    pub fn fail_writes(&self, fail: bool) {
        self.inner.fail_writes.store(fail, Ordering::SeqCst);
    }

    /// Attempts to call `record_failure`, successful or not.
    pub fn failure_write_attempts(&self) -> usize {
        self.inner.failure_writes.load(Ordering::SeqCst)
    }

    /// Same as `sync_budgets`, for synchronous test setup.
    pub fn set_budgets(&self, budgets: &Budgets) {
        *self.budgets_guard() = budgets.clone();
    }

    pub fn snapshot(&self, id: &PipelineId) -> Option<PipelineRecord> {
        self.rows().get(id).cloned()
    }

    fn rows(&self) -> std::sync::MutexGuard<'_, BTreeMap<PipelineId, PipelineRecord>> {
        self.inner.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn workers_guard(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, WorkerRecord>> {
        self.inner.workers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn budgets_guard(&self) -> std::sync::MutexGuard<'_, Budgets> {
        self.inner.budgets.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn handovers_guard(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, HandoverRecord>> {
        self.inner.handovers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn event(&self, id: &str, phase: HandoverPhase, message: &str) {
        let event = HandoverEvent { at: Utc::now(), phase, message: message.to_owned() };
        self.inner
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((id.to_owned(), event));
    }

    fn authorized(&self, worker: &str) -> (Option<String>, bool) {
        let workers = self.workers_guard();
        let w = workers.get(worker);
        (w.map(|w| w.authorized_incarnation.clone()), w.is_some_and(|w| w.maintenance))
    }

    /// Like `authorized`, but a worker with a recovery blocker accepts nothing.
    fn usable(&self, worker: &str) -> (Option<String>, bool) {
        let workers = self.workers_guard();
        let w = workers.get(worker);
        (
            w.filter(|w| w.blocked_incarnation.is_none()).map(|w| w.authorized_incarnation.clone()),
            w.is_some_and(|w| w.maintenance),
        )
    }

    fn stale_config(&self, revision: &str) -> Option<AllocationRejection> {
        let adopted = self.inner.config.lock().unwrap_or_else(PoisonError::into_inner).clone();
        adopted.filter(|(a, _)| a != revision).map(|(a, _)| {
            stale(&format!("configuration revision {revision} is not the adopted revision {a}"))
        })
    }

    fn commands_guard(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, CommandRecord>> {
        self.inner.commands.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn command_event(&self, id: &str, attempt: u32, controller: &str, event: &str, detail: &str) {
        self.inner.command_events.lock().unwrap_or_else(PoisonError::into_inner).push((
            id.to_owned(),
            CommandEvent {
                at: Utc::now(),
                attempt,
                controller: controller.to_owned(),
                event: event.to_owned(),
                detail: detail.to_owned(),
            },
        ));
    }

    fn set_desired_checked(
        &self,
        id: &PipelineId,
        desired: DesiredState,
        expected: Option<u64>,
    ) -> Result<IntentChange, StoreError> {
        self.write()?;
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if let Some(expected) = expected
            && expected != record.generation
        {
            return Err(StoreError::StaleIntent { expected, current: record.generation });
        }
        let changed = record.desired != desired;
        if changed {
            record.desired = desired;
            record.generation += 1;
            record.updated_at = Utc::now();
            if desired == DesiredState::Running {
                record.queue = Some(self.next_queue());
            }
        }
        Ok(IntentChange { record: record.clone(), changed })
    }

    fn next_queue(&self) -> QueuePosition {
        let seq = self.inner.queue_seq.fetch_add(1, Ordering::SeqCst) as u64 + 1;
        QueuePosition { seq, queued_at: Utc::now() }
    }

    fn read(&self) -> Result<(), StoreError> {
        if self.inner.fail_reads.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("injected read failure".into()));
        }
        Ok(())
    }

    fn write(&self) -> Result<(), StoreError> {
        if self.inner.fail_writes.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("injected write failure".into()));
        }
        Ok(())
    }
}

fn source_reserved(rows: &BTreeMap<PipelineId, PipelineRecord>, cluster: &str) -> u64 {
    rows.values()
        .filter_map(|r| r.source_reservation.as_ref())
        .filter(|s| s.source_cluster_id == cluster)
        .map(|s| u64::from(s.slot_demand))
        .sum()
}

fn source_fits(
    budgets: &Budgets,
    rows: &BTreeMap<PipelineId, PipelineRecord>,
    cluster: &str,
    demand: u32,
) -> Result<(), AllocationRejection> {
    let Some(&budget) = budgets.sources.get(cluster) else {
        return Err(AllocationRejection::NotConfigured {
            message: format!("source cluster {cluster} has no configured budget"),
        });
    };
    let reserved = source_reserved(rows, cluster);
    if reserved + u64::from(demand) > u64::from(budget) {
        return Err(AllocationRejection::NoSourceQuota {
            source_cluster_id: cluster.to_owned(),
            reserved: u32::try_from(reserved).unwrap_or(u32::MAX),
            budget,
            required: demand,
        });
    }
    Ok(())
}

fn worker_fits(
    budgets: &Budgets,
    rows: &BTreeMap<PipelineId, PipelineRecord>,
    worker: &str,
    reported: u32,
) -> Result<(), AllocationRejection> {
    let Some(&configured) = budgets.workers.get(worker) else {
        return Err(AllocationRejection::NotConfigured {
            message: format!("worker {worker} has no configured execution limit"),
        });
    };
    let limit = configured.min(reported);
    let executions = rows
        .values()
        .filter(|r| r.execution_reservation.as_ref().is_some_and(|e| e.worker_id == worker))
        .count();
    let holds = rows
        .values()
        .filter_map(|r| r.handover.as_ref().and_then(|h| h.hold.as_ref()))
        .filter(|h| h.worker_id == worker)
        .count();
    let reserved = executions + holds;
    let reserved = u32::try_from(reserved).unwrap_or(u32::MAX);
    if reserved >= limit {
        return Err(AllocationRejection::NoWorkerCapacity { reserved, limit });
    }
    Ok(())
}

/// Keeps a pipeline's view of its active handover in step with the record.
fn mirror(rows: &mut BTreeMap<PipelineId, PipelineRecord>, h: &HandoverRecord) {
    if let Some(record) = rows.get_mut(&h.pipeline_id) {
        record.handover = (!h.phase.is_terminal()).then(|| ActiveHandover {
            id: h.id.clone(),
            phase: h.phase,
            hold: h.hold.clone(),
        });
    }
}

fn stale(message: &str) -> AllocationRejection {
    AllocationRejection::Stale { message: message.to_owned() }
}

fn conflict(existing: &PipelineDefinition, new: &PipelineDefinition) -> Option<IdentityConflict> {
    if existing.source_scope == new.source_scope && existing.etl_pipeline_id == new.etl_pipeline_id
    {
        return Some(IdentityConflict::SlotNamespace);
    }
    if existing.state_scope == new.state_scope && existing.etl_pipeline_id == new.etl_pipeline_id {
        return Some(IdentityConflict::StateNamespace);
    }
    if existing.destination_scope == new.destination_scope
        && existing.destination_namespace == new.destination_namespace
    {
        return Some(IdentityConflict::DestinationTarget);
    }
    None
}

impl Catalog for MemStore {
    async fn create(
        &self,
        definition: PipelineDefinition,
        resources: Option<Resources>,
    ) -> Result<Created, StoreError> {
        self.write()?;
        let mut rows = self.rows();
        if let Some(existing) = rows.get(&definition.id) {
            return if existing.definition == definition && existing.resources == resources {
                Ok(Created::Existing(existing.clone()))
            } else {
                Err(StoreError::Conflict(IdentityConflict::Id))
            };
        }
        if let Some(c) = rows.values().find_map(|r| conflict(&r.definition, &definition)) {
            return Err(StoreError::Conflict(c));
        }
        let now = Utc::now();
        let record = PipelineRecord {
            definition,
            desired: DesiredState::Stopped,
            generation: 1,
            failure: None,
            assignment: None,
            dispatch: None,
            resources,
            source_reservation: None,
            execution_reservation: None,
            placement: None,
            queue: None,
            handover: None,
            dispatch_frozen_by: None,
            created_at: now,
            updated_at: now,
        };
        rows.insert(record.id().clone(), record.clone());
        Ok(Created::New(record))
    }

    async fn get(&self, id: &PipelineId) -> Result<PipelineRecord, StoreError> {
        self.read()?;
        self.rows().get(id).cloned().ok_or_else(|| StoreError::NotFound(id.clone()))
    }

    async fn list(&self) -> Result<Vec<PipelineRecord>, StoreError> {
        self.read()?;
        Ok(self.rows().values().cloned().collect())
    }

    async fn set_desired(
        &self,
        id: &PipelineId,
        desired: DesiredState,
    ) -> Result<IntentChange, StoreError> {
        self.set_desired_checked(id, desired, None)
    }

    async fn retry(
        &self,
        id: &PipelineId,
        expected_generation: u64,
    ) -> Result<PipelineRecord, StoreError> {
        self.write()?;
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if !(record.is_blocked() && record.generation == expected_generation) {
            return Err(StoreError::RetryRejected(retry_rejection(record, expected_generation)));
        }
        record.generation += 1;
        record.updated_at = Utc::now();
        record.queue = Some(self.next_queue());
        Ok(record.clone())
    }

    async fn record_failure(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        marker: &FailureMarker,
    ) -> Result<bool, StoreError> {
        self.inner.failure_writes.fetch_add(1, Ordering::SeqCst);
        self.write()?;
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if record.generation != marker.generation
            || record.desired != DesiredState::Running
            || record.assignment.as_ref().is_none_or(|a| a.assignment_id != assignment_id)
        {
            return Ok(false);
        }
        if !record.is_blocked() {
            record.failure = Some(marker.clone());
        }
        Ok(true)
    }

    async fn assign(
        &self,
        id: &PipelineId,
        worker_id: &str,
        assignment_id: &str,
    ) -> Result<IntentChange, StoreError> {
        self.write()?;
        let budgets = self.budgets_guard();
        let (_, maintenance) = self.authorized(worker_id);
        let mut rows = self.rows();
        let record = rows.get(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if record.assignment.is_some() || record.desired != DesiredState::Stopped {
            return assign_outcome(record.clone(), worker_id);
        }
        if maintenance {
            return Err(StoreError::AssignRejected(AssignRejection::Allocation(
                AllocationRejection::Maintenance,
            )));
        }
        let Some(resources) = record.resources.clone() else {
            return Err(StoreError::AssignRejected(AssignRejection::MissingResources));
        };
        source_fits(&budgets, &rows, &resources.source_cluster_id, resources.slot_demand)
            .map_err(|r| StoreError::AssignRejected(AssignRejection::Allocation(r)))?;
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let now = Utc::now();
        record.assignment = Some(Assignment {
            worker_id: worker_id.to_owned(),
            assignment_id: assignment_id.to_owned(),
            generation: 1,
            assigned_at: now,
            origin: AssignmentOrigin::Manual,
        });
        record.source_reservation = Some(SourceReservation {
            source_cluster_id: resources.source_cluster_id,
            slot_demand: resources.slot_demand,
            reserved_at: now,
        });
        Ok(IntentChange { record: record.clone(), changed: true })
    }

    async fn record_dispatch(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        dispatch: &Dispatch,
    ) -> Result<bool, StoreError> {
        self.write()?;
        let authorized = self
            .inner
            .workers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&dispatch.worker_id)
            .filter(|w| w.blocked_incarnation.is_none())
            .map(|w| w.authorized_incarnation.clone());
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let current =
            record.assignment.as_ref().is_some_and(|a| {
                a.assignment_id == assignment_id && a.worker_id == dispatch.worker_id
            }) && authorized.as_deref() == Some(dispatch.incarnation.as_str())
                && record.generation == dispatch.generation
                && record.desired == dispatch.intent
                && record.dispatch_frozen_by.is_none()
                && (dispatch.intent == DesiredState::Stopped
                    || record.execution_reservation.as_ref().is_some_and(|e| {
                        e.worker_id == dispatch.worker_id && e.incarnation == dispatch.incarnation
                    }))
                && record.dispatch.as_ref().is_none_or(|d| d.generation <= dispatch.generation);
        if current {
            record.dispatch = Some(Dispatch { dispatched_at: Utc::now(), ..dispatch.clone() });
        }
        Ok(current)
    }

    async fn workers(&self) -> Result<Vec<WorkerRecord>, StoreError> {
        self.read()?;
        Ok(self.workers_guard().values().cloned().collect())
    }

    async fn authorize_worker(
        &self,
        worker_id: &str,
        incarnation: &str,
    ) -> Result<WorkerRecord, StoreError> {
        self.write()?;
        let mut workers = self.workers_guard();
        Ok(workers
            .entry(worker_id.to_owned())
            .or_insert_with(|| WorkerRecord {
                id: worker_id.to_owned(),
                authorized_incarnation: incarnation.to_owned(),
                authorized_at: Utc::now(),
                previous_incarnation: None,
                recovery_reason: None,
                recovered_at: None,
                maintenance: false,
                maintenance_since: None,
                maintenance_reason: None,
                blocked_incarnation: None,
                blocked_at: None,
            })
            .clone())
    }

    async fn recover_worker(&self, r: &Recovery) -> Result<(WorkerRecord, bool), StoreError> {
        self.write()?;
        let mut workers = self.workers_guard();
        match workers.get_mut(&r.worker_id) {
            Some(w) if w.authorized_incarnation == r.expected_incarnation => {
                w.previous_incarnation = Some(r.expected_incarnation.clone());
                w.authorized_incarnation = r.replacement_incarnation.clone();
                w.recovery_reason = Some(r.reason.clone());
                w.recovered_at = Some(Utc::now());
                w.authorized_at = Utc::now();
                w.blocked_incarnation = None;
                w.blocked_at = None;
                for p in self.rows().values_mut() {
                    if let Some(e) = p.execution_reservation.as_mut()
                        && e.worker_id == r.worker_id
                    {
                        e.incarnation = r.replacement_incarnation.clone();
                    }
                    if let Some(h) = p.handover.as_mut().and_then(|h| h.hold.as_mut())
                        && h.worker_id == r.worker_id
                    {
                        h.incarnation = r.replacement_incarnation.clone();
                    }
                }
                let mut handovers =
                    self.inner.handovers.lock().unwrap_or_else(PoisonError::into_inner);
                for h in handovers.values_mut().filter_map(|h| h.hold.as_mut()) {
                    if h.worker_id == r.worker_id {
                        h.incarnation = r.replacement_incarnation.clone();
                    }
                }
                Ok((w.clone(), true))
            }
            other => recovery_outcome(other.cloned(), r),
        }
    }

    async fn declare_resources(
        &self,
        id: &PipelineId,
        resources: &Resources,
    ) -> Result<IntentChange, StoreError> {
        self.write()?;
        let _budgets = self.budgets_guard();
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let updated = record.resources.is_none();
        if updated {
            record.resources = Some(resources.clone());
            if record.assignment.is_some() && record.source_reservation.is_none() {
                record.source_reservation = Some(SourceReservation {
                    source_cluster_id: resources.source_cluster_id.clone(),
                    slot_demand: resources.slot_demand,
                    reserved_at: Utc::now(),
                });
            }
        }
        declare_outcome(record.clone(), resources, updated)
    }

    async fn sync_budgets(&self, budgets: &Budgets) -> Result<(), StoreError> {
        self.write()?;
        *self.budgets_guard() = budgets.clone();
        Ok(())
    }

    async fn budgets(&self) -> Result<Budgets, StoreError> {
        self.read()?;
        Ok(self.budgets_guard().clone())
    }

    async fn place(&self, p: &Placement) -> Result<PlaceOutcome, StoreError> {
        self.write()?;
        let budgets = self.budgets_guard();
        let (authorized, maintenance) = self.usable(&p.worker_id);
        let mut rows = self.rows();
        let record =
            rows.get(&p.pipeline_id).ok_or_else(|| StoreError::NotFound(p.pipeline_id.clone()))?;
        let check = || -> Result<Resources, AllocationRejection> {
            if let Some(r) = self.stale_config(&p.config_revision) {
                return Err(r);
            }
            if maintenance {
                return Err(AllocationRejection::Maintenance);
            }
            let resources = record
                .resources
                .clone()
                .ok_or_else(|| stale("pipeline without a resource declaration"))?;
            if record.assignment.is_some() {
                return Err(stale("already bound"));
            }
            if record.desired != DesiredState::Running || record.generation != p.expected_generation
            {
                return Err(stale("intent changed since the decision"));
            }
            if record.is_blocked() {
                return Err(stale("current generation is blocked by a terminal failure"));
            }
            if authorized.as_deref() != Some(p.incarnation.as_str()) {
                return Err(AllocationRejection::NotAuthorized);
            }
            source_fits(&budgets, &rows, &resources.source_cluster_id, resources.slot_demand)?;
            worker_fits(&budgets, &rows, &p.worker_id, p.reported_limit)?;
            Ok(resources)
        };
        let resources = match check() {
            Ok(r) => r,
            Err(r) => return Ok(PlaceOutcome::Rejected(r)),
        };
        let record = rows
            .get_mut(&p.pipeline_id)
            .ok_or_else(|| StoreError::NotFound(p.pipeline_id.clone()))?;
        let now = Utc::now();
        record.assignment = Some(Assignment {
            worker_id: p.worker_id.clone(),
            assignment_id: p.assignment_id.clone(),
            generation: 1,
            assigned_at: now,
            origin: AssignmentOrigin::Automatic,
        });
        record.placement = Some(p.decision.clone());
        record.source_reservation = Some(SourceReservation {
            source_cluster_id: resources.source_cluster_id,
            slot_demand: resources.slot_demand,
            reserved_at: now,
        });
        record.execution_reservation = Some(ExecutionReservation {
            worker_id: p.worker_id.clone(),
            incarnation: p.incarnation.clone(),
            generation: record.generation,
            origin: "placement".into(),
            reserved_at: now,
        });
        Ok(PlaceOutcome::Placed(Box::new(record.clone())))
    }

    async fn admit(&self, a: &Admission) -> Result<AdmitOutcome, StoreError> {
        self.write()?;
        let budgets = self.budgets_guard();
        let (authorized, maintenance) = self.usable(&a.worker_id);
        let mut rows = self.rows();
        let record =
            rows.get(&a.pipeline_id).ok_or_else(|| StoreError::NotFound(a.pipeline_id.clone()))?;
        if let Some(r) = self.stale_config(&a.config_revision) {
            return Ok(AdmitOutcome::Rejected(r));
        }
        if let Some(handover) = &record.dispatch_frozen_by {
            return Ok(AdmitOutcome::Rejected(stale(&format!(
                "handover {handover} froze this assignment"
            ))));
        }
        let bound = record
            .assignment
            .as_ref()
            .is_some_and(|b| b.worker_id == a.worker_id && b.assignment_id == a.assignment_id);
        if !bound {
            return Ok(AdmitOutcome::Rejected(stale("binding changed")));
        }
        if record.desired != DesiredState::Running
            || record.generation != a.generation
            || record.is_blocked()
        {
            return Ok(AdmitOutcome::Rejected(stale("intent changed or blocked")));
        }
        if record.source_reservation.is_none() {
            return Ok(AdmitOutcome::Rejected(AllocationRejection::NotConfigured {
                message: "the binding holds no source reservation; declare its resources".into(),
            }));
        }
        if authorized.as_deref() != Some(a.incarnation.as_str()) {
            return Ok(AdmitOutcome::Rejected(AllocationRejection::NotAuthorized));
        }
        if maintenance {
            return Ok(AdmitOutcome::Rejected(AllocationRejection::Maintenance));
        }
        let held = record.execution_reservation.is_some();
        if !held && let Err(r) = worker_fits(&budgets, &rows, &a.worker_id, a.reported_limit) {
            return Ok(AdmitOutcome::Rejected(r));
        }
        let record = rows
            .get_mut(&a.pipeline_id)
            .ok_or_else(|| StoreError::NotFound(a.pipeline_id.clone()))?;
        if let Some(e) = record.execution_reservation.as_mut() {
            e.generation = a.generation;
            return Ok(AdmitOutcome::AlreadyReserved);
        }
        record.execution_reservation = Some(ExecutionReservation {
            worker_id: a.worker_id.clone(),
            incarnation: a.incarnation.clone(),
            generation: a.generation,
            origin: "admission".into(),
            reserved_at: Utc::now(),
        });
        Ok(AdmitOutcome::Reserved)
    }

    async fn release_execution(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        generation: u64,
    ) -> Result<bool, StoreError> {
        self.write()?;
        let _budgets = self.budgets_guard();
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let safe = record.generation == generation
            && record.assignment.as_ref().is_some_and(|a| a.assignment_id == assignment_id)
            && record.dispatch_frozen_by.is_none()
            && (record.desired == DesiredState::Stopped || record.is_blocked());
        Ok(safe && record.execution_reservation.take().is_some())
    }

    async fn request_handover(
        &self,
        r: &HandoverRequest,
    ) -> Result<(HandoverRecord, bool), StoreError> {
        self.write()?;
        let mut handovers = self.handovers_guard();
        let reject = |r| Err(StoreError::HandoverRejected(r));
        if let Some(existing) = handovers.values().find(|h| h.request_id == r.request_id) {
            if existing.request == r.request && existing.pipeline_id == r.pipeline_id {
                return Ok((existing.clone(), false));
            }
            return reject(HandoverRejection::RequestConflict { handover_id: existing.id.clone() });
        }
        let mut rows = self.rows();
        let record =
            rows.get(&r.pipeline_id).ok_or_else(|| StoreError::NotFound(r.pipeline_id.clone()))?;
        let Some(a) = record.assignment.clone() else { return reject(HandoverRejection::NotBound) };
        if a.assignment_id != r.expected_assignment_id
            || a.generation != r.expected_assignment_generation
        {
            return reject(HandoverRejection::Stale {
                message: format!(
                    "the current assignment is {} (generation {}); the request expected {} \
                     (generation {})",
                    a.assignment_id,
                    a.generation,
                    r.expected_assignment_id,
                    r.expected_assignment_generation
                ),
            });
        }
        if let Some(active) = &record.handover {
            return reject(HandoverRejection::ActiveHandover { handover_id: active.id.clone() });
        }
        if record.is_blocked() {
            return reject(HandoverRejection::TerminalFailure);
        }
        let Some(incarnation) =
            self.workers_guard().get(&a.worker_id).map(|w| w.authorized_incarnation.clone())
        else {
            return reject(HandoverRejection::Stale {
                message: format!("origin worker {} was never authorized", a.worker_id),
            });
        };
        let now = Utc::now();
        let h = HandoverRecord {
            id: r.handover_id.clone(),
            pipeline_id: r.pipeline_id.clone(),
            request_id: r.request_id.clone(),
            request: r.request.clone(),
            mode: r.mode,
            phase: HandoverPhase::WaitingForTarget,
            revision: 1,
            reason: r.reason.clone(),
            origin: HandoverOrigin {
                worker_id: a.worker_id.clone(),
                assignment_id: a.assignment_id.clone(),
                assignment_generation: a.generation,
                incarnation,
            },
            requested_target: r.target.clone(),
            target_worker_id: None,
            target_incarnation: None,
            hold: None,
            retire_command_id: None,
            retire_dispatched_at: None,
            evidence: None,
            evidence_at: None,
            new_assignment_id: None,
            new_assignment_generation: None,
            blocker: None,
            blocker_message: None,
            cutover_at: None,
            finished_at: None,
            created_at: now,
            updated_at: now,
        };
        mirror(&mut rows, &h);
        handovers.insert(h.id.clone(), h.clone());
        drop(rows);
        self.event(&h.id, h.phase, "handover requested");
        Ok((h, true))
    }

    async fn handover(&self, id: &str) -> Result<HandoverRecord, StoreError> {
        self.read()?;
        self.handovers_guard()
            .get(id)
            .cloned()
            .ok_or_else(|| StoreError::HandoverNotFound(id.to_owned()))
    }

    async fn handovers(
        &self,
        active_only: bool,
        limit: usize,
    ) -> Result<Vec<HandoverRecord>, StoreError> {
        self.read()?;
        let mut list: Vec<HandoverRecord> = self
            .handovers_guard()
            .values()
            .filter(|h| !active_only || !h.phase.is_terminal())
            .cloned()
            .collect();
        list.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(a.id.cmp(&b.id)));
        list.truncate(limit);
        Ok(list)
    }

    async fn handover_events(&self, id: &str) -> Result<Vec<HandoverEvent>, StoreError> {
        self.read()?;
        Ok(self
            .inner
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(h, _)| h == id)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn reserve_target(&self, t: &TargetReservation) -> Result<HandoverRecord, StoreError> {
        self.write()?;
        let budgets = self.budgets_guard();
        let mut handovers = self.handovers_guard();
        let (authorized, maintenance) = self.usable(&t.worker_id);
        let mut rows = self.rows();
        let h = handovers
            .get(&t.handover_id)
            .ok_or_else(|| StoreError::HandoverNotFound(t.handover_id.clone()))?;
        let reject = |r| Err(StoreError::HandoverRejected(r));
        if h.phase != HandoverPhase::WaitingForTarget {
            return reject(HandoverRejection::Phase {
                phase: h.phase,
                message: "a target is reserved only while waiting for one".into(),
            });
        }
        if h.revision != t.revision {
            return reject(HandoverRejection::Stale {
                message: "handover revision is stale".into(),
            });
        }
        let current = rows
            .get(&h.pipeline_id)
            .and_then(|r| r.assignment.as_ref())
            .map(|a| a.assignment_id.clone());
        if current.as_deref() != Some(h.origin.assignment_id.as_str()) {
            return reject(HandoverRejection::Stale {
                message: "the origin assignment changed".into(),
            });
        }
        if t.worker_id == h.origin.worker_id {
            return reject(HandoverRejection::Stale {
                message: "the target must differ from the origin worker".into(),
            });
        }
        if authorized.as_deref() != Some(t.incarnation.as_str()) {
            return reject(HandoverRejection::Allocation(AllocationRejection::NotAuthorized));
        }
        if maintenance {
            return reject(HandoverRejection::Allocation(AllocationRejection::Maintenance));
        }
        if let Err(r) = worker_fits(&budgets, &rows, &t.worker_id, t.reported_limit) {
            return reject(HandoverRejection::Allocation(r));
        }
        let mut next = h.clone();
        let now = Utc::now();
        next.phase = HandoverPhase::TargetReserved;
        next.revision += 1;
        next.target_worker_id = Some(t.worker_id.clone());
        next.target_incarnation = Some(t.incarnation.clone());
        next.hold = Some(TargetHold {
            worker_id: t.worker_id.clone(),
            incarnation: t.incarnation.clone(),
            reserved_at: now,
        });
        next.blocker = None;
        next.blocker_message = None;
        next.updated_at = now;
        mirror(&mut rows, &next);
        handovers.insert(next.id.clone(), next.clone());
        drop(rows);
        self.event(
            &next.id,
            next.phase,
            &format!("target hold reserved on {}/{}", t.worker_id, t.incarnation),
        );
        Ok(next)
    }

    async fn advance_handover(
        &self,
        id: &str,
        revision: Option<u64>,
        step: &Advance,
    ) -> Result<HandoverRecord, StoreError> {
        self.write()?;
        let _budgets = self.budgets_guard();
        let mut handovers = self.handovers_guard();
        let h = handovers.get(id).ok_or_else(|| StoreError::HandoverNotFound(id.to_owned()))?;
        let (origin_authorized, _) = self.authorized(&h.origin.worker_id);
        let mut rows = self.rows();
        let current_assignment = rows
            .get(&h.pipeline_id)
            .and_then(|r| r.assignment.as_ref())
            .map(|a| a.assignment_id.clone());
        let ctx = handover::Context { current_assignment, origin_authorized };
        let next = match handover::advance(h, revision, step, &ctx, Utc::now()) {
            Ok(Some(next)) => next,
            Ok(None) => return Ok(h.clone()),
            Err(r) => return Err(StoreError::HandoverRejected(r)),
        };
        if matches!(step, Advance::BeginRetirement { .. } | Advance::FreezeOrigin)
            && let Some(record) = rows.get_mut(&next.pipeline_id)
        {
            record.dispatch_frozen_by = Some(next.id.clone());
        }
        let mut commands = self.commands_guard();
        match step {
            Advance::BeginRetirement { command_id } => {
                let now = Utc::now();
                commands.entry(command_id.clone()).or_insert_with(|| CommandRecord {
                    command_id: command_id.clone(),
                    kind: CommandKind::Retire,
                    pipeline_id: next.pipeline_id.clone(),
                    assignment_id: next.origin.assignment_id.clone(),
                    assignment_generation: next.origin.assignment_generation,
                    worker_id: next.origin.worker_id.clone(),
                    incarnation: next.origin.incarnation.clone(),
                    generation: 0,
                    intent: None,
                    handover_id: Some(next.id.clone()),
                    payload: None,
                    state: CommandState::Ready,
                    may_have_escaped: false,
                    attempt: 0,
                    claimed_by: None,
                    claim_expires_at: None,
                    observed_sequence: 0,
                    next_attempt_at: now,
                    last_outcome: None,
                    migrated: false,
                    created_at: now,
                    updated_at: now,
                });
            }
            Advance::AcceptEvidence { .. } => {
                for c in commands.values_mut().filter(|c| {
                    c.handover_id.as_deref() == Some(id)
                        && matches!(
                            c.state,
                            CommandState::Ready
                                | CommandState::Claimed
                                | CommandState::AwaitingObservation
                        )
                }) {
                    // Never sent: final. Possibly sent: settled.
                    c.state = if c.state == CommandState::Ready {
                        CommandState::SupersededUnsent
                    } else {
                        CommandState::Resolved
                    };
                    c.updated_at = Utc::now();
                }
            }
            _ => {}
        }
        drop(commands);
        mirror(&mut rows, &next);
        handovers.insert(next.id.clone(), next.clone());
        drop(rows);
        self.event(id, next.phase, handover::event_message(step));
        Ok(next)
    }

    async fn cutover(&self, c: &Cutover) -> Result<HandoverRecord, StoreError> {
        self.write()?;
        let _budgets = self.budgets_guard();
        let mut handovers = self.handovers_guard();
        let h = handovers
            .get(&c.handover_id)
            .ok_or_else(|| StoreError::HandoverNotFound(c.handover_id.clone()))?
            .clone();
        let reject = |r| Err(StoreError::HandoverRejected(r));
        let Some(target) = h.target_worker_id.clone() else {
            return Err(StoreError::HandoverNotFound(c.handover_id.clone()));
        };
        let (authorized, maintenance) = self.usable(&target);
        let mut rows = self.rows();
        if h.phase != HandoverPhase::OriginSafe {
            return reject(HandoverRejection::Phase {
                phase: h.phase,
                message: "cutover requires accepted origin evidence".into(),
            });
        }
        if h.revision != c.revision {
            return reject(HandoverRejection::Stale {
                message: "handover revision is stale".into(),
            });
        }
        let record = rows
            .get_mut(&h.pipeline_id)
            .ok_or_else(|| StoreError::NotFound(h.pipeline_id.clone()))?;
        let Some(old) = record.assignment.clone().filter(|a| {
            a.assignment_id == h.origin.assignment_id
                && a.generation == h.origin.assignment_generation
        }) else {
            return reject(HandoverRejection::Stale {
                message: "the origin assignment changed".into(),
            });
        };
        let valid = h.hold.as_ref().is_some_and(|hold| {
            hold.worker_id == target
                && hold.incarnation == c.target_incarnation
                && authorized.as_deref() == Some(c.target_incarnation.as_str())
        });
        if !valid {
            return reject(HandoverRejection::Allocation(AllocationRejection::NotAuthorized));
        }
        if maintenance {
            return reject(HandoverRejection::Allocation(AllocationRejection::Maintenance));
        }
        let now = Utc::now();
        self.inner.history.lock().unwrap_or_else(PoisonError::into_inner).push((
            h.pipeline_id.clone(),
            HistoricalAssignment {
                assignment_id: old.assignment_id.clone(),
                generation: old.generation,
                worker_id: old.worker_id.clone(),
                origin: old.origin.as_str().to_owned(),
                assigned_at: old.assigned_at,
                retired_at: now,
                handover_id: h.id.clone(),
            },
        ));
        let next_gen = old.generation + 1;
        record.assignment = Some(Assignment {
            worker_id: target.clone(),
            assignment_id: c.new_assignment_id.clone(),
            generation: next_gen,
            assigned_at: now,
            origin: AssignmentOrigin::Handover,
        });
        record.dispatch_frozen_by = None;
        record.dispatch = None;
        for cmd in self.commands_guard().values_mut().filter(|cmd| {
            cmd.pipeline_id == h.pipeline_id
                && cmd.assignment_id == old.assignment_id
                && cmd.kind == CommandKind::Apply
                && matches!(cmd.state, CommandState::Ready | CommandState::AwaitingObservation)
        }) {
            supersede(cmd, "superseded: cutover");
        }
        let runnable = record.desired == DesiredState::Running && !record.is_blocked();
        record.execution_reservation = runnable.then(|| ExecutionReservation {
            worker_id: target.clone(),
            incarnation: c.target_incarnation.clone(),
            generation: record.generation,
            origin: "handover".into(),
            reserved_at: now,
        });
        let mut next = h.clone();
        next.phase = HandoverPhase::CutoverCommitted;
        next.revision += 1;
        next.hold = None;
        next.new_assignment_id = Some(c.new_assignment_id.clone());
        next.new_assignment_generation = Some(next_gen);
        next.target_incarnation = Some(c.target_incarnation.clone());
        next.cutover_at = Some(now);
        next.blocker = None;
        next.blocker_message = None;
        next.updated_at = now;
        mirror(&mut rows, &next);
        handovers.insert(next.id.clone(), next.clone());
        drop(rows);
        let message = format!(
            "cutover: {} retired; {} (generation {next_gen}) on {target}; {}",
            h.origin.assignment_id,
            c.new_assignment_id,
            if runnable { "hold converted to the execution unit" } else { "hold released" }
        );
        self.event(&next.id, next.phase, &message);
        Ok(next)
    }

    async fn set_handover_blocker(
        &self,
        id: &str,
        blocker: Option<(&str, &str)>,
    ) -> Result<(), StoreError> {
        self.write()?;
        if let Some(h) = self.handovers_guard().get_mut(id)
            && !h.phase.is_terminal()
        {
            h.blocker = blocker.map(|b| b.0.to_owned());
            h.blocker_message = blocker.map(|b| b.1.to_owned());
        }
        Ok(())
    }

    async fn assignment_history(
        &self,
        id: &PipelineId,
    ) -> Result<Vec<HistoricalAssignment>, StoreError> {
        self.read()?;
        Ok(self
            .inner
            .history
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(p, _)| p == id)
            .map(|(_, h)| h.clone())
            .collect())
    }

    async fn set_maintenance(
        &self,
        worker_id: &str,
        on: bool,
        reason: &str,
    ) -> Result<(WorkerRecord, bool), StoreError> {
        self.write()?;
        let mut workers = self.workers_guard();
        let w = workers
            .get_mut(worker_id)
            .ok_or(StoreError::RecoveryRejected(RecoveryRejection::NeverAuthorized))?;
        let changed = w.maintenance != on;
        if changed {
            w.maintenance = on;
            w.maintenance_since = on.then(Utc::now);
            w.maintenance_reason = on.then(|| reason.to_owned());
        }
        Ok((w.clone(), changed))
    }

    async fn ping(&self) -> Result<(), StoreError> {
        self.read()
    }

    async fn mutate(
        &self,
        key: &RequestKey,
        mutation: Mutation,
        respond: impl Fn(&Applied) -> (u16, serde_json::Value) + Send + Sync,
    ) -> Result<Keyed, StoreError> {
        self.write()?;
        let mut requests = self.inner.requests.lock().await;
        let slot = (key.scope.clone(), key.key.clone());
        if let Some((fingerprint, stored)) = requests.get(&slot) {
            if *fingerprint != key.fingerprint {
                return Err(StoreError::IdempotencyConflict);
            }
            return Ok(Keyed::Replayed(stored.clone()));
        }
        let applied = self.apply(mutation).await?;
        let (status, body) = respond(&applied);
        let stored = StoredResponse {
            status,
            body,
            controller: key.controller.clone(),
            created_at: Utc::now(),
        };
        requests.insert(slot, (key.fingerprint.clone(), stored));
        Ok(Keyed::Applied(Box::new(applied)))
    }

    async fn apply(&self, mutation: Mutation) -> Result<Applied, StoreError> {
        Ok(match mutation {
            Mutation::Create { definition, resources } => {
                Applied::Created(self.create(definition, resources).await?)
            }
            Mutation::SetDesired { id, desired, expected_generation } => {
                Applied::Intent(self.set_desired_checked(&id, desired, expected_generation)?)
            }
            Mutation::Retry { id, expected_generation } => {
                Applied::Retried(self.retry(&id, expected_generation).await?)
            }
            Mutation::Assign { id, worker_id, assignment_id } => {
                Applied::Assigned(self.assign(&id, &worker_id, &assignment_id).await?)
            }
            Mutation::Declare { id, resources } => {
                Applied::Declared(self.declare_resources(&id, &resources).await?)
            }
            Mutation::Recover(r) => {
                let (w, changed) = self.recover_worker(&r).await?;
                Applied::Recovered(w, changed)
            }
            Mutation::RequestHandover(r) => {
                let (h, created) = self.request_handover(&r).await?;
                Applied::Handover(h, created)
            }
            Mutation::AdvanceHandover { id, revision, step } => {
                Applied::Advanced(self.advance_handover(&id, revision, &step).await?)
            }
            Mutation::Maintenance { worker_id, on, reason } => {
                let (w, changed) = self.set_maintenance(&worker_id, on, &reason).await?;
                Applied::Maintenance(w, changed)
            }
        })
    }

    async fn stored_response(
        &self,
        key: &RequestKey,
    ) -> Result<Option<StoredResponse>, StoreError> {
        self.read()?;
        let requests = self.inner.requests.lock().await;
        match requests.get(&(key.scope.clone(), key.key.clone())) {
            Some((fingerprint, _)) if *fingerprint != key.fingerprint => {
                Err(StoreError::IdempotencyConflict)
            }
            found => Ok(found.map(|(_, r)| r.clone())),
        }
    }

    async fn record_response(
        &self,
        key: &RequestKey,
        status: u16,
        body: &serde_json::Value,
    ) -> Result<(), StoreError> {
        self.write()?;
        let mut requests = self.inner.requests.lock().await;
        if let Some((fingerprint, stored)) = requests.get_mut(&(key.scope.clone(), key.key.clone()))
            && *fingerprint == key.fingerprint
        {
            stored.status = status;
            stored.body = body.clone();
        }
        Ok(())
    }

    async fn prepare_command(&self, n: &NewCommand) -> Result<CommandRecord, StoreError> {
        self.write()?;
        let now = Utc::now();
        let mut commands = self.commands_guard();
        let record = commands.entry(n.command_id.clone()).or_insert_with(|| CommandRecord {
            command_id: n.command_id.clone(),
            kind: n.kind,
            pipeline_id: n.pipeline_id.clone(),
            assignment_id: n.assignment_id.clone(),
            assignment_generation: n.assignment_generation,
            worker_id: n.worker_id.clone(),
            incarnation: n.incarnation.clone(),
            generation: n.generation,
            intent: n.intent,
            handover_id: n.handover_id.clone(),
            payload: None,
            state: CommandState::Ready,
            may_have_escaped: false,
            attempt: 0,
            claimed_by: None,
            claim_expires_at: None,
            observed_sequence: 0,
            next_attempt_at: now,
            last_outcome: None,
            migrated: false,
            created_at: now,
            updated_at: now,
        });
        if record.payload.is_none() {
            record.payload = Some(n.payload.clone());
        }
        let same = record.kind == n.kind
            && record.pipeline_id == n.pipeline_id
            && record.assignment_id == n.assignment_id
            && record.worker_id == n.worker_id
            && record.incarnation == n.incarnation
            && record.generation == n.generation
            && record.intent == n.intent
            && record.handover_id == n.handover_id
            && record.payload.as_deref() == Some(n.payload.as_slice());
        if !same {
            return Err(StoreError::CommandConflict(format!(
                "command {} exists with a different scope or payload; the original is kept",
                n.command_id
            )));
        }
        Ok(record.clone())
    }

    async fn claim_command(&self, claim: &Claim) -> Result<ClaimOutcome, StoreError> {
        self.write()?;
        let snapshot = self.commands_guard().get(&claim.command_id).cloned();
        let Some(snapshot) = snapshot else {
            return Err(StoreError::CommandConflict(format!(
                "command {} does not exist",
                claim.command_id
            )));
        };
        let handover =
            snapshot.handover_id.as_ref().and_then(|id| self.handovers_guard().get(id).cloned());
        let worker = self.workers_guard().get(&snapshot.worker_id).cloned();
        let mut rows = self.rows();
        let mut commands = self.commands_guard();
        let c = commands
            .get_mut(&claim.command_id)
            .ok_or_else(|| StoreError::CommandConflict("command vanished".into()))?;
        if c.state.is_final() {
            return Ok(ClaimOutcome::Superseded(c.clone()));
        }
        let now = Utc::now();
        let eligible = c.state == CommandState::Ready
            || (c.observed_sequence < claim.seen_sequence
                && c.next_attempt_at <= now
                && match c.state {
                    CommandState::AwaitingObservation | CommandState::Resolved => true,
                    CommandState::Claimed => c.claim_expires_at.is_some_and(|t| t < now),
                    _ => false,
                });
        if !eligible {
            return Ok(ClaimOutcome::NotClaimable(c.clone()));
        }
        let authorized = worker.as_ref().map(|w| w.authorized_incarnation.as_str());
        let blocked = worker.as_ref().is_some_and(|w| w.blocked_incarnation.is_some());
        let verdict: Result<bool, String> = match c.kind {
            CommandKind::Apply => match rows.get(&c.pipeline_id) {
                None => Err("pipeline missing".into()),
                Some(r) => {
                    let running = c.intent == Some(DesiredState::Running);
                    if r.assignment.as_ref().is_none_or(|a| {
                        a.assignment_id != c.assignment_id || a.worker_id != c.worker_id
                    }) {
                        Err("the assignment changed".into())
                    } else if r.generation != c.generation || Some(r.desired) != c.intent {
                        Err("a newer intent committed".into())
                    } else if running && r.is_blocked() {
                        Err("the generation is blocked by a terminal failure".into())
                    } else if let Some(h) = &r.dispatch_frozen_by {
                        Err(format!("handover {h} froze the assignment"))
                    } else if authorized != Some(c.incarnation.as_str()) {
                        Err("the incarnation is no longer authorized".into())
                    } else {
                        Ok(!blocked
                            && (!running
                                || r.execution_reservation.as_ref().is_some_and(|e| {
                                    e.worker_id == c.worker_id && e.incarnation == c.incarnation
                                })))
                    }
                }
            },
            CommandKind::Retire => match &handover {
                Some(h)
                    if h.phase == HandoverPhase::RetiringOrigin
                        && h.retire_command_id.as_deref() == Some(c.command_id.as_str()) =>
                {
                    if authorized != Some(c.incarnation.as_str()) {
                        Err("the origin incarnation is no longer authorized".into())
                    } else {
                        Ok(!blocked)
                    }
                }
                Some(h) => Err(format!("the handover is {}", h.phase)),
                None => Err("handover missing".into()),
            },
        };
        match verdict {
            Err(reason) => {
                supersede(c, &format!("superseded: {reason}"));
                let out = c.clone();
                drop(commands);
                self.command_event(
                    &out.command_id,
                    out.attempt,
                    &claim.controller,
                    "superseded",
                    &reason,
                );
                return Ok(ClaimOutcome::Superseded(out));
            }
            Ok(false) => return Ok(ClaimOutcome::NotClaimable(c.clone())),
            Ok(true) => {}
        }
        match (&c.payload, &claim.payload) {
            (None, None) => {
                return Err(StoreError::CommandConflict(format!(
                    "command {} has no payload yet",
                    c.command_id
                )));
            }
            (Some(stored), Some(offered)) if stored != offered => {
                return Err(StoreError::CommandConflict(format!(
                    "command {} exists with a different payload; the original is kept",
                    c.command_id
                )));
            }
            (None, Some(offered)) => c.payload = Some(offered.clone()),
            _ => {}
        }
        c.state = CommandState::Claimed;
        c.may_have_escaped = true;
        c.attempt += 1;
        c.claimed_by = Some(claim.controller.clone());
        c.claim_expires_at = Some(now + chrono_ms(claim.ttl));
        c.observed_sequence = c.observed_sequence.max(claim.seen_sequence);
        c.updated_at = now;
        let out = c.clone();
        drop(commands);
        if out.kind == CommandKind::Apply
            && let Some(record) = rows.get_mut(&out.pipeline_id)
            && record.dispatch.as_ref().is_none_or(|d| d.generation <= out.generation)
        {
            record.dispatch = Some(Dispatch {
                worker_id: out.worker_id.clone(),
                incarnation: out.incarnation.clone(),
                generation: out.generation,
                intent: out.intent.unwrap_or(DesiredState::Stopped),
                command_id: out.command_id.clone(),
                dispatched_at: now,
            });
        }
        drop(rows);
        self.command_event(
            &out.command_id,
            out.attempt,
            &claim.controller,
            "claimed",
            &format!("observed sequence {}", claim.seen_sequence),
        );
        Ok(ClaimOutcome::Claimed(out))
    }

    async fn finish_attempt(&self, r: &AttemptResult) -> Result<bool, StoreError> {
        self.write()?;
        let applied = {
            let mut commands = self.commands_guard();
            match commands.get_mut(&r.command_id) {
                Some(c) if c.attempt == r.attempt && c.state == CommandState::Claimed => {
                    let now = Utc::now();
                    c.state = CommandState::AwaitingObservation;
                    c.claim_expires_at = None;
                    c.last_outcome = Some(r.outcome.clone());
                    c.next_attempt_at = now + chrono_ms(r.retry_after);
                    c.updated_at = now;
                    true
                }
                _ => false,
            }
        };
        let event = if applied { "result" } else { "late_result" };
        self.command_event(&r.command_id, r.attempt, &r.controller, event, &r.outcome);
        Ok(applied)
    }

    async fn resolve_commands(&self, ids: &[String]) -> Result<u64, StoreError> {
        self.write()?;
        let mut commands = self.commands_guard();
        let mut n = 0;
        for id in ids {
            if let Some(c) = commands.get_mut(id)
                && c.state == CommandState::AwaitingObservation
            {
                c.state = CommandState::Resolved;
                c.updated_at = Utc::now();
                n += 1;
            }
        }
        Ok(n)
    }

    async fn supersede_stale_commands(&self) -> Result<u64, StoreError> {
        self.write()?;
        let handovers = self.handovers_guard().clone();
        let workers = self.workers_guard().clone();
        let rows = self.rows();
        let mut commands = self.commands_guard();
        let mut n = 0;
        for c in commands
            .values_mut()
            .filter(|c| matches!(c.state, CommandState::Ready | CommandState::AwaitingObservation))
        {
            let stale = match c.kind {
                CommandKind::Apply => rows.get(&c.pipeline_id).is_none_or(|r| {
                    r.assignment.as_ref().is_none_or(|a| a.assignment_id != c.assignment_id)
                        || r.generation != c.generation
                        || r.dispatch_frozen_by.is_some()
                        || workers
                            .get(&c.worker_id)
                            .is_none_or(|w| w.authorized_incarnation != c.incarnation)
                }),
                CommandKind::Retire => {
                    c.handover_id.as_ref().and_then(|id| handovers.get(id)).is_none_or(|h| {
                        h.phase != HandoverPhase::RetiringOrigin
                            || h.retire_command_id.as_deref() != Some(c.command_id.as_str())
                    })
                }
            };
            if stale {
                supersede(c, "superseded: authority changed");
                n += 1;
            }
        }
        Ok(n)
    }

    async fn commands(
        &self,
        pipeline: Option<&PipelineId>,
        pending_only: bool,
        limit: usize,
    ) -> Result<Vec<CommandRecord>, StoreError> {
        self.read()?;
        let mut out: Vec<CommandRecord> = self
            .commands_guard()
            .values()
            .filter(|c| pipeline.is_none_or(|p| &c.pipeline_id == p))
            .filter(|c| !pending_only || c.state.is_pending())
            .cloned()
            .collect();
        out.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(a.command_id.cmp(&b.command_id)));
        out.truncate(limit);
        Ok(out)
    }

    async fn command_events(&self, id: &str) -> Result<Vec<CommandEvent>, StoreError> {
        self.read()?;
        Ok(self
            .inner
            .command_events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(c, _)| c == id)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn outbox_stats(&self) -> Result<OutboxStats, StoreError> {
        self.read()?;
        let now = Utc::now();
        let commands = self.commands_guard();
        let count = |state| commands.values().filter(|c| c.state == state).count() as u64;
        Ok(OutboxStats {
            ready: count(CommandState::Ready),
            claimed: count(CommandState::Claimed),
            awaiting_observation: count(CommandState::AwaitingObservation),
            expired_claims: commands
                .values()
                .filter(|c| {
                    c.state == CommandState::Claimed && c.claim_expires_at.is_some_and(|t| t < now)
                })
                .count() as u64,
            superseded_escaped: count(CommandState::Superseded),
            oldest_pending_age_ms: commands
                .values()
                .filter(|c| c.state.is_pending())
                .map(|c| c.created_at)
                .min()
                .map(|t| u64::try_from((now - t).num_milliseconds()).unwrap_or(0)),
        })
    }

    async fn release_claims(&self, controller: &str) -> Result<u64, StoreError> {
        self.write()?;
        let now = Utc::now();
        let mut n = 0;
        for c in self.commands_guard().values_mut().filter(|c| {
            c.state == CommandState::Claimed
                && c.claimed_by.as_deref() == Some(controller)
                && c.claim_expires_at.is_some_and(|t| t > now)
        }) {
            c.claim_expires_at = Some(now);
            n += 1;
        }
        Ok(n)
    }

    async fn publish_observation(
        &self,
        r: &ObservationReport,
    ) -> Result<ObservationOutcome, StoreError> {
        self.write()?;
        let usable = self.usable(&r.worker_id).0;
        if usable.as_deref() != Some(r.incarnation.as_str()) {
            return Ok(ObservationOutcome::NotAuthorized);
        }
        let mut observations =
            self.inner.observations.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((stored, _)) = observations.get(&r.worker_id)
            && stored.incarnation == r.incarnation
            && stored.sequence >= r.sequence
        {
            return Ok(ObservationOutcome::Stale { stored_sequence: stored.sequence });
        }
        let sampled = Instant::now().checked_sub(r.sampled_ago).unwrap_or_else(Instant::now);
        observations.insert(
            r.worker_id.clone(),
            (
                SharedObservation {
                    worker_id: r.worker_id.clone(),
                    incarnation: r.incarnation.clone(),
                    sequence: r.sequence,
                    age: r.sampled_ago,
                    sampled_at: Utc::now() - chrono_ms(r.sampled_ago),
                    observed_by: r.controller.clone(),
                    info: r.info.clone(),
                    inventory: r.inventory.clone(),
                },
                sampled,
            ),
        );
        Ok(ObservationOutcome::Accepted)
    }

    async fn observations(&self) -> Result<Vec<SharedObservation>, StoreError> {
        self.read()?;
        Ok(self
            .inner
            .observations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .map(|(o, sampled)| SharedObservation { age: sampled.elapsed(), ..o.clone() })
            .collect())
    }

    async fn block_worker(
        &self,
        worker_id: &str,
        incarnation: &str,
        _controller: &str,
    ) -> Result<bool, StoreError> {
        self.write()?;
        let mut workers = self.workers_guard();
        let Some(w) = workers.get_mut(worker_id) else { return Ok(false) };
        if w.blocked_incarnation.is_none() && w.authorized_incarnation != incarnation {
            w.blocked_incarnation = Some(incarnation.to_owned());
            w.blocked_at = Some(Utc::now());
        }
        Ok(w.blocked_incarnation.is_some())
    }

    async fn register_controller(&self, b: &ControllerBoot) -> Result<(), StoreError> {
        self.write()?;
        let now = Utc::now();
        self.inner.controllers.lock().unwrap_or_else(PoisonError::into_inner).insert(
            b.incarnation.clone(),
            (
                ControllerRecord {
                    incarnation: b.incarnation.clone(),
                    replica_id: b.replica_id.clone(),
                    version: b.version.clone(),
                    config_revision: b.config_revision.clone(),
                    started_at: now,
                    last_seen_at: now,
                    last_seen_age_ms: 0,
                    stopped_at: None,
                },
                Instant::now(),
            ),
        );
        Ok(())
    }

    async fn heartbeat_controller(
        &self,
        incarnation: &str,
        stopped: bool,
    ) -> Result<(), StoreError> {
        self.write()?;
        if let Some((record, seen)) = self
            .inner
            .controllers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(incarnation)
        {
            record.last_seen_at = Utc::now();
            record.stopped_at = stopped.then(Utc::now);
            *seen = Instant::now();
        }
        Ok(())
    }

    async fn controllers(&self, limit: usize) -> Result<Vec<ControllerRecord>, StoreError> {
        self.read()?;
        let mut out: Vec<ControllerRecord> = self
            .inner
            .controllers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .map(|(r, seen)| ControllerRecord {
                last_seen_age_ms: u64::try_from(seen.elapsed().as_millis()).unwrap_or(u64::MAX),
                ..r.clone()
            })
            .collect();
        out.sort_by_key(|r| std::cmp::Reverse(r.last_seen_at));
        out.truncate(limit);
        Ok(out)
    }

    async fn adopt_config(&self, a: &ConfigAdoption) -> Result<ConfigOutcome, StoreError> {
        self.write()?;
        let mut config = self.inner.config.lock().unwrap_or_else(PoisonError::into_inner);
        let wanted = (a.budgets.revision.clone(), a.protocol_version);
        let outcome = match config.as_ref() {
            None => ConfigOutcome::Adopted,
            Some(stored) if *stored == wanted => return Ok(ConfigOutcome::Matches),
            Some(_) if a.replace => ConfigOutcome::Adopted,
            Some((revision, protocol)) => {
                return Ok(ConfigOutcome::Mismatch {
                    stored_revision: revision.clone(),
                    stored_protocol: *protocol,
                });
            }
        };
        *config = Some(wanted);
        drop(config);
        *self.budgets_guard() = a.budgets.clone();
        Ok(outcome)
    }
}

fn chrono_ms(d: Duration) -> chrono::Duration {
    chrono::Duration::milliseconds(i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn supersede(c: &mut CommandRecord, reason: &str) {
    c.state =
        if c.may_have_escaped { CommandState::Superseded } else { CommandState::SupersededUnsent };
    c.last_outcome = Some(reason.to_owned());
    c.updated_at = Utc::now();
}
