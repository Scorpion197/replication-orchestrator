use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use chrono::Utc;
use ro_common::PipelineId;

use crate::{
    Admission, AdmitOutcome, AllocationRejection, AssignRejection, Assignment, AssignmentOrigin,
    Budgets, Catalog, Created, DesiredState, Dispatch, ExecutionReservation, FailureMarker,
    IdentityConflict, IntentChange, PipelineDefinition, PipelineRecord, PlaceOutcome, Placement,
    QueuePosition, Recovery, Resources, SourceReservation, StoreError, WorkerRecord,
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
    queue_seq: AtomicUsize,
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
    let reserved = rows
        .values()
        .filter(|r| r.execution_reservation.as_ref().is_some_and(|e| e.worker_id == worker))
        .count();
    let reserved = u32::try_from(reserved).unwrap_or(u32::MAX);
    if reserved >= limit {
        return Err(AllocationRejection::NoWorkerCapacity { reserved, limit });
    }
    Ok(())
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
        self.write()?;
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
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
        marker: &FailureMarker,
    ) -> Result<bool, StoreError> {
        self.inner.failure_writes.fetch_add(1, Ordering::SeqCst);
        self.write()?;
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if record.generation != marker.generation || record.desired != DesiredState::Running {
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
        let mut rows = self.rows();
        let record = rows.get(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if record.assignment.is_some() || record.desired != DesiredState::Stopped {
            return assign_outcome(record.clone(), worker_id);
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
            .map(|w| w.authorized_incarnation.clone());
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let current =
            record.assignment.as_ref().is_some_and(|a| {
                a.assignment_id == assignment_id && a.worker_id == dispatch.worker_id
            }) && authorized.as_deref() == Some(dispatch.incarnation.as_str())
                && record.generation == dispatch.generation
                && record.desired == dispatch.intent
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
                for e in self.rows().values_mut().filter_map(|p| p.execution_reservation.as_mut()) {
                    if e.worker_id == r.worker_id {
                        e.incarnation = r.replacement_incarnation.clone();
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
        let authorized =
            self.workers_guard().get(&p.worker_id).map(|w| w.authorized_incarnation.clone());
        let mut rows = self.rows();
        let record =
            rows.get(&p.pipeline_id).ok_or_else(|| StoreError::NotFound(p.pipeline_id.clone()))?;
        let check = || -> Result<Resources, AllocationRejection> {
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
        let authorized =
            self.workers_guard().get(&a.worker_id).map(|w| w.authorized_incarnation.clone());
        let mut rows = self.rows();
        let record =
            rows.get(&a.pipeline_id).ok_or_else(|| StoreError::NotFound(a.pipeline_id.clone()))?;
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
        generation: u64,
    ) -> Result<bool, StoreError> {
        self.write()?;
        let _budgets = self.budgets_guard();
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let safe = record.generation == generation
            && (record.desired == DesiredState::Stopped || record.is_blocked());
        Ok(safe && record.execution_reservation.take().is_some())
    }

    async fn ping(&self) -> Result<(), StoreError> {
        self.read()
    }
}
