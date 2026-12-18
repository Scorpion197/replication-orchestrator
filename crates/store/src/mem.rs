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
    Assignment, Catalog, Created, DesiredState, Dispatch, FailureMarker, IdentityConflict,
    IntentChange, PipelineDefinition, PipelineRecord, Recovery, StoreError, WorkerRecord,
    pg::{assign_outcome, recovery_outcome, retry_rejection},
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

    pub fn snapshot(&self, id: &PipelineId) -> Option<PipelineRecord> {
        self.rows().get(id).cloned()
    }

    fn rows(&self) -> std::sync::MutexGuard<'_, BTreeMap<PipelineId, PipelineRecord>> {
        self.inner.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn workers_guard(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, WorkerRecord>> {
        self.inner.workers.lock().unwrap_or_else(PoisonError::into_inner)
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
    async fn create(&self, definition: PipelineDefinition) -> Result<Created, StoreError> {
        self.write()?;
        let mut rows = self.rows();
        if let Some(existing) = rows.get(&definition.id) {
            return if existing.definition == definition {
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
        let mut rows = self.rows();
        let record = rows.get_mut(id).ok_or_else(|| StoreError::NotFound(id.clone()))?;
        if record.assignment.is_none() && record.desired == DesiredState::Stopped {
            record.assignment = Some(Assignment {
                worker_id: worker_id.to_owned(),
                assignment_id: assignment_id.to_owned(),
                assigned_at: Utc::now(),
            });
            return Ok(IntentChange { record: record.clone(), changed: true });
        }
        assign_outcome(record.clone(), worker_id)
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
                Ok((w.clone(), true))
            }
            other => recovery_outcome(other.cloned(), r),
        }
    }

    async fn ping(&self) -> Result<(), StoreError> {
        self.read()
    }
}
