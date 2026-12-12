use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

use chrono::{DateTime, Utc};
use ro_common::{CleanupState, ConfigIssue, PipelineId, PipelineStatus, RuntimeOptions};
use ro_store::{Catalog, Created, DesiredState, PipelineRecord, StoreError};
use ro_worker::WorkerStatus;
use serde::Serialize;
use tokio::sync::Notify;
use tracing::info;

use crate::{
    assess::{Condition, Inputs, Observation, ObservedState, assess},
    profiles::{CreatePipeline, Profiles},
    runtime::{Runtime, RuntimeError},
};

/// State shared between the API and the reconciler of one control-plane instance.
#[derive(Debug, Default)]
pub struct Health {
    pub reconciler_running: AtomicBool,
    pub accepting: AtomicBool,
    notes: Mutex<HashMap<PipelineId, String>>,
}

impl Health {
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
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error("retry rejected: {0}")]
    RetryPrecondition(&'static str),
    #[error("control plane is shutting down")]
    ShuttingDown,
}

#[derive(Debug)]
pub struct Controller<S, RT> {
    pub store: S,
    pub runtime: RT,
    pub profiles: Arc<Profiles>,
    pub health: Arc<Health>,
    pub wake: Arc<Notify>,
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
    pub observed_state: ObservedState,
    pub condition: Condition,
    pub reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub run: Option<RunView>,
    pub last_run_error: Option<RunErrorView>,
    pub failure: Option<FailureView>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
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

fn ts(t: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(t)
}

impl<S: Catalog, RT: Runtime> Controller<S, RT> {
    pub fn new(store: S, runtime: RT, profiles: Arc<Profiles>) -> Self {
        let health = Health::default();
        health.accepting.store(true, Ordering::SeqCst);
        Self { store, runtime, profiles, health: Arc::new(health), wake: Arc::new(Notify::new()) }
    }

    fn accepting(&self) -> Result<(), ServiceError> {
        if self.health.accepting.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(ServiceError::ShuttingDown)
        }
    }

    pub async fn create(
        &self,
        request: CreatePipeline,
    ) -> Result<(bool, PipelineView), ServiceError> {
        self.accepting()?;
        let definition = self.profiles.define(request).map_err(ServiceError::Invalid)?;
        let (created, record) = match self.store.create(definition).await? {
            Created::New(record) => (true, record),
            Created::Existing(record) => (false, record),
        };
        if created {
            info!(pipeline_id = %record.id(), generation = record.generation, "pipeline created (desired stopped)");
        }
        Ok((created, self.view(record)))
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
        self.accepting()?;
        let change = self.store.set_desired(id, desired).await?;
        let record = &change.record;
        if change.changed {
            info!(pipeline_id = %id, desired = %desired, generation = record.generation, "intent committed");
            self.wake.notify_one();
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
        if let Some(status) = self.runtime.observe(id)? {
            if status.state.is_active() {
                return Err(ServiceError::RetryPrecondition("an execution is still active"));
            }
            if status.cleanup == CleanupState::Unconfirmed {
                return Err(ServiceError::RetryPrecondition(
                    "cleanup of the failed execution is unconfirmed; restart the process first",
                ));
            }
        }
        let record = self.store.retry(id, expected_generation).await?;
        info!(pipeline_id = %id, generation = record.generation, "retry committed");
        self.wake.notify_one();
        Ok(IntentView {
            id: id.clone(),
            desired_state: record.desired,
            generation: record.generation,
            changed: true,
        })
    }

    pub async fn ready(&self) -> (bool, serde_json::Value) {
        let store = self.store.ping().await;
        let reconciler = self.health.reconciler_running.load(Ordering::SeqCst);
        let accepting = self.health.accepting.load(Ordering::SeqCst);
        let worker = self.runtime.capacity().ok();
        let ready = store.is_ok() && reconciler && accepting;
        let body = serde_json::json!({
            "ready": ready,
            "store": if store.is_ok() { "ok" } else { "unavailable" },
            "reconciler": if reconciler { "running" } else { "stopped" },
            "accepting_requests": accepting,
            "worker": worker.map(|w| serde_json::json!({
                "active_executions": w.active_executions,
                "max_active_executions": w.max_active_executions,
                "unconfirmed_tasks": w.unconfirmed_tasks,
                "shutting_down": w.shutting_down,
            })),
        });
        (ready, body)
    }

    pub fn view(&self, record: PipelineRecord) -> PipelineView {
        let id = record.id().clone();
        let observed = self.runtime.observe(&id);
        let worker: Option<WorkerStatus> = self.runtime.capacity().ok();
        let observation = match &observed {
            Err(_) => Observation::Unavailable,
            Ok(None) => Observation::Absent,
            Ok(Some(status)) => Observation::Present(status),
        };
        let definition_error =
            self.profiles.spec_for(&record.definition).err().or_else(|| self.health.note_for(&id));
        let assessment = assess(
            &Inputs {
                record: &record,
                observation,
                worker,
                definition_error: definition_error.as_deref(),
            },
            |r| self.runtime.run_label(r),
        );
        let status: Option<&PipelineStatus> = observed.as_ref().ok().and_then(Option::as_ref);
        let run = status.and_then(|s| {
            s.run.as_ref().map(|r| RunView {
                run_id: self.runtime.run_label(r.run_id),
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
        });
        let last_run_error = status.and_then(|s| s.last_error.as_ref()).map(|e| RunErrorView {
            run_id: self.runtime.run_label(e.run_id),
            kind: e.kind.to_string(),
            message: e.message.clone(),
            at: ts(e.at),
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
            observed_state: assessment.observed,
            condition: assessment.condition,
            reason: assessment.reason,
            detail: assessment.detail,
            run,
            last_run_error,
            failure,
            created_at: record.created_at,
            updated_at: record.updated_at,
            observed_at: Utc::now(),
        }
    }
}
