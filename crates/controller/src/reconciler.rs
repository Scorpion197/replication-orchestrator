use std::{sync::Arc, sync::atomic::Ordering, time::Duration};

use futures_util::{StreamExt, stream};
use ro_common::PipelineId;
use ro_store::{Catalog, PipelineRecord, StoreError};
use ro_worker::ManagerError;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    assess::{Action, Assessment, Inputs, Observation, assess},
    config::ControllerSettings,
    runtime::{Runtime, RuntimeError},
    service::Controller,
};

const MIN_PASS_GAP: Duration = Duration::from_millis(50);

/// Periodically compares committed intent with the runtime. It never relies on
/// notifications for correctness: every pass rereads the whole catalog.
pub async fn run<S: Catalog, RT: Runtime>(
    controller: Arc<Controller<S, RT>>,
    settings: ControllerSettings,
    cancel: CancellationToken,
) {
    let health = Arc::clone(&controller.health);
    health.reconciler_running.store(true, Ordering::SeqCst);
    let mut changes = controller.runtime.changes();
    let mut failures: u32 = 0;
    info!(interval_ms = settings.reconcile_interval_ms, "reconciler started");
    loop {
        if cancel.is_cancelled() {
            break;
        }
        changes.borrow_and_update();
        let wait = match pass(&controller, &settings, &cancel).await {
            Ok(()) => {
                if failures > 0 {
                    info!(after_failures = failures, "orchestration store reachable again");
                }
                failures = 0;
                settings.reconcile_interval()
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                let delay = settings.backoff(failures);
                warn!(error = %err, failures, retry_in_ms = delay.as_millis() as u64,
                    "reconciliation pass skipped; no actions taken from stale intent");
                delay
            }
        };
        let healthy = failures == 0;
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
            () = controller.wake.notified(), if healthy => {}
            _ = changes.changed(), if healthy => {}
        }
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(MIN_PASS_GAP) => {}
        }
    }
    health.reconciler_running.store(false, Ordering::SeqCst);
    info!("reconciler stopped");
}

/// One pass. Only a failure to read the catalog fails the pass.
pub async fn pass<S: Catalog, RT: Runtime>(
    controller: &Controller<S, RT>,
    settings: &ControllerSettings,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    let records = controller.store.list().await?;
    let mut starts: Vec<PipelineRecord> = stream::iter(records)
        .map(|record| async move {
            let wants_start = reconcile_one(controller, &record).await;
            wants_start.then_some(record)
        })
        .buffer_unordered(settings.action_concurrency)
        .filter_map(|r| async move { r })
        .collect()
        .await;
    // Stops ran above; starts go oldest intent first so waiting pipelines are not starved.
    starts.sort_by(|a, b| (a.updated_at, a.id()).cmp(&(b.updated_at, b.id())));
    for record in starts {
        if cancel.is_cancelled() {
            break;
        }
        start(controller, record).await;
    }
    Ok(())
}

fn evaluate<S: Catalog, RT: Runtime>(
    controller: &Controller<S, RT>,
    record: &PipelineRecord,
) -> (Assessment, Option<String>) {
    let observed = controller.runtime.observe(record.id());
    let observation = match &observed {
        Err(_) => Observation::Unavailable,
        Ok(None) => Observation::Absent,
        Ok(Some(status)) => Observation::Present(status),
    };
    let definition_error = controller.profiles.spec_for(&record.definition).err();
    let assessment = assess(
        &Inputs {
            record,
            observation,
            worker: controller.runtime.capacity().ok(),
            definition_error: definition_error.as_deref(),
        },
        |r| controller.runtime.run_label(r),
    );
    (assessment, definition_error)
}

/// Applies non-start actions; returns whether the pipeline wants a start.
async fn reconcile_one<S: Catalog, RT: Runtime>(
    controller: &Controller<S, RT>,
    record: &PipelineRecord,
) -> bool {
    let id = record.id();
    let generation = record.generation;
    let (assessment, _) = evaluate(controller, record);
    match assessment.action {
        Action::None => {
            debug!(pipeline_id = %id, generation, reason = assessment.reason, "no action");
            false
        }
        Action::Start => true,
        Action::Adopt(run_id) => {
            match controller.runtime.adopt(id, run_id, generation) {
                Ok(true) => {
                    info!(pipeline_id = %id, generation, run_id = %controller.runtime.run_label(run_id),
                    "live execution adopted for current intent")
                }
                Ok(false) => debug!(pipeline_id = %id, "execution changed before adoption"),
                Err(err) => warn!(pipeline_id = %id, error = %err, "adoption failed"),
            }
            false
        }
        Action::Stop => {
            // Recheck the latest intent right before acting.
            let fresh = match controller.store.get(id).await {
                Ok(fresh) => fresh,
                Err(err) => {
                    warn!(pipeline_id = %id, error = %err, "intent recheck failed; stop deferred");
                    return false;
                }
            };
            if evaluate(controller, &fresh).0.action != Action::Stop {
                return false;
            }
            match controller.runtime.stop(id) {
                Ok(outcome) => info!(pipeline_id = %id, generation = fresh.generation, ?outcome,
                    "stop requested for desired stopped intent"),
                Err(err) => warn!(pipeline_id = %id, error = %err, "stop request failed"),
            }
            false
        }
        Action::RecordFailure(marker) => {
            match controller.store.record_failure(id, &marker).await {
                Ok(true) => error!(pipeline_id = %id, generation, run_id = %marker.run,
                    failure = %marker.kind, error = %marker.message,
                    "terminal failure recorded; generation blocked until retry or new intent"),
                Ok(false) => info!(pipeline_id = %id, generation,
                    "terminal failure belongs to superseded intent; not recorded"),
                Err(err) => warn!(pipeline_id = %id, generation, error = %err,
                    "terminal failure not yet durable; kept locally and starts suppressed"),
            }
            false
        }
    }
}

async fn start<S: Catalog, RT: Runtime>(controller: &Controller<S, RT>, record: PipelineRecord) {
    let id: &PipelineId = record.id();
    let fresh = match controller.store.get(id).await {
        Ok(fresh) => fresh,
        Err(err) => {
            warn!(pipeline_id = %id, error = %err, "intent recheck failed; start deferred");
            return;
        }
    };
    let (assessment, _) = evaluate(controller, &fresh);
    if assessment.action != Action::Start {
        return;
    }
    let spec = match controller.profiles.spec_for(&fresh.definition) {
        Ok(spec) => spec,
        Err(_) => return,
    };
    if let Err(err) = controller.runtime.register(spec) {
        warn!(pipeline_id = %id, error = %err, "runtime rejected the pipeline definition");
        controller.health.note(id, Some(err.to_string()));
        return;
    }
    controller.health.note(id, None);
    match controller.runtime.start(id, fresh.generation) {
        Ok(run_id) => info!(pipeline_id = %id, generation = fresh.generation,
            run_id = %controller.runtime.run_label(run_id), "start requested for desired running intent"),
        Err(RuntimeError::Rejected(ManagerError::CapacityExhausted { limit })) => {
            debug!(pipeline_id = %id, limit, "waiting for worker capacity");
        }
        Err(err) => warn!(pipeline_id = %id, error = %err, "start rejected by runtime"),
    }
}
