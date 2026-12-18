use std::{sync::Arc, time::Duration};

use chrono::Utc;
use futures_util::{StreamExt, stream};
use ro_protocol::{ApplyOutcome, Intent, IntentCommand, WorkerApi};
use ro_store::{Catalog, Dispatch, PipelineRecord, StoreError};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    assess::Action,
    fleet::{WorkerSlot, WorkerState},
    service::{Controller, desired},
};

const MIN_PASS_GAP: Duration = Duration::from_millis(50);

/// Reconciles the pipelines bound to one worker. Each worker has its own
/// loop, so a slow or unreachable worker never delays the others. Every pass
/// rereads the catalog: correctness never depends on notifications.
pub async fn run<S: Catalog, W: WorkerApi>(
    controller: Arc<Controller<S, W>>,
    slot: Arc<WorkerSlot<W>>,
    cancel: CancellationToken,
) {
    let settings = controller.settings.clone();
    let mut intents = controller.intents.subscribe();
    let mut failures: u32 = 0;
    info!(worker_id = %slot.id, interval_ms = settings.reconcile_interval_ms, "reconciler started");
    loop {
        if cancel.is_cancelled() {
            break;
        }
        intents.borrow_and_update();
        let wait = match pass(&controller, &slot, &cancel).await {
            Ok(()) => {
                if failures > 0 {
                    info!(worker_id = %slot.id, after_failures = failures,
                        "orchestration store reachable again");
                }
                failures = 0;
                settings.reconcile_interval()
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                let delay = settings.backoff(failures);
                warn!(worker_id = %slot.id, error = %err, failures,
                    retry_in_ms = delay.as_millis() as u64,
                    "reconciliation pass skipped; nothing dispatched from stale intent");
                delay
            }
        };
        let healthy = failures == 0;
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
            () = slot.observed.notified(), if healthy => {}
            _ = intents.changed(), if healthy => {}
        }
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(MIN_PASS_GAP) => {}
        }
    }
    info!(worker_id = %slot.id, "reconciler stopped");
}

/// One pass for one worker. Only a failure to read the catalog fails it.
pub async fn pass<S: Catalog, W: WorkerApi>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    let records = controller.store.list().await?;
    let state = slot.state();
    let mut planned = Vec::new();
    for record in records {
        if record.assignment.as_ref().is_none_or(|a| a.worker_id != slot.id) {
            continue;
        }
        let assessment = controller.assess(&record, Some(&state));
        debug!(pipeline_id = %record.id(), worker_id = %slot.id, reason = assessment.reason,
            action = ?assessment.action, "assessed");
        planned.push((record, assessment.action));
    }
    // Stops and failure records first, concurrently; then starts, oldest intent first.
    let (mut starts, others): (Vec<_>, Vec<_>) = planned
        .into_iter()
        .filter(|(_, action)| *action != Action::None)
        .partition(|(_, action)| *action == Action::Dispatch(Intent::Running));
    stream::iter(others)
        .for_each_concurrent(controller.settings.action_concurrency, |(record, action)| {
            act(controller, slot, &state, record, action)
        })
        .await;
    starts.sort_by(|(a, _), (b, _)| (a.updated_at, a.id()).cmp(&(b.updated_at, b.id())));
    for (record, action) in starts {
        if cancel.is_cancelled() {
            break;
        }
        act(controller, slot, &state, record, action).await;
    }
    Ok(())
}

async fn act<S: Catalog, W: WorkerApi>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    state: &WorkerState,
    record: PipelineRecord,
    action: Action,
) {
    let id = record.id();
    match action {
        Action::None => {}
        Action::Dispatch(intent) => dispatch(controller, slot, state, &record, intent).await,
        Action::RecordFailure(marker) => {
            let generation = marker.generation;
            match controller.store.record_failure(id, &marker).await {
                Ok(true) => error!(pipeline_id = %id, worker_id = %slot.id, generation,
                    run_id = %marker.run, failure = %marker.kind, error = %marker.message,
                    "terminal failure recorded; generation blocked until retry or new intent"),
                Ok(false) => info!(pipeline_id = %id, generation,
                    "terminal failure belongs to superseded intent; not recorded"),
                Err(err) => warn!(pipeline_id = %id, generation, error = %err,
                    "terminal failure not yet durable; starts stay suppressed"),
            }
        }
    }
}

/// Records the command durably, then sends it. A command whose recording
/// fails or turns out stale is never sent.
async fn dispatch<S: Catalog, W: WorkerApi>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    state: &WorkerState,
    record: &PipelineRecord,
    intent: Intent,
) {
    let id = record.id();
    let (Some(assignment), Some(info), Some(inventory)) =
        (&record.assignment, &state.info, &state.inventory)
    else {
        return;
    };
    let incarnation = info.incarnation.clone();
    let generation = record.generation;
    let command_id =
        IntentCommand::command_id_for(&assignment.assignment_id, &incarnation, generation, intent);
    if slot.sent_recently(id, &command_id, inventory.sequence) {
        debug!(pipeline_id = %id, %command_id, "already sent; waiting for a newer observation");
        return;
    }
    let entry = Dispatch {
        worker_id: slot.id.clone(),
        incarnation: incarnation.clone(),
        generation,
        intent: desired(intent),
        command_id: command_id.clone(),
        dispatched_at: Utc::now(),
    };
    match controller.store.record_dispatch(id, &assignment.assignment_id, &entry).await {
        Ok(true) => {}
        Ok(false) => {
            debug!(pipeline_id = %id, %command_id, "intent or authorization changed; not sent");
            return;
        }
        Err(err) => {
            warn!(pipeline_id = %id, %command_id, error = %err,
                "dispatch could not be recorded; not sent");
            return;
        }
    }
    slot.note_sent(id, &command_id, inventory.sequence);
    let command = IntentCommand {
        pipeline_id: id.clone(),
        assignment_id: assignment.assignment_id.clone(),
        worker_id: slot.id.clone(),
        incarnation,
        generation,
        intent,
        command_id: command_id.clone(),
        definition: record.definition.clone(),
    };
    let timeout = controller.settings.rpc_timeout();
    match slot.call(timeout, slot.api.apply(command)).await {
        Ok(result) => {
            use ApplyOutcome as O;
            match result.outcome {
                O::Accepted | O::AlreadyApplied => {
                    controller.health.note(id, None);
                    info!(pipeline_id = %id, worker_id = %slot.id, %command_id,
                        outcome = %result.outcome, "intent delivered");
                }
                O::CapacityUnavailable | O::WaitingForStop | O::Draining => {
                    debug!(pipeline_id = %id, worker_id = %slot.id, %command_id,
                        outcome = %result.outcome, "intent recorded by worker; not admitted yet");
                }
                O::StaleGeneration => info!(pipeline_id = %id, worker_id = %slot.id, %command_id,
                    "worker already knows a newer intent"),
                O::WrongTarget | O::Conflict | O::CleanupUnconfirmed | O::Invalid => {
                    controller
                        .health
                        .note(id, Some(format!("{}: {}", result.outcome, result.message)));
                    warn!(pipeline_id = %id, worker_id = %slot.id, %command_id,
                        outcome = %result.outcome, message = %result.message, "worker refused command");
                }
            }
        }
        Err(err) => warn!(pipeline_id = %id, worker_id = %slot.id, %command_id, error = %err,
            "command outcome unknown; it may have taken effect. Re-observing before any replay"),
    }
    slot.poll_now.notify_one();
}
