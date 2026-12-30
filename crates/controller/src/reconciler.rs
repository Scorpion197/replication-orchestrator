use std::{sync::Arc, time::Duration};

use futures_util::{StreamExt, stream};
use ro_protocol::{ApplyOutcome, ApplyResult, CallError, Intent, IntentCommand, WorkerApi, wire};
use ro_store::{
    Admission, AdmitOutcome, Catalog, CommandKind, NewCommand, PipelineRecord, StoreError,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    assess::Action,
    fleet::{WorkerSlot, WorkerState},
    outbox,
    scheduling::{self, Wait},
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
    if controller.config_blocked() {
        ro_telemetry::inc(ro_telemetry::RECONCILE_ATTEMPTS_TOTAL, &[("result", "skipped_config")]);
        return Ok(());
    }
    let started = std::time::Instant::now();
    let result = pass_inner(controller, slot, cancel).await;
    let outcome = match &result {
        Ok(()) => "ok",
        Err(StoreError::Unavailable(_)) => "store_unavailable",
        Err(_) => "error",
    };
    ro_telemetry::inc(ro_telemetry::RECONCILE_ATTEMPTS_TOTAL, &[("result", outcome)]);
    ro_telemetry::observe(
        ro_telemetry::RECONCILE_DURATION_SECONDS,
        &[("result", outcome)],
        started.elapsed(),
    );
    result
}

async fn pass_inner<S: Catalog, W: WorkerApi>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    let records = controller.store.list().await?;
    let state = slot.state();
    let account = scheduling::worker_account(
        &controller.placement,
        &slot.id,
        &state,
        &records,
        controller.settings.stale_after(),
    );
    if let Some(m) = &account.inconsistent {
        warn!(worker_id = %slot.id, inconsistency = %m,
            "executions without a reservation; new admissions on this worker are blocked");
    }
    let mut planned = Vec::new();
    let mut releases = Vec::new();
    let mut settled = Vec::new();
    for record in records {
        if record.assignment.as_ref().is_none_or(|a| a.worker_id != slot.id) {
            continue;
        }
        let assessment = controller.assess(&record, Some(&state));
        debug!(pipeline_id = %record.id(), worker_id = %slot.id, reason = assessment.reason,
            action = ?assessment.action, release = assessment.release, "assessed");
        if assessment.release
            && record.execution_reservation.is_some()
            && let Some(a) = &record.assignment
        {
            releases.push((record.id().clone(), a.assignment_id.clone(), record.generation));
        }
        if assessment.action == Action::None
            && let Some(d) = record.dispatch.as_ref().filter(|d| d.worker_id == slot.id)
        {
            settled.push(d.command_id.clone());
        }
        planned.push((record, assessment.action));
    }
    // Bookkeeping only: a resolved command can still be replayed.
    let settled = slot.unresolved(settled);
    if !settled.is_empty()
        && let Err(err) = controller.store.resolve_commands(&settled).await
    {
        debug!(worker_id = %slot.id, error = %err, "settled commands not marked resolved");
    }
    for (id, assignment_id, generation) in releases {
        match controller.store.release_execution(&id, &assignment_id, generation).await {
            Ok(true) => {
                info!(pipeline_id = %id, worker_id = %slot.id, generation,
                    "execution unit released; binding and source quota retained");
                controller.wake();
            }
            Ok(false) => debug!(pipeline_id = %id, generation, "release superseded; unit kept"),
            Err(err) => warn!(pipeline_id = %id, generation, error = %err,
                "release not recorded; the unit stays reserved"),
        }
    }
    let inconsistent = account.inconsistent.as_deref();
    // Stops and failure records first, concurrently; then starts, oldest intent first.
    let (mut starts, others): (Vec<_>, Vec<_>) = planned
        .into_iter()
        .filter(|(_, action)| *action != Action::None)
        .partition(|(_, action)| *action == Action::Dispatch(Intent::Running));
    stream::iter(others)
        .for_each_concurrent(controller.settings.action_concurrency, |(record, action)| {
            act(controller, slot, &state, record, action, inconsistent)
        })
        .await;
    starts.sort_by(|(a, _), (b, _)| scheduling::queue_key(a).cmp(&scheduling::queue_key(b)));
    for (record, action) in starts {
        if cancel.is_cancelled() {
            break;
        }
        act(controller, slot, &state, record, action, inconsistent).await;
    }
    Ok(())
}

async fn act<S: Catalog, W: WorkerApi>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    state: &WorkerState,
    record: PipelineRecord,
    action: Action,
    inconsistent: Option<&str>,
) {
    let id = record.id();
    match action {
        Action::None => {}
        Action::Dispatch(intent) => {
            if intent == Intent::Running
                && !admit(controller, slot, state, &record, inconsistent).await
            {
                return;
            }
            dispatch(controller, slot, state, &record, intent).await;
        }
        Action::RecordFailure(marker) => {
            let generation = marker.generation;
            let Some(assignment) = &record.assignment else { return };
            match controller.store.record_failure(id, &assignment.assignment_id, &marker).await {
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

/// Reserves the binding's execution unit on its own worker before any start.
/// Never relocates: a full worker means waiting.
async fn admit<S: Catalog, W: WorkerApi>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    state: &WorkerState,
    record: &PipelineRecord,
    inconsistent: Option<&str>,
) -> bool {
    let id = record.id();
    let generation = record.generation;
    let (Some(assignment), Some(info)) = (&record.assignment, &state.info) else {
        return false;
    };
    if let Some(m) = inconsistent {
        controller.waits.set(
            id,
            Wait::admission(
                "resource_accounting_inconsistent",
                format!("worker {} reports {m}; review before new starts", slot.id),
                generation,
            ),
        );
        return false;
    }
    let held = record.execution_reservation.as_ref().is_some_and(|e| {
        e.worker_id == slot.id && e.incarnation == info.incarnation && e.generation == generation
    });
    if held {
        return true;
    }
    let admission = Admission {
        pipeline_id: id.clone(),
        assignment_id: assignment.assignment_id.clone(),
        worker_id: slot.id.clone(),
        incarnation: info.incarnation.clone(),
        generation,
        reported_limit: u32::try_from(info.max_active_executions).unwrap_or(u32::MAX),
        config_revision: controller.placement.budgets.revision.clone(),
    };
    match controller.store.admit(&admission).await {
        Ok(AdmitOutcome::Reserved) => {
            controller.waits.clear(id);
            info!(pipeline_id = %id, worker_id = %slot.id, incarnation = %info.incarnation,
                generation, "execution unit reserved on the bound worker");
            true
        }
        Ok(AdmitOutcome::AlreadyReserved) => {
            controller.waits.clear(id);
            true
        }
        Ok(AdmitOutcome::Rejected(rejection)) => {
            debug!(pipeline_id = %id, worker_id = %slot.id, generation, rejection = %rejection,
                "admission refused; waiting on the bound worker");
            controller
                .waits
                .set(id, scheduling::rejection_wait("admission", &rejection, generation));
            false
        }
        Err(err) => {
            warn!(pipeline_id = %id, generation, error = %err, "admission not recorded; not started");
            false
        }
    }
}

/// Sends the intent through the outbox: only a committed claim, revalidated
/// against current authority, lets it leave this process.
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
    let command = IntentCommand {
        pipeline_id: id.clone(),
        assignment_id: assignment.assignment_id.clone(),
        assignment_generation: assignment.generation,
        worker_id: slot.id.clone(),
        incarnation: incarnation.clone(),
        generation,
        intent,
        command_id: command_id.clone(),
        definition: record.definition.clone(),
    };
    let new = NewCommand {
        command_id: command_id.clone(),
        kind: CommandKind::Apply,
        pipeline_id: id.clone(),
        assignment_id: assignment.assignment_id.clone(),
        assignment_generation: assignment.generation,
        worker_id: slot.id.clone(),
        incarnation,
        generation,
        intent: Some(desired(intent)),
        handover_id: None,
        payload: wire::encode_command(&command),
    };
    let timeout = controller.settings.rpc_timeout();
    let send = |bytes: Vec<u8>| async move {
        let command = wire::decode_command(&bytes).map_err(CallError::Rejected)?;
        slot.call(timeout, slot.api.apply(command)).await
    };
    let outcome = |r: &ApplyResult| (r.outcome.to_string(), r.outcome.label());
    let Some(result) =
        outbox::deliver(controller, slot, new, inventory.sequence, send, outcome).await
    else {
        return;
    };
    match result {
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
                O::WrongTarget
                | O::Conflict
                | O::CleanupUnconfirmed
                | O::Invalid
                | O::AssignmentRetired => {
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
