//! Delivery of state-changing worker commands through the durable outbox.
//!
//! A command is sent only after a committed claim marked it as possibly
//! escaped. Any replica may replay it after a newer observation of the
//! worker; the worker deduplicates by command id.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use ro_protocol::{CallError, WorkerApi};
use ro_store::{AttemptResult, Catalog, Claim, ClaimOutcome, NewCommand};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{fleet::WorkerSlot, service::Controller};

/// Points in the send protocol where a test can inject a failure.
pub mod point {
    pub const AFTER_CLAIM: &str = "after_claim";
    pub const AFTER_SEND: &str = "after_send";
    pub const BEFORE_SEND: &str = "before_send";
}

#[derive(Debug, Clone)]
pub enum Fault {
    /// Kills the process, like a crash.
    Abort,
    /// Stops this delivery without any further store write, like a crash
    /// of this replica only.
    Drop,
    /// Sleeps, like a paused process.
    Pause(Duration),
    /// Waits until notified; for deterministic race tests.
    Gate(Arc<Notify>),
}

/// Injected faults, from `RO_FAULT` (e.g. `after_claim=abort,before_send=pause:5000`)
/// or set by tests.
#[derive(Debug, Default)]
pub struct Faults {
    points: Mutex<HashMap<String, Fault>>,
}

impl Faults {
    pub fn from_env() -> Self {
        let faults = Self::default();
        if let Ok(spec) = std::env::var("RO_FAULT") {
            for item in spec.split(',').filter(|i| !i.trim().is_empty()) {
                let Some((name, action)) = item.trim().split_once('=') else { continue };
                let fault = match action {
                    "abort" => Fault::Abort,
                    "drop" => Fault::Drop,
                    other => match other.strip_prefix("pause:").and_then(|n| n.parse().ok()) {
                        Some(ms) => Fault::Pause(Duration::from_millis(ms)),
                        None => continue,
                    },
                };
                warn!(point = name, ?fault, "fault injection enabled");
                faults.set(name, Some(fault));
            }
        }
        faults
    }

    pub fn set(&self, point: &str, fault: Option<Fault>) {
        let mut points = self.points.lock().unwrap_or_else(PoisonError::into_inner);
        match fault {
            Some(f) => points.insert(point.to_owned(), f),
            None => points.remove(point),
        };
    }

    /// `false` if the delivery must stop here.
    async fn hit(&self, point: &str) -> bool {
        let fault = self.points.lock().unwrap_or_else(PoisonError::into_inner).get(point).cloned();
        match fault {
            None => true,
            Some(Fault::Abort) => {
                warn!(point, "injected fault: aborting the process");
                std::process::abort()
            }
            Some(Fault::Drop) => {
                warn!(point, "injected fault: abandoning the delivery");
                false
            }
            Some(Fault::Pause(d)) => {
                warn!(point, pause_ms = d.as_millis() as u64, "injected fault: pausing");
                tokio::time::sleep(d).await;
                true
            }
            Some(Fault::Gate(gate)) => {
                gate.notified().await;
                true
            }
        }
    }
}

/// Prepares, claims and sends one command; records the attempt's outcome.
/// `None` means nothing was sent: the command is final, claimed by another
/// replica, waiting for a newer observation, or could not be claimed.
pub(crate) async fn deliver<S, W, T, F, Fut>(
    controller: &Controller<S, W>,
    slot: &WorkerSlot<W>,
    command: NewCommand,
    seen_sequence: u64,
    send: F,
    outcome: impl Fn(&T) -> (String, &'static str),
) -> Option<Result<T, CallError>>
where
    S: Catalog,
    W: WorkerApi,
    F: FnOnce(Vec<u8>) -> Fut,
    Fut: Future<Output = Result<T, CallError>>,
{
    let store = &controller.store;
    let id = command.command_id.clone();
    let kind = command.kind.as_str();
    let attempted = |result: &'static str| {
        ro_telemetry::inc(
            ro_telemetry::DISPATCH_ATTEMPTS_TOTAL,
            &[("command_kind", kind), ("result", result)],
        );
    };
    let prepared = match store.prepare_command(&command).await {
        Ok(record) => record,
        Err(err) => {
            warn!(command_id = %id, worker_id = %slot.id, error = %err,
                "command could not be recorded; not sent");
            attempted("not_recorded");
            return None;
        }
    };
    if prepared.state.is_final() {
        debug!(command_id = %id, state = %prepared.state, "command is final; not sent");
        return None;
    }
    let claim = Claim {
        command_id: id.clone(),
        controller: controller.incarnation.clone(),
        ttl: controller.settings.claim_ttl(),
        seen_sequence,
        payload: Some(command.payload),
    };
    let claimed = match store.claim_command(&claim).await {
        Ok(ClaimOutcome::Claimed(record)) => record,
        Ok(ClaimOutcome::NotClaimable(record)) => {
            attempted("not_claimable");
            debug!(command_id = %id, state = %record.state, attempt = record.attempt,
                claimed_by = record.claimed_by.as_deref().unwrap_or("-"),
                "not claimable now; waiting for a newer observation or an expired claim");
            return None;
        }
        Ok(ClaimOutcome::Superseded(record)) => {
            attempted("superseded");
            info!(command_id = %id, state = %record.state,
                reason = record.last_outcome.as_deref().unwrap_or("-"),
                "command superseded; not sent");
            return None;
        }
        Err(err) => {
            warn!(command_id = %id, error = %err, "claim not committed; not sent");
            attempted("claim_failed");
            return None;
        }
    };
    if claimed.attempt > 1 {
        ro_telemetry::inc(ro_telemetry::CLAIM_RECLAIMS_TOTAL, &[("work_kind", kind)]);
        info!(command_id = %id, attempt = claimed.attempt, worker_id = %slot.id,
            "command claimed again; an earlier attempt may have been delivered");
    }
    let faults = &controller.faults;
    if !faults.hit(point::AFTER_CLAIM).await || !faults.hit(point::BEFORE_SEND).await {
        return None;
    }
    let payload = claimed.payload.clone().unwrap_or_default();
    debug!(command_id = %id, attempt = claimed.attempt, worker_id = %slot.id,
        controller = %controller.incarnation, "sending claimed command");
    let sent = std::time::Instant::now();
    let result = send(payload).await;
    ro_telemetry::observe(
        ro_telemetry::DISPATCH_DURATION_SECONDS,
        &[("command_kind", kind)],
        sent.elapsed(),
    );
    if !faults.hit(point::AFTER_SEND).await {
        return None;
    }
    let (text, label, retry_after) = match &result {
        Ok(value) => {
            let (text, label) = outcome(value);
            (text, label, Duration::ZERO)
        }
        Err(err) => (
            format!("unknown: {err}"),
            "outcome_unknown",
            controller.settings.backoff(claimed.attempt),
        ),
    };
    attempted(label);
    let finished = AttemptResult {
        command_id: id.clone(),
        attempt: claimed.attempt,
        controller: controller.incarnation.clone(),
        outcome: text,
        retry_after,
    };
    match store.finish_attempt(&finished).await {
        Ok(true) => {}
        Ok(false) => info!(command_id = %id, attempt = claimed.attempt,
            "late result recorded as history; a newer attempt or supersession owns the command"),
        Err(err) => debug!(command_id = %id, error = %err,
            "attempt result not recorded; the claim expires and the command stays recoverable"),
    }
    Some(result)
}

/// Supersedes pending commands whose authority changed.
pub async fn run<S: Catalog, W: WorkerApi>(
    controller: Arc<Controller<S, W>>,
    cancel: CancellationToken,
) {
    let interval = controller.settings.outbox_interval();
    loop {
        match controller.store.supersede_stale_commands().await {
            Ok(0) => {}
            Ok(n) => info!(superseded = n, "stale pending commands superseded"),
            Err(err) => debug!(error = %err, "outbox sweep skipped"),
        }
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(interval) => {}
        }
    }
}
