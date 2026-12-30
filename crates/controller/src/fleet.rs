use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use ro_protocol::{CallError, Inventory, PROTOCOL_VERSION, WorkerApi, WorkerInfo, wire};
use ro_store::{Catalog, ObservationOutcome, ObservationReport, StoreError};
use serde::Serialize;
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::{ControllerSettings, RosterEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Connectivity {
    /// No poll has succeeded yet.
    Unknown,
    Reachable,
    /// The latest poll failed; below the unreachable threshold.
    Suspect,
    Unreachable,
}

/// Whether the responding process may receive commands. Kept separate from
/// connectivity: a reachable worker can still be the wrong process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verification {
    /// Not yet established (never reached, or first authorization pending).
    Pending(String),
    Verified,
    /// The endpoint answered as a different worker id.
    IdentityConflict(String),
    /// The worker speaks another protocol version.
    Incompatible(String),
    /// A process other than the authorized incarnation is answering.
    RecoveryRequired {
        authorized: Option<String>,
        observed: String,
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub struct WorkerState {
    pub connectivity: Connectivity,
    pub consecutive_failures: u32,
    pub verification: Verification,
    /// Last successful identity response.
    pub info: Option<WorkerInfo>,
    /// Last complete inventory, with its process incarnation.
    pub inventory: Option<Inventory>,
    /// Controller-local receipt time; never compared across hosts.
    pub received_at: Option<Instant>,
    pub received_wall: Option<DateTime<Utc>>,
    /// Whether the latest poll succeeded.
    pub latest_ok: bool,
    pub authorized: Option<String>,
    /// Last inventory seen from the authorized incarnation, kept so an
    /// operator recovery can see what the previous process was doing.
    pub authorized_inventory: Option<Inventory>,
    pub last_error: Option<String>,
    /// Set when this view comes from another replica's shared observation.
    pub observed_by: Option<String>,
}

impl WorkerState {
    fn new() -> Self {
        Self {
            connectivity: Connectivity::Unknown,
            consecutive_failures: 0,
            verification: Verification::Pending("not yet observed".into()),
            info: None,
            inventory: None,
            received_at: None,
            received_wall: None,
            latest_ok: false,
            authorized: None,
            authorized_inventory: None,
            last_error: None,
            observed_by: None,
        }
    }

    pub fn age(&self) -> Option<Duration> {
        self.received_at.map(|t| t.elapsed())
    }

    /// Fresh, verified and recent enough to act on.
    pub fn trustworthy(&self, stale_after: Duration) -> bool {
        self.latest_ok
            && self.verification == Verification::Verified
            && self.inventory.is_some()
            && self.age().is_some_and(|age| age <= stale_after)
    }

    pub fn status(&self, stale_after: Duration) -> &'static str {
        match self.connectivity {
            Connectivity::Unknown => return "unknown",
            Connectivity::Suspect => return "suspect",
            Connectivity::Unreachable => return "unreachable",
            Connectivity::Reachable => {}
        }
        match &self.verification {
            Verification::IdentityConflict(_) => "identity_conflict",
            Verification::Incompatible(_) => "incompatible",
            Verification::RecoveryRequired { .. } => "recovery_required",
            Verification::Pending(_) => "unknown",
            Verification::Verified if self.info.as_ref().is_some_and(|i| i.draining) => "draining",
            Verification::Verified if !self.trustworthy(stale_after) => "stale",
            Verification::Verified => "reachable",
        }
    }
}

/// One configured worker: its client and latest observation.
#[derive(Debug)]
pub struct WorkerSlot<W> {
    pub id: String,
    pub endpoint: String,
    pub api: W,
    state: Mutex<WorkerState>,
    /// Wakes the poller (after a dispatch, or on demand).
    pub poll_now: Notify,
    /// Wakes this worker's reconciler after each observation.
    pub observed: Notify,
    permits: Semaphore,
    /// Controller incarnation publishing this slot's observations.
    observer: OnceLock<String>,
    /// Command ids this replica already marked resolved.
    resolved: Mutex<HashSet<String>>,
}

impl<W: WorkerApi> WorkerSlot<W> {
    fn new(entry: &RosterEntry, api: W, settings: &ControllerSettings) -> Self {
        Self {
            id: entry.id.clone(),
            endpoint: entry.endpoint.clone(),
            api,
            state: Mutex::new(WorkerState::new()),
            poll_now: Notify::new(),
            observed: Notify::new(),
            permits: Semaphore::new(settings.rpc_concurrency_per_worker),
            observer: OnceLock::new(),
            resolved: Mutex::new(HashSet::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, WorkerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn state(&self) -> WorkerState {
        self.lock().clone()
    }

    /// Runs one control RPC under this worker's concurrency limit and deadline.
    pub async fn call<T>(
        &self,
        timeout: Duration,
        call: impl Future<Output = Result<T, CallError>>,
    ) -> Result<T, CallError> {
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| CallError::Unavailable("controller shutting down".into()))?;
        match tokio::time::timeout(timeout, call).await {
            Ok(result) => result,
            Err(_) => Err(CallError::Unavailable(format!("no reply within {timeout:?}"))),
        }
    }

    pub fn set_observer(&self, controller: &str) {
        let _ = self.observer.set(controller.to_owned());
    }

    pub fn observer(&self) -> &str {
        self.observer.get().map_or("controller", String::as_str)
    }

    /// Keeps only the ids not yet resolved by this replica, and remembers them.
    pub fn unresolved(&self, ids: Vec<String>) -> Vec<String> {
        let mut seen = self.resolved.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() > 10_000 {
            seen.clear();
        }
        ids.into_iter().filter(|id| seen.insert(id.clone())).collect()
    }
}

#[derive(Debug)]
pub struct Fleet<W> {
    workers: BTreeMap<String, Arc<WorkerSlot<W>>>,
}

impl<W: WorkerApi> Fleet<W> {
    pub fn new(
        roster: &[RosterEntry],
        settings: &ControllerSettings,
        mut client: impl FnMut(&RosterEntry) -> W,
    ) -> Self {
        let workers = roster
            .iter()
            .map(|entry| {
                (entry.id.clone(), Arc::new(WorkerSlot::new(entry, client(entry), settings)))
            })
            .collect();
        Self { workers }
    }

    pub fn get(&self, id: &str) -> Option<&Arc<WorkerSlot<W>>> {
        self.workers.get(id)
    }

    pub fn slots(&self) -> impl Iterator<Item = &Arc<WorkerSlot<W>>> {
        self.workers.values()
    }
}

/// One observation round for one worker: identity, then a complete inventory,
/// then authorization. Any failure makes the observation untrustworthy at once.
pub async fn poll<S: Catalog, W: WorkerApi>(
    slot: &WorkerSlot<W>,
    store: &S,
    settings: &ControllerSettings,
) {
    let timeout = settings.rpc_timeout();
    let started = Instant::now();
    let observed = async {
        let info = slot.call(timeout, slot.api.describe()).await?;
        let inventory = slot.call(timeout, slot.api.inventory()).await?;
        Ok::<_, CallError>((info, inventory))
    }
    .await;
    let (info, inventory) = match observed {
        Ok(pair) => pair,
        Err(err) => return record_failure(slot, settings, &err.to_string()),
    };
    if inventory.worker_id != info.worker_id || inventory.incarnation != info.incarnation {
        return record_failure(
            slot,
            settings,
            "process changed between identity and inventory reads",
        );
    }
    let verification = verify(slot, store, &info, &inventory).await;
    let report = {
        let mut st = slot.lock();
        let older = st.inventory.as_ref().is_some_and(|prev| {
            prev.incarnation == inventory.incarnation && prev.sequence >= inventory.sequence
        });
        if older {
            debug!(worker_id = %slot.id, sequence = inventory.sequence, "out-of-order inventory ignored");
            return;
        }
        if st.connectivity != Connectivity::Reachable {
            info!(worker_id = %slot.id, incarnation = %info.incarnation, previous = ?st.connectivity,
                "worker reachable");
        }
        if st.verification != verification.0 {
            match &verification.0 {
                Verification::Verified => {
                    info!(worker_id = %slot.id, incarnation = %info.incarnation, "worker verified")
                }
                other => {
                    warn!(worker_id = %slot.id, incarnation = %info.incarnation, condition = ?other,
                    "worker not authorized for commands")
                }
            }
        }
        st.connectivity = Connectivity::Reachable;
        st.consecutive_failures = 0;
        st.latest_ok = true;
        st.last_error = None;
        st.verification = verification.0;
        if verification.1.is_some() {
            st.authorized = verification.1;
        }
        if st.authorized.as_deref() == Some(info.incarnation.as_str()) {
            st.authorized_inventory = Some(inventory.clone());
        }
        st.received_at = Some(Instant::now());
        st.received_wall = Some(Utc::now());
        let verified = st.verification == Verification::Verified;
        let label = match &st.verification {
            Verification::Verified => "accepted",
            Verification::RecoveryRequired { .. } => "unexpected_incarnation",
            Verification::IdentityConflict(_) => "wrong_worker",
            Verification::Incompatible(_) => "incompatible",
            _ => "unverified",
        };
        ro_telemetry::inc(ro_telemetry::OBSERVATIONS_TOTAL, &[("result", label)]);
        let report = verified.then(|| ObservationReport {
            worker_id: slot.id.clone(),
            incarnation: info.incarnation.clone(),
            sequence: inventory.sequence,
            sampled_ago: started.elapsed(),
            controller: slot.observer().to_owned(),
            info: wire::encode_info(&info),
            inventory: wire::encode_inventory(&inventory),
        });
        st.info = Some(info);
        st.inventory = Some(inventory);
        report
    };
    slot.observed.notify_one();
    if let Some(report) = report {
        match store.publish_observation(&report).await {
            Ok(ObservationOutcome::Accepted) => {}
            Ok(ObservationOutcome::Stale { .. }) => {
                ro_telemetry::inc(ro_telemetry::OBSERVATIONS_TOTAL, &[("result", "shared_stale")]);
            }
            Ok(ObservationOutcome::NotAuthorized) => {
                ro_telemetry::inc(
                    ro_telemetry::OBSERVATIONS_TOTAL,
                    &[("result", "shared_rejected")],
                );
                debug!(worker_id = %slot.id,
                    "shared observation refused: incarnation no longer authorized");
            }
            Err(err) => {
                debug!(worker_id = %slot.id, error = %err, "shared observation not published")
            }
        }
    }
}

fn record_failure<W: WorkerApi>(slot: &WorkerSlot<W>, settings: &ControllerSettings, error: &str) {
    ro_telemetry::inc(ro_telemetry::OBSERVATIONS_TOTAL, &[("result", "transport_error")]);
    let mut st = slot.lock();
    st.consecutive_failures = st.consecutive_failures.saturating_add(1);
    st.latest_ok = false;
    st.last_error = Some(error.to_owned());
    let next = if st.consecutive_failures >= settings.unreachable_after {
        Connectivity::Unreachable
    } else if st.connectivity == Connectivity::Unknown {
        Connectivity::Unknown
    } else {
        Connectivity::Suspect
    };
    if next != st.connectivity {
        warn!(worker_id = %slot.id, failures = st.consecutive_failures, %error, state = ?next,
            "worker observation lost; its pipelines are now reported as unknown");
    } else {
        debug!(worker_id = %slot.id, failures = st.consecutive_failures, %error, "poll failed");
    }
    st.connectivity = next;
    drop(st);
    slot.observed.notify_one();
}

/// Returns the verification and, when the store answered, the authorized incarnation.
async fn verify<S: Catalog, W: WorkerApi>(
    slot: &WorkerSlot<W>,
    store: &S,
    info: &WorkerInfo,
    inventory: &Inventory,
) -> (Verification, Option<String>) {
    if info.worker_id != slot.id {
        return (
            Verification::IdentityConflict(format!(
                "endpoint {} answered as worker {:?}, expected {:?}",
                slot.endpoint, info.worker_id, slot.id
            )),
            None,
        );
    }
    if info.protocol_version != PROTOCOL_VERSION {
        return (
            Verification::Incompatible(format!(
                "worker speaks protocol {}, controller speaks {PROTOCOL_VERSION}",
                info.protocol_version
            )),
            None,
        );
    }
    let record = match store.workers().await {
        Ok(workers) => workers.into_iter().find(|w| w.id == slot.id),
        Err(err) => return cached(slot, info, &err),
    };
    if let Some(blocked) = record.as_ref().and_then(|r| r.blocked_incarnation.clone()) {
        let authorized = record.map(|r| r.authorized_incarnation);
        return (
            Verification::RecoveryRequired {
                authorized: authorized.clone(),
                observed: info.incarnation.clone(),
                reason: format!(
                    "incarnation {blocked} answered for this worker; the recovery blocker stays \
                     until an operator recovery"
                ),
            },
            authorized,
        );
    }
    let authorized = match record {
        Some(record) => record.authorized_incarnation,
        None if inventory.executions.is_empty() => {
            match store.authorize_worker(&slot.id, &info.incarnation).await {
                Ok(record) => {
                    if record.authorized_incarnation == info.incarnation {
                        info!(worker_id = %slot.id, incarnation = %info.incarnation,
                            "first contact with an empty worker; incarnation authorized");
                    }
                    record.authorized_incarnation
                }
                Err(err) => return cached(slot, info, &err),
            }
        }
        None => {
            return (
                Verification::RecoveryRequired {
                    authorized: None,
                    observed: info.incarnation.clone(),
                    reason: "the worker reports executions but was never authorized; it may be \
                             running pipelines owned by something else"
                        .into(),
                },
                None,
            );
        }
    };
    let verification = if authorized == info.incarnation {
        Verification::Verified
    } else {
        match store.block_worker(&slot.id, &info.incarnation, slot.observer()).await {
            Ok(true) => warn!(worker_id = %slot.id, authorized = %authorized,
                observed = %info.incarnation, "recovery blocker set for all replicas"),
            Ok(false) => {}
            Err(err) => debug!(worker_id = %slot.id, error = %err, "recovery blocker not recorded"),
        }
        Verification::RecoveryRequired {
            authorized: Some(authorized.clone()),
            observed: info.incarnation.clone(),
            reason: "a different process incarnation is answering; a new incarnation is not \
                     proof that the authorized one has stopped"
                .into(),
        }
    };
    (verification, Some(authorized))
}

/// Without the store only an already-known authorization can be confirmed.
fn cached<W: WorkerApi>(
    slot: &WorkerSlot<W>,
    info: &WorkerInfo,
    err: &StoreError,
) -> (Verification, Option<String>) {
    let authorized = slot.lock().authorized.clone();
    match authorized {
        Some(a) if a == info.incarnation => (Verification::Verified, None),
        Some(a) => (
            Verification::RecoveryRequired {
                authorized: Some(a),
                observed: info.incarnation.clone(),
                reason: "a different process incarnation is answering".into(),
            },
            None,
        ),
        None => (Verification::Pending(format!("cannot read worker authorization: {err}")), None),
    }
}

/// Polls one worker until cancelled. Independent of every other worker.
pub async fn run_poller<S: Catalog, W: WorkerApi>(
    slot: Arc<WorkerSlot<W>>,
    store: S,
    settings: ControllerSettings,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            () = poll(&slot, &store, &settings) => {}
        }
        let failures = slot.lock().consecutive_failures;
        let delay =
            if failures == 0 { settings.poll_interval() } else { settings.poll_backoff(failures) };
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(delay) => {}
            () = slot.poll_now.notified() => {}
        }
    }
}
