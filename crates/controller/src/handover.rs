//! Handover workflow: request, target hold, origin retirement, evidence,
//! atomic cutover and completion. Break-before-make: the target never starts
//! before the origin assignment is retired and its effects are quiescent.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, SystemTime},
};

use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream};
use ro_common::PipelineId;
use ro_protocol::{
    CallError, FEATURE_RETIREMENT, Inventory, RetireCommand, RetireOutcome, RetireResult,
    Retirement, RetirementState, WorkerApi, wire,
};
use ro_scheduler::{Decision, NoFit, Rejection, Request, SourceSnapshot, WorkerBlocker};
use ro_store::{
    Advance, AllocationRejection, Applied, Catalog, CommandKind, Cutover, DesiredState,
    HandoverMode, HandoverPhase, HandoverRecord, HandoverRejection, HandoverRequest, Mutation,
    NewCommand, PipelineRecord, StoreError, TargetReservation,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{
    assess::{Condition, ObservedState},
    fleet::{Connectivity, Verification, WorkerState},
    outbox, scheduling,
    service::{Controller, ServiceError, unexpected},
};

const MAX_TEXT: usize = 500;
const LIST_MAX: usize = 1_000;

/// Reason codes reported while a handover cannot advance.
pub mod blocker {
    pub const WAITING_FOR_TARGET_CAPACITY: &str = "WaitingForTargetCapacity";
    pub const INCOMPATIBLE_TARGET_PROFILES: &str = "IncompatibleTargetProfiles";
    pub const NO_ELIGIBLE_TARGET: &str = "NoEligibleTarget";
    pub const ORIGIN_UNREACHABLE: &str = "OriginUnreachable";
    pub const ORIGIN_UNSUPPORTED: &str = "OriginRetirementUnsupported";
    pub const ORIGIN_RETIREMENT_UNCONFIRMED: &str = "OriginRetirementUnconfirmed";
    pub const EXTERNAL_EFFECTS_UNRESOLVED: &str = "ExternalEffectsUnresolved";
    pub const AWAITING_EVIDENCE: &str = "AwaitingRecoveryEvidence";
    pub const TARGET_UNREACHABLE: &str = "TargetUnreachable";
    pub const TARGET_RECOVERY_REQUIRED: &str = "TargetRecoveryRequired";
    pub const TARGET_MAINTENANCE: &str = "TargetMaintenance";
    pub const MISSING_REPLICATION_STATE: &str = "MissingReplicationState";
    pub const TARGET_TERMINAL_FAILURE: &str = "TargetTerminalFailure";
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandoverBody {
    #[serde(default = "planned")]
    pub mode: HandoverMode,
    /// Omit for automatic selection under the M4 policy.
    #[serde(default)]
    pub target_worker_id: Option<String>,
    pub expected_assignment_id: String,
    pub expected_assignment_generation: u64,
    pub request_id: String,
    pub reason: String,
}

fn planned() -> HandoverMode {
    HandoverMode::Planned
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceCheck {
    pub verified: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceChecks {
    /// No session of the old process holds the pipeline's apply or table-sync slots.
    pub source_sessions: EvidenceCheck,
    /// No destination write of the old process is still running server-side.
    pub destination_writes: EvidenceCheck,
    /// No ETL state-store write of the old process is still in flight.
    pub state_store_writes: EvidenceCheck,
}

/// Operator evidence for assisted recovery. Every field is required: a
/// generic "worker is dead" flag is not evidence.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceBody {
    pub expected_origin_incarnation: String,
    /// Process or container identity that was verified terminated.
    pub process_identity: String,
    pub process_terminated: bool,
    /// Nothing (supervisor, restart policy) can bring that process back.
    pub restart_prevented: bool,
    /// The documented procedure followed, e.g. docs/manual-testing-m5.md#crash-recovery.
    pub procedure: String,
    pub checks: EvidenceChecks,
    pub operator: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainBody {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OriginView {
    pub worker_id: String,
    pub assignment_id: String,
    pub assignment_generation: u64,
    pub incarnation: String,
}

#[derive(Debug, Serialize)]
pub struct TargetView {
    pub worker_id: String,
    pub incarnation: Option<String>,
    pub capacity_held: bool,
    /// Only a committed cutover authorizes a start on the target.
    pub execution_authorized: bool,
}

#[derive(Debug, Serialize)]
pub struct BlockerView {
    pub code: String,
    pub message: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct NewAssignmentView {
    pub assignment_id: String,
    pub assignment_generation: u64,
}

#[derive(Debug, Serialize)]
pub struct EventView {
    pub at: DateTime<Utc>,
    pub phase: HandoverPhase,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct HandoverView {
    pub handover_id: String,
    pub pipeline_id: PipelineId,
    pub request_id: String,
    pub mode: HandoverMode,
    pub phase: HandoverPhase,
    pub revision: u64,
    pub reason: String,
    pub origin: OriginView,
    pub requested_target: Option<String>,
    pub target: Option<TargetView>,
    pub desired_state: Option<DesiredState>,
    pub origin_observed_state: ObservedState,
    pub blocker: Option<BlockerView>,
    pub cancellable: bool,
    pub safe_to_cutover: bool,
    pub retire_command_id: Option<String>,
    pub retire_dispatched_at: Option<DateTime<Utc>>,
    pub evidence: Option<Value>,
    pub evidence_at: Option<DateTime<Utc>>,
    pub new_assignment: Option<NewAssignmentView>,
    pub cutover_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub events: Option<Vec<EventView>>,
}

#[derive(Debug, Serialize)]
pub struct DrainEntry {
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub handover_id: Option<String>,
    pub phase: Option<HandoverPhase>,
    /// Why no handover could be requested for it yet.
    pub waiting: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DrainView {
    pub worker_id: String,
    pub maintenance: bool,
    pub maintenance_since: Option<DateTime<Utc>>,
    pub maintenance_reason: Option<String>,
    pub changed: bool,
    /// No current binding, target hold or active handover on this worker.
    pub drained: bool,
    pub bindings: Vec<DrainEntry>,
    pub target_holds: Vec<PipelineId>,
}

fn clip(text: &str) -> String {
    text.chars().take(MAX_TEXT).collect()
}

fn required(value: &str, field: &str) -> Result<(), ServiceError> {
    if value.trim().is_empty() {
        return Err(ServiceError::InvalidRequest(format!("{field} is required")));
    }
    if value.len() > MAX_TEXT {
        return Err(ServiceError::InvalidRequest(format!(
            "{field} is longer than {MAX_TEXT} bytes"
        )));
    }
    Ok(())
}

fn ms(t: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(t)
}

/// The fresh, verified state of a worker answering as `incarnation`.
fn answering<'a>(
    st: &'a WorkerState,
    incarnation: &str,
    stale_after: Duration,
) -> Option<&'a Inventory> {
    let inventory = st.inventory.as_ref()?;
    (st.trustworthy(stale_after) && inventory.incarnation == incarnation).then_some(inventory)
}

/// Why a worker cannot be used as one side of a handover right now.
fn reach(
    st: &WorkerState,
    incarnation: &str,
    stale_after: Duration,
) -> Option<(&'static str, String)> {
    if answering(st, incarnation, stale_after).is_some() {
        return None;
    }
    let observed = st.info.as_ref().map(|i| i.incarnation.as_str());
    Some(match (&st.verification, st.connectivity) {
        (_, Connectivity::Unknown | Connectivity::Unreachable | Connectivity::Suspect) => (
            "unreachable",
            format!(
                "not reachable{}",
                st.last_error.as_ref().map_or_else(String::new, |e| format!(": {e}"))
            ),
        ),
        (Verification::RecoveryRequired { observed, .. }, _) => {
            ("recovery_required", format!("answers as incarnation {observed}, not {incarnation}"))
        }
        _ if observed.is_some_and(|o| o != incarnation) => (
            "recovery_required",
            format!("answers as incarnation {}, not {incarnation}", observed.unwrap_or_default()),
        ),
        _ => ("unreachable", "no fresh verified observation".into()),
    })
}

/// Correlates an observed retirement with the workflow; `Err` explains a mismatch.
fn correlated<'a>(h: &HandoverRecord, r: &'a Retirement) -> Result<&'a Retirement, String> {
    if r.handover_id != h.id {
        return Err(format!("retirement belongs to handover {}", r.handover_id));
    }
    if r.assignment_generation != h.origin.assignment_generation {
        return Err(format!(
            "retirement is for assignment generation {}, expected {}",
            r.assignment_generation, h.origin.assignment_generation
        ));
    }
    if h.retire_command_id.as_deref() != Some(r.command_id.as_str()) {
        return Err(format!("retirement carries command {}", r.command_id));
    }
    Ok(r)
}

fn retirement_evidence(h: &HandoverRecord, inventory: &Inventory, r: &Retirement) -> Value {
    json!({
        "class": "retirement",
        "worker_id": inventory.worker_id,
        "incarnation": inventory.incarnation,
        "inventory_sequence": inventory.sequence,
        "assignment_id": r.assignment_id,
        "assignment_generation": r.assignment_generation,
        "handover_id": h.id,
        "command_id": r.command_id,
        "last_run": r.last_run.map(|id| format!("{}-{id}", inventory.incarnation)),
        "cleanup_confirmed": r.cleanup_confirmed,
        "detail": clip(&r.detail),
        "recognized_at": ms(r.recognized_at),
        "completed_at": r.completed_at.map(ms),
        "observed_at": Utc::now(),
    })
}

fn rejection_blocker(r: &HandoverRejection) -> Option<(&'static str, String)> {
    use AllocationRejection as A;
    match r {
        HandoverRejection::Allocation(A::NoWorkerCapacity { .. }) => {
            Some((blocker::WAITING_FOR_TARGET_CAPACITY, r.to_string()))
        }
        HandoverRejection::Allocation(A::NotAuthorized) => {
            Some((blocker::TARGET_RECOVERY_REQUIRED, r.to_string()))
        }
        HandoverRejection::Allocation(A::Maintenance) => {
            Some((blocker::TARGET_MAINTENANCE, r.to_string()))
        }
        HandoverRejection::Allocation(_) => Some((blocker::NO_ELIGIBLE_TARGET, r.to_string())),
        _ => None,
    }
}

impl<S: Catalog, W: WorkerApi> Controller<S, W> {
    /// Workers under controller-side maintenance.
    pub async fn maintenance_set(&self) -> Result<BTreeSet<String>, StoreError> {
        Ok(self
            .store
            .workers()
            .await?
            .into_iter()
            .filter(|w| w.maintenance)
            .map(|w| w.id)
            .collect())
    }

    fn slot_state(&self, worker: &str) -> Option<WorkerState> {
        self.fleet.get(worker).map(|s| s.state())
    }

    pub async fn request_handover(
        &self,
        id: &PipelineId,
        body: HandoverBody,
    ) -> Result<(bool, HandoverView), ServiceError> {
        self.accepting()?;
        required(&body.request_id, "request_id")?;
        required(&body.reason, "reason")?;
        let canonical = json!({
            "pipeline_id": id,
            "mode": body.mode,
            "target_worker_id": body.target_worker_id,
            "expected_assignment_id": body.expected_assignment_id,
            "expected_assignment_generation": body.expected_assignment_generation,
            "reason": body.reason,
        });
        // A replay is answered from the record, whatever changed since.
        if let Some(existing) = self
            .store
            .handovers(false, usize::MAX)
            .await?
            .into_iter()
            .find(|h| h.request_id == body.request_id)
        {
            return if existing.request == canonical {
                Ok((false, self.handover_view(existing, None).await))
            } else {
                Err(StoreError::HandoverRejected(HandoverRejection::RequestConflict {
                    handover_id: existing.id,
                })
                .into())
            };
        }
        let record = self.store.get(id).await?;
        let Some(assignment) = record.assignment.clone() else {
            return Err(StoreError::HandoverRejected(HandoverRejection::NotBound).into());
        };
        if let Some(target) = &body.target_worker_id {
            if self.fleet.get(target).is_none() {
                return Err(ServiceError::UnknownWorker(target.clone()));
            }
            if *target == assignment.worker_id {
                return Err(ServiceError::HandoverPrecondition(
                    "the target must differ from the current worker".into(),
                ));
            }
            self.check_compatible(&record, target)?;
        }
        let stale_after = self.settings.stale_after();
        let origin = self.slot_state(&assignment.worker_id);
        let authorized = origin.as_ref().and_then(|s| s.authorized.clone());
        let live = origin
            .as_ref()
            .zip(authorized.as_deref())
            .and_then(|(s, a)| answering(s, a, stale_after));
        match body.mode {
            HandoverMode::Planned => {
                let Some(st) = origin.as_ref().filter(|_| live.is_some()) else {
                    return Err(ServiceError::HandoverPrecondition(format!(
                        "planned handover needs a fresh verified observation of origin worker {}; \
                         if its process is gone use mode=recovery",
                        assignment.worker_id
                    )));
                };
                if !st.info.as_ref().is_some_and(|i| i.supports(FEATURE_RETIREMENT)) {
                    return Err(ServiceError::HandoverPrecondition(format!(
                        "origin worker {} does not support {FEATURE_RETIREMENT}; upgrade it first",
                        assignment.worker_id
                    )));
                }
            }
            HandoverMode::Recovery if live.is_some() => {
                return Err(ServiceError::HandoverPrecondition(format!(
                    "origin worker {} answers as its authorized incarnation; use mode=planned",
                    assignment.worker_id
                )));
            }
            HandoverMode::Recovery => {}
        }
        let request = HandoverRequest {
            handover_id: format!("ho-{}", self.new_assignment_id(id, "h")),
            pipeline_id: id.clone(),
            request_id: body.request_id.clone(),
            request: canonical,
            mode: body.mode,
            reason: body.reason.clone(),
            expected_assignment_id: body.expected_assignment_id,
            expected_assignment_generation: body.expected_assignment_generation,
            target: body.target_worker_id,
        };
        let (h, created) = match self.commit(Mutation::RequestHandover(request)).await? {
            Applied::Handover(h, created) => (h, created),
            other => return Err(unexpected(&other)),
        };
        if created {
            info!(handover_id = %h.id, pipeline_id = %id, mode = h.mode.as_str(),
                origin_worker = %h.origin.worker_id, origin_assignment = %h.origin.assignment_id,
                target = h.requested_target.as_deref().unwrap_or("automatic"),
                "handover requested");
            self.wake();
        }
        Ok((created, self.handover_view(h, None).await))
    }

    pub async fn get_handover(&self, id: &str) -> Result<HandoverView, ServiceError> {
        let h = self.store.handover(id).await?;
        let events = self.store.handover_events(id).await?;
        Ok(self.handover_view(h, Some(events)).await)
    }

    pub async fn list_handovers(
        &self,
        active_only: bool,
        limit: usize,
    ) -> Result<Vec<HandoverView>, ServiceError> {
        let list = self.store.handovers(active_only, limit.clamp(1, LIST_MAX)).await?;
        let mut views = Vec::with_capacity(list.len());
        for h in list {
            views.push(self.handover_view(h, None).await);
        }
        Ok(views)
    }

    pub async fn cancel_handover(&self, id: &str) -> Result<HandoverView, ServiceError> {
        self.accepting()?;
        let m =
            Mutation::AdvanceHandover { id: id.to_owned(), revision: None, step: Advance::Cancel };
        let h = match self.commit(m).await? {
            Applied::Advanced(h) => h,
            other => return Err(unexpected(&other)),
        };
        info!(handover_id = %id, pipeline_id = %h.pipeline_id, "handover cancelled; origin unchanged");
        self.wake();
        Ok(self.handover_view(h, None).await)
    }

    pub async fn submit_evidence(
        &self,
        id: &str,
        body: EvidenceBody,
    ) -> Result<HandoverView, ServiceError> {
        self.accepting()?;
        let h = self.store.handover(id).await?;
        let fail = |m: String| Err(ServiceError::HandoverPrecondition(m));
        if !matches!(h.phase, HandoverPhase::AwaitingEvidence | HandoverPhase::RetiringOrigin) {
            return fail(format!(
                "handover is {}; evidence is accepted only while the origin is \
                                 retiring or awaiting evidence",
                h.phase
            ));
        }
        for (value, field) in [
            (&body.expected_origin_incarnation, "expected_origin_incarnation"),
            (&body.process_identity, "process_identity"),
            (&body.procedure, "procedure"),
            (&body.operator, "operator"),
            (&body.reason, "reason"),
            (&body.checks.source_sessions.detail, "checks.source_sessions.detail"),
            (&body.checks.destination_writes.detail, "checks.destination_writes.detail"),
            (&body.checks.state_store_writes.detail, "checks.state_store_writes.detail"),
        ] {
            required(value, field)?;
        }
        if body.expected_origin_incarnation != h.origin.incarnation {
            return fail(format!(
                "the workflow's origin incarnation is {}, not {}",
                h.origin.incarnation, body.expected_origin_incarnation
            ));
        }
        if !body.process_terminated || !body.restart_prevented {
            return fail(
                "verify that the origin process exited and cannot restart, then set \
                         process_terminated and restart_prevented"
                    .into(),
            );
        }
        let unverified: Vec<&str> = [
            ("source_sessions", &body.checks.source_sessions),
            ("destination_writes", &body.checks.destination_writes),
            ("state_store_writes", &body.checks.state_store_writes),
        ]
        .into_iter()
        .filter(|(_, c)| !c.verified)
        .map(|(name, _)| name)
        .collect();
        if !unverified.is_empty() {
            return fail(format!(
                "external effects not verified quiescent: {}; the handover stays blocked",
                unverified.join(", ")
            ));
        }
        if let Some(st) = self.slot_state(&h.origin.worker_id)
            && answering(&st, &h.origin.incarnation, self.settings.stale_after()).is_some()
        {
            return fail(format!(
                "origin worker {} still answers as incarnation {}; it is not terminated",
                h.origin.worker_id, h.origin.incarnation
            ));
        }
        let evidence = json!({
            "class": "operator_recovery",
            "origin_worker_id": h.origin.worker_id,
            "origin_incarnation": h.origin.incarnation,
            "assignment_id": h.origin.assignment_id,
            "assignment_generation": h.origin.assignment_generation,
            "process_identity": clip(&body.process_identity),
            "process_terminated": true,
            "restart_prevented": true,
            "procedure": clip(&body.procedure),
            "checks": {
                "source_sessions": clip(&body.checks.source_sessions.detail),
                "destination_writes": clip(&body.checks.destination_writes.detail),
                "state_store_writes": clip(&body.checks.state_store_writes.detail),
            },
            "operator": clip(&body.operator),
            "reason": clip(&body.reason),
            "accepted_at": Utc::now(),
        });
        let m = Mutation::AdvanceHandover {
            id: id.to_owned(),
            revision: Some(h.revision),
            step: Advance::AcceptEvidence { evidence },
        };
        let h = match self.commit(m).await? {
            Applied::Advanced(h) => h,
            other => return Err(unexpected(&other)),
        };
        warn!(handover_id = %id, pipeline_id = %h.pipeline_id, origin_worker = %h.origin.worker_id,
            origin_incarnation = %h.origin.incarnation, operator = %clip(&body.operator),
            "operator recovery evidence accepted; origin treated as safe");
        self.wake();
        Ok(self.handover_view(h, None).await)
    }

    pub async fn drain(&self, worker: &str, body: DrainBody) -> Result<DrainView, ServiceError> {
        self.accepting()?;
        if self.fleet.get(worker).is_none() {
            return Err(ServiceError::UnknownWorker(worker.to_owned()));
        }
        let reason = body.reason.unwrap_or_else(|| "worker drain".into());
        required(&reason, "reason")?;
        let m = Mutation::Maintenance {
            worker_id: worker.to_owned(),
            on: true,
            reason: reason.clone(),
        };
        let changed = match self.commit(m).await? {
            Applied::Maintenance(_, changed) => changed,
            other => return Err(unexpected(&other)),
        };
        if changed {
            info!(worker_id = %worker, %reason, "worker maintenance started; draining");
            self.wake();
        }
        let records = self.store.list().await?;
        let waiting = self.drive_drain(worker, &records).await;
        let mut view = self.drain_view(worker).await?;
        view.changed = changed;
        for entry in &mut view.bindings {
            if entry.handover_id.is_none() {
                entry.waiting = waiting.get(&entry.pipeline_id).cloned();
            }
        }
        Ok(view)
    }

    pub async fn undrain(&self, worker: &str) -> Result<DrainView, ServiceError> {
        self.accepting()?;
        if self.fleet.get(worker).is_none() {
            return Err(ServiceError::UnknownWorker(worker.to_owned()));
        }
        let m = Mutation::Maintenance {
            worker_id: worker.to_owned(),
            on: false,
            reason: String::new(),
        };
        let changed = match self.commit(m).await? {
            Applied::Maintenance(_, changed) => changed,
            other => return Err(unexpected(&other)),
        };
        if changed {
            info!(worker_id = %worker, "worker maintenance ended; active handovers continue");
            self.wake();
        }
        let mut view = self.drain_view(worker).await?;
        view.changed = changed;
        Ok(view)
    }

    pub async fn drain_view(&self, worker: &str) -> Result<DrainView, ServiceError> {
        let record = self.store.workers().await?.into_iter().find(|w| w.id == worker);
        let records = self.store.list().await?;
        let active = self.store.handovers(true, LIST_MAX).await?;
        let bindings: Vec<DrainEntry> = records
            .iter()
            .filter_map(|r| {
                let a = r.assignment.as_ref().filter(|a| a.worker_id == worker)?;
                Some(DrainEntry {
                    pipeline_id: r.id().clone(),
                    assignment_id: a.assignment_id.clone(),
                    handover_id: r.handover.as_ref().map(|h| h.id.clone()),
                    phase: r.handover.as_ref().map(|h| h.phase),
                    waiting: None,
                })
            })
            .collect();
        let target_holds: Vec<PipelineId> = records
            .iter()
            .filter(|r| {
                r.handover
                    .as_ref()
                    .and_then(|h| h.hold.as_ref())
                    .is_some_and(|h| h.worker_id == worker)
            })
            .map(|r| r.id().clone())
            .collect();
        let involved = active
            .iter()
            .any(|h| h.origin.worker_id == worker || h.target_worker_id.as_deref() == Some(worker));
        Ok(DrainView {
            worker_id: worker.to_owned(),
            maintenance: record.as_ref().is_some_and(|w| w.maintenance),
            maintenance_since: record.as_ref().and_then(|w| w.maintenance_since),
            maintenance_reason: record.as_ref().and_then(|w| w.maintenance_reason.clone()),
            changed: false,
            drained: bindings.is_empty() && target_holds.is_empty() && !involved,
            bindings,
            target_holds,
        })
    }

    /// Requests one planned handover per binding left on a draining worker.
    /// Idempotent: request ids are derived from the assignment.
    async fn drive_drain(
        &self,
        worker: &str,
        records: &[PipelineRecord],
    ) -> BTreeMap<PipelineId, String> {
        let mut waiting = BTreeMap::new();
        for r in records {
            let Some(a) = r.assignment.as_ref().filter(|a| a.worker_id == worker) else { continue };
            if r.handover.is_some() {
                continue;
            }
            let body = HandoverBody {
                mode: HandoverMode::Planned,
                target_worker_id: None,
                expected_assignment_id: a.assignment_id.clone(),
                expected_assignment_generation: a.generation,
                request_id: format!("drain/{worker}/{}", a.assignment_id),
                reason: format!("drain of worker {worker}"),
            };
            if let Err(err) = self.request_handover(r.id(), body).await {
                debug!(worker_id = %worker, pipeline_id = %r.id(), error = %err,
                    "drain handover not requested yet");
                waiting.insert(r.id().clone(), err.to_string());
            }
        }
        waiting
    }

    pub async fn handover_view(
        &self,
        h: HandoverRecord,
        events: Option<Vec<ro_store::HandoverEvent>>,
    ) -> HandoverView {
        let record = self.store.get(&h.pipeline_id).await.ok();
        let stale_after = self.settings.stale_after();
        let origin_observed_state = self
            .slot_state(&h.origin.worker_id)
            .and_then(|st| {
                let inventory = answering(&st, &h.origin.incarnation, stale_after)?;
                let e = inventory
                    .get(&h.pipeline_id)
                    .filter(|e| e.assignment_id == h.origin.assignment_id)?;
                Some(
                    e.status
                        .as_ref()
                        .map_or(ObservedState::Stopped, |s| ObservedState::from(s.state)),
                )
            })
            .unwrap_or(ObservedState::Unknown);
        let committed =
            matches!(h.phase, HandoverPhase::CutoverCommitted | HandoverPhase::Completed);
        let target =
            h.target_worker_id.clone().or_else(|| h.requested_target.clone()).map(|w| TargetView {
                capacity_held: h.hold.is_some(),
                incarnation: h
                    .hold
                    .as_ref()
                    .map(|x| x.incarnation.clone())
                    .or_else(|| h.target_incarnation.clone()),
                execution_authorized: committed,
                worker_id: w,
            });
        HandoverView {
            handover_id: h.id,
            pipeline_id: h.pipeline_id,
            request_id: h.request_id,
            mode: h.mode,
            phase: h.phase,
            revision: h.revision,
            reason: h.reason,
            origin: OriginView {
                worker_id: h.origin.worker_id,
                assignment_id: h.origin.assignment_id,
                assignment_generation: h.origin.assignment_generation,
                incarnation: h.origin.incarnation,
            },
            requested_target: h.requested_target,
            target,
            desired_state: record.as_ref().map(|r| r.desired),
            origin_observed_state,
            blocker: h.blocker.map(|code| BlockerView { code, message: h.blocker_message }),
            cancellable: h.phase.cancellable(),
            safe_to_cutover: h.phase == HandoverPhase::OriginSafe,
            retire_command_id: h.retire_command_id,
            retire_dispatched_at: h.retire_dispatched_at,
            evidence: h.evidence,
            evidence_at: h.evidence_at,
            new_assignment: h.new_assignment_id.zip(h.new_assignment_generation).map(
                |(assignment_id, assignment_generation)| NewAssignmentView {
                    assignment_id,
                    assignment_generation,
                },
            ),
            cutover_at: h.cutover_at,
            finished_at: h.finished_at,
            created_at: h.created_at,
            updated_at: h.updated_at,
            events: events.map(|list| {
                list.into_iter()
                    .map(|e| EventView { at: e.at, phase: e.phase, message: e.message })
                    .collect()
            }),
        }
    }

    async fn block(&self, h: &HandoverRecord, code: &str, message: &str) {
        if h.blocker.as_deref() != Some(code) || h.blocker_message.as_deref() != Some(message) {
            info!(handover_id = %h.id, pipeline_id = %h.pipeline_id, phase = %h.phase,
                blocker = code, message, "handover waiting");
        }
        if let Err(err) = self.store.set_handover_blocker(&h.id, Some((code, message))).await {
            debug!(handover_id = %h.id, error = %err, "blocker not recorded");
        }
    }

    async fn unblock(&self, h: &HandoverRecord) {
        if h.blocker.is_some() {
            let _ = self.store.set_handover_blocker(&h.id, None).await;
        }
    }

    /// Advances one handover by at most a few steps. Never holds a store
    /// transaction across an RPC.
    async fn step(&self, h: HandoverRecord, records: &[PipelineRecord]) -> Result<(), StoreError> {
        let Some(record) = records.iter().find(|r| r.id() == &h.pipeline_id) else { return Ok(()) };
        match h.phase {
            HandoverPhase::WaitingForTarget => self.reserve(&h, record, records).await,
            HandoverPhase::TargetReserved => match h.mode {
                HandoverMode::Planned => self.begin_retirement(h, record).await,
                HandoverMode::Recovery => {
                    let h = self
                        .store
                        .advance_handover(&h.id, Some(h.revision), &Advance::FreezeOrigin)
                        .await?;
                    warn!(handover_id = %h.id, pipeline_id = %h.pipeline_id,
                        origin_worker = %h.origin.worker_id, origin_incarnation = %h.origin.incarnation,
                        "origin frozen for assisted recovery; submit recovery evidence");
                    self.wake();
                    Ok(())
                }
            },
            HandoverPhase::RetiringOrigin => self.drive_retirement(&h, record).await,
            HandoverPhase::AwaitingEvidence => {
                self.block(
                    &h,
                    blocker::AWAITING_EVIDENCE,
                    "the origin is frozen; submit verified recovery evidence for its incarnation",
                )
                .await;
                Ok(())
            }
            HandoverPhase::OriginSafe => self.cut_over(&h, record).await,
            HandoverPhase::CutoverCommitted => self.complete(&h, record).await,
            HandoverPhase::Completed | HandoverPhase::Cancelled => Ok(()),
        }
    }

    async fn reserve(
        &self,
        h: &HandoverRecord,
        record: &PipelineRecord,
        records: &[PipelineRecord],
    ) -> Result<(), StoreError> {
        let stale_after = self.settings.stale_after();
        let maintenance = self.maintenance_set().await?;
        let d = &record.definition;
        let Some(resources) = &record.resources else {
            self.block(h, blocker::NO_ELIGIBLE_TARGET, "the pipeline has no resource declaration")
                .await;
            return Ok(());
        };
        let request = Request {
            pipeline_id: d.id.to_string(),
            source_profile: d.source_profile.clone(),
            destination_profile: d.destination_profile.clone(),
            state_profile: d.state_profile.clone(),
            source_cluster_id: Some(resources.source_cluster_id.clone()),
            slot_demand: resources.slot_demand,
        };
        // The pipeline keeps its one source reservation; none is added.
        let sources = [SourceSnapshot {
            cluster_id: resources.source_cluster_id.clone(),
            budget: resources.slot_demand,
            reserved: 0,
            blocked: None,
        }];
        let candidates: Vec<_> = self
            .fleet
            .slots()
            .filter(|s| s.id != h.origin.worker_id)
            .filter(|s| h.requested_target.as_ref().is_none_or(|t| *t == s.id))
            .map(|s| {
                let st = s.state();
                let mut snap =
                    scheduling::worker_account(&self.placement, &s.id, &st, records, stale_after)
                        .snapshot;
                if maintenance.contains(&s.id) && snap.blocker.is_none() {
                    snap.blocker = Some(WorkerBlocker::Draining);
                }
                snap
            })
            .collect();
        let choice = match ro_scheduler::place(&request, &candidates, &sources) {
            Decision::Place(choice) => choice,
            Decision::NoFit(no_fit) => {
                let code = match &no_fit {
                    NoFit::WaitingForCapacity { .. } => blocker::WAITING_FOR_TARGET_CAPACITY,
                    NoFit::IncompatibleProfiles { .. } => blocker::INCOMPATIBLE_TARGET_PROFILES,
                    NoFit::NoEligibleWorker { rejections }
                        if rejections.values().any(|r| {
                            matches!(
                                r,
                                Rejection::Blocked { blocker: WorkerBlocker::RecoveryRequired }
                            )
                        }) =>
                    {
                        blocker::TARGET_RECOVERY_REQUIRED
                    }
                    _ => blocker::NO_ELIGIBLE_TARGET,
                };
                let message = match &no_fit {
                    NoFit::WaitingForCapacity { rejections }
                    | NoFit::IncompatibleProfiles { rejections }
                    | NoFit::NoEligibleWorker { rejections } => rejections
                        .iter()
                        .map(|(w, r)| format!("{w}: {}", describe(r)))
                        .collect::<Vec<_>>()
                        .join("; "),
                    other => other.code().to_owned(),
                };
                let message = if message.is_empty() {
                    "no other worker is configured".into()
                } else {
                    message
                };
                self.block(h, code, &message).await;
                return Ok(());
            }
        };
        let Some(info) = self.slot_state(&choice.worker_id).and_then(|s| s.info) else {
            return Ok(());
        };
        let reservation = TargetReservation {
            handover_id: h.id.clone(),
            revision: h.revision,
            worker_id: choice.worker_id.clone(),
            incarnation: info.incarnation.clone(),
            reported_limit: u32::try_from(info.max_active_executions).unwrap_or(u32::MAX),
        };
        match self.store.reserve_target(&reservation).await {
            Ok(_) => {
                info!(handover_id = %h.id, pipeline_id = %h.pipeline_id, target = %choice.worker_id,
                    incarnation = %info.incarnation, "target hold reserved");
                self.wake();
                Ok(())
            }
            Err(StoreError::HandoverRejected(r)) => {
                match rejection_blocker(&r) {
                    Some((code, message)) => self.block(h, code, &message).await,
                    None => debug!(handover_id = %h.id, rejection = %r, "target hold superseded"),
                }
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    async fn begin_retirement(
        &self,
        h: HandoverRecord,
        record: &PipelineRecord,
    ) -> Result<(), StoreError> {
        let Some(st) = self.slot_state(&h.origin.worker_id) else { return Ok(()) };
        if let Some((kind, message)) =
            reach(&st, &h.origin.incarnation, self.settings.stale_after())
        {
            let (code, message) = if kind == "recovery_required" {
                (
                    blocker::ORIGIN_RETIREMENT_UNCONFIRMED,
                    format!(
                        "origin {message}; a new process is not proof the old one stopped. Cancel and \
                     request mode=recovery"
                    ),
                )
            } else {
                (blocker::ORIGIN_UNREACHABLE, format!("origin {message}; retirement not sent"))
            };
            self.block(&h, code, &message).await;
            return Ok(());
        }
        if !st.info.as_ref().is_some_and(|i| i.supports(FEATURE_RETIREMENT)) {
            self.block(
                &h,
                blocker::ORIGIN_UNSUPPORTED,
                &format!("origin worker lacks {FEATURE_RETIREMENT}"),
            )
            .await;
            return Ok(());
        }
        let command_id =
            RetireCommand::command_id_for(&h.id, &h.origin.assignment_id, &h.origin.incarnation);
        // The may-have-sent point: from this commit on, no ordinary dispatch
        // reaches the origin assignment and cancellation is refused.
        let h = match self
            .store
            .advance_handover(&h.id, Some(h.revision), &Advance::BeginRetirement { command_id })
            .await
        {
            Ok(h) => h,
            Err(StoreError::HandoverRejected(r)) => {
                debug!(handover_id = %h.id, rejection = %r, "retirement not started");
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        info!(handover_id = %h.id, pipeline_id = %h.pipeline_id, origin_worker = %h.origin.worker_id,
            origin_assignment = %h.origin.assignment_id,
            command_id = h.retire_command_id.as_deref().unwrap_or_default(),
            "retirement dispatch recorded; origin dispatch frozen");
        self.drive_retirement(&h, record).await
    }

    async fn drive_retirement(
        &self,
        h: &HandoverRecord,
        record: &PipelineRecord,
    ) -> Result<(), StoreError> {
        let Some(slot) = self.fleet.get(&h.origin.worker_id).cloned() else { return Ok(()) };
        let st = slot.state();
        if let Some((kind, message)) =
            reach(&st, &h.origin.incarnation, self.settings.stale_after())
        {
            let (code, message) = if kind == "recovery_required" {
                (
                    blocker::ORIGIN_RETIREMENT_UNCONFIRMED,
                    format!(
                        "origin {message}; the retirement result of the old process is unknown. Submit \
                     verified recovery evidence"
                    ),
                )
            } else {
                (
                    blocker::ORIGIN_UNREACHABLE,
                    format!(
                        "origin {message}; the retirement outcome is unknown and is replayed on reconnect"
                    ),
                )
            };
            self.block(h, code, &message).await;
            return Ok(());
        }
        let inventory = st.inventory.clone().expect("answering has an inventory");
        let observed = inventory.retirement(&h.origin.assignment_id).cloned();
        if let Some(r) = &observed {
            let r = match correlated(h, r) {
                Ok(r) => r,
                Err(m) => {
                    self.block(h, blocker::ORIGIN_RETIREMENT_UNCONFIRMED, &m).await;
                    return Ok(());
                }
            };
            match r.state {
                RetirementState::Retired
                    if r.cleanup_confirmed && r.unresolved_effects.is_none() =>
                {
                    let evidence = retirement_evidence(h, &inventory, r);
                    let h = self
                        .store
                        .advance_handover(
                            &h.id,
                            Some(h.revision),
                            &Advance::AcceptEvidence { evidence },
                        )
                        .await?;
                    info!(handover_id = %h.id, pipeline_id = %h.pipeline_id,
                        origin_worker = %h.origin.worker_id, detail = %clip(&r.detail),
                        "origin retired; evidence accepted");
                    self.wake();
                    return Ok(());
                }
                RetirementState::Retiring => {
                    self.unblock(h).await;
                    return Ok(());
                }
                _ => {
                    let (code, message) = match &r.unresolved_effects {
                        Some(reason) => (blocker::EXTERNAL_EFFECTS_UNRESOLVED, reason.clone()),
                        None if r.detail.contains("missing replication state") => {
                            (blocker::MISSING_REPLICATION_STATE, r.detail.clone())
                        }
                        None => (blocker::ORIGIN_RETIREMENT_UNCONFIRMED, r.detail.clone()),
                    };
                    self.block(h, code, &clip(&message)).await;
                    // A replay re-runs the quiescence probe once local cleanup is confirmed.
                }
            }
        }
        let Some(command_id) = h.retire_command_id.clone() else { return Ok(()) };
        let command = RetireCommand {
            pipeline_id: h.pipeline_id.clone(),
            assignment_id: h.origin.assignment_id.clone(),
            assignment_generation: h.origin.assignment_generation,
            worker_id: h.origin.worker_id.clone(),
            incarnation: h.origin.incarnation.clone(),
            handover_id: h.id.clone(),
            command_id: command_id.clone(),
            definition: record.definition.clone(),
        };
        let new = NewCommand {
            command_id: command_id.clone(),
            kind: CommandKind::Retire,
            pipeline_id: h.pipeline_id.clone(),
            assignment_id: h.origin.assignment_id.clone(),
            assignment_generation: h.origin.assignment_generation,
            worker_id: h.origin.worker_id.clone(),
            incarnation: h.origin.incarnation.clone(),
            generation: 0,
            intent: None,
            handover_id: Some(h.id.clone()),
            payload: wire::encode_retire(&command),
        };
        let timeout = self.settings.rpc_timeout();
        let send = |bytes: Vec<u8>| {
            let slot = Arc::clone(&slot);
            async move {
                let command = wire::decode_retire(&bytes).map_err(CallError::Rejected)?;
                slot.call(timeout, slot.api.retire(command)).await
            }
        };
        let outcome = |r: &RetireResult| (r.outcome.to_string(), r.outcome.label());
        let Some(result) =
            outbox::deliver(self, &slot, new, inventory.sequence, send, outcome).await
        else {
            return Ok(());
        };
        match result {
            Ok(result) if result.outcome == RetireOutcome::Recognized => {
                info!(handover_id = %h.id, pipeline_id = %h.pipeline_id, %command_id,
                    state = %result.retirement.as_ref().map_or("unknown".into(), |r| r.state.to_string()),
                    "retirement recognized by origin");
            }
            Ok(result) => {
                warn!(handover_id = %h.id, pipeline_id = %h.pipeline_id, %command_id,
                    outcome = %result.outcome, message = %result.message, "origin refused retirement");
                self.block(
                    h,
                    blocker::ORIGIN_RETIREMENT_UNCONFIRMED,
                    &clip(&format!("{}: {}", result.outcome, result.message)),
                )
                .await;
            }
            Err(err) => {
                warn!(handover_id = %h.id, pipeline_id = %h.pipeline_id, %command_id, error = %err,
                    "retirement outcome unknown; it may have been recognized. Re-observing");
                self.block(
                    h,
                    blocker::ORIGIN_UNREACHABLE,
                    &format!("retirement outcome unknown: {err}"),
                )
                .await;
            }
        }
        slot.poll_now.notify_one();
        Ok(())
    }

    async fn cut_over(
        &self,
        h: &HandoverRecord,
        record: &PipelineRecord,
    ) -> Result<(), StoreError> {
        let Some(hold) = &h.hold else { return Ok(()) };
        let Some(st) = self.slot_state(&hold.worker_id) else { return Ok(()) };
        if let Some((kind, message)) = reach(&st, &hold.incarnation, self.settings.stale_after()) {
            let code = if kind == "recovery_required" {
                blocker::TARGET_RECOVERY_REQUIRED
            } else {
                blocker::TARGET_UNREACHABLE
            };
            self.block(h, code, &format!("target {message}; cutover withheld, hold retained"))
                .await;
            return Ok(());
        }
        let cutover = Cutover {
            handover_id: h.id.clone(),
            revision: h.revision,
            new_assignment_id: self.new_assignment_id(record.id(), &hold.worker_id),
            target_incarnation: hold.incarnation.clone(),
        };
        match self.store.cutover(&cutover).await {
            Ok(h) => {
                info!(handover_id = %h.id, pipeline_id = %h.pipeline_id,
                    retired_assignment = %h.origin.assignment_id,
                    new_assignment = h.new_assignment_id.as_deref().unwrap_or_default(),
                    assignment_generation = h.new_assignment_generation.unwrap_or_default(),
                    target = %hold.worker_id, "cutover committed");
                self.wake();
                Ok(())
            }
            Err(StoreError::HandoverRejected(r)) => {
                match rejection_blocker(&r) {
                    Some((code, message)) => self.block(h, code, &message).await,
                    None => debug!(handover_id = %h.id, rejection = %r, "cutover superseded"),
                }
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    async fn complete(
        &self,
        h: &HandoverRecord,
        record: &PipelineRecord,
    ) -> Result<(), StoreError> {
        let current = record.assignment.as_ref().map(|a| a.assignment_id.as_str());
        if current != h.new_assignment_id.as_deref() {
            // A later handover already moved it: this one is done.
            self.finish(h).await?;
            return Ok(());
        }
        let Some(target) = &h.target_worker_id else { return Ok(()) };
        let Some(st) = self.slot_state(target) else { return Ok(()) };
        if !st.trustworthy(self.settings.stale_after()) {
            self.block(
                h,
                blocker::TARGET_UNREACHABLE,
                "no fresh observation of the target; the new assignment is authoritative",
            )
            .await;
            return Ok(());
        }
        let assessment = self.assess(record, Some(&st));
        let done = match record.desired {
            DesiredState::Running => assessment.reason == "running",
            DesiredState::Stopped => assessment.condition == Condition::Converged,
        };
        if done {
            return self.finish(h).await;
        }
        if assessment.reason.starts_with("terminal_failure") {
            let message = assessment.detail.unwrap_or_default();
            let code = if message.contains("missing replication state") {
                blocker::MISSING_REPLICATION_STATE
            } else {
                blocker::TARGET_TERMINAL_FAILURE
            };
            self.block(h, code, &clip(&message)).await;
        } else {
            self.unblock(h).await;
        }
        Ok(())
    }

    async fn finish(&self, h: &HandoverRecord) -> Result<(), StoreError> {
        match self.store.advance_handover(&h.id, Some(h.revision), &Advance::Complete).await {
            Ok(h) => {
                info!(handover_id = %h.id, pipeline_id = %h.pipeline_id,
                    new_assignment = h.new_assignment_id.as_deref().unwrap_or_default(),
                    "handover completed");
                Ok(())
            }
            Err(StoreError::HandoverRejected(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// One coordinator pass: advances every active handover and keeps
    /// draining workers' bindings moving.
    pub async fn handover_pass(&self) -> Result<(), StoreError> {
        if self.config_blocked() {
            return Ok(());
        }
        let records = self.store.list().await?;
        for worker in self.maintenance_set().await? {
            self.drive_drain(&worker, &records).await;
        }
        let records = self.store.list().await?;
        let active = self.store.handovers(true, LIST_MAX).await?;
        stream::iter(active)
            .for_each_concurrent(self.settings.handover_concurrency, |h| {
                let records = &records;
                async move {
                    let id = h.id.clone();
                    if let Err(err) = self.step(h, records).await {
                        warn!(handover_id = %id, error = %err, "handover step not committed; retried");
                    }
                }
            })
            .await;
        Ok(())
    }
}

fn describe(r: &Rejection) -> String {
    match r {
        Rejection::Blocked { blocker } => scheduling::blocker_code(blocker).to_owned(),
        Rejection::MissingProfiles { profiles } => format!("missing {}", profiles.join(", ")),
        Rejection::NoCapacity { reserved, limit } => {
            format!("{reserved} of {limit} units reserved")
        }
    }
}

/// Runs coordinator passes until cancelled.
pub async fn run<S: Catalog, W: WorkerApi>(
    controller: Arc<Controller<S, W>>,
    cancel: CancellationToken,
) {
    let mut intents = controller.intents.subscribe();
    let mut failures: u32 = 0;
    info!(
        interval_ms = controller.settings.handover_interval_ms,
        concurrency = controller.settings.handover_concurrency,
        "handover coordinator started"
    );
    loop {
        if cancel.is_cancelled() {
            break;
        }
        intents.borrow_and_update();
        let wait = match controller.handover_pass().await {
            Ok(()) => {
                failures = 0;
                controller.settings.handover_interval()
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                let delay = controller.settings.backoff(failures);
                warn!(error = %err, failures, retry_in_ms = delay.as_millis() as u64,
                    "handover pass skipped; nothing advanced from stale state");
                delay
            }
        };
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
            _ = intents.changed(), if failures == 0 => {}
        }
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    info!("handover coordinator stopped");
}
