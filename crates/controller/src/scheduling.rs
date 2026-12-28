//! Automatic initial placement: snapshots the fleet and the source budgets,
//! asks the pure policy, then commits each decision in one store transaction.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Mutex, PoisonError},
    time::Duration,
};

use chrono::{DateTime, Utc};
use ro_common::{ConfigIssue, PipelineId, RuntimeOptions};
use ro_protocol::WorkerApi;
use ro_scheduler::{
    Decision, NoFit, POLICY, Rejection, Request, SourceSnapshot, WorkerBlocker, WorkerSnapshot,
};
use ro_store::{
    AllocationRejection, Budgets, Catalog, DesiredState, PipelineRecord, PlaceOutcome, Placement,
    Resources, StoreError,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{
    assess::Condition,
    config::{AppConfig, RosterEntry, SchedulerSettings, SourceCluster},
    fleet::{Connectivity, Verification, WorkerState},
    service::Controller,
};

/// Default ETL table-sync concurrency when the pipeline does not set one.
const DEFAULT_TABLE_SYNC_WORKERS: u32 = 4;
const MAX_SLOT_DEMAND: u32 = 1_000;

/// The placement-related part of the configuration.
#[derive(Debug, Clone, Default)]
pub struct PlacementConfig {
    pub clusters: BTreeMap<String, SourceCluster>,
    pub roster: BTreeMap<String, RosterEntry>,
    pub budgets: Budgets,
    pub scheduler: SchedulerSettings,
}

/// Resource fields of a create or declare request.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequest {
    #[serde(default)]
    pub slot_demand: Option<u32>,
    #[serde(default)]
    pub tables: Option<u32>,
    #[serde(default)]
    pub source_cluster_id: Option<String>,
}

impl PlacementConfig {
    pub fn from_config(config: &AppConfig) -> Self {
        Self {
            clusters: config.source_clusters.clone(),
            roster: config.workers.iter().map(|w| (w.id.clone(), w.clone())).collect(),
            budgets: config.budgets(),
            scheduler: config.scheduler.clone(),
        }
    }

    pub fn cluster_for(&self, source_profile: &str) -> Option<&str> {
        self.clusters
            .iter()
            .find(|(_, c)| c.profiles.iter().any(|p| p == source_profile))
            .map(|(id, _)| id.as_str())
    }

    /// Validates a declaration and derives the slot demand. One apply slot plus
    /// the table-sync slots that can exist at once: an upper bound for
    /// planning, not a measurement.
    pub fn resources(
        &self,
        source_profile: &str,
        options: &RuntimeOptions,
        request: &ResourceRequest,
    ) -> Result<Resources, Vec<ConfigIssue>> {
        let mut issues = Vec::new();
        let cluster = self.cluster_for(source_profile);
        match (cluster, &request.source_cluster_id) {
            (None, _) => issues.push(ConfigIssue::new(
                "source_profile",
                format!(
                    "source profile {source_profile:?} belongs to no configured source cluster"
                ),
            )),
            (Some(c), Some(asked)) if c != asked => issues.push(ConfigIssue::new(
                "source_cluster_id",
                format!("source profile {source_profile:?} belongs to cluster {c}, not {asked}"),
            )),
            _ => {}
        }
        let (demand, basis) = match (request.slot_demand, request.tables) {
            (Some(d), None) => (d, format!("declared slot demand {d}")),
            (None, Some(t)) => {
                let workers =
                    options.max_table_sync_workers.map_or(DEFAULT_TABLE_SYNC_WORKERS, u32::from);
                let sync = t.min(workers);
                (
                    1 + sync,
                    format!(
                        "1 apply + {sync} table-sync (min of {t} tables and {workers} sync workers)"
                    ),
                )
            }
            _ => {
                issues.push(ConfigIssue::new(
                    "slot_demand",
                    "declare exactly one of slot_demand and tables",
                ));
                (0, String::new())
            }
        };
        if issues.is_empty() && !(1..=MAX_SLOT_DEMAND).contains(&demand) {
            issues.push(ConfigIssue::new(
                "slot_demand",
                format!("must be between 1 and {MAX_SLOT_DEMAND}"),
            ));
        }
        if let (Some(c), true) = (cluster, issues.is_empty()) {
            let budget = self.clusters[c].managed_slot_budget;
            if demand > budget {
                issues.push(ConfigIssue::new(
                    "slot_demand",
                    format!("{demand} slot units can never fit cluster {c} (budget {budget})"),
                ));
            }
        }
        match cluster {
            Some(c) if issues.is_empty() => {
                Ok(Resources { source_cluster_id: c.to_owned(), slot_demand: demand, basis })
            }
            _ => Err(issues),
        }
    }

    /// Why a declared pipeline may not be started in its current scope.
    pub fn resource_blocker(&self, record: &PipelineRecord) -> Option<(&'static str, String)> {
        let Some(r) = &record.resources else {
            return Some((
                "resources_undeclared",
                "no resource declaration; declare it with PUT /v1/pipelines/{id}/resources".into(),
            ));
        };
        match self.cluster_for(&record.definition.source_profile) {
            Some(c) if c == r.source_cluster_id => None,
            Some(c) => Some((
                "source_mapping_changed",
                format!(
                    "declared on cluster {} but its source profile now maps to {c}; review the \
                     configuration",
                    r.source_cluster_id
                ),
            )),
            None => Some((
                "source_mapping_changed",
                format!(
                    "its source profile no longer maps to any cluster (declared on {})",
                    r.source_cluster_id
                ),
            )),
        }
    }
}

/// Why a running intent is not executing yet, from the last scheduling or
/// admission attempt. Advisory: recomputed on every pass.
#[derive(Debug, Clone, Serialize)]
pub struct Wait {
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_cluster_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub required_slot_units: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available_slot_units: Option<u32>,
    /// `placement` (unbound) or `admission` (on the bound worker).
    pub scope: &'static str,
    #[serde(skip)]
    pub generation: u64,
    pub since: DateTime<Utc>,
}

impl Wait {
    fn new(scope: &'static str, code: &'static str, message: String, generation: u64) -> Self {
        Self {
            code,
            message,
            source_cluster_id: None,
            required_slot_units: None,
            available_slot_units: None,
            scope,
            generation,
            since: Utc::now(),
        }
    }

    pub fn admission(code: &'static str, message: String, generation: u64) -> Self {
        Self::new("admission", code, message, generation)
    }

    pub fn condition(&self) -> Condition {
        condition_for(self.code)
    }
}

pub fn condition_for(code: &str) -> Condition {
    match code {
        "waiting_for_capacity" | "worker_capacity_exhausted" | "no_worker_capacity" => {
            Condition::WaitingForCapacity
        }
        "waiting_for_source_budget" | "source_budget_exceeded" | "no_source_quota" => {
            Condition::WaitingForSourceBudget
        }
        "no_eligible_worker" | "incompatible_profiles" | "waiting_for_placement" => {
            Condition::WaitingForAssignment
        }
        _ => Condition::Blocked,
    }
}

/// Latest wait per pipeline, kept only in memory.
#[derive(Debug, Default)]
pub struct Waits(Mutex<HashMap<PipelineId, Wait>>);

impl Waits {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<PipelineId, Wait>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `since` while the same reason persists for the same generation.
    pub fn set(&self, id: &PipelineId, mut wait: Wait) {
        let mut waits = self.lock();
        if let Some(prev) = waits.get(id)
            && prev.code == wait.code
            && prev.generation == wait.generation
        {
            wait.since = prev.since;
        }
        waits.insert(id.clone(), wait);
    }

    pub fn clear(&self, id: &PipelineId) {
        self.lock().remove(id);
    }

    /// The wait recorded for this generation, if any.
    pub fn get(&self, id: &PipelineId, generation: u64) -> Option<Wait> {
        self.lock().get(id).filter(|w| w.generation == generation).cloned()
    }

    fn retain(&self, keep: impl Fn(&PipelineId, &Wait) -> bool) {
        self.lock().retain(|id, w| keep(id, w));
    }
}

/// Live executions as accounting sees them: active, or with cleanup unconfirmed.
fn active_executions(state: &WorkerState) -> BTreeSet<String> {
    let Some(inventory) = &state.inventory else { return BTreeSet::new() };
    inventory
        .executions
        .iter()
        .filter(|e| {
            e.status.as_ref().is_some_and(|s| {
                s.state.is_active() || s.cleanup == ro_common::CleanupState::Unconfirmed
            })
        })
        .map(|e| e.pipeline_id.to_string())
        .collect()
}

/// Pipelines holding an execution unit or a handover target hold on `worker`.
fn reserved_on(records: &[PipelineRecord], worker: &str) -> BTreeSet<String> {
    records
        .iter()
        .filter(|r| {
            r.execution_reservation.as_ref().is_some_and(|e| e.worker_id == worker)
                || r.handover
                    .as_ref()
                    .and_then(|h| h.hold.as_ref())
                    .is_some_and(|h| h.worker_id == worker)
        })
        .map(|r| r.id().to_string())
        .collect()
}

/// What the policy needs to know about one worker, plus the reason its
/// inventory is inconsistent with the ledger, if it is.
#[derive(Debug, Clone)]
pub struct WorkerAccount {
    pub snapshot: WorkerSnapshot,
    pub configured_limit: u32,
    pub reported_limit: Option<u32>,
    pub inconsistent: Option<String>,
}

pub fn worker_account(
    placement: &PlacementConfig,
    id: &str,
    state: &WorkerState,
    records: &[PipelineRecord],
    stale_after: Duration,
) -> WorkerAccount {
    let configured = placement.budgets.workers.get(id).copied().unwrap_or(0);
    let fresh = state.trustworthy(stale_after);
    let reported = state
        .info
        .as_ref()
        .filter(|_| fresh)
        .map(|i| u32::try_from(i.max_active_executions).unwrap_or(u32::MAX));
    let reserved = reserved_on(records, id);
    let (count, inconsistency) = if fresh {
        ro_scheduler::accounting(&reserved, &active_executions(state))
    } else {
        (u32::try_from(reserved.len()).unwrap_or(u32::MAX), None)
    };
    let blocker = match (state.connectivity, &state.verification) {
        (Connectivity::Unknown, _) => Some(WorkerBlocker::NotObserved),
        (Connectivity::Unreachable | Connectivity::Suspect, _) => Some(WorkerBlocker::Unreachable),
        (_, Verification::IdentityConflict(_)) => Some(WorkerBlocker::IdentityConflict),
        (_, Verification::Incompatible(_)) => Some(WorkerBlocker::ProtocolIncompatible),
        (_, Verification::RecoveryRequired { .. }) => Some(WorkerBlocker::RecoveryRequired),
        (_, Verification::Pending(_)) => Some(WorkerBlocker::NotAuthorized),
        _ if !fresh => Some(WorkerBlocker::Stale),
        _ if state.info.as_ref().is_some_and(|i| i.draining) => Some(WorkerBlocker::Draining),
        _ => inconsistency.clone(),
    };
    let reported_profiles = state.info.as_ref().map(|i| i.profiles.clone()).unwrap_or_default();
    let entry = placement.roster.get(id);
    let narrow = |reported: BTreeSet<String>, declared: Option<&Vec<String>>| match declared {
        Some(list) => reported.into_iter().filter(|p| list.contains(p)).collect(),
        None => reported,
    };
    let snapshot = WorkerSnapshot {
        id: id.to_owned(),
        blocker,
        effective_limit: ro_scheduler::effective_limit(configured, reported),
        reserved: count,
        sources: narrow(reported_profiles.source, entry.and_then(|e| e.sources.as_ref())),
        destinations: narrow(
            reported_profiles.destination,
            entry.and_then(|e| e.destinations.as_ref()),
        ),
        states: narrow(reported_profiles.state, entry.and_then(|e| e.states.as_ref())),
    };
    let inconsistent = match inconsistency {
        Some(WorkerBlocker::InventoryInconsistent(m)) => Some(m),
        _ => None,
    };
    WorkerAccount { snapshot, configured_limit: configured, reported_limit: reported, inconsistent }
}

pub fn source_snapshots(
    placement: &PlacementConfig,
    records: &[PipelineRecord],
) -> Vec<SourceSnapshot> {
    let mut reserved: BTreeMap<&str, u64> = BTreeMap::new();
    for r in records.iter().filter_map(|r| r.source_reservation.as_ref()) {
        *reserved.entry(r.source_cluster_id.as_str()).or_default() += u64::from(r.slot_demand);
    }
    placement
        .budgets
        .sources
        .iter()
        .map(|(id, budget)| SourceSnapshot {
            cluster_id: id.clone(),
            budget: *budget,
            reserved: u32::try_from(reserved.get(id.as_str()).copied().unwrap_or(0))
                .unwrap_or(u32::MAX),
            blocked: None,
        })
        .collect()
}

/// Unbound running intents, oldest queue position first.
pub fn placement_queue(records: &[PipelineRecord]) -> Vec<&PipelineRecord> {
    let mut queue: Vec<&PipelineRecord> = records
        .iter()
        .filter(|r| r.desired == DesiredState::Running && r.assignment.is_none() && !r.is_blocked())
        .collect();
    queue.sort_by(|a, b| queue_key(a).cmp(&queue_key(b)));
    queue
}

pub fn queue_key(r: &PipelineRecord) -> (u64, &str) {
    (r.queue.map_or(u64::MAX, |q| q.seq), r.id().as_str())
}

/// A rotating window over a long queue, so a blocked prefix cannot starve
/// feasible work beyond the scan limit. FIFO within the window.
fn window<'a>(
    queue: &[&'a PipelineRecord],
    cursor: &mut usize,
    limit: usize,
) -> Vec<&'a PipelineRecord> {
    if queue.len() <= limit {
        *cursor = 0;
        return queue.to_vec();
    }
    let start = *cursor % queue.len();
    *cursor = (start + limit) % queue.len();
    let mut picked: Vec<_> = (0..limit).map(|i| queue[(start + i) % queue.len()]).collect();
    picked.sort_by(|a, b| queue_key(a).cmp(&queue_key(b)));
    picked
}

fn summarize(rejections: &BTreeMap<String, Rejection>) -> String {
    if rejections.is_empty() {
        return "no worker is configured".into();
    }
    let mut parts: Vec<String> = rejections
        .iter()
        .take(8)
        .map(|(w, r)| match r {
            Rejection::Blocked { blocker } => match blocker {
                WorkerBlocker::InventoryInconsistent(m) => format!("{w}: inconsistent ({m})"),
                other => format!("{w}: {}", blocker_code(other)),
            },
            Rejection::MissingProfiles { profiles } => {
                format!("{w}: missing {}", profiles.join(", "))
            }
            Rejection::NoCapacity { reserved, limit } => {
                format!("{w}: {reserved} of {limit} execution units reserved")
            }
        })
        .collect();
    if rejections.len() > 8 {
        parts.push(format!("and {} more", rejections.len() - 8));
    }
    parts.join("; ")
}

pub fn blocker_code(b: &WorkerBlocker) -> &'static str {
    match b {
        WorkerBlocker::NotObserved => "not_observed",
        WorkerBlocker::Stale => "stale",
        WorkerBlocker::Unreachable => "unreachable",
        WorkerBlocker::Draining => "draining",
        WorkerBlocker::RecoveryRequired => "recovery_required",
        WorkerBlocker::IdentityConflict => "identity_conflict",
        WorkerBlocker::ProtocolIncompatible => "protocol_incompatible",
        WorkerBlocker::NotAuthorized => "not_authorized",
        WorkerBlocker::InventoryInconsistent(_) => "resource_accounting_inconsistent",
    }
}

fn no_fit_wait(no_fit: &NoFit, generation: u64) -> Wait {
    let (message, cluster, required, available) = match no_fit {
        NoFit::InvalidResourceDeclaration { message } => (message.clone(), None, None, None),
        NoFit::SourceBlocked { source_cluster_id, message } => {
            (message.clone(), Some(source_cluster_id.clone()), None, None)
        }
        NoFit::SourceBudgetExceeded { source_cluster_id, reserved, budget } => (
            format!(
                "cluster {source_cluster_id} has {reserved} slot units reserved, above its budget \
                 of {budget}; no new source reservations until it is raised"
            ),
            Some(source_cluster_id.clone()),
            None,
            Some(0),
        ),
        NoFit::WaitingForSourceBudget { source_cluster_id, required, available } => (
            format!(
                "cluster {source_cluster_id} has {available} free slot units; {required} required"
            ),
            Some(source_cluster_id.clone()),
            Some(*required),
            Some(*available),
        ),
        NoFit::NoEligibleWorker { rejections }
        | NoFit::IncompatibleProfiles { rejections }
        | NoFit::WaitingForCapacity { rejections } => (summarize(rejections), None, None, None),
    };
    let mut wait = Wait::new("placement", no_fit.code(), message, generation);
    wait.source_cluster_id = cluster;
    wait.required_slot_units = required;
    wait.available_slot_units = available;
    wait
}

pub fn rejection_wait(scope: &'static str, r: &AllocationRejection, generation: u64) -> Wait {
    let code = match r {
        AllocationRejection::Stale { .. } => "decision_stale",
        AllocationRejection::NotAuthorized => "worker_not_authorized",
        AllocationRejection::NotConfigured { .. } => "invalid_resource_declaration",
        AllocationRejection::NoWorkerCapacity { .. } => "waiting_for_capacity",
        AllocationRejection::NoSourceQuota { .. } => "waiting_for_source_budget",
        AllocationRejection::Maintenance => "worker_maintenance",
    };
    let mut wait = Wait::new(scope, code, r.to_string(), generation);
    if let AllocationRejection::NoSourceQuota { source_cluster_id, reserved, budget, required } = r
    {
        wait.source_cluster_id = Some(source_cluster_id.clone());
        wait.required_slot_units = Some(*required);
        wait.available_slot_units = Some(budget.saturating_sub(*reserved));
    }
    wait
}

/// Runs scheduling passes until cancelled. The configuration is adopted or
/// checked first; nothing is placed until that succeeded and matched.
pub async fn run<S: Catalog, W: WorkerApi>(
    controller: std::sync::Arc<Controller<S, W>>,
    cancel: CancellationToken,
) {
    let settings = controller.placement.scheduler.clone();
    let mut intents = controller.intents.subscribe();
    let mut cursor = 0usize;
    let mut failures: u32 = 0;
    let mut adopted = false;
    info!(
        interval_ms = settings.interval_ms,
        scan_limit = settings.scan_limit,
        max_placements = settings.max_placements_per_pass,
        policy = POLICY,
        "scheduler started"
    );
    loop {
        if cancel.is_cancelled() {
            break;
        }
        intents.borrow_and_update();
        let result = async {
            if !adopted {
                controller.adopt_config(false).await?;
                adopted = true;
            }
            if controller.config_blocked() {
                return Ok(0);
            }
            pass(&controller, &mut cursor).await
        }
        .await;
        let wait = match result {
            Ok(placed) => {
                failures = 0;
                if placed > 0 {
                    controller.wake();
                }
                settings.interval()
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                let delay = controller.settings.backoff(failures);
                warn!(error = %err, failures, retry_in_ms = delay.as_millis() as u64,
                    "scheduling pass skipped; nothing placed from stale state");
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
    info!("scheduler stopped");
}

/// One scheduling pass. Returns how many placements were committed.
pub async fn pass<S: Catalog, W: WorkerApi>(
    c: &Controller<S, W>,
    cursor: &mut usize,
) -> Result<usize, StoreError> {
    let started = std::time::Instant::now();
    let records = c.store.list().await?;
    let stale_after = c.settings.stale_after();
    let states: BTreeMap<String, WorkerState> =
        c.fleet.slots().map(|s| (s.id.clone(), s.state())).collect();
    let maintenance = c.maintenance_set().await?;
    let mut workers: Vec<WorkerSnapshot> = states
        .iter()
        .map(|(id, st)| {
            let mut snapshot = worker_account(&c.placement, id, st, &records, stale_after).snapshot;
            if maintenance.contains(id) && snapshot.blocker.is_none() {
                snapshot.blocker = Some(WorkerBlocker::Draining);
            }
            snapshot
        })
        .collect();
    let mut sources = source_snapshots(&c.placement, &records);
    let queue = placement_queue(&records);
    let queued: BTreeSet<&PipelineId> = queue.iter().map(|r| r.id()).collect();
    c.waits.retain(|id, w| w.scope != "placement" || queued.contains(id));
    let settings = &c.placement.scheduler;
    let window = window(&queue, cursor, settings.scan_limit);
    let mut placed = 0;
    for record in window {
        if placed >= settings.max_placements_per_pass {
            break;
        }
        let id = record.id();
        let generation = record.generation;
        if let Err(e) = c.profiles.spec_for(&record.definition) {
            c.waits.set(id, Wait::new("placement", "definition_unavailable", e, generation));
            continue;
        }
        if let Some((code, message)) = c.placement.resource_blocker(record) {
            c.waits.set(id, Wait::new("placement", code, message, generation));
            continue;
        }
        let resources = record.resources.as_ref().expect("checked by resource_blocker");
        let request = Request {
            pipeline_id: id.to_string(),
            source_profile: record.definition.source_profile.clone(),
            destination_profile: record.definition.destination_profile.clone(),
            state_profile: record.definition.state_profile.clone(),
            source_cluster_id: Some(resources.source_cluster_id.clone()),
            slot_demand: resources.slot_demand,
        };
        let choice = match ro_scheduler::place(&request, &workers, &sources) {
            Decision::NoFit(no_fit) => {
                debug!(pipeline_id = %id, generation, reason = no_fit.code(), "no fit");
                c.waits.set(id, no_fit_wait(&no_fit, generation));
                continue;
            }
            Decision::Place(choice) => choice,
        };
        let Some(info) = states.get(&choice.worker_id).and_then(|s| s.info.as_ref()) else {
            continue;
        };
        let assignment_id = c.new_assignment_id(id, &choice.worker_id);
        let decision = serde_json::json!({
            "policy": POLICY,
            "worker_id": choice.worker_id,
            "projected_utilization": format!("{}/{}", choice.projected.numerator,
                choice.projected.denominator),
            "eligible_candidates": choice.candidates,
            "incarnation": info.incarnation,
            "slot_demand": resources.slot_demand,
            "source_cluster_id": resources.source_cluster_id,
            "budget_revision": c.placement.budgets.revision,
            "decided_at": Utc::now(),
        });
        let placement = Placement {
            pipeline_id: id.clone(),
            expected_generation: generation,
            worker_id: choice.worker_id.clone(),
            assignment_id: assignment_id.clone(),
            incarnation: info.incarnation.clone(),
            reported_limit: u32::try_from(info.max_active_executions).unwrap_or(u32::MAX),
            decision,
            config_revision: c.placement.budgets.revision.clone(),
        };
        match c.store.place(&placement).await? {
            PlaceOutcome::Placed(_) => {
                placed += 1;
                c.waits.clear(id);
                if let Some(w) = workers.iter_mut().find(|w| w.id == choice.worker_id) {
                    w.reserved = w.reserved.saturating_add(1);
                }
                if let Some(s) =
                    sources.iter_mut().find(|s| s.cluster_id == resources.source_cluster_id)
                {
                    s.reserved = s.reserved.saturating_add(resources.slot_demand);
                }
                info!(pipeline_id = %id, generation, worker_id = %choice.worker_id,
                    incarnation = %info.incarnation, %assignment_id,
                    source_cluster_id = %resources.source_cluster_id,
                    slot_demand = resources.slot_demand,
                    projected = %format!("{}/{}", choice.projected.numerator, choice.projected.denominator),
                    "pipeline placed; binding, source quota and execution unit reserved");
            }
            PlaceOutcome::Rejected(rejection) => {
                info!(pipeline_id = %id, generation, worker_id = %choice.worker_id,
                    rejection = %rejection, "placement decision rejected by the store; re-evaluated next pass");
                c.waits.set(id, rejection_wait("placement", &rejection, generation));
            }
        }
    }
    debug!(
        queued = queue.len(),
        placed,
        elapsed_us = started.elapsed().as_micros() as u64,
        "scheduling pass"
    );
    Ok(placed)
}
