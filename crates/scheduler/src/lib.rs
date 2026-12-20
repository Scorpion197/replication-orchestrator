//! Placement policy. Pure: no I/O, no clocks, no randomness. The same inputs
//! always give the same decision, whatever their order.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

use serde::Serialize;

/// Identifies the policy in decision records.
pub const POLICY: &str = "spread-projected-utilization/v1";

/// Why a worker cannot take new work, independent of any pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "code", content = "detail", rename_all = "snake_case")]
pub enum WorkerBlocker {
    NotObserved,
    Stale,
    Unreachable,
    Draining,
    RecoveryRequired,
    IdentityConflict,
    ProtocolIncompatible,
    NotAuthorized,
    /// Live executions without a matching reservation.
    InventoryInconsistent(String),
}

/// A worker as the policy sees it: one snapshot, already summarized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSnapshot {
    pub id: String,
    pub blocker: Option<WorkerBlocker>,
    /// min(configured limit, freshly reported limit).
    pub effective_limit: u32,
    /// Durable execution reservations on this worker.
    pub reserved: u32,
    pub sources: BTreeSet<String>,
    pub destinations: BTreeSet<String>,
    pub states: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceSnapshot {
    pub cluster_id: String,
    pub budget: u32,
    pub reserved: u32,
    /// A discrepancy that stops new allocations until reviewed.
    pub blocked: Option<String>,
}

impl SourceSnapshot {
    pub fn available(&self) -> u32 {
        self.budget.saturating_sub(self.reserved)
    }

    pub fn over_budget(&self) -> bool {
        self.reserved > self.budget
    }
}

/// What an unbound pipeline needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub pipeline_id: String,
    pub source_profile: String,
    pub destination_profile: String,
    pub state_profile: String,
    /// `None`: no valid declaration.
    pub source_cluster_id: Option<String>,
    pub slot_demand: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum Rejection {
    Blocked { blocker: WorkerBlocker },
    MissingProfiles { profiles: Vec<String> },
    NoCapacity { reserved: u32, limit: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum NoFit {
    InvalidResourceDeclaration {
        message: String,
    },
    SourceBlocked {
        source_cluster_id: String,
        message: String,
    },
    /// Reservations already exceed a lowered budget.
    SourceBudgetExceeded {
        source_cluster_id: String,
        reserved: u32,
        budget: u32,
    },
    WaitingForSourceBudget {
        source_cluster_id: String,
        required: u32,
        available: u32,
    },
    NoEligibleWorker {
        rejections: BTreeMap<String, Rejection>,
    },
    IncompatibleProfiles {
        rejections: BTreeMap<String, Rejection>,
    },
    WaitingForCapacity {
        rejections: BTreeMap<String, Rejection>,
    },
}

impl NoFit {
    /// Stable machine-readable reason.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidResourceDeclaration { .. } => "invalid_resource_declaration",
            Self::SourceBlocked { .. } => "source_blocked",
            Self::SourceBudgetExceeded { .. } => "source_budget_exceeded",
            Self::WaitingForSourceBudget { .. } => "waiting_for_source_budget",
            Self::NoEligibleWorker { .. } => "no_eligible_worker",
            Self::IncompatibleProfiles { .. } => "incompatible_profiles",
            Self::WaitingForCapacity { .. } => "waiting_for_capacity",
        }
    }
}

/// Projected utilization `(reserved + 1) / limit`, compared exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Utilization {
    pub numerator: u32,
    pub denominator: u32,
}

impl Ord for Utilization {
    fn cmp(&self, other: &Self) -> Ordering {
        let a = u64::from(self.numerator) * u64::from(other.denominator);
        let b = u64::from(other.numerator) * u64::from(self.denominator);
        a.cmp(&b)
    }
}

impl PartialOrd for Utilization {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Choice {
    pub worker_id: String,
    pub projected: Utilization,
    pub candidates: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Place(Choice),
    NoFit(NoFit),
}

/// Checks the source constraint once; a different worker cannot fix it.
pub fn check_source(request: &Request, sources: &[SourceSnapshot]) -> Result<(), NoFit> {
    let Some(cluster) = &request.source_cluster_id else {
        return Err(NoFit::InvalidResourceDeclaration {
            message: "no source cluster or slot demand declared".into(),
        });
    };
    if request.slot_demand == 0 {
        return Err(NoFit::InvalidResourceDeclaration {
            message: "slot demand must be positive".into(),
        });
    }
    let Some(source) = sources.iter().find(|s| &s.cluster_id == cluster) else {
        return Err(NoFit::InvalidResourceDeclaration {
            message: format!("source cluster {cluster} has no configured budget"),
        });
    };
    if let Some(message) = &source.blocked {
        return Err(NoFit::SourceBlocked {
            source_cluster_id: cluster.clone(),
            message: message.clone(),
        });
    }
    if source.over_budget() {
        return Err(NoFit::SourceBudgetExceeded {
            source_cluster_id: cluster.clone(),
            reserved: source.reserved,
            budget: source.budget,
        });
    }
    if request.slot_demand > source.available() {
        return Err(NoFit::WaitingForSourceBudget {
            source_cluster_id: cluster.clone(),
            required: request.slot_demand,
            available: source.available(),
        });
    }
    Ok(())
}

/// Why `worker` cannot take `request`, if it cannot.
pub fn reject(request: &Request, worker: &WorkerSnapshot) -> Option<Rejection> {
    if let Some(blocker) = &worker.blocker {
        return Some(Rejection::Blocked { blocker: blocker.clone() });
    }
    let mut missing = Vec::new();
    if !worker.sources.contains(&request.source_profile) {
        missing.push(format!("source:{}", request.source_profile));
    }
    if !worker.destinations.contains(&request.destination_profile) {
        missing.push(format!("destination:{}", request.destination_profile));
    }
    if !worker.states.contains(&request.state_profile) {
        missing.push(format!("state:{}", request.state_profile));
    }
    if !missing.is_empty() {
        return Some(Rejection::MissingProfiles { profiles: missing });
    }
    if worker.effective_limit == 0 || worker.reserved >= worker.effective_limit {
        return Some(Rejection::NoCapacity {
            reserved: worker.reserved,
            limit: worker.effective_limit,
        });
    }
    None
}

/// Chooses a worker for one unbound pipeline.
pub fn place(
    request: &Request,
    workers: &[WorkerSnapshot],
    sources: &[SourceSnapshot],
) -> Decision {
    if let Err(no_fit) = check_source(request, sources) {
        return Decision::NoFit(no_fit);
    }
    let mut rejections = BTreeMap::new();
    let mut best: Option<(&WorkerSnapshot, Utilization)> = None;
    let mut candidates = 0;
    for worker in workers {
        if let Some(rejection) = reject(request, worker) {
            rejections.insert(worker.id.clone(), rejection);
            continue;
        }
        candidates += 1;
        let projected = Utilization {
            numerator: worker.reserved.saturating_add(1),
            denominator: worker.effective_limit,
        };
        let better = match &best {
            None => true,
            Some((current, score)) => {
                (projected, worker.id.as_str()) < (*score, current.id.as_str())
            }
        };
        if better {
            best = Some((worker, projected));
        }
    }
    if let Some((worker, projected)) = best {
        return Decision::Place(Choice { worker_id: worker.id.clone(), projected, candidates });
    }
    let healthy = |r: &Rejection| !matches!(r, Rejection::Blocked { .. });
    let no_fit = if rejections.is_empty() || !rejections.values().any(healthy) {
        NoFit::NoEligibleWorker { rejections }
    } else if rejections.values().any(|r| matches!(r, Rejection::NoCapacity { .. })) {
        NoFit::WaitingForCapacity { rejections }
    } else {
        NoFit::IncompatibleProfiles { rejections }
    };
    Decision::NoFit(no_fit)
}

/// Worker usage from durable reservations and a fresh inventory. A reserved
/// pipeline that is also running counts once; an active execution without a
/// reservation makes the worker inconsistent rather than "probably fine".
pub fn accounting(
    reserved: &BTreeSet<String>,
    active: &BTreeSet<String>,
) -> (u32, Option<WorkerBlocker>) {
    let untracked: Vec<&str> = active.difference(reserved).map(String::as_str).collect();
    let count = u32::try_from(reserved.len()).unwrap_or(u32::MAX);
    if untracked.is_empty() {
        (count, None)
    } else {
        let list = untracked.join(", ");
        (count, Some(WorkerBlocker::InventoryInconsistent(format!("untracked executions: {list}"))))
    }
}

/// Effective limit for new reservations: the smaller of the configured and the
/// freshly reported limit.
pub fn effective_limit(configured: u32, reported: Option<u32>) -> u32 {
    reported.map_or(0, |r| configured.min(r))
}

/// Plans a whole queue in order, charging each placement against the
/// snapshot so later requests see it. FIFO with skip: an infeasible request
/// never blocks a later feasible one.
pub fn plan(
    queue: &[Request],
    workers: &mut [WorkerSnapshot],
    sources: &mut [SourceSnapshot],
) -> Vec<Decision> {
    queue
        .iter()
        .map(|request| {
            let decision = place(request, workers, sources);
            if let Decision::Place(choice) = &decision {
                if let Some(w) = workers.iter_mut().find(|w| w.id == choice.worker_id) {
                    w.reserved += 1;
                }
                let cluster = request.source_cluster_id.as_deref();
                if let Some(s) = sources.iter_mut().find(|s| Some(s.cluster_id.as_str()) == cluster)
                {
                    s.reserved += request.slot_demand;
                }
            }
            decision
        })
        .collect()
}

#[cfg(test)]
mod tests;
