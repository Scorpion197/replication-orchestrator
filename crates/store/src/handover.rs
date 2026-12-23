//! Handover workflow records and the phase rules both stores enforce.

use std::fmt;

use chrono::{DateTime, Utc};
use ro_common::PipelineId;
use serde::{Deserialize, Serialize};

use crate::AllocationRejection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoverMode {
    /// The origin is reachable and retires the assignment itself.
    Planned,
    /// The origin process is gone; an operator supplies the evidence.
    Recovery,
}

impl HandoverMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Recovery => "recovery",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "planned" => Some(Self::Planned),
            "recovery" => Some(Self::Recovery),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoverPhase {
    WaitingForTarget,
    TargetReserved,
    /// Retirement may have been sent: forward only from here.
    RetiringOrigin,
    /// Origin frozen; waiting for operator evidence.
    AwaitingEvidence,
    OriginSafe,
    CutoverCommitted,
    Completed,
    Cancelled,
}

impl HandoverPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WaitingForTarget => "waiting_for_target",
            Self::TargetReserved => "target_reserved",
            Self::RetiringOrigin => "retiring_origin",
            Self::AwaitingEvidence => "awaiting_evidence",
            Self::OriginSafe => "origin_safe",
            Self::CutoverCommitted => "cutover_committed",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "waiting_for_target" => Self::WaitingForTarget,
            "target_reserved" => Self::TargetReserved,
            "retiring_origin" => Self::RetiringOrigin,
            "awaiting_evidence" => Self::AwaitingEvidence,
            "origin_safe" => Self::OriginSafe,
            "cutover_committed" => Self::CutoverCommitted,
            "completed" => Self::Completed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }

    /// No retirement can have escaped yet.
    pub fn cancellable(self) -> bool {
        matches!(self, Self::WaitingForTarget | Self::TargetReserved)
    }
}

impl fmt::Display for HandoverPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The assignment a handover moves away from, as it was when requested.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HandoverOrigin {
    pub worker_id: String,
    pub assignment_id: String,
    pub assignment_generation: u64,
    pub incarnation: String,
}

/// One non-executing unit of target capacity. Never authorizes a start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TargetHold {
    pub worker_id: String,
    pub incarnation: String,
    pub reserved_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HandoverRecord {
    pub id: String,
    pub pipeline_id: PipelineId,
    pub request_id: String,
    /// Canonical request payload, compared on replay.
    pub request: serde_json::Value,
    pub mode: HandoverMode,
    pub phase: HandoverPhase,
    /// Bumped by every phase change; conditional writes compare it.
    pub revision: u64,
    pub reason: String,
    pub origin: HandoverOrigin,
    /// `None` means automatic target selection.
    pub requested_target: Option<String>,
    pub target_worker_id: Option<String>,
    pub target_incarnation: Option<String>,
    pub hold: Option<TargetHold>,
    pub retire_command_id: Option<String>,
    pub retire_dispatched_at: Option<DateTime<Utc>>,
    pub evidence: Option<serde_json::Value>,
    pub evidence_at: Option<DateTime<Utc>>,
    pub new_assignment_id: Option<String>,
    pub new_assignment_generation: Option<u64>,
    pub blocker: Option<String>,
    pub blocker_message: Option<String>,
    pub cutover_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// What a pipeline record carries about its active handover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveHandover {
    pub id: String,
    pub phase: HandoverPhase,
    pub hold: Option<TargetHold>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HandoverRequest {
    pub handover_id: String,
    pub pipeline_id: PipelineId,
    pub request_id: String,
    pub request: serde_json::Value,
    pub mode: HandoverMode,
    pub reason: String,
    pub expected_assignment_id: String,
    pub expected_assignment_generation: u64,
    pub target: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetReservation {
    pub handover_id: String,
    pub revision: u64,
    pub worker_id: String,
    pub incarnation: String,
    pub reported_limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cutover {
    pub handover_id: String,
    pub revision: u64,
    pub new_assignment_id: String,
    /// The target incarnation the controller observes now.
    pub target_incarnation: String,
}

/// Phase changes that touch no assignment.
#[derive(Debug, Clone, PartialEq)]
pub enum Advance {
    /// target_reserved -> retiring_origin; freezes dispatch to the origin.
    BeginRetirement { command_id: String },
    /// target_reserved -> awaiting_evidence (recovery); freezes the origin.
    FreezeOrigin,
    /// retiring_origin | awaiting_evidence -> origin_safe.
    AcceptEvidence { evidence: serde_json::Value },
    /// cutover_committed -> completed.
    Complete,
    /// waiting_for_target | target_reserved -> cancelled; drops the hold.
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoverEvent {
    pub at: DateTime<Utc>,
    pub phase: HandoverPhase,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HistoricalAssignment {
    pub assignment_id: String,
    pub generation: u64,
    pub worker_id: String,
    pub origin: String,
    pub assigned_at: DateTime<Utc>,
    pub retired_at: DateTime<Utc>,
    pub handover_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum HandoverRejection {
    /// The binding, revision or authorization changed since it was read.
    Stale {
        message: String,
    },
    NotBound,
    /// Another handover is active for this pipeline.
    ActiveHandover {
        handover_id: String,
    },
    /// The request id was used with a different payload.
    RequestConflict {
        handover_id: String,
    },
    /// The current generation is blocked by a terminal failure.
    TerminalFailure,
    /// Not allowed in this phase.
    Phase {
        phase: HandoverPhase,
        message: String,
    },
    Allocation(AllocationRejection),
}

impl fmt::Display for HandoverRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale { message } => f.write_str(message),
            Self::NotBound => f.write_str("the pipeline is not bound to a worker"),
            Self::ActiveHandover { handover_id } => {
                write!(f, "handover {handover_id} is already active for this pipeline")
            }
            Self::RequestConflict { handover_id } => write!(
                f,
                "request id already used by handover {handover_id} with a different payload"
            ),
            Self::TerminalFailure => f.write_str(
                "the current generation is blocked by a terminal failure; retry or stop it first",
            ),
            Self::Phase { phase, message } => write!(f, "handover is {phase}: {message}"),
            Self::Allocation(r) => r.fmt(f),
        }
    }
}

/// Store state a transition depends on, read under the transaction's locks.
#[derive(Debug, Clone, Default)]
pub(crate) struct Context {
    pub current_assignment: Option<String>,
    pub origin_authorized: Option<String>,
}

/// Applies a transition, or explains why it is not allowed. `Ok(None)` is an
/// idempotent replay (already cancelled).
pub(crate) fn advance(
    h: &HandoverRecord,
    revision: Option<u64>,
    step: &Advance,
    ctx: &Context,
    now: DateTime<Utc>,
) -> Result<Option<HandoverRecord>, HandoverRejection> {
    use HandoverPhase as P;
    let phase_error =
        |message: &str| HandoverRejection::Phase { phase: h.phase, message: message.into() };
    if matches!(step, Advance::Cancel) && h.phase == P::Cancelled {
        return Ok(None);
    }
    if let Some(r) = revision
        && r != h.revision
    {
        return Err(HandoverRejection::Stale {
            message: format!("handover revision {r} is stale; current revision is {}", h.revision),
        });
    }
    let mut next = h.clone();
    match step {
        Advance::BeginRetirement { command_id } => {
            if h.phase != P::TargetReserved || h.mode != HandoverMode::Planned {
                return Err(phase_error("retirement starts only from target_reserved (planned)"));
            }
            if ctx.current_assignment.as_deref() != Some(h.origin.assignment_id.as_str()) {
                return Err(HandoverRejection::Stale {
                    message: "the origin assignment changed".into(),
                });
            }
            if ctx.origin_authorized.as_deref() != Some(h.origin.incarnation.as_str()) {
                return Err(HandoverRejection::Stale {
                    message: "the origin incarnation changed; submit recovery evidence instead"
                        .into(),
                });
            }
            next.phase = P::RetiringOrigin;
            next.retire_command_id = Some(command_id.clone());
            next.retire_dispatched_at = Some(now);
        }
        Advance::FreezeOrigin => {
            if h.phase != P::TargetReserved || h.mode != HandoverMode::Recovery {
                return Err(phase_error(
                    "the origin is frozen only from target_reserved (recovery)",
                ));
            }
            if ctx.current_assignment.as_deref() != Some(h.origin.assignment_id.as_str()) {
                return Err(HandoverRejection::Stale {
                    message: "the origin assignment changed".into(),
                });
            }
            next.phase = P::AwaitingEvidence;
        }
        Advance::AcceptEvidence { evidence } => {
            if !matches!(h.phase, P::RetiringOrigin | P::AwaitingEvidence) {
                return Err(phase_error(
                    "evidence is accepted only while retiring or awaiting evidence",
                ));
            }
            next.phase = P::OriginSafe;
            next.evidence = Some(evidence.clone());
            next.evidence_at = Some(now);
        }
        Advance::Complete => {
            if h.phase != P::CutoverCommitted {
                return Err(phase_error("only a committed cutover can complete"));
            }
            next.phase = P::Completed;
            next.finished_at = Some(now);
        }
        Advance::Cancel => {
            if !h.phase.cancellable() {
                return Err(phase_error(
                    "retirement may already have been sent; the handover can only move forward",
                ));
            }
            next.phase = P::Cancelled;
            next.hold = None;
            next.finished_at = Some(now);
        }
    }
    next.revision += 1;
    next.updated_at = now;
    next.blocker = None;
    next.blocker_message = None;
    Ok(Some(next))
}

pub(crate) fn event_message(step: &Advance) -> &'static str {
    match step {
        Advance::BeginRetirement { .. } => "retirement dispatch recorded; origin dispatch frozen",
        Advance::FreezeOrigin => "origin frozen for assisted recovery; waiting for evidence",
        Advance::AcceptEvidence { .. } => "origin safety evidence accepted",
        Advance::Complete => "handover completed",
        Advance::Cancel => "handover cancelled; target hold released",
    }
}
