//! Shared coordination between controller replicas (Milestone 6): the
//! command outbox, shared worker observations, idempotent management
//! requests, the adopted configuration and replica diagnostics.

use std::{fmt, time::Duration};

use chrono::{DateTime, Utc};
use ro_common::PipelineId;
use serde::Serialize;
use serde_json::Value;

use crate::{
    Advance, Budgets, Created, DesiredState, HandoverRecord, HandoverRequest, IntentChange,
    PipelineDefinition, PipelineRecord, Recovery, Resources, WorkerRecord,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandKind {
    Apply,
    Retire,
}

impl CommandKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Apply => "apply",
            Self::Retire => "retire",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "apply" => Some(Self::Apply),
            "retire" => Some(Self::Retire),
            _ => None,
        }
    }
}

/// Delivery bookkeeping. Only the two superseded states are final; a
/// resolved command can be claimed again if a newer observation needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandState {
    /// Committed, never claimed: provably not sent.
    Ready,
    /// An attempt holds a claim; it may be sending right now.
    Claimed,
    /// An attempt finished (acknowledged or unknown); replayed only after a
    /// newer worker observation.
    AwaitingObservation,
    /// Superseded before any claim: provably never sent.
    SupersededUnsent,
    /// Superseded after a claim: it may still arrive.
    Superseded,
    /// Its effect was observed.
    Resolved,
}

impl CommandState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Claimed => "claimed",
            Self::AwaitingObservation => "awaiting_observation",
            Self::SupersededUnsent => "superseded_unsent",
            Self::Superseded => "superseded",
            Self::Resolved => "resolved",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "ready" => Self::Ready,
            "claimed" => Self::Claimed,
            "awaiting_observation" => Self::AwaitingObservation,
            "superseded_unsent" => Self::SupersededUnsent,
            "superseded" => Self::Superseded,
            "resolved" => Self::Resolved,
            _ => return None,
        })
    }

    pub fn is_final(self) -> bool {
        matches!(self, Self::SupersededUnsent | Self::Superseded)
    }

    pub fn is_pending(self) -> bool {
        matches!(self, Self::Ready | Self::Claimed | Self::AwaitingObservation)
    }
}

impl fmt::Display for CommandState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A logical command: one immutable request for one exact scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewCommand {
    pub command_id: String,
    pub kind: CommandKind,
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub assignment_generation: u64,
    pub worker_id: String,
    pub incarnation: String,
    /// Intent generation; 0 for a retirement.
    pub generation: u64,
    pub intent: Option<DesiredState>,
    pub handover_id: Option<String>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRecord {
    pub command_id: String,
    pub kind: CommandKind,
    pub pipeline_id: PipelineId,
    pub assignment_id: String,
    pub assignment_generation: u64,
    pub worker_id: String,
    pub incarnation: String,
    pub generation: u64,
    pub intent: Option<DesiredState>,
    pub handover_id: Option<String>,
    pub payload: Option<Vec<u8>>,
    pub state: CommandState,
    pub may_have_escaped: bool,
    pub attempt: u32,
    pub claimed_by: Option<String>,
    pub claim_expires_at: Option<DateTime<Utc>>,
    pub observed_sequence: u64,
    pub next_attempt_at: DateTime<Utc>,
    pub last_outcome: Option<String>,
    pub migrated: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Permission to send one attempt. Granted only while the command still
/// matches current authority; marks it possibly escaped in the same commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    pub command_id: String,
    /// Claiming controller incarnation.
    pub controller: String,
    pub ttl: Duration,
    /// Sequence of the worker observation this attempt is based on. A replay
    /// needs one newer than the previous attempt's.
    pub seen_sequence: u64,
    /// The request bytes, stored if the command has none yet (migrated).
    pub payload: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// Send exactly `payload` of this record, as attempt `attempt`.
    Claimed(CommandRecord),
    /// Another attempt is pending, or no newer observation yet.
    NotClaimable(CommandRecord),
    /// No longer authorized; now marked superseded.
    Superseded(CommandRecord),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptResult {
    pub command_id: String,
    pub attempt: u32,
    pub controller: String,
    /// e.g. `Accepted`, `StaleGeneration`, `unknown: no reply within 3s`.
    pub outcome: String,
    /// Earliest next attempt, from now (database time).
    pub retry_after: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CommandEvent {
    pub at: DateTime<Utc>,
    pub attempt: u32,
    pub controller: String,
    pub event: String,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct OutboxStats {
    pub ready: u64,
    pub claimed: u64,
    pub awaiting_observation: u64,
    pub expired_claims: u64,
    pub superseded_escaped: u64,
    pub oldest_pending_age_ms: Option<u64>,
}

/// One complete snapshot, as polled by one controller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationReport {
    pub worker_id: String,
    pub incarnation: String,
    pub sequence: u64,
    /// Time since the poll started; the snapshot is at most this old.
    pub sampled_ago: Duration,
    pub controller: String,
    pub info: Vec<u8>,
    pub inventory: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationOutcome {
    Accepted,
    /// An equal or newer snapshot of the same incarnation is stored.
    Stale {
        stored_sequence: u64,
    },
    /// Not the authorized incarnation (or the worker is blocked).
    NotAuthorized,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedObservation {
    pub worker_id: String,
    pub incarnation: String,
    pub sequence: u64,
    /// Database-relative age of the sample.
    pub age: Duration,
    pub sampled_at: DateTime<Utc>,
    pub observed_by: String,
    pub info: Vec<u8>,
    pub inventory: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControllerBoot {
    pub incarnation: String,
    pub replica_id: String,
    pub version: String,
    pub config_revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ControllerRecord {
    pub incarnation: String,
    pub replica_id: String,
    pub version: String,
    pub config_revision: String,
    pub started_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    /// Database-relative.
    pub last_seen_age_ms: u64,
    pub stopped_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigAdoption {
    pub budgets: Budgets,
    pub protocol_version: u32,
    pub controller: String,
    /// Replace a different stored configuration (an explicit operator step).
    pub replace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigOutcome {
    /// Stored now (first controller, or explicit replacement).
    Adopted,
    Matches,
    Mismatch {
        stored_revision: String,
        stored_protocol: u32,
    },
}

/// Idempotency key of one management request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestKey {
    /// Operation and resource, e.g. `POST /v1/pipelines/orders/start`.
    pub scope: String,
    pub key: String,
    /// Canonical request body.
    pub fingerprint: String,
    pub controller: String,
}

/// A management mutation that can be bound to a request key.
#[derive(Debug, Clone, PartialEq)]
pub enum Mutation {
    Create { definition: PipelineDefinition, resources: Option<Resources> },
    SetDesired { id: PipelineId, desired: DesiredState, expected_generation: Option<u64> },
    Retry { id: PipelineId, expected_generation: u64 },
    Assign { id: PipelineId, worker_id: String, assignment_id: String },
    Declare { id: PipelineId, resources: Resources },
    Recover(Recovery),
    RequestHandover(HandoverRequest),
    AdvanceHandover { id: String, revision: Option<u64>, step: Advance },
    Maintenance { worker_id: String, on: bool, reason: String },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Applied {
    Created(Created),
    Intent(IntentChange),
    Retried(PipelineRecord),
    Assigned(IntentChange),
    Declared(IntentChange),
    Recovered(WorkerRecord, bool),
    Handover(HandoverRecord, bool),
    Advanced(HandoverRecord),
    Maintenance(WorkerRecord, bool),
}

/// The committed response of an earlier request with the same key.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredResponse {
    pub status: u16,
    pub body: Value,
    pub controller: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Keyed {
    Applied(Box<Applied>),
    Replayed(StoredResponse),
}

pub(crate) fn backoff_ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}
