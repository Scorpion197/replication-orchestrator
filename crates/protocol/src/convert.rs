use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ro_common::{
    CleanupState, ErrorReport, EtlPipelineId, FailureKind, LifecycleState, PipelineDefinition,
    PipelineId, PipelineStatus, RunId, RunInfo, RuntimeOptions,
};

use crate::{
    ApplyOutcome, ApplyResult, Execution, Intent, IntentCommand, Inventory, PROTOCOL_VERSION,
    RetireCommand, RetireOutcome, RetireResult, Retirement, RetirementState, Watermark, WorkerInfo,
    WorkerProfiles, pb,
};

/// Why a message could not be decoded.
pub(crate) type Malformed = String;

pub(crate) fn ms(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

pub(crate) fn time(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(u64::try_from(ms).unwrap_or(0))
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

pub(crate) fn intent_to_pb(intent: Intent) -> pb::Intent {
    match intent {
        Intent::Running => pb::Intent::Running,
        Intent::Stopped => pb::Intent::Stopped,
    }
}

pub(crate) fn intent_from_pb(value: i32) -> Result<Intent, Malformed> {
    match pb::Intent::try_from(value) {
        Ok(pb::Intent::Running) => Ok(Intent::Running),
        Ok(pb::Intent::Stopped) => Ok(Intent::Stopped),
        _ => Err(format!("invalid intent {value}")),
    }
}

fn state_to_pb(state: LifecycleState) -> pb::LifecycleState {
    match state {
        LifecycleState::Pending => pb::LifecycleState::Pending,
        LifecycleState::Starting => pb::LifecycleState::Starting,
        LifecycleState::Running => pb::LifecycleState::Running,
        LifecycleState::Stopping => pb::LifecycleState::Stopping,
        LifecycleState::Stopped => pb::LifecycleState::Stopped,
        LifecycleState::Failed => pb::LifecycleState::Failed,
    }
}

fn state_from_pb(value: i32) -> Result<LifecycleState, Malformed> {
    Ok(match pb::LifecycleState::try_from(value) {
        Ok(pb::LifecycleState::Pending) => LifecycleState::Pending,
        Ok(pb::LifecycleState::Starting) => LifecycleState::Starting,
        Ok(pb::LifecycleState::Running) => LifecycleState::Running,
        Ok(pb::LifecycleState::Stopping) => LifecycleState::Stopping,
        Ok(pb::LifecycleState::Stopped) => LifecycleState::Stopped,
        Ok(pb::LifecycleState::Failed) => LifecycleState::Failed,
        _ => return Err(format!("invalid lifecycle state {value}")),
    })
}

fn outcome_to_pb(outcome: ApplyOutcome) -> pb::ApplyOutcome {
    match outcome {
        ApplyOutcome::Accepted => pb::ApplyOutcome::Accepted,
        ApplyOutcome::AlreadyApplied => pb::ApplyOutcome::AlreadyApplied,
        ApplyOutcome::CapacityUnavailable => pb::ApplyOutcome::CapacityUnavailable,
        ApplyOutcome::WaitingForStop => pb::ApplyOutcome::WaitingForStop,
        ApplyOutcome::StaleGeneration => pb::ApplyOutcome::StaleGeneration,
        ApplyOutcome::WrongTarget => pb::ApplyOutcome::WrongTarget,
        ApplyOutcome::Conflict => pb::ApplyOutcome::Conflict,
        ApplyOutcome::CleanupUnconfirmed => pb::ApplyOutcome::CleanupUnconfirmed,
        ApplyOutcome::Draining => pb::ApplyOutcome::Draining,
        ApplyOutcome::Invalid => pb::ApplyOutcome::Invalid,
        ApplyOutcome::AssignmentRetired => pb::ApplyOutcome::AssignmentRetired,
    }
}

fn outcome_from_pb(value: i32) -> Result<ApplyOutcome, Malformed> {
    Ok(match pb::ApplyOutcome::try_from(value) {
        Ok(pb::ApplyOutcome::Accepted) => ApplyOutcome::Accepted,
        Ok(pb::ApplyOutcome::AlreadyApplied) => ApplyOutcome::AlreadyApplied,
        Ok(pb::ApplyOutcome::CapacityUnavailable) => ApplyOutcome::CapacityUnavailable,
        Ok(pb::ApplyOutcome::WaitingForStop) => ApplyOutcome::WaitingForStop,
        Ok(pb::ApplyOutcome::StaleGeneration) => ApplyOutcome::StaleGeneration,
        Ok(pb::ApplyOutcome::WrongTarget) => ApplyOutcome::WrongTarget,
        Ok(pb::ApplyOutcome::Conflict) => ApplyOutcome::Conflict,
        Ok(pb::ApplyOutcome::CleanupUnconfirmed) => ApplyOutcome::CleanupUnconfirmed,
        Ok(pb::ApplyOutcome::Draining) => ApplyOutcome::Draining,
        Ok(pb::ApplyOutcome::Invalid) => ApplyOutcome::Invalid,
        Ok(pb::ApplyOutcome::AssignmentRetired) => ApplyOutcome::AssignmentRetired,
        _ => return Err(format!("invalid apply outcome {value}")),
    })
}

pub(crate) fn info_to_pb(info: &WorkerInfo) -> pb::DescribeWorkerResponse {
    pb::DescribeWorkerResponse {
        protocol_version: info.protocol_version,
        worker_id: info.worker_id.clone(),
        incarnation: info.incarnation.clone(),
        active_executions: count(info.active_executions),
        max_active_executions: count(info.max_active_executions),
        unconfirmed_tasks: count(info.unconfirmed_tasks),
        draining: info.draining,
        started_at_ms: ms(info.started_at),
        source_profiles: info.profiles.source.iter().cloned().collect(),
        destination_profiles: info.profiles.destination.iter().cloned().collect(),
        state_profiles: info.profiles.state.iter().cloned().collect(),
        features: info.features.iter().cloned().collect(),
        max_retired_assignments: count(info.max_retired_assignments),
    }
}

pub(crate) fn info_from_pb(m: pb::DescribeWorkerResponse) -> Result<WorkerInfo, Malformed> {
    if m.worker_id.is_empty() || m.incarnation.is_empty() {
        return Err("worker id and incarnation are required".into());
    }
    Ok(WorkerInfo {
        worker_id: m.worker_id,
        incarnation: m.incarnation,
        protocol_version: m.protocol_version,
        active_executions: m.active_executions as usize,
        max_active_executions: m.max_active_executions as usize,
        unconfirmed_tasks: m.unconfirmed_tasks as usize,
        draining: m.draining,
        started_at: time(m.started_at_ms),
        profiles: WorkerProfiles {
            source: m.source_profiles.into_iter().collect(),
            destination: m.destination_profiles.into_iter().collect(),
            state: m.state_profiles.into_iter().collect(),
        },
        features: m.features.into_iter().collect(),
        max_retired_assignments: m.max_retired_assignments as usize,
    })
}

fn watermark_to_pb(w: &Watermark) -> pb::Watermark {
    pb::Watermark {
        generation: w.generation,
        intent: intent_to_pb(w.intent).into(),
        admitted_run: w.admitted_run.map(|r| r.0),
    }
}

fn watermark_from_pb(w: Option<pb::Watermark>) -> Result<Watermark, Malformed> {
    let w = w.ok_or("watermark is required")?;
    Ok(Watermark {
        generation: w.generation,
        intent: intent_from_pb(w.intent)?,
        admitted_run: w.admitted_run.map(RunId),
    })
}

fn status_to_pb(s: &PipelineStatus) -> pb::PipelineStatus {
    pb::PipelineStatus {
        etl_pipeline_id: s.etl_pipeline_id.to_string(),
        state: state_to_pb(s.state).into(),
        run: s.run.as_ref().map(|r| pb::RunInfo {
            run_id: r.run_id.0,
            attempt: r.attempt,
            started_at_ms: ms(r.started_at),
            ready_at_ms: r.ready_at.map(ms),
            ended_at_ms: r.ended_at.map(ms),
            stop_requested: r.stop_requested,
            generation: r.generation,
        }),
        last_error: s.last_error.as_ref().map(|e| pb::ErrorReport {
            kind: e.kind.to_string(),
            message: e.message.clone(),
            run_id: e.run_id.0,
            at_ms: ms(e.at),
        }),
        cleanup_confirmed: s.cleanup == CleanupState::Confirmed,
        version: s.version,
        unresolved_effects: s.unresolved_effects.clone(),
    }
}

fn status_from_pb(id: &PipelineId, s: pb::PipelineStatus) -> Result<PipelineStatus, Malformed> {
    let last_error = match s.last_error {
        None => None,
        Some(e) => Some(ErrorReport {
            kind: FailureKind::parse(&e.kind)
                .ok_or_else(|| format!("unknown failure {}", e.kind))?,
            message: e.message,
            run_id: RunId(e.run_id),
            at: time(e.at_ms),
        }),
    };
    Ok(PipelineStatus {
        id: id.clone(),
        etl_pipeline_id: EtlPipelineId::new(s.etl_pipeline_id).map_err(|e| e.to_string())?,
        state: state_from_pb(s.state)?,
        run: s.run.map(|r| RunInfo {
            run_id: RunId(r.run_id),
            attempt: r.attempt,
            started_at: time(r.started_at_ms),
            ready_at: r.ready_at_ms.map(time),
            ended_at: r.ended_at_ms.map(time),
            stop_requested: r.stop_requested,
            generation: r.generation,
        }),
        last_error,
        cleanup: if s.cleanup_confirmed {
            CleanupState::Confirmed
        } else {
            CleanupState::Unconfirmed
        },
        unresolved_effects: s.unresolved_effects,
        version: s.version,
    })
}

pub(crate) fn execution_to_pb(e: &Execution) -> pb::Execution {
    pb::Execution {
        pipeline_id: e.pipeline_id.to_string(),
        assignment_id: e.assignment_id.clone(),
        watermark: Some(watermark_to_pb(&e.watermark)),
        status: e.status.as_ref().map(status_to_pb),
    }
}

pub(crate) fn execution_from_pb(e: pb::Execution) -> Result<Execution, Malformed> {
    let pipeline_id = PipelineId::new(e.pipeline_id).map_err(|e| e.to_string())?;
    let status = e.status.map(|s| status_from_pb(&pipeline_id, s)).transpose()?;
    Ok(Execution {
        watermark: watermark_from_pb(e.watermark)?,
        assignment_id: e.assignment_id,
        status,
        pipeline_id,
    })
}

pub(crate) fn inventory_to_pb(i: &Inventory) -> pb::ListExecutionsResponse {
    pb::ListExecutionsResponse {
        worker_id: i.worker_id.clone(),
        incarnation: i.incarnation.clone(),
        sequence: i.sequence,
        complete: true,
        executions: i.executions.iter().map(execution_to_pb).collect(),
        retirements: i.retirements.iter().map(retirement_to_pb).collect(),
    }
}

pub(crate) fn inventory_from_pb(m: pb::ListExecutionsResponse) -> Result<Inventory, Malformed> {
    if !m.complete {
        return Err("incomplete inventory".into());
    }
    Ok(Inventory {
        worker_id: m.worker_id,
        incarnation: m.incarnation,
        sequence: m.sequence,
        executions: m.executions.into_iter().map(execution_from_pb).collect::<Result<_, _>>()?,
        retirements: m.retirements.into_iter().map(retirement_from_pb).collect::<Result<_, _>>()?,
    })
}

fn definition_to_pb(d: &PipelineDefinition) -> pb::Definition {
    pb::Definition {
        etl_pipeline_id: d.etl_pipeline_id.to_string(),
        publication: d.publication.clone(),
        source_profile: d.source_profile.clone(),
        source_scope: d.source_scope.clone(),
        state_profile: d.state_profile.clone(),
        state_scope: d.state_scope.clone(),
        destination_profile: d.destination_profile.clone(),
        destination_scope: d.destination_scope.clone(),
        destination_namespace: d.destination_namespace.clone(),
        options_json: serde_json::to_string(&d.options).unwrap_or_else(|_| "{}".to_owned()),
    }
}

fn definition_from_pb(id: &PipelineId, d: pb::Definition) -> Result<PipelineDefinition, Malformed> {
    let options: RuntimeOptions = serde_json::from_str(&d.options_json)
        .map_err(|e| format!("invalid runtime options: {e}"))?;
    Ok(PipelineDefinition {
        id: id.clone(),
        etl_pipeline_id: EtlPipelineId::new(d.etl_pipeline_id).map_err(|e| e.to_string())?,
        publication: d.publication,
        source_profile: d.source_profile,
        source_scope: d.source_scope,
        state_profile: d.state_profile,
        state_scope: d.state_scope,
        destination_profile: d.destination_profile,
        destination_scope: d.destination_scope,
        destination_namespace: d.destination_namespace,
        options,
    })
}

pub(crate) fn command_to_pb(c: &IntentCommand) -> pb::ApplyIntentRequest {
    pb::ApplyIntentRequest {
        protocol_version: PROTOCOL_VERSION,
        pipeline_id: c.pipeline_id.to_string(),
        assignment_id: c.assignment_id.clone(),
        worker_id: c.worker_id.clone(),
        incarnation: c.incarnation.clone(),
        generation: c.generation,
        intent: intent_to_pb(c.intent).into(),
        command_id: c.command_id.clone(),
        definition: Some(definition_to_pb(&c.definition)),
        assignment_generation: c.assignment_generation,
    }
}

pub(crate) fn command_from_pb(m: pb::ApplyIntentRequest) -> Result<IntentCommand, Malformed> {
    let pipeline_id = PipelineId::new(m.pipeline_id).map_err(|e| e.to_string())?;
    for (field, value) in [
        ("assignment_id", &m.assignment_id),
        ("worker_id", &m.worker_id),
        ("incarnation", &m.incarnation),
        ("command_id", &m.command_id),
    ] {
        if value.is_empty() {
            return Err(format!("{field} is required"));
        }
    }
    if m.generation == 0 {
        return Err("generation must be at least 1".into());
    }
    let definition =
        definition_from_pb(&pipeline_id, m.definition.ok_or("definition is required")?)?;
    Ok(IntentCommand {
        pipeline_id,
        assignment_id: m.assignment_id,
        worker_id: m.worker_id,
        incarnation: m.incarnation,
        generation: m.generation,
        intent: intent_from_pb(m.intent)?,
        command_id: m.command_id,
        definition,
        assignment_generation: m.assignment_generation,
    })
}

pub(crate) fn result_to_pb(r: &ApplyResult) -> pb::ApplyIntentResponse {
    pb::ApplyIntentResponse {
        outcome: outcome_to_pb(r.outcome).into(),
        message: r.message.clone(),
        worker_id: r.worker_id.clone(),
        incarnation: r.incarnation.clone(),
        command_id: r.command_id.clone(),
        execution: r.execution.as_ref().map(execution_to_pb),
    }
}

pub(crate) fn result_from_pb(m: pb::ApplyIntentResponse) -> Result<ApplyResult, Malformed> {
    Ok(ApplyResult {
        outcome: outcome_from_pb(m.outcome)?,
        message: m.message,
        worker_id: m.worker_id,
        incarnation: m.incarnation,
        command_id: m.command_id,
        execution: m.execution.map(execution_from_pb).transpose()?,
    })
}

fn retirement_state_to_pb(state: RetirementState) -> pb::RetirementState {
    match state {
        RetirementState::Retiring => pb::RetirementState::Retiring,
        RetirementState::Retired => pb::RetirementState::Retired,
        RetirementState::Blocked => pb::RetirementState::Blocked,
    }
}

fn retirement_state_from_pb(value: i32) -> Result<RetirementState, Malformed> {
    Ok(match pb::RetirementState::try_from(value) {
        Ok(pb::RetirementState::Retiring) => RetirementState::Retiring,
        Ok(pb::RetirementState::Retired) => RetirementState::Retired,
        Ok(pb::RetirementState::Blocked) => RetirementState::Blocked,
        _ => return Err(format!("invalid retirement state {value}")),
    })
}

pub(crate) fn retirement_to_pb(r: &Retirement) -> pb::Retirement {
    pb::Retirement {
        pipeline_id: r.pipeline_id.to_string(),
        assignment_id: r.assignment_id.clone(),
        assignment_generation: r.assignment_generation,
        handover_id: r.handover_id.clone(),
        command_id: r.command_id.clone(),
        state: retirement_state_to_pb(r.state).into(),
        last_run: r.last_run.map(|run| run.0),
        cleanup_confirmed: r.cleanup_confirmed,
        unresolved_effects: r.unresolved_effects.clone(),
        detail: r.detail.clone(),
        recognized_at_ms: ms(r.recognized_at),
        completed_at_ms: r.completed_at.map(ms),
    }
}

pub(crate) fn retirement_from_pb(r: pb::Retirement) -> Result<Retirement, Malformed> {
    Ok(Retirement {
        pipeline_id: PipelineId::new(r.pipeline_id).map_err(|e| e.to_string())?,
        assignment_id: r.assignment_id,
        assignment_generation: r.assignment_generation,
        handover_id: r.handover_id,
        command_id: r.command_id,
        state: retirement_state_from_pb(r.state)?,
        last_run: r.last_run.map(RunId),
        cleanup_confirmed: r.cleanup_confirmed,
        unresolved_effects: r.unresolved_effects,
        detail: r.detail,
        recognized_at: time(r.recognized_at_ms),
        completed_at: r.completed_at_ms.map(time),
    })
}

pub(crate) fn retire_to_pb(c: &RetireCommand) -> pb::RetireAssignmentRequest {
    pb::RetireAssignmentRequest {
        protocol_version: PROTOCOL_VERSION,
        pipeline_id: c.pipeline_id.to_string(),
        assignment_id: c.assignment_id.clone(),
        assignment_generation: c.assignment_generation,
        worker_id: c.worker_id.clone(),
        incarnation: c.incarnation.clone(),
        handover_id: c.handover_id.clone(),
        command_id: c.command_id.clone(),
        definition: Some(definition_to_pb(&c.definition)),
    }
}

pub(crate) fn retire_from_pb(m: pb::RetireAssignmentRequest) -> Result<RetireCommand, Malformed> {
    let pipeline_id = PipelineId::new(m.pipeline_id).map_err(|e| e.to_string())?;
    for (field, value) in [
        ("assignment_id", &m.assignment_id),
        ("worker_id", &m.worker_id),
        ("incarnation", &m.incarnation),
        ("handover_id", &m.handover_id),
        ("command_id", &m.command_id),
    ] {
        if value.is_empty() {
            return Err(format!("{field} is required"));
        }
    }
    if m.assignment_generation == 0 {
        return Err("assignment_generation must be at least 1".into());
    }
    let definition =
        definition_from_pb(&pipeline_id, m.definition.ok_or("definition is required")?)?;
    Ok(RetireCommand {
        pipeline_id,
        assignment_id: m.assignment_id,
        assignment_generation: m.assignment_generation,
        worker_id: m.worker_id,
        incarnation: m.incarnation,
        handover_id: m.handover_id,
        command_id: m.command_id,
        definition,
    })
}

fn retire_outcome_to_pb(o: RetireOutcome) -> pb::RetireOutcome {
    match o {
        RetireOutcome::Recognized => pb::RetireOutcome::Recognized,
        RetireOutcome::WrongTarget => pb::RetireOutcome::WrongTarget,
        RetireOutcome::Conflict => pb::RetireOutcome::Conflict,
        RetireOutcome::HistoryFull => pb::RetireOutcome::HistoryFull,
    }
}

fn retire_outcome_from_pb(value: i32) -> Result<RetireOutcome, Malformed> {
    Ok(match pb::RetireOutcome::try_from(value) {
        Ok(pb::RetireOutcome::Recognized) => RetireOutcome::Recognized,
        Ok(pb::RetireOutcome::WrongTarget) => RetireOutcome::WrongTarget,
        Ok(pb::RetireOutcome::Conflict) => RetireOutcome::Conflict,
        Ok(pb::RetireOutcome::HistoryFull) => RetireOutcome::HistoryFull,
        _ => return Err(format!("invalid retire outcome {value}")),
    })
}

pub(crate) fn retire_result_to_pb(r: &RetireResult) -> pb::RetireAssignmentResponse {
    pb::RetireAssignmentResponse {
        outcome: retire_outcome_to_pb(r.outcome).into(),
        message: r.message.clone(),
        worker_id: r.worker_id.clone(),
        incarnation: r.incarnation.clone(),
        retirement: r.retirement.as_ref().map(retirement_to_pb),
    }
}

pub(crate) fn retire_result_from_pb(
    m: pb::RetireAssignmentResponse,
) -> Result<RetireResult, Malformed> {
    Ok(RetireResult {
        outcome: retire_outcome_from_pb(m.outcome)?,
        message: m.message,
        worker_id: m.worker_id,
        incarnation: m.incarnation,
        retirement: m.retirement.map(retirement_from_pb).transpose()?,
    })
}
