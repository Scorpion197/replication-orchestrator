//! Management mutations, each run inside one caller-owned transaction so an
//! idempotency record can commit with it. The outer `Result` is a database
//! error (the transaction is retried or fails); the inner one is the domain
//! outcome (`Err` rolls back).

use ro_common::PipelineId;
use sqlx::{Row, types::Json};

use super::{
    COLUMNS, JOIN, Tx, WORKER_COLUMNS, assign_outcome, declare_outcome, decode, decode_worker,
    event, fetch_handover, fetch_in, generation, handover_by_request, in_maintenance,
    lock_handover, lock_pipeline, recovery_outcome, retry_rejection, source_budget, source_fits,
    sql_generation, sql_units, write_handover,
};
use crate::{
    Advance, AllocationRejection, Applied, AssignRejection, Created, DesiredState, HandoverPhase,
    HandoverRecord, HandoverRejection, HandoverRequest, IdentityConflict, IntentChange, Mutation,
    PipelineDefinition, PipelineRecord, Recovery, Resources, StoreError, WorkerRecord, handover,
};

type Outcome<T> = Result<Result<T, StoreError>, sqlx::Error>;

/// Returns the domain error from the enclosing function.
macro_rules! domain {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(err) => return Ok(Err(err)),
        }
    };
}

pub(super) async fn apply_in(tx: &mut Tx<'_>, m: &Mutation) -> Outcome<Applied> {
    Ok(match m {
        Mutation::Create { definition, resources } => {
            create_in(tx, definition, resources.as_ref()).await?.map(Applied::Created)
        }
        Mutation::SetDesired { id, desired, expected_generation } => {
            set_desired_in(tx, id, *desired, *expected_generation).await?.map(Applied::Intent)
        }
        Mutation::Retry { id, expected_generation } => {
            retry_in(tx, id, *expected_generation).await?.map(Applied::Retried)
        }
        Mutation::Assign { id, worker_id, assignment_id } => {
            assign_in(tx, id, worker_id, assignment_id).await?.map(Applied::Assigned)
        }
        Mutation::Declare { id, resources } => {
            declare_in(tx, id, resources).await?.map(Applied::Declared)
        }
        Mutation::Recover(r) => recover_in(tx, r).await?.map(|(w, c)| Applied::Recovered(w, c)),
        Mutation::RequestHandover(r) => {
            request_handover_in(tx, r).await?.map(|(h, c)| Applied::Handover(h, c))
        }
        Mutation::AdvanceHandover { id, revision, step } => {
            advance_in(tx, id, *revision, step).await?.map(Applied::Advanced)
        }
        Mutation::Maintenance { worker_id, on, reason } => {
            maintenance_in(tx, worker_id, *on, reason)
                .await?
                .map(|(w, c)| Applied::Maintenance(w, c))
        }
    })
}

async fn get_in(tx: &mut Tx<'_>, id: &PipelineId) -> Outcome<PipelineRecord> {
    Ok(match fetch_in(tx, id.as_str()).await? {
        Some(row) => decode(&row),
        None => Err(StoreError::NotFound(id.clone())),
    })
}

async fn create_in(
    tx: &mut Tx<'_>,
    d: &PipelineDefinition,
    r: Option<&Resources>,
) -> Outcome<Created> {
    if let Some(row) = fetch_in(tx, d.id.as_str()).await? {
        let existing = domain!(decode(&row));
        return Ok(if existing.definition == *d && existing.resources.as_ref() == r {
            Ok(Created::Existing(existing))
        } else {
            Err(StoreError::Conflict(IdentityConflict::Id))
        });
    }
    let sql = format!(
        "WITH p AS (INSERT INTO pipelines (id, etl_pipeline_id, publication, source_profile, \
         source_scope, state_profile, state_scope, destination_profile, destination_scope, \
         destination_namespace, options, source_cluster_id, slot_demand, slot_demand_basis) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING *) \
         SELECT {COLUMNS} FROM p {JOIN}"
    );
    // A unique violation aborts the transaction; the caller retries it once,
    // and the retry finds the winner above.
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(d.id.as_str())
        .bind(d.etl_pipeline_id.as_str())
        .bind(&d.publication)
        .bind(&d.source_profile)
        .bind(&d.source_scope)
        .bind(&d.state_profile)
        .bind(&d.state_scope)
        .bind(&d.destination_profile)
        .bind(&d.destination_scope)
        .bind(&d.destination_namespace)
        .bind(Json(&d.options))
        .bind(r.map(|r| r.source_cluster_id.clone()))
        .bind(r.map(|r| sql_units(r.slot_demand)))
        .bind(r.map(|r| r.basis.clone()))
        .fetch_one(&mut **tx)
        .await?;
    Ok(decode(&row).map(Created::New))
}

async fn set_desired_in(
    tx: &mut Tx<'_>,
    id: &PipelineId,
    desired: DesiredState,
    expected: Option<u64>,
) -> Outcome<IntentChange> {
    let Some(locked) = lock_pipeline(tx, id.as_str()).await? else {
        return Ok(Err(StoreError::NotFound(id.clone())));
    };
    let current = domain!(generation(locked.try_get("generation")?));
    if let Some(expected) = expected
        && expected != current
    {
        return Ok(Err(StoreError::StaleIntent { expected, current }));
    }
    let sql = format!(
        "WITH p AS (UPDATE pipelines SET desired_state = $2, generation = generation + 1, \
         updated_at = now(), \
         queue_seq = CASE WHEN $2 = 'running' THEN nextval('pipeline_queue_seq') ELSE queue_seq END, \
         queued_at = CASE WHEN $2 = 'running' THEN now() ELSE queued_at END \
         WHERE id = $1 AND desired_state <> $2 RETURNING *) \
         SELECT {COLUMNS} FROM p {JOIN}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id.as_str())
        .bind(desired.as_str())
        .fetch_optional(&mut **tx)
        .await?;
    Ok(match row {
        Some(row) => decode(&row).map(|record| IntentChange { record, changed: true }),
        None => get_in(tx, id).await?.map(|record| IntentChange { record, changed: false }),
    })
}

async fn retry_in(tx: &mut Tx<'_>, id: &PipelineId, expected: u64) -> Outcome<PipelineRecord> {
    let sql = format!(
        "WITH p AS (UPDATE pipelines SET generation = generation + 1, updated_at = now(), \
         queue_seq = nextval('pipeline_queue_seq'), queued_at = now() \
         WHERE id = $1 AND generation = $2 AND desired_state = 'running' \
         AND failure_generation = $2 RETURNING *) SELECT {COLUMNS} FROM p {JOIN}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id.as_str())
        .bind(sql_generation(expected))
        .fetch_optional(&mut **tx)
        .await?;
    if let Some(row) = row {
        return Ok(decode(&row));
    }
    let current = domain!(get_in(tx, id).await?);
    Ok(Err(StoreError::RetryRejected(retry_rejection(&current, expected))))
}

async fn assign_in(
    tx: &mut Tx<'_>,
    id: &PipelineId,
    worker_id: &str,
    assignment_id: &str,
) -> Outcome<IntentChange> {
    // Cluster first, to keep the lock order source -> worker -> pipeline.
    let cluster: Option<Option<String>> =
        sqlx::query_scalar("SELECT source_cluster_id FROM pipelines WHERE id = $1")
            .bind(id.as_str())
            .fetch_optional(&mut **tx)
            .await?;
    let budget = match cluster.flatten() {
        Some(c) => Some((c.clone(), source_budget(tx, &c).await?)),
        None => None,
    };
    let Some(row) = lock_pipeline(tx, id.as_str()).await? else {
        return Ok(Err(StoreError::NotFound(id.clone())));
    };
    let bound: Option<String> = row.try_get("worker_id")?;
    let desired: String = row.try_get("desired_state")?;
    let demand: Option<i32> = row.try_get("slot_demand")?;
    if bound.is_some() || desired != "stopped" {
        let current = domain!(get_in(tx, id).await?);
        return Ok(assign_outcome(current, worker_id));
    }
    let reject = |r| Ok(Err(StoreError::AssignRejected(r)));
    let (Some((cluster, budget)), Some(demand)) = (budget, demand) else {
        return reject(AssignRejection::MissingResources);
    };
    if let Err(r) = source_fits(&cluster, budget, demand) {
        return reject(AssignRejection::Allocation(r));
    }
    if in_maintenance(tx, worker_id).await? {
        return reject(AssignRejection::Allocation(AllocationRejection::Maintenance));
    }
    sqlx::query(
        "UPDATE pipelines SET worker_id = $2, assignment_id = $3, assigned_at = now(), \
         assignment_origin = 'manual', assignment_generation = 1 WHERE id = $1",
    )
    .bind(id.as_str())
    .bind(worker_id)
    .bind(assignment_id)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO source_reservations (pipeline_id, source_cluster_id, slot_demand) \
         VALUES ($1, $2, $3)",
    )
    .bind(id.as_str())
    .bind(&cluster)
    .bind(demand)
    .execute(&mut **tx)
    .await?;
    Ok(get_in(tx, id).await?.map(|record| IntentChange { record, changed: true }))
}

async fn declare_in(
    tx: &mut Tx<'_>,
    id: &PipelineId,
    resources: &Resources,
) -> Outcome<IntentChange> {
    let updated = sqlx::query(
        "UPDATE pipelines SET source_cluster_id = $2, slot_demand = $3, \
         slot_demand_basis = $4 WHERE id = $1 AND source_cluster_id IS NULL",
    )
    .bind(id.as_str())
    .bind(&resources.source_cluster_id)
    .bind(sql_units(resources.slot_demand))
    .bind(&resources.basis)
    .execute(&mut **tx)
    .await?
    .rows_affected()
        == 1;
    if updated {
        sqlx::query(
            "INSERT INTO source_reservations (pipeline_id, source_cluster_id, slot_demand) \
             SELECT id, source_cluster_id, slot_demand FROM pipelines \
             WHERE id = $1 AND worker_id IS NOT NULL ON CONFLICT DO NOTHING",
        )
        .bind(id.as_str())
        .execute(&mut **tx)
        .await?;
    }
    let record = domain!(get_in(tx, id).await?);
    Ok(declare_outcome(record, resources, updated))
}

async fn worker_in(tx: &mut Tx<'_>, id: &str) -> Outcome<Option<WorkerRecord>> {
    let sql = format!("SELECT {WORKER_COLUMNS} FROM workers WHERE id = $1");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id).fetch_optional(&mut **tx).await?;
    Ok(row.as_ref().map(decode_worker).transpose())
}

async fn recover_in(tx: &mut Tx<'_>, r: &Recovery) -> Outcome<(WorkerRecord, bool)> {
    // Also clears the sticky blocker: this is the explicit identity resolution.
    let sql = format!(
        "UPDATE workers SET authorized_incarnation = $3, previous_incarnation = $2, \
         recovery_reason = $4, recovered_at = now(), authorized_at = now(), \
         blocked_incarnation = NULL, blocked_at = NULL, blocked_by = NULL \
         WHERE id = $1 AND authorized_incarnation = $2 RETURNING {WORKER_COLUMNS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&r.worker_id)
        .bind(&r.expected_incarnation)
        .bind(&r.replacement_incarnation)
        .bind(&r.reason)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(row) = row else {
        let current = domain!(worker_in(tx, &r.worker_id).await?);
        return Ok(recovery_outcome(current, r));
    };
    // The old process is verified gone: its units carry over, one per
    // binding, never alongside a second one. Holds are revalidated too.
    for table in ["execution_reservations", "target_holds"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET incarnation = $2 WHERE worker_id = $1"
        )))
        .bind(&r.worker_id)
        .bind(&r.replacement_incarnation)
        .execute(&mut **tx)
        .await?;
    }
    Ok(decode_worker(&row).map(|w| (w, true)))
}

async fn request_handover_in(
    tx: &mut Tx<'_>,
    r: &HandoverRequest,
) -> Outcome<(HandoverRecord, bool)> {
    let id = r.pipeline_id.as_str();
    let reject = |r| Ok(Err(StoreError::HandoverRejected(r)));
    let Some(row) = lock_pipeline(tx, id).await? else {
        return Ok(Err(StoreError::NotFound(r.pipeline_id.clone())));
    };
    if let Some(existing) = handover_by_request(tx, &r.request_id).await? {
        return if existing.request == r.request && existing.pipeline_id == r.pipeline_id {
            Ok(Ok((existing, false)))
        } else {
            reject(HandoverRejection::RequestConflict { handover_id: existing.id })
        };
    }
    let worker: Option<String> = row.try_get("worker_id")?;
    let assignment: Option<String> = row.try_get("assignment_id")?;
    let agen: Option<i64> = row.try_get("assignment_generation")?;
    let desired: String = row.try_get("desired_state")?;
    let current_gen: i64 = row.try_get("generation")?;
    let failed: Option<i64> = row.try_get("failure_generation")?;
    let (Some(worker), Some(assignment), Some(agen)) = (worker, assignment, agen) else {
        return reject(HandoverRejection::NotBound);
    };
    if assignment != r.expected_assignment_id
        || agen != sql_generation(r.expected_assignment_generation)
    {
        return reject(HandoverRejection::Stale {
            message: format!(
                "the current assignment is {assignment} (generation {agen}); \
                 the request expected {} (generation {})",
                r.expected_assignment_id, r.expected_assignment_generation
            ),
        });
    }
    let active: Option<String> = sqlx::query_scalar(
        "SELECT id FROM handovers WHERE pipeline_id = $1 \
         AND phase NOT IN ('completed', 'cancelled')",
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(handover_id) = active {
        return reject(HandoverRejection::ActiveHandover { handover_id });
    }
    if desired == "running" && failed == Some(current_gen) {
        return reject(HandoverRejection::TerminalFailure);
    }
    let incarnation: Option<String> =
        sqlx::query_scalar("SELECT authorized_incarnation FROM workers WHERE id = $1")
            .bind(&worker)
            .fetch_optional(&mut **tx)
            .await?;
    let Some(incarnation) = incarnation else {
        return reject(HandoverRejection::Stale {
            message: format!("origin worker {worker} was never authorized"),
        });
    };
    sqlx::query(
        "INSERT INTO handovers (id, pipeline_id, request_id, request, mode, phase, reason, \
         origin_worker_id, origin_assignment_id, origin_assignment_generation, \
         origin_incarnation, requested_target) \
         VALUES ($1, $2, $3, $4, $5, 'waiting_for_target', $6, $7, $8, $9, $10, $11)",
    )
    .bind(&r.handover_id)
    .bind(id)
    .bind(&r.request_id)
    .bind(Json(&r.request))
    .bind(r.mode.as_str())
    .bind(&r.reason)
    .bind(&worker)
    .bind(&assignment)
    .bind(agen)
    .bind(&incarnation)
    .bind(&r.target)
    .execute(&mut **tx)
    .await?;
    event(tx, &r.handover_id, HandoverPhase::WaitingForTarget, "handover requested").await?;
    let created = fetch_handover(tx, &r.handover_id).await?.ok_or(sqlx::Error::RowNotFound)?;
    Ok(Ok((created, true)))
}

async fn advance_in(
    tx: &mut Tx<'_>,
    id: &str,
    revision: Option<u64>,
    step: &Advance,
) -> Outcome<HandoverRecord> {
    let not_found = || Ok(Err(StoreError::HandoverNotFound(id.to_owned())));
    let pipeline: Option<String> =
        sqlx::query_scalar("SELECT pipeline_id FROM handovers WHERE id = $1")
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some(pipeline) = pipeline else { return not_found() };
    let row = lock_pipeline(tx, &pipeline).await?;
    let Some(h) = lock_handover(tx, id).await? else { return not_found() };
    let current_assignment: Option<String> = match &row {
        Some(row) => row.try_get("assignment_id")?,
        None => None,
    };
    let origin_authorized: Option<String> =
        sqlx::query_scalar("SELECT authorized_incarnation FROM workers WHERE id = $1")
            .bind(&h.origin.worker_id)
            .fetch_optional(&mut **tx)
            .await?;
    let ctx = handover::Context { current_assignment, origin_authorized };
    let next = match handover::advance(&h, revision, step, &ctx, chrono::Utc::now()) {
        Ok(Some(next)) => next,
        Ok(None) => return Ok(Ok(h)),
        Err(rejection) => return Ok(Err(StoreError::HandoverRejected(rejection))),
    };
    write_handover(tx, &next).await?;
    match step {
        Advance::BeginRetirement { command_id } => {
            freeze(tx, &pipeline, id).await?;
            // The logical retirement command commits with the freeze; the
            // payload is attached by the first claim.
            sqlx::query(
                "INSERT INTO commands (command_id, kind, pipeline_id, assignment_id, \
                 assignment_generation, worker_id, incarnation, generation, handover_id) \
                 VALUES ($1, 'retire', $2, $3, $4, $5, $6, 0, $7) ON CONFLICT DO NOTHING",
            )
            .bind(command_id)
            .bind(&pipeline)
            .bind(&h.origin.assignment_id)
            .bind(sql_generation(h.origin.assignment_generation))
            .bind(&h.origin.worker_id)
            .bind(&h.origin.incarnation)
            .bind(id)
            .execute(&mut **tx)
            .await?;
        }
        Advance::FreezeOrigin => freeze(tx, &pipeline, id).await?,
        Advance::Cancel => {
            sqlx::query("DELETE FROM target_holds WHERE handover_id = $1")
                .bind(id)
                .execute(&mut **tx)
                .await?;
        }
        Advance::AcceptEvidence { .. } => {
            // A retirement never sent is final; one that may have been sent is settled.
            sqlx::query(
                "UPDATE commands SET state = CASE WHEN state = 'ready' THEN 'superseded_unsent' \
                 ELSE 'resolved' END, resolved_at = now(), updated_at = now() \
                 WHERE handover_id = $1 AND kind = 'retire' \
                 AND state IN ('ready', 'claimed', 'awaiting_observation')",
            )
            .bind(id)
            .execute(&mut **tx)
            .await?;
        }
        Advance::Complete => {}
    }
    event(tx, id, next.phase, handover::event_message(step)).await?;
    let updated = fetch_handover(tx, id).await?.ok_or(sqlx::Error::RowNotFound)?;
    Ok(Ok(updated))
}

async fn freeze(tx: &mut Tx<'_>, pipeline: &str, handover: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE pipelines SET dispatch_frozen_by = $2 WHERE id = $1")
        .bind(pipeline)
        .bind(handover)
        .execute(&mut **tx)
        .await
        .map(|_| ())
}

async fn maintenance_in(
    tx: &mut Tx<'_>,
    worker_id: &str,
    on: bool,
    reason: &str,
) -> Outcome<(WorkerRecord, bool)> {
    let sql = format!(
        "UPDATE workers SET maintenance = $2, \
         maintenance_since = CASE WHEN $2 THEN now() ELSE NULL END, \
         maintenance_reason = CASE WHEN $2 THEN $3 ELSE NULL END \
         WHERE id = $1 AND maintenance IS DISTINCT FROM $2 RETURNING {WORKER_COLUMNS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(worker_id)
        .bind(on)
        .bind(reason)
        .fetch_optional(&mut **tx)
        .await?;
    if let Some(row) = row {
        return Ok(decode_worker(&row).map(|w| (w, true)));
    }
    Ok(match domain!(worker_in(tx, worker_id).await?) {
        Some(w) => Ok((w, false)),
        None => Err(StoreError::RecoveryRejected(crate::RecoveryRejection::NeverAuthorized)),
    })
}

/// Variant check for the typed trait methods.
pub(super) fn unexpected(applied: &Applied) -> StoreError {
    StoreError::Internal(format!("unexpected mutation result {applied:?}"))
}
