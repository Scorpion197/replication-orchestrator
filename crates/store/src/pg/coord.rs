//! Outbox, shared observations, controller diagnostics and the adopted
//! configuration, for several controller replicas.

use std::time::Duration;

use ro_common::PipelineId;
use sqlx::{Row, postgres::PgRow};

use super::{PgStore, Tx, corrupt, generation, sql_generation, sync_budgets_in};
use crate::{
    AttemptResult, Claim, ClaimOutcome, CommandEvent, CommandKind, CommandRecord, CommandState,
    ConfigAdoption, ConfigOutcome, ControllerBoot, ControllerRecord, DesiredState, NewCommand,
    ObservationOutcome, ObservationReport, OutboxStats, SharedObservation, StoreError,
    coordination::backoff_ms,
};

fn ms(value: i64) -> u64 {
    u64::try_from(value.max(0)).unwrap_or(0)
}

fn decode_command(row: &PgRow) -> Result<CommandRecord, StoreError> {
    let text = |name: &str| row.try_get::<String, _>(name).map_err(|_| corrupt(name));
    let opt = |name: &str| row.try_get::<Option<String>, _>(name).map_err(|_| corrupt(name));
    let int = |name: &str| row.try_get::<i64, _>(name).map_err(|_| corrupt(name));
    let attempt: i32 = row.try_get("attempt").map_err(|_| corrupt("attempt"))?;
    Ok(CommandRecord {
        command_id: text("command_id")?,
        kind: CommandKind::parse(&text("kind")?).ok_or(corrupt("kind"))?,
        pipeline_id: PipelineId::new(text("pipeline_id")?).map_err(|_| corrupt("pipeline_id"))?,
        assignment_id: text("assignment_id")?,
        assignment_generation: generation(int("assignment_generation")?)?,
        worker_id: text("worker_id")?,
        incarnation: text("incarnation")?,
        generation: generation(int("generation")?)?,
        intent: opt("intent")?
            .map(|i| DesiredState::parse(&i).ok_or(corrupt("intent")))
            .transpose()?,
        handover_id: opt("handover_id")?,
        payload: row.try_get("payload").map_err(|_| corrupt("payload"))?,
        state: CommandState::parse(&text("state")?).ok_or(corrupt("state"))?,
        may_have_escaped: row.try_get("may_have_escaped").map_err(|_| corrupt("escaped"))?,
        attempt: u32::try_from(attempt).map_err(|_| corrupt("attempt"))?,
        claimed_by: opt("claimed_by")?,
        claim_expires_at: row.try_get("claim_expires_at").map_err(|_| corrupt("claim"))?,
        observed_sequence: generation(int("observed_sequence")?)?,
        next_attempt_at: row.try_get("next_attempt_at").map_err(|_| corrupt("next_attempt"))?,
        last_outcome: opt("last_outcome")?,
        migrated: row.try_get("migrated").map_err(|_| corrupt("migrated"))?,
        created_at: row.try_get("created_at").map_err(|_| corrupt("created_at"))?,
        updated_at: row.try_get("updated_at").map_err(|_| corrupt("updated_at"))?,
    })
}

fn same_scope(c: &CommandRecord, n: &NewCommand) -> bool {
    c.kind == n.kind
        && c.pipeline_id == n.pipeline_id
        && c.assignment_id == n.assignment_id
        && c.assignment_generation == n.assignment_generation
        && c.worker_id == n.worker_id
        && c.incarnation == n.incarnation
        && c.generation == n.generation
        && c.intent == n.intent
        && c.handover_id == n.handover_id
}

/// Whether the command still matches current authority.
enum Authority {
    Valid,
    /// Changed for good (generation, assignment, incarnation, workflow).
    Gone(String),
    /// Not now (no reservation yet, worker blocked).
    NotNow,
}

async fn authority(tx: &mut Tx<'_>, c: &CommandRecord) -> Result<Authority, sqlx::Error> {
    match c.kind {
        CommandKind::Apply => {
            let row = sqlx::query(
                "SELECT p.assignment_id, p.worker_id, p.generation, p.desired_state, \
                 p.failure_generation, p.dispatch_frozen_by, w.authorized_incarnation, \
                 w.blocked_incarnation, EXISTS (SELECT 1 FROM execution_reservations er \
                 WHERE er.pipeline_id = p.id AND er.worker_id = p.worker_id \
                 AND er.incarnation = $2) AS reserved \
                 FROM pipelines p LEFT JOIN workers w ON w.id = p.worker_id \
                 WHERE p.id = $1 FOR SHARE OF p",
            )
            .bind(c.pipeline_id.as_str())
            .bind(&c.incarnation)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(row) = row else { return Ok(Authority::Gone("pipeline missing".into())) };
            let assignment: Option<String> = row.try_get("assignment_id")?;
            let worker: Option<String> = row.try_get("worker_id")?;
            let current: i64 = row.try_get("generation")?;
            let desired: String = row.try_get("desired_state")?;
            let failed: Option<i64> = row.try_get("failure_generation")?;
            let frozen: Option<String> = row.try_get("dispatch_frozen_by")?;
            let authorized: Option<String> = row.try_get("authorized_incarnation")?;
            let blocked: Option<String> = row.try_get("blocked_incarnation")?;
            let reserved: bool = row.try_get("reserved")?;
            let running = c.intent == Some(DesiredState::Running);
            Ok(
                if assignment.as_deref() != Some(c.assignment_id.as_str())
                    || worker.as_deref() != Some(c.worker_id.as_str())
                {
                    Authority::Gone("the assignment changed".into())
                } else if current != sql_generation(c.generation) {
                    Authority::Gone("a newer intent committed".into())
                } else if Some(desired.as_str()) != c.intent.map(DesiredState::as_str) {
                    Authority::Gone("the intent changed".into())
                } else if running && failed == Some(current) {
                    Authority::Gone("the generation is blocked by a terminal failure".into())
                } else if let Some(h) = frozen {
                    Authority::Gone(format!("handover {h} froze the assignment"))
                } else if authorized.as_deref() != Some(c.incarnation.as_str()) {
                    Authority::Gone("the incarnation is no longer authorized".into())
                } else if blocked.is_some() || (running && !reserved) {
                    // A recovery blocker, or no execution reservation yet.
                    Authority::NotNow
                } else {
                    Authority::Valid
                },
            )
        }
        CommandKind::Retire => {
            let row = sqlx::query(
                "SELECT h.phase, h.retire_command_id, w.authorized_incarnation, \
                 w.blocked_incarnation FROM handovers h \
                 LEFT JOIN workers w ON w.id = h.origin_worker_id WHERE h.id = $1 FOR SHARE OF h",
            )
            .bind(c.handover_id.as_deref().unwrap_or_default())
            .fetch_optional(&mut **tx)
            .await?;
            let Some(row) = row else { return Ok(Authority::Gone("handover missing".into())) };
            let phase: String = row.try_get("phase")?;
            let command: Option<String> = row.try_get("retire_command_id")?;
            let authorized: Option<String> = row.try_get("authorized_incarnation")?;
            let blocked: Option<String> = row.try_get("blocked_incarnation")?;
            Ok(if phase != "retiring_origin" || command.as_deref() != Some(c.command_id.as_str()) {
                Authority::Gone(format!("the handover is {phase}"))
            } else if authorized.as_deref() != Some(c.incarnation.as_str()) {
                Authority::Gone("the origin incarnation is no longer authorized".into())
            } else if blocked.is_some() {
                Authority::NotNow
            } else {
                Authority::Valid
            })
        }
    }
}

async fn command_event(
    tx: &mut Tx<'_>,
    command_id: &str,
    attempt: u32,
    controller: &str,
    event: &str,
    detail: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO command_events (command_id, attempt, controller, event, detail) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(command_id)
    .bind(i32::try_from(attempt).unwrap_or(i32::MAX))
    .bind(controller)
    .bind(event)
    .bind(detail)
    .execute(&mut **tx)
    .await
    .map(|_| ())
}

const SUPERSEDE: &str = "state = CASE WHEN may_have_escaped THEN 'superseded' \
    ELSE 'superseded_unsent' END, updated_at = now()";

impl PgStore {
    pub(super) async fn prepare_command_impl(
        &self,
        n: &NewCommand,
    ) -> Result<CommandRecord, StoreError> {
        let insert = sqlx::query(
            "INSERT INTO commands (command_id, kind, pipeline_id, assignment_id, \
             assignment_generation, worker_id, incarnation, generation, intent, handover_id, \
             payload) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) \
             ON CONFLICT (command_id) DO UPDATE SET payload = COALESCE(commands.payload, \
             EXCLUDED.payload) RETURNING *",
        )
        .bind(&n.command_id)
        .bind(n.kind.as_str())
        .bind(n.pipeline_id.as_str())
        .bind(&n.assignment_id)
        .bind(sql_generation(n.assignment_generation))
        .bind(&n.worker_id)
        .bind(&n.incarnation)
        .bind(sql_generation(n.generation))
        .bind(n.intent.map(DesiredState::as_str))
        .bind(&n.handover_id)
        .bind(&n.payload)
        .fetch_one(&self.pool);
        let record = decode_command(&self.bounded(insert).await?)?;
        if !same_scope(&record, n) || record.payload.as_deref() != Some(n.payload.as_slice()) {
            return Err(StoreError::CommandConflict(format!(
                "command {} exists with a different scope or payload; the original is kept",
                n.command_id
            )));
        }
        Ok(record)
    }

    pub(super) async fn claim_command_impl(
        &self,
        claim: &Claim,
    ) -> Result<ClaimOutcome, StoreError> {
        let ttl = backoff_ms(claim.ttl);
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let row = sqlx::query(
                "SELECT c.*, (c.state = 'ready' OR (c.observed_sequence < $2 \
                 AND c.next_attempt_at <= now() AND (c.state IN ('awaiting_observation', \
                 'resolved') OR (c.state = 'claimed' AND c.claim_expires_at < now())))) \
                 AS eligible FROM commands c WHERE c.command_id = $1 FOR UPDATE",
            )
            .bind(&claim.command_id)
            .bind(sql_generation(claim.seen_sequence))
            .fetch_optional(&mut *tx)
            .await?;
            let Some(row) = row else {
                return Ok(Err(StoreError::CommandConflict(format!(
                    "command {} does not exist",
                    claim.command_id
                ))));
            };
            let record = match decode_command(&row) {
                Ok(r) => r,
                Err(e) => return Ok(Err(e)),
            };
            if record.state.is_final() {
                return Ok(Ok(ClaimOutcome::Superseded(record)));
            }
            let eligible: bool = row.try_get("eligible")?;
            if !eligible {
                return Ok(Ok(ClaimOutcome::NotClaimable(record)));
            }
            match authority(&mut tx, &record).await? {
                Authority::Valid => {}
                Authority::NotNow => return Ok(Ok(ClaimOutcome::NotClaimable(record))),
                Authority::Gone(reason) => {
                    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                        "UPDATE commands SET {SUPERSEDE}, last_outcome = $2 \
                         WHERE command_id = $1 RETURNING *"
                    )))
                    .bind(&record.command_id)
                    .bind(format!("superseded: {reason}"))
                    .fetch_one(&mut *tx)
                    .await?;
                    command_event(
                        &mut tx,
                        &record.command_id,
                        record.attempt,
                        &claim.controller,
                        "superseded",
                        &reason,
                    )
                    .await?;
                    tx.commit().await?;
                    return Ok(decode_command(&row).map(ClaimOutcome::Superseded));
                }
            }
            match (&record.payload, &claim.payload) {
                (None, None) => {
                    return Ok(Err(StoreError::CommandConflict(format!(
                        "command {} has no payload yet",
                        record.command_id
                    ))));
                }
                (Some(stored), Some(offered)) if stored != offered => {
                    return Ok(Err(StoreError::CommandConflict(format!(
                        "command {} exists with a different payload; the original is kept",
                        record.command_id
                    ))));
                }
                _ => {}
            }
            let row = sqlx::query(
                "UPDATE commands SET state = 'claimed', may_have_escaped = true, \
                 attempt = attempt + 1, claimed_by = $2, \
                 claim_expires_at = now() + make_interval(secs => $3::float8 / 1000), \
                 observed_sequence = GREATEST(observed_sequence, $4), \
                 payload = COALESCE(payload, $5), updated_at = now() \
                 WHERE command_id = $1 RETURNING *",
            )
            .bind(&record.command_id)
            .bind(&claim.controller)
            .bind(ttl)
            .bind(sql_generation(claim.seen_sequence))
            .bind(&claim.payload)
            .fetch_one(&mut *tx)
            .await?;
            let claimed = match decode_command(&row) {
                Ok(r) => r,
                Err(e) => return Ok(Err(e)),
            };
            if claimed.kind == CommandKind::Apply {
                // The M3 may-have-escaped marker, read by assessment.
                sqlx::query(
                    "INSERT INTO dispatches (pipeline_id, worker_id, incarnation, generation, \
                     intent, command_id) VALUES ($1, $2, $3, $4, $5, $6) \
                     ON CONFLICT (pipeline_id) DO UPDATE SET worker_id = EXCLUDED.worker_id, \
                     incarnation = EXCLUDED.incarnation, generation = EXCLUDED.generation, \
                     intent = EXCLUDED.intent, command_id = EXCLUDED.command_id, \
                     dispatched_at = now() WHERE dispatches.generation <= EXCLUDED.generation",
                )
                .bind(claimed.pipeline_id.as_str())
                .bind(&claimed.worker_id)
                .bind(&claimed.incarnation)
                .bind(sql_generation(claimed.generation))
                .bind(claimed.intent.map(DesiredState::as_str))
                .bind(&claimed.command_id)
                .execute(&mut *tx)
                .await?;
            }
            let detail = format!("observed sequence {}", claim.seen_sequence);
            command_event(
                &mut tx,
                &claimed.command_id,
                claimed.attempt,
                &claim.controller,
                "claimed",
                &detail,
            )
            .await?;
            tx.commit().await?;
            Ok(Ok(ClaimOutcome::Claimed(claimed)))
        };
        self.retrying("claim", work).await?
    }

    pub(super) async fn finish_attempt_impl(&self, r: &AttemptResult) -> Result<bool, StoreError> {
        let update = sqlx::query_scalar::<_, String>(
            "WITH u AS (UPDATE commands SET state = 'awaiting_observation', \
             claim_expires_at = NULL, last_outcome = $4, updated_at = now(), \
             next_attempt_at = now() + make_interval(secs => $5::float8 / 1000) \
             WHERE command_id = $1 AND attempt = $2 AND state = 'claimed' RETURNING 1) \
             INSERT INTO command_events (command_id, attempt, controller, event, detail) \
             SELECT $1, $2, $3, CASE WHEN EXISTS (SELECT 1 FROM u) THEN 'result' \
             ELSE 'late_result' END, $4 RETURNING event",
        )
        .bind(&r.command_id)
        .bind(i32::try_from(r.attempt).unwrap_or(i32::MAX))
        .bind(&r.controller)
        .bind(&r.outcome)
        .bind(backoff_ms(r.retry_after))
        .fetch_one(&self.pool);
        Ok(self.bounded(update).await? == "result")
    }

    pub(super) async fn resolve_commands_impl(&self, ids: &[String]) -> Result<u64, StoreError> {
        if ids.is_empty() {
            return Ok(0);
        }
        let update = sqlx::query(
            "UPDATE commands SET state = 'resolved', resolved_at = now(), updated_at = now() \
             WHERE command_id = ANY($1) AND state = 'awaiting_observation'",
        )
        .bind(ids)
        .execute(&self.pool);
        Ok(self.bounded(update).await?.rows_affected())
    }

    pub(super) async fn supersede_impl(&self) -> Result<u64, StoreError> {
        let apply = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE commands c SET {SUPERSEDE}, last_outcome = 'superseded: authority changed' \
             FROM pipelines p LEFT JOIN workers w ON w.id = p.worker_id \
             WHERE p.id = c.pipeline_id AND c.kind = 'apply' \
             AND c.state IN ('ready', 'awaiting_observation') \
             AND (p.assignment_id IS DISTINCT FROM c.assignment_id \
                  OR p.generation <> c.generation OR p.dispatch_frozen_by IS NOT NULL \
                  OR w.authorized_incarnation IS DISTINCT FROM c.incarnation)"
        )))
        .execute(&self.pool);
        let retire = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE commands c SET {SUPERSEDE}, last_outcome = 'superseded: workflow moved on' \
             FROM handovers h WHERE h.id = c.handover_id AND c.kind = 'retire' \
             AND c.state IN ('ready', 'awaiting_observation') \
             AND (h.phase <> 'retiring_origin' OR h.retire_command_id IS DISTINCT FROM c.command_id)"
        )))
        .execute(&self.pool);
        let a = self.bounded(apply).await?.rows_affected();
        Ok(a + self.bounded(retire).await?.rows_affected())
    }

    pub(super) async fn commands_impl(
        &self,
        pipeline: Option<&PipelineId>,
        pending_only: bool,
        limit: usize,
    ) -> Result<Vec<CommandRecord>, StoreError> {
        let rows = sqlx::query(
            "SELECT * FROM commands WHERE ($1::text IS NULL OR pipeline_id = $1) \
             AND (NOT $2 OR state IN ('ready', 'claimed', 'awaiting_observation')) \
             ORDER BY created_at DESC, command_id LIMIT $3",
        )
        .bind(pipeline.map(PipelineId::as_str))
        .bind(pending_only)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool);
        self.bounded(rows).await?.iter().map(decode_command).collect()
    }

    pub(super) async fn command_events_impl(
        &self,
        id: &str,
    ) -> Result<Vec<CommandEvent>, StoreError> {
        let rows = sqlx::query(
            "SELECT at, attempt, controller, event, detail FROM command_events \
             WHERE command_id = $1 ORDER BY id",
        )
        .bind(id)
        .fetch_all(&self.pool);
        self.bounded(rows)
            .await?
            .iter()
            .map(|row| {
                let attempt: i32 = row.try_get("attempt").map_err(|_| corrupt("attempt"))?;
                Ok(CommandEvent {
                    at: row.try_get("at").map_err(|_| corrupt("at"))?,
                    attempt: u32::try_from(attempt).unwrap_or(0),
                    controller: row.try_get("controller").map_err(|_| corrupt("controller"))?,
                    event: row.try_get("event").map_err(|_| corrupt("event"))?,
                    detail: row.try_get("detail").map_err(|_| corrupt("detail"))?,
                })
            })
            .collect()
    }

    pub(super) async fn outbox_stats_impl(&self) -> Result<OutboxStats, StoreError> {
        let row = sqlx::query(
            "SELECT count(*) FILTER (WHERE state = 'ready') AS ready, \
             count(*) FILTER (WHERE state = 'claimed') AS claimed, \
             count(*) FILTER (WHERE state = 'awaiting_observation') AS awaiting, \
             count(*) FILTER (WHERE state = 'claimed' AND claim_expires_at < now()) AS expired, \
             count(*) FILTER (WHERE state = 'superseded') AS escaped, \
             (extract(epoch FROM now() - min(created_at) FILTER (WHERE state IN \
             ('ready', 'claimed', 'awaiting_observation'))) * 1000)::bigint AS oldest \
             FROM commands",
        )
        .fetch_one(&self.pool);
        let row = self.bounded(row).await?;
        let count = |name: &str| row.try_get::<i64, _>(name).map(ms).map_err(|_| corrupt(name));
        Ok(OutboxStats {
            ready: count("ready")?,
            claimed: count("claimed")?,
            awaiting_observation: count("awaiting")?,
            expired_claims: count("expired")?,
            superseded_escaped: count("escaped")?,
            oldest_pending_age_ms: row
                .try_get::<Option<i64>, _>("oldest")
                .map_err(|_| corrupt("oldest"))?
                .map(ms),
        })
    }

    pub(super) async fn release_claims_impl(&self, controller: &str) -> Result<u64, StoreError> {
        let update = sqlx::query(
            "UPDATE commands SET claim_expires_at = now(), updated_at = now() \
             WHERE claimed_by = $1 AND state = 'claimed' AND claim_expires_at > now()",
        )
        .bind(controller)
        .execute(&self.pool);
        Ok(self.bounded(update).await?.rows_affected())
    }

    pub(super) async fn publish_observation_impl(
        &self,
        r: &ObservationReport,
    ) -> Result<ObservationOutcome, StoreError> {
        let insert = sqlx::query(
            "INSERT INTO worker_observations (worker_id, incarnation, sequence, sampled_at, \
             observed_by, info, inventory) \
             SELECT $1, $2, $3, now() - make_interval(secs => $4::float8 / 1000), $5, $6, $7 \
             WHERE EXISTS (SELECT 1 FROM workers w WHERE w.id = $1 \
                           AND w.authorized_incarnation = $2 AND w.blocked_incarnation IS NULL) \
             ON CONFLICT (worker_id) DO UPDATE SET incarnation = EXCLUDED.incarnation, \
             sequence = EXCLUDED.sequence, sampled_at = EXCLUDED.sampled_at, received_at = now(), \
             observed_by = EXCLUDED.observed_by, info = EXCLUDED.info, \
             inventory = EXCLUDED.inventory \
             WHERE worker_observations.incarnation <> EXCLUDED.incarnation \
             OR worker_observations.sequence < EXCLUDED.sequence",
        )
        .bind(&r.worker_id)
        .bind(&r.incarnation)
        .bind(sql_generation(r.sequence))
        .bind(backoff_ms(r.sampled_ago))
        .bind(&r.controller)
        .bind(&r.info)
        .bind(&r.inventory)
        .execute(&self.pool);
        if self.bounded(insert).await?.rows_affected() == 1 {
            return Ok(ObservationOutcome::Accepted);
        }
        let stored = sqlx::query_as::<_, (bool, Option<i64>)>(
            "SELECT w.authorized_incarnation = $2 AND w.blocked_incarnation IS NULL, o.sequence \
             FROM workers w LEFT JOIN worker_observations o \
             ON o.worker_id = w.id AND o.incarnation = $2 WHERE w.id = $1",
        )
        .bind(&r.worker_id)
        .bind(&r.incarnation)
        .fetch_optional(&self.pool);
        Ok(match self.bounded(stored).await? {
            Some((true, Some(sequence))) => {
                ObservationOutcome::Stale { stored_sequence: ms(sequence) }
            }
            _ => ObservationOutcome::NotAuthorized,
        })
    }

    pub(super) async fn observations_impl(&self) -> Result<Vec<SharedObservation>, StoreError> {
        let rows = sqlx::query(
            "SELECT *, (extract(epoch FROM now() - sampled_at) * 1000)::bigint AS age_ms \
             FROM worker_observations ORDER BY worker_id",
        )
        .fetch_all(&self.pool);
        self.bounded(rows)
            .await?
            .iter()
            .map(|row| {
                let get = |n: &str| corrupt(n);
                Ok(SharedObservation {
                    worker_id: row.try_get("worker_id").map_err(|_| get("worker_id"))?,
                    incarnation: row.try_get("incarnation").map_err(|_| get("incarnation"))?,
                    sequence: generation(row.try_get("sequence").map_err(|_| get("sequence"))?)?,
                    age: Duration::from_millis(ms(row
                        .try_get("age_ms")
                        .map_err(|_| get("age_ms"))?)),
                    sampled_at: row.try_get("sampled_at").map_err(|_| get("sampled_at"))?,
                    observed_by: row.try_get("observed_by").map_err(|_| get("observed_by"))?,
                    info: row.try_get("info").map_err(|_| get("info"))?,
                    inventory: row.try_get("inventory").map_err(|_| get("inventory"))?,
                })
            })
            .collect()
    }

    pub(super) async fn block_worker_impl(
        &self,
        worker_id: &str,
        incarnation: &str,
        controller: &str,
    ) -> Result<bool, StoreError> {
        let update = sqlx::query_scalar::<_, Option<String>>(
            "WITH u AS (UPDATE workers SET blocked_incarnation = $2, blocked_at = now(), \
             blocked_by = $3 WHERE id = $1 AND authorized_incarnation <> $2 \
             AND blocked_incarnation IS NULL RETURNING blocked_incarnation) \
             SELECT blocked_incarnation FROM u UNION ALL \
             SELECT blocked_incarnation FROM workers WHERE id = $1 \
             AND NOT EXISTS (SELECT 1 FROM u)",
        )
        .bind(worker_id)
        .bind(incarnation)
        .bind(controller)
        .fetch_optional(&self.pool);
        Ok(self.bounded(update).await?.flatten().is_some())
    }

    pub(super) async fn register_controller_impl(
        &self,
        b: &ControllerBoot,
    ) -> Result<(), StoreError> {
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            // Bounded diagnostics: forget replicas not seen for a day.
            sqlx::query("DELETE FROM controllers WHERE last_seen_at < now() - interval '1 day'")
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "INSERT INTO controllers (incarnation, replica_id, version, config_revision) \
                 VALUES ($1, $2, $3, $4) ON CONFLICT (incarnation) DO UPDATE SET \
                 last_seen_at = now(), config_revision = EXCLUDED.config_revision",
            )
            .bind(&b.incarnation)
            .bind(&b.replica_id)
            .bind(&b.version)
            .bind(&b.config_revision)
            .execute(&mut *tx)
            .await?;
            tx.commit().await
        };
        self.retrying("register_controller", work).await
    }

    pub(super) async fn heartbeat_impl(
        &self,
        incarnation: &str,
        stopped: bool,
    ) -> Result<(), StoreError> {
        let update = sqlx::query(
            "UPDATE controllers SET last_seen_at = now(), \
             stopped_at = CASE WHEN $2 THEN now() ELSE NULL END WHERE incarnation = $1",
        )
        .bind(incarnation)
        .bind(stopped)
        .execute(&self.pool);
        self.bounded(update).await.map(|_| ())
    }

    pub(super) async fn controllers_impl(
        &self,
        limit: usize,
    ) -> Result<Vec<ControllerRecord>, StoreError> {
        let rows = sqlx::query(
            "SELECT *, (extract(epoch FROM now() - last_seen_at) * 1000)::bigint AS age_ms \
             FROM controllers ORDER BY last_seen_at DESC LIMIT $1",
        )
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool);
        self.bounded(rows)
            .await?
            .iter()
            .map(|row| {
                let get = |n: &str| corrupt(n);
                Ok(ControllerRecord {
                    incarnation: row.try_get("incarnation").map_err(|_| get("incarnation"))?,
                    replica_id: row.try_get("replica_id").map_err(|_| get("replica_id"))?,
                    version: row.try_get("version").map_err(|_| get("version"))?,
                    config_revision: row.try_get("config_revision").map_err(|_| get("revision"))?,
                    started_at: row.try_get("started_at").map_err(|_| get("started_at"))?,
                    last_seen_at: row.try_get("last_seen_at").map_err(|_| get("last_seen_at"))?,
                    last_seen_age_ms: ms(row.try_get("age_ms").map_err(|_| get("age_ms"))?),
                    stopped_at: row.try_get("stopped_at").map_err(|_| get("stopped_at"))?,
                })
            })
            .collect()
    }

    pub(super) async fn adopt_config_impl(
        &self,
        a: &ConfigAdoption,
    ) -> Result<ConfigOutcome, StoreError> {
        let protocol = i32::try_from(a.protocol_version).unwrap_or(i32::MAX);
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let inserted = sqlx::query(
                "INSERT INTO control_config (revision, protocol_version, adopted_by) \
                 VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING",
            )
            .bind(&a.budgets.revision)
            .bind(protocol)
            .bind(&a.controller)
            .execute(&mut *tx)
            .await?
            .rows_affected()
                == 1;
            let outcome = if inserted {
                ConfigOutcome::Adopted
            } else {
                let (revision, stored): (String, i32) = sqlx::query_as(
                    "SELECT revision, protocol_version FROM control_config FOR UPDATE",
                )
                .fetch_one(&mut *tx)
                .await?;
                if revision == a.budgets.revision && stored == protocol {
                    return Ok(ConfigOutcome::Matches);
                }
                if !a.replace {
                    return Ok(ConfigOutcome::Mismatch {
                        stored_revision: revision,
                        stored_protocol: u32::try_from(stored).unwrap_or(0),
                    });
                }
                sqlx::query(
                    "UPDATE control_config SET revision = $1, protocol_version = $2, \
                     adopted_by = $3, adopted_at = now()",
                )
                .bind(&a.budgets.revision)
                .bind(protocol)
                .bind(&a.controller)
                .execute(&mut *tx)
                .await?;
                ConfigOutcome::Adopted
            };
            sync_budgets_in(&mut tx, &a.budgets).await?;
            tx.commit().await?;
            Ok(outcome)
        };
        self.retrying("adopt_config", work).await
    }
}
