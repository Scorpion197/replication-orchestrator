use std::{
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use ro_common::{EtlPipelineId, PipelineId, RuntimeOptions, Secret};
use serde::Deserialize;
use sqlx::{
    PgPool, Row,
    postgres::{PgConnectOptions, PgPoolOptions, PgRow},
    types::Json,
};
use tracing::warn;

use crate::{
    ActiveHandover, Admission, AdmitOutcome, Advance, AllocationRejection, AssignRejection,
    Assignment, AssignmentOrigin, Budgets, Catalog, Created, Cutover, DesiredState, Dispatch,
    ExecutionReservation, FailureMarker, HandoverEvent, HandoverMode, HandoverOrigin,
    HandoverPhase, HandoverRecord, HandoverRejection, HandoverRequest, HistoricalAssignment,
    IdentityConflict, IntentChange, PipelineDefinition, PipelineRecord, PlaceOutcome, Placement,
    QueuePosition, Recovery, RecoveryRejection, Resources, RetryRejection, SourceReservation,
    StoreError, TargetHold, TargetReservation, WorkerRecord,
};
use crate::{
    Applied, AttemptResult, Claim, ClaimOutcome, CommandEvent, CommandRecord, ConfigAdoption,
    ConfigOutcome, ControllerBoot, ControllerRecord, Keyed, Mutation, NewCommand,
    ObservationOutcome, ObservationReport, OutboxStats, RequestKey, SharedObservation,
    StoredResponse,
};

mod coord;
mod ops;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreSettings {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub database: String,
    pub user: String,
    #[serde(default)]
    pub password: Option<ro_common::SecretRef>,
    #[serde(default = "default_connect_timeout")]
    pub connect_timeout_ms: u64,
    #[serde(default = "default_statement_timeout")]
    pub statement_timeout_ms: u64,
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
}

fn default_port() -> u16 {
    5432
}
fn default_connect_timeout() -> u64 {
    3_000
}
fn default_statement_timeout() -> u64 {
    3_000
}
fn default_max_connections() -> u32 {
    8
}

impl StoreSettings {
    pub fn describe(&self) -> String {
        format!("postgres://{}@{}:{}/{}", self.user, self.host, self.port, self.database)
    }

    /// Upper bound for one store operation, including pool acquisition.
    pub fn operation_timeout(&self) -> Duration {
        Duration::from_millis(self.connect_timeout_ms + self.statement_timeout_ms + 500)
    }
}

#[derive(Debug, Clone)]
pub struct PgStore {
    pool: PgPool,
    op_timeout: Duration,
}

const COLUMNS: &str = "p.id, p.etl_pipeline_id, p.publication, p.source_profile, \
    p.source_scope, p.state_profile, p.state_scope, p.destination_profile, p.destination_scope, \
    p.destination_namespace, p.options, p.desired_state, p.generation, p.failure_generation, \
    p.failure_run, p.failure_kind, p.failure_message, p.failure_cleanup, p.failure_at, \
    p.worker_id, p.assignment_id, p.assigned_at, p.created_at, p.updated_at, \
    p.source_cluster_id, p.slot_demand, p.slot_demand_basis, p.assignment_origin, p.placement, \
    p.queue_seq, p.queued_at, p.assignment_generation, p.dispatch_frozen_by, \
    h.id AS h_id, h.phase AS h_phase, th.worker_id AS th_worker, th.incarnation AS th_incarnation, \
    th.reserved_at AS th_at, \
    d.worker_id AS d_worker_id, d.incarnation AS d_incarnation, d.generation AS d_generation, \
    d.intent AS d_intent, d.command_id AS d_command_id, d.dispatched_at AS d_dispatched_at, \
    sr.source_cluster_id AS sr_cluster, sr.slot_demand AS sr_demand, sr.reserved_at AS sr_at, \
    er.worker_id AS er_worker, er.incarnation AS er_incarnation, er.generation AS er_generation, \
    er.origin AS er_origin, er.reserved_at AS er_at";

/// `p` is either the table or a data-modifying CTE returning its rows.
const JOIN: &str = "LEFT JOIN dispatches d ON d.pipeline_id = p.id \
    LEFT JOIN source_reservations sr ON sr.pipeline_id = p.id \
    LEFT JOIN execution_reservations er ON er.pipeline_id = p.id \
    LEFT JOIN handovers h ON h.pipeline_id = p.id AND h.phase NOT IN ('completed', 'cancelled') \
    LEFT JOIN target_holds th ON th.handover_id = h.id";

const WORKER_COLUMNS: &str = "id, authorized_incarnation, authorized_at, previous_incarnation, \
    recovery_reason, recovered_at, maintenance, maintenance_since, maintenance_reason, \
    blocked_incarnation, blocked_at";

static TX_RETRIES: AtomicU64 = AtomicU64::new(0);

/// Transactions retried after a serialization failure, deadlock or lost
/// unique-key race, since process start.
pub fn transaction_retries() -> u64 {
    TX_RETRIES.load(Ordering::Relaxed)
}

/// Bounded jitter without a random source.
fn jitter(attempt: u32) -> Duration {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    Duration::from_millis(u64::from(10 * attempt + nanos % 40))
}

const HANDOVER_COLUMNS: &str = "h.*, th.worker_id AS th_worker, th.incarnation AS th_incarnation, \
    th.reserved_at AS th_at";

impl PgStore {
    /// Connections are opened on demand, so an unavailable store does not
    /// prevent construction.
    pub fn connect_lazy(settings: &StoreSettings, password: Option<&Secret>) -> Self {
        let mut options = PgConnectOptions::new()
            .host(&settings.host)
            .port(settings.port)
            .database(&settings.database)
            .username(&settings.user)
            .application_name("ro-controller")
            .options([("statement_timeout", settings.statement_timeout_ms.to_string())]);
        if let Some(password) = password {
            options = options.password(password.expose());
        }
        let pool = PgPoolOptions::new()
            .max_connections(settings.max_connections)
            .acquire_timeout(Duration::from_millis(settings.connect_timeout_ms))
            .idle_timeout(Duration::from_secs(60))
            .connect_lazy_with(options);
        Self { pool, op_timeout: settings.operation_timeout() }
    }

    pub async fn migrate(&self) -> Result<(), StoreError> {
        let run = MIGRATOR.run(&self.pool);
        match tokio::time::timeout(self.op_timeout * 4, run).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(sqlx::migrate::MigrateError::Execute(err))) => Err(map_err(err)),
            Ok(Err(err)) => Err(StoreError::Internal(format!("migration failed: {err}"))),
            Err(_) => Err(StoreError::Unavailable("migration timed out".into())),
        }
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    async fn bounded<T>(
        &self,
        op: impl Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<T, StoreError> {
        let started = std::time::Instant::now();
        let result = match tokio::time::timeout(self.op_timeout, op).await {
            Ok(result) => result.map_err(map_err),
            Err(_) => Err(StoreError::Unavailable("operation timed out; outcome unknown".into())),
        };
        record_transaction("statement", &result, started.elapsed());
        result
    }

    /// Runs a whole transaction, retrying it with fresh inputs after a
    /// serialization failure or deadlock (up to 3 times) or a lost unique-key
    /// race (once). `make` must start a new transaction each time; nothing
    /// external happens inside it.
    async fn retrying<T, F, Fut>(&self, operation: &'static str, make: F) -> Result<T, StoreError>
    where
        F: Fn() -> Fut + Send,
        Fut: Future<Output = Result<T, sqlx::Error>> + Send,
    {
        let started = std::time::Instant::now();
        let result = self.retry_loop(make).await;
        record_transaction(operation, &result, started.elapsed());
        result
    }

    async fn retry_loop<T, F, Fut>(&self, make: F) -> Result<T, StoreError>
    where
        F: Fn() -> Fut + Send,
        Fut: Future<Output = Result<T, sqlx::Error>> + Send,
    {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let err = match tokio::time::timeout(self.op_timeout, make()).await {
                Ok(Ok(value)) => return Ok(value),
                Ok(Err(err)) => err,
                Err(_) => {
                    return Err(StoreError::Unavailable(
                        "operation timed out; outcome unknown".into(),
                    ));
                }
            };
            let code = match &err {
                sqlx::Error::Database(db) => db.code().map(|c| c.into_owned()),
                _ => None,
            };
            let (retry, reason) = match code.as_deref() {
                Some("40001") => (attempt < 4, "serialization"),
                Some("40P01") => (attempt < 4, "deadlock"),
                Some("23505") => (attempt < 2, "unique_race"),
                _ => (false, ""),
            };
            if !retry {
                return Err(map_err(err));
            }
            TX_RETRIES.fetch_add(1, Ordering::Relaxed);
            ro_telemetry::inc(ro_telemetry::STORE_RETRIES_TOTAL, &[("reason", reason)]);
            tracing::debug!(
                code = code.as_deref().unwrap_or_default(),
                attempt,
                "transaction conflict; retrying the whole transaction"
            );
            tokio::time::sleep(jitter(attempt)).await;
        }
    }

    async fn run_mutation(&self, mutation: &Mutation) -> Result<Applied, StoreError> {
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let result = ops::apply_in(&mut tx, mutation).await?;
            if result.is_ok() {
                tx.commit().await?;
            }
            Ok(result)
        };
        self.retrying("mutation", work).await?
    }

    async fn fetch_optional(&self, id: &PipelineId) -> Result<Option<PipelineRecord>, StoreError> {
        let sql = format!("SELECT {COLUMNS} FROM pipelines p {JOIN} WHERE p.id = $1");
        let row = self
            .bounded(
                sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id.as_str()).fetch_optional(&self.pool),
            )
            .await?;
        row.as_ref().map(decode).transpose()
    }
}

fn map_err(err: sqlx::Error) -> StoreError {
    match &err {
        sqlx::Error::Database(db) => {
            let code = db.code().unwrap_or_default();
            if code == "23505" {
                return StoreError::Conflict(match db.constraint() {
                    Some("pipelines_slot_namespace_key") => IdentityConflict::SlotNamespace,
                    Some("pipelines_state_namespace_key") => IdentityConflict::StateNamespace,
                    Some("pipelines_destination_target_key") => IdentityConflict::DestinationTarget,
                    _ => IdentityConflict::Id,
                });
            }
            // Connection exceptions, statement timeout, shutdown/crash.
            if code.starts_with("08") || code.starts_with("57") || code.starts_with("53") {
                return StoreError::Unavailable(format!("database error {code}"));
            }
            warn!(code = %code, error = %db.message(), "orchestration store rejected a statement");
            StoreError::Internal(format!("database error {code}"))
        }
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::Protocol(_)
        | sqlx::Error::WorkerCrashed => {
            warn!(error = %err, "orchestration store unavailable");
            StoreError::Unavailable(unavailable_reason(&err).into())
        }
        _ => {
            warn!(error = %err, "orchestration store error");
            StoreError::Internal("unexpected store error".into())
        }
    }
}

fn unavailable_reason(err: &sqlx::Error) -> &'static str {
    match err {
        sqlx::Error::PoolTimedOut => "connection pool timed out",
        sqlx::Error::PoolClosed => "connection pool closed",
        sqlx::Error::Tls(_) => "TLS error",
        sqlx::Error::Protocol(_) => "protocol error",
        _ => "connection error",
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Internal(format!("invalid catalog row: {what}"))
}

fn generation(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| corrupt("generation"))
}

fn units(value: i32) -> Result<u32, StoreError> {
    u32::try_from(value).map_err(|_| corrupt("units"))
}

fn sql_units(value: u32) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

fn record_transaction<T>(
    operation: &'static str,
    result: &Result<T, StoreError>,
    elapsed: std::time::Duration,
) {
    let outcome = match result {
        Ok(_) => "ok",
        Err(StoreError::Unavailable(_)) => "unavailable",
        Err(_) => "error",
    };
    ro_telemetry::inc(
        ro_telemetry::STORE_TRANSACTIONS_TOTAL,
        &[("operation", operation), ("result", outcome)],
    );
    ro_telemetry::observe(
        ro_telemetry::STORE_TRANSACTION_DURATION_SECONDS,
        &[("operation", operation)],
        elapsed,
    );
}

fn sql_generation(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

type Tx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;

async fn fetch_in(tx: &mut Tx<'_>, id: &str) -> Result<Option<PgRow>, sqlx::Error> {
    let sql = format!("SELECT {COLUMNS} FROM pipelines p {JOIN} WHERE p.id = $1");
    sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id).fetch_optional(&mut **tx).await
}

async fn lock_pipeline(tx: &mut Tx<'_>, id: &str) -> Result<Option<PgRow>, sqlx::Error> {
    sqlx::query(
        "SELECT worker_id, assignment_id, assignment_generation, assignment_origin, assigned_at, \
         desired_state, generation, failure_generation, source_cluster_id, slot_demand, \
         dispatch_frozen_by FROM pipelines WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await
}

async fn source_budget(tx: &mut Tx<'_>, cluster: &str) -> Result<Option<(i32, i64)>, sqlx::Error> {
    let budget: Option<i32> = sqlx::query_scalar(
        "SELECT managed_slot_budget FROM source_budgets WHERE cluster_id = $1 FOR UPDATE",
    )
    .bind(cluster)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(budget) = budget else { return Ok(None) };
    let reserved: i64 = sqlx::query_scalar(
        "SELECT COALESCE(sum(slot_demand), 0)::bigint FROM source_reservations \
         WHERE source_cluster_id = $1",
    )
    .bind(cluster)
    .fetch_one(&mut **tx)
    .await?;
    Ok(Some((budget, reserved)))
}

async fn worker_budget(tx: &mut Tx<'_>, worker: &str) -> Result<Option<(i32, i64)>, sqlx::Error> {
    let limit: Option<i32> = sqlx::query_scalar(
        "SELECT execution_limit FROM worker_budgets WHERE worker_id = $1 FOR UPDATE",
    )
    .bind(worker)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(limit) = limit else { return Ok(None) };
    // Target holds count like executions: each protects one future run.
    let reserved: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM execution_reservations WHERE worker_id = $1) \
         + (SELECT count(*) FROM target_holds WHERE worker_id = $1)",
    )
    .bind(worker)
    .fetch_one(&mut **tx)
    .await?;
    Ok(Some((limit, reserved)))
}

/// Makes the budget rows match `budgets`, inside the caller's transaction.
async fn sync_budgets_in(tx: &mut Tx<'_>, budgets: &Budgets) -> Result<(), sqlx::Error> {
    let clusters: Vec<&String> = budgets.sources.keys().collect();
    sqlx::query("DELETE FROM source_budgets WHERE NOT (cluster_id = ANY($1))")
        .bind(&clusters)
        .execute(&mut **tx)
        .await?;
    for (cluster, budget) in &budgets.sources {
        sqlx::query(
            "INSERT INTO source_budgets (cluster_id, managed_slot_budget, revision) \
             VALUES ($1, $2, $3) ON CONFLICT (cluster_id) DO UPDATE SET \
             managed_slot_budget = EXCLUDED.managed_slot_budget, \
             revision = EXCLUDED.revision, updated_at = now()",
        )
        .bind(cluster)
        .bind(sql_units(*budget))
        .bind(&budgets.revision)
        .execute(&mut **tx)
        .await?;
    }
    let workers: Vec<&String> = budgets.workers.keys().collect();
    sqlx::query("DELETE FROM worker_budgets WHERE NOT (worker_id = ANY($1))")
        .bind(&workers)
        .execute(&mut **tx)
        .await?;
    for (worker, limit) in &budgets.workers {
        sqlx::query(
            "INSERT INTO worker_budgets (worker_id, execution_limit, revision) \
             VALUES ($1, $2, $3) ON CONFLICT (worker_id) DO UPDATE SET \
             execution_limit = EXCLUDED.execution_limit, \
             revision = EXCLUDED.revision, updated_at = now()",
        )
        .bind(worker)
        .bind(sql_units(*limit))
        .bind(&budgets.revision)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// A decision computed with another configuration revision than the adopted
/// one is stale. Without an adopted configuration nothing is checked.
async fn stale_config(
    tx: &mut Tx<'_>,
    revision: &str,
) -> Result<Option<AllocationRejection>, sqlx::Error> {
    let adopted: Option<String> =
        sqlx::query_scalar("SELECT revision FROM control_config").fetch_optional(&mut **tx).await?;
    Ok(adopted.filter(|a| a != revision).map(|a| {
        stale(&format!("configuration revision {revision} is not the adopted revision {a}"))
    }))
}

/// `true` if the worker is under controller-side maintenance.
async fn in_maintenance(tx: &mut Tx<'_>, worker: &str) -> Result<bool, sqlx::Error> {
    let on: Option<bool> = sqlx::query_scalar("SELECT maintenance FROM workers WHERE id = $1")
        .bind(worker)
        .fetch_optional(&mut **tx)
        .await?;
    Ok(on.unwrap_or(false))
}

fn clamp(v: i64) -> u32 {
    u32::try_from(v.max(0)).unwrap_or(u32::MAX)
}

/// Checks a source allocation of `demand` against the locked budget row.
fn source_fits(
    cluster: &str,
    budget: Option<(i32, i64)>,
    demand: i32,
) -> Result<(), AllocationRejection> {
    let Some((budget, reserved)) = budget else {
        return Err(AllocationRejection::NotConfigured {
            message: format!("source cluster {cluster} has no configured budget"),
        });
    };
    if reserved + i64::from(demand) > i64::from(budget) {
        return Err(AllocationRejection::NoSourceQuota {
            source_cluster_id: cluster.to_owned(),
            reserved: clamp(reserved),
            budget: clamp(budget.into()),
            required: clamp(demand.into()),
        });
    }
    Ok(())
}

fn worker_fits(
    worker: &str,
    budget: Option<(i32, i64)>,
    reported: u32,
) -> Result<(), AllocationRejection> {
    let Some((limit, reserved)) = budget else {
        return Err(AllocationRejection::NotConfigured {
            message: format!("worker {worker} has no configured execution limit"),
        });
    };
    let limit = i64::from(limit).min(i64::from(reported));
    if reserved + 1 > limit {
        return Err(AllocationRejection::NoWorkerCapacity {
            reserved: clamp(reserved),
            limit: clamp(limit),
        });
    }
    Ok(())
}

fn stale(message: &str) -> AllocationRejection {
    AllocationRejection::Stale { message: message.to_owned() }
}

fn decode(row: &PgRow) -> Result<PipelineRecord, StoreError> {
    let text = |name: &str| row.try_get::<String, _>(name).map_err(|_| corrupt(name));
    let id = PipelineId::new(text("id")?).map_err(|_| corrupt("id"))?;
    let etl_pipeline_id =
        EtlPipelineId::new(text("etl_pipeline_id")?).map_err(|_| corrupt("etl_pipeline_id"))?;
    let Json(options): Json<RuntimeOptions> =
        row.try_get("options").map_err(|_| corrupt("options"))?;
    let desired = DesiredState::parse(&text("desired_state")?).ok_or(corrupt("desired_state"))?;
    let failure_generation: Option<i64> =
        row.try_get("failure_generation").map_err(|_| corrupt("failure_generation"))?;
    let failure = match failure_generation {
        None => None,
        Some(g) => Some(FailureMarker {
            generation: generation(g)?,
            run: text("failure_run")?,
            kind: text("failure_kind")?,
            message: text("failure_message")?,
            cleanup_confirmed: text("failure_cleanup")? == "confirmed",
            at: row.try_get("failure_at").map_err(|_| corrupt("failure_at"))?,
        }),
    };
    let assignment =
        match row.try_get::<Option<String>, _>("worker_id").map_err(|_| corrupt("worker_id"))? {
            None => None,
            Some(worker_id) => Some(Assignment {
                worker_id,
                assignment_id: text("assignment_id")?,
                generation: generation(
                    row.try_get("assignment_generation")
                        .map_err(|_| corrupt("assignment_generation"))?,
                )?,
                assigned_at: row.try_get("assigned_at").map_err(|_| corrupt("assigned_at"))?,
                origin: AssignmentOrigin::parse(&text("assignment_origin")?),
            }),
        };
    let opt_text = |name: &str| row.try_get::<Option<String>, _>(name).map_err(|_| corrupt(name));
    let resources = match opt_text("source_cluster_id")? {
        None => None,
        Some(source_cluster_id) => Some(Resources {
            source_cluster_id,
            slot_demand: units(row.try_get("slot_demand").map_err(|_| corrupt("slot_demand"))?)?,
            basis: text("slot_demand_basis")?,
        }),
    };
    let source_reservation = match opt_text("sr_cluster")? {
        None => None,
        Some(source_cluster_id) => Some(SourceReservation {
            source_cluster_id,
            slot_demand: units(row.try_get("sr_demand").map_err(|_| corrupt("sr_demand"))?)?,
            reserved_at: row.try_get("sr_at").map_err(|_| corrupt("sr_at"))?,
        }),
    };
    let execution_reservation = match opt_text("er_worker")? {
        None => None,
        Some(worker_id) => Some(ExecutionReservation {
            worker_id,
            incarnation: text("er_incarnation")?,
            generation: generation(
                row.try_get("er_generation").map_err(|_| corrupt("er_generation"))?,
            )?,
            origin: text("er_origin")?,
            reserved_at: row.try_get("er_at").map_err(|_| corrupt("er_at"))?,
        }),
    };
    let placement: Option<Json<serde_json::Value>> =
        row.try_get("placement").map_err(|_| corrupt("placement"))?;
    let queue =
        match row.try_get::<Option<i64>, _>("queue_seq").map_err(|_| corrupt("queue_seq"))? {
            None => None,
            Some(seq) => Some(QueuePosition {
                seq: generation(seq)?,
                queued_at: row.try_get("queued_at").map_err(|_| corrupt("queued_at"))?,
            }),
        };
    let dispatch = match row
        .try_get::<Option<String>, _>("d_worker_id")
        .map_err(|_| corrupt("d_worker_id"))?
    {
        None => None,
        Some(worker_id) => Some(Dispatch {
            worker_id,
            incarnation: text("d_incarnation")?,
            generation: generation(
                row.try_get("d_generation").map_err(|_| corrupt("d_generation"))?,
            )?,
            intent: DesiredState::parse(&text("d_intent")?).ok_or(corrupt("d_intent"))?,
            command_id: text("d_command_id")?,
            dispatched_at: row
                .try_get("d_dispatched_at")
                .map_err(|_| corrupt("d_dispatched_at"))?,
        }),
    };
    Ok(PipelineRecord {
        definition: PipelineDefinition {
            id,
            etl_pipeline_id,
            publication: text("publication")?,
            source_profile: text("source_profile")?,
            source_scope: text("source_scope")?,
            state_profile: text("state_profile")?,
            state_scope: text("state_scope")?,
            destination_profile: text("destination_profile")?,
            destination_scope: text("destination_scope")?,
            destination_namespace: text("destination_namespace")?,
            options,
        },
        desired,
        generation: generation(row.try_get("generation").map_err(|_| corrupt("generation"))?)?,
        failure,
        assignment,
        dispatch,
        resources,
        source_reservation,
        execution_reservation,
        placement: placement.map(|Json(v)| v),
        queue,
        handover: match opt_text("h_id")? {
            None => None,
            Some(id) => Some(ActiveHandover {
                id,
                phase: HandoverPhase::parse(&text("h_phase")?).ok_or(corrupt("h_phase"))?,
                hold: match opt_text("th_worker")? {
                    None => None,
                    Some(worker_id) => Some(TargetHold {
                        worker_id,
                        incarnation: text("th_incarnation")?,
                        reserved_at: row.try_get("th_at").map_err(|_| corrupt("th_at"))?,
                    }),
                },
            }),
        },
        dispatch_frozen_by: opt_text("dispatch_frozen_by")?,
        created_at: row.try_get("created_at").map_err(|_| corrupt("created_at"))?,
        updated_at: row.try_get("updated_at").map_err(|_| corrupt("updated_at"))?,
    })
}

impl Catalog for PgStore {
    async fn create(
        &self,
        definition: PipelineDefinition,
        resources: Option<Resources>,
    ) -> Result<Created, StoreError> {
        match self.run_mutation(&Mutation::Create { definition, resources }).await? {
            Applied::Created(c) => Ok(c),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn get(&self, id: &PipelineId) -> Result<PipelineRecord, StoreError> {
        self.fetch_optional(id).await?.ok_or_else(|| StoreError::NotFound(id.clone()))
    }

    async fn list(&self) -> Result<Vec<PipelineRecord>, StoreError> {
        let sql = format!("SELECT {COLUMNS} FROM pipelines p {JOIN} ORDER BY p.id");
        let rows =
            self.bounded(sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(&self.pool)).await?;
        rows.iter().map(decode).collect()
    }

    async fn set_desired(
        &self,
        id: &PipelineId,
        desired: DesiredState,
    ) -> Result<IntentChange, StoreError> {
        match self
            .run_mutation(&Mutation::SetDesired {
                id: id.clone(),
                desired,
                expected_generation: None,
            })
            .await?
        {
            Applied::Intent(c) => Ok(c),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn retry(
        &self,
        id: &PipelineId,
        expected_generation: u64,
    ) -> Result<PipelineRecord, StoreError> {
        match self.run_mutation(&Mutation::Retry { id: id.clone(), expected_generation }).await? {
            Applied::Retried(r) => Ok(r),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn record_failure(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        marker: &FailureMarker,
    ) -> Result<bool, StoreError> {
        let generation = i64::try_from(marker.generation).map_err(|_| corrupt("generation"))?;
        let update = sqlx::query(
            "UPDATE pipelines SET failure_generation = $2, failure_run = $3, failure_kind = $4, \
             failure_message = $5, failure_cleanup = $6, failure_at = $7 \
             WHERE id = $1 AND generation = $2 AND desired_state = 'running' \
             AND failure_generation IS DISTINCT FROM $2 AND assignment_id = $8",
        )
        .bind(id.as_str())
        .bind(generation)
        .bind(&marker.run)
        .bind(&marker.kind)
        .bind(&marker.message)
        .bind(if marker.cleanup_confirmed { "confirmed" } else { "unconfirmed" })
        .bind(marker.at)
        .bind(assignment_id)
        .execute(&self.pool);
        if self.bounded(update).await?.rows_affected() == 1 {
            return Ok(true);
        }
        let current = self.get(id).await?;
        Ok(current.is_blocked()
            && current.generation == marker.generation
            && current.assignment.is_some_and(|a| a.assignment_id == assignment_id))
    }

    async fn assign(
        &self,
        id: &PipelineId,
        worker_id: &str,
        assignment_id: &str,
    ) -> Result<IntentChange, StoreError> {
        let m = Mutation::Assign {
            id: id.clone(),
            worker_id: worker_id.to_owned(),
            assignment_id: assignment_id.to_owned(),
        };
        match self.run_mutation(&m).await? {
            Applied::Assigned(c) => Ok(c),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn record_dispatch(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        dispatch: &Dispatch,
    ) -> Result<bool, StoreError> {
        let generation = i64::try_from(dispatch.generation).map_err(|_| corrupt("generation"))?;
        let insert = sqlx::query(
            "INSERT INTO dispatches (pipeline_id, worker_id, incarnation, generation, intent, \
             command_id) \
             SELECT p.id, p.worker_id, w.authorized_incarnation, p.generation, p.desired_state, $6 \
             FROM pipelines p JOIN workers w ON w.id = p.worker_id \
             WHERE p.id = $1 AND p.assignment_id = $2 AND p.worker_id = $3 \
             AND w.authorized_incarnation = $4 AND w.blocked_incarnation IS NULL \
             AND p.generation = $5 AND p.desired_state = $7 \
             AND p.dispatch_frozen_by IS NULL \
             AND ($7 = 'stopped' OR EXISTS (SELECT 1 FROM execution_reservations er \
                  WHERE er.pipeline_id = p.id AND er.worker_id = p.worker_id \
                  AND er.incarnation = w.authorized_incarnation)) \
             FOR SHARE OF p \
             ON CONFLICT (pipeline_id) DO UPDATE SET worker_id = EXCLUDED.worker_id, \
             incarnation = EXCLUDED.incarnation, generation = EXCLUDED.generation, \
             intent = EXCLUDED.intent, command_id = EXCLUDED.command_id, dispatched_at = now() \
             WHERE dispatches.generation <= EXCLUDED.generation",
        )
        .bind(id.as_str())
        .bind(assignment_id)
        .bind(&dispatch.worker_id)
        .bind(&dispatch.incarnation)
        .bind(generation)
        .bind(&dispatch.command_id)
        .bind(dispatch.intent.as_str())
        .execute(&self.pool);
        Ok(self.bounded(insert).await?.rows_affected() == 1)
    }

    async fn workers(&self) -> Result<Vec<WorkerRecord>, StoreError> {
        let sql = format!("SELECT {WORKER_COLUMNS} FROM workers ORDER BY id");
        let rows =
            self.bounded(sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(&self.pool)).await?;
        rows.iter().map(decode_worker).collect()
    }

    async fn authorize_worker(
        &self,
        worker_id: &str,
        incarnation: &str,
    ) -> Result<WorkerRecord, StoreError> {
        let sql = format!(
            "WITH ins AS (INSERT INTO workers (id, authorized_incarnation) VALUES ($1, $2) \
             ON CONFLICT (id) DO NOTHING RETURNING {WORKER_COLUMNS}) \
             SELECT {WORKER_COLUMNS} FROM ins UNION ALL \
             SELECT {WORKER_COLUMNS} FROM workers WHERE id = $1 AND NOT EXISTS (SELECT 1 FROM ins)"
        );
        let row = self
            .bounded(
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(worker_id)
                    .bind(incarnation)
                    .fetch_one(&self.pool),
            )
            .await?;
        decode_worker(&row)
    }

    async fn recover_worker(&self, r: &Recovery) -> Result<(WorkerRecord, bool), StoreError> {
        match self.run_mutation(&Mutation::Recover(r.clone())).await? {
            Applied::Recovered(w, c) => Ok((w, c)),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn declare_resources(
        &self,
        id: &PipelineId,
        resources: &Resources,
    ) -> Result<IntentChange, StoreError> {
        let m = Mutation::Declare { id: id.clone(), resources: resources.clone() };
        match self.run_mutation(&m).await? {
            Applied::Declared(c) => Ok(c),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn sync_budgets(&self, budgets: &Budgets) -> Result<(), StoreError> {
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            sync_budgets_in(&mut tx, budgets).await?;
            tx.commit().await
        };
        self.retrying("sync_budgets", work).await
    }

    async fn budgets(&self) -> Result<Budgets, StoreError> {
        let sources = self
            .bounded(
                sqlx::query("SELECT cluster_id, managed_slot_budget, revision FROM source_budgets")
                    .fetch_all(&self.pool),
            )
            .await?;
        let workers = self
            .bounded(
                sqlx::query("SELECT worker_id, execution_limit, revision FROM worker_budgets")
                    .fetch_all(&self.pool),
            )
            .await?;
        let mut budgets = Budgets::default();
        for row in &sources {
            budgets.revision = row.try_get("revision").map_err(|_| corrupt("revision"))?;
            budgets.sources.insert(
                row.try_get("cluster_id").map_err(|_| corrupt("cluster_id"))?,
                units(row.try_get("managed_slot_budget").map_err(|_| corrupt("budget"))?)?,
            );
        }
        for row in &workers {
            budgets.revision = row.try_get("revision").map_err(|_| corrupt("revision"))?;
            budgets.workers.insert(
                row.try_get("worker_id").map_err(|_| corrupt("worker_id"))?,
                units(row.try_get("execution_limit").map_err(|_| corrupt("limit"))?)?,
            );
        }
        Ok(budgets)
    }

    async fn place(&self, p: &Placement) -> Result<PlaceOutcome, StoreError> {
        let id = p.pipeline_id.as_str();
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let cluster: Option<Option<String>> =
                sqlx::query_scalar("SELECT source_cluster_id FROM pipelines WHERE id = $1")
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?;
            let Some(Some(cluster)) = cluster else {
                return Ok(Err(stale("pipeline missing or without a resource declaration")));
            };
            let source = source_budget(&mut tx, &cluster).await?;
            let worker = worker_budget(&mut tx, &p.worker_id).await?;
            if let Some(r) = stale_config(&mut tx, &p.config_revision).await? {
                return Ok(Err(r));
            }
            let Some(row) = lock_pipeline(&mut tx, id).await? else {
                return Ok(Err(stale("pipeline deleted")));
            };
            let bound: Option<String> = row.try_get("worker_id")?;
            let desired: String = row.try_get("desired_state")?;
            let current_gen: i64 = row.try_get("generation")?;
            let failed: Option<i64> = row.try_get("failure_generation")?;
            let demand: i32 = row.try_get("slot_demand")?;
            let current: Option<String> = row.try_get("source_cluster_id")?;
            if bound.is_some() {
                return Ok(Err(stale("already bound")));
            }
            if desired != "running" || current_gen != sql_generation(p.expected_generation) {
                return Ok(Err(stale("intent changed since the decision")));
            }
            if failed == Some(current_gen) {
                return Ok(Err(stale("current generation is blocked by a terminal failure")));
            }
            if current.as_deref() != Some(cluster.as_str()) {
                return Ok(Err(stale("resource declaration changed")));
            }
            let authorized: Option<String> = sqlx::query_scalar(
                "SELECT authorized_incarnation FROM workers WHERE id = $1 \
                     AND blocked_incarnation IS NULL",
            )
            .bind(&p.worker_id)
            .fetch_optional(&mut *tx)
            .await?;
            if authorized.as_deref() != Some(p.incarnation.as_str()) {
                return Ok(Err(AllocationRejection::NotAuthorized));
            }
            if in_maintenance(&mut tx, &p.worker_id).await? {
                return Ok(Err(AllocationRejection::Maintenance));
            }
            if let Err(r) = source_fits(&cluster, source, demand) {
                return Ok(Err(r));
            }
            if let Err(r) = worker_fits(&p.worker_id, worker, p.reported_limit) {
                return Ok(Err(r));
            }
            sqlx::query(
                "UPDATE pipelines SET worker_id = $2, assignment_id = $3, assigned_at = now(), \
                 assignment_origin = 'automatic', placement = $4, assignment_generation = 1 \
                 WHERE id = $1",
            )
            .bind(id)
            .bind(&p.worker_id)
            .bind(&p.assignment_id)
            .bind(Json(&p.decision))
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO source_reservations (pipeline_id, source_cluster_id, slot_demand) \
                 VALUES ($1, $2, $3)",
            )
            .bind(id)
            .bind(&cluster)
            .bind(demand)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO execution_reservations (pipeline_id, worker_id, incarnation, \
                 generation, origin) VALUES ($1, $2, $3, $4, 'placement')",
            )
            .bind(id)
            .bind(&p.worker_id)
            .bind(&p.incarnation)
            .bind(current_gen)
            .execute(&mut *tx)
            .await?;
            let row = fetch_in(&mut tx, id).await?;
            tx.commit().await?;
            Ok(Ok(row))
        };
        match self.retrying("place", work).await? {
            Ok(Some(row)) => Ok(PlaceOutcome::Placed(Box::new(decode(&row)?))),
            Ok(None) => Err(StoreError::NotFound(p.pipeline_id.clone())),
            Err(rejection) => Ok(PlaceOutcome::Rejected(rejection)),
        }
    }

    async fn admit(&self, a: &Admission) -> Result<AdmitOutcome, StoreError> {
        let id = a.pipeline_id.as_str();
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let worker = worker_budget(&mut tx, &a.worker_id).await?;
            if let Some(r) = stale_config(&mut tx, &a.config_revision).await? {
                return Ok(AdmitOutcome::Rejected(r));
            }
            let Some(row) = lock_pipeline(&mut tx, id).await? else {
                return Ok(AdmitOutcome::Rejected(stale("pipeline deleted")));
            };
            let bound: Option<String> = row.try_get("worker_id")?;
            let assignment: Option<String> = row.try_get("assignment_id")?;
            let desired: String = row.try_get("desired_state")?;
            let current_gen: i64 = row.try_get("generation")?;
            let failed: Option<i64> = row.try_get("failure_generation")?;
            if bound.as_deref() != Some(a.worker_id.as_str())
                || assignment.as_deref() != Some(a.assignment_id.as_str())
            {
                return Ok(AdmitOutcome::Rejected(stale("binding changed")));
            }
            if desired != "running"
                || current_gen != sql_generation(a.generation)
                || failed == Some(current_gen)
            {
                return Ok(AdmitOutcome::Rejected(stale("intent changed or blocked")));
            }
            let frozen: Option<String> = row.try_get("dispatch_frozen_by")?;
            if let Some(handover) = frozen {
                return Ok(AdmitOutcome::Rejected(stale(&format!(
                    "handover {handover} froze this assignment"
                ))));
            }
            let held: Option<String> = sqlx::query_scalar(
                "SELECT source_cluster_id FROM source_reservations WHERE pipeline_id = $1",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
            if held.is_none() {
                return Ok(AdmitOutcome::Rejected(AllocationRejection::NotConfigured {
                    message: "the binding holds no source reservation; declare its resources"
                        .into(),
                }));
            }
            let authorized: Option<String> = sqlx::query_scalar(
                "SELECT authorized_incarnation FROM workers WHERE id = $1 \
                     AND blocked_incarnation IS NULL",
            )
            .bind(&a.worker_id)
            .fetch_optional(&mut *tx)
            .await?;
            if authorized.as_deref() != Some(a.incarnation.as_str()) {
                return Ok(AdmitOutcome::Rejected(AllocationRejection::NotAuthorized));
            }
            if in_maintenance(&mut tx, &a.worker_id).await? {
                return Ok(AdmitOutcome::Rejected(AllocationRejection::Maintenance));
            }
            let retained = sqlx::query(
                "UPDATE execution_reservations SET generation = $2 \
                 WHERE pipeline_id = $1 AND worker_id = $3",
            )
            .bind(id)
            .bind(current_gen)
            .bind(&a.worker_id)
            .execute(&mut *tx)
            .await?
            .rows_affected()
                == 1;
            if retained {
                tx.commit().await?;
                return Ok(AdmitOutcome::AlreadyReserved);
            }
            if let Err(r) = worker_fits(&a.worker_id, worker, a.reported_limit) {
                return Ok(AdmitOutcome::Rejected(r));
            }
            sqlx::query(
                "INSERT INTO execution_reservations (pipeline_id, worker_id, incarnation, \
                 generation, origin) VALUES ($1, $2, $3, $4, 'admission')",
            )
            .bind(id)
            .bind(&a.worker_id)
            .bind(&a.incarnation)
            .bind(current_gen)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(AdmitOutcome::Reserved)
        };
        self.retrying("admit", work).await
    }

    async fn release_execution(
        &self,
        id: &PipelineId,
        assignment_id: &str,
        generation: u64,
    ) -> Result<bool, StoreError> {
        let delete = sqlx::query(
            "DELETE FROM execution_reservations e USING pipelines p \
             WHERE e.pipeline_id = p.id AND p.id = $1 AND p.generation = $2 \
             AND p.assignment_id = $3 AND p.dispatch_frozen_by IS NULL \
             AND (p.desired_state = 'stopped' OR p.failure_generation = $2)",
        )
        .bind(id.as_str())
        .bind(sql_generation(generation))
        .bind(assignment_id)
        .execute(&self.pool);
        Ok(self.bounded(delete).await?.rows_affected() == 1)
    }

    async fn request_handover(
        &self,
        r: &HandoverRequest,
    ) -> Result<(HandoverRecord, bool), StoreError> {
        match self.run_mutation(&Mutation::RequestHandover(r.clone())).await? {
            Applied::Handover(h, c) => Ok((h, c)),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn handover(&self, id: &str) -> Result<HandoverRecord, StoreError> {
        let sql = format!(
            "SELECT {HANDOVER_COLUMNS} FROM handovers h \
             LEFT JOIN target_holds th ON th.handover_id = h.id WHERE h.id = $1"
        );
        let row = self
            .bounded(sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id).fetch_optional(&self.pool))
            .await?;
        match row {
            Some(row) => decode_handover(&row),
            None => Err(StoreError::HandoverNotFound(id.to_owned())),
        }
    }

    async fn handovers(
        &self,
        active_only: bool,
        limit: usize,
    ) -> Result<Vec<HandoverRecord>, StoreError> {
        let sql = format!(
            "SELECT {HANDOVER_COLUMNS} FROM handovers h \
             LEFT JOIN target_holds th ON th.handover_id = h.id \
             WHERE NOT $1 OR h.phase NOT IN ('completed', 'cancelled') \
             ORDER BY h.created_at DESC, h.id LIMIT $2"
        );
        let rows = self
            .bounded(
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(active_only)
                    .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                    .fetch_all(&self.pool),
            )
            .await?;
        rows.iter().map(decode_handover).collect()
    }

    async fn handover_events(&self, id: &str) -> Result<Vec<HandoverEvent>, StoreError> {
        let rows = self
            .bounded(
                sqlx::query(
                    "SELECT at, phase, message FROM handover_events WHERE handover_id = $1 \
                     ORDER BY id",
                )
                .bind(id)
                .fetch_all(&self.pool),
            )
            .await?;
        rows.iter()
            .map(|row| {
                Ok(HandoverEvent {
                    at: row.try_get("at").map_err(|_| corrupt("at"))?,
                    phase: HandoverPhase::parse(
                        &row.try_get::<String, _>("phase").map_err(|_| corrupt("phase"))?,
                    )
                    .ok_or(corrupt("phase"))?,
                    message: row.try_get("message").map_err(|_| corrupt("message"))?,
                })
            })
            .collect()
    }

    async fn reserve_target(&self, t: &TargetReservation) -> Result<HandoverRecord, StoreError> {
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let pipeline: Option<String> =
                sqlx::query_scalar("SELECT pipeline_id FROM handovers WHERE id = $1")
                    .bind(&t.handover_id)
                    .fetch_optional(&mut *tx)
                    .await?;
            let Some(pipeline) = pipeline else { return Ok(Err(None)) };
            // Lock order: worker budget, pipeline, handover.
            let budget = worker_budget(&mut tx, &t.worker_id).await?;
            let row = lock_pipeline(&mut tx, &pipeline).await?;
            let Some(h) = lock_handover(&mut tx, &t.handover_id).await? else {
                return Ok(Err(None));
            };
            let reject = |r: HandoverRejection| Ok(Err(Some(r)));
            if h.phase != HandoverPhase::WaitingForTarget {
                return reject(HandoverRejection::Phase {
                    phase: h.phase,
                    message: "a target is reserved only while waiting for one".into(),
                });
            }
            if h.revision != t.revision {
                return reject(HandoverRejection::Stale {
                    message: "handover revision is stale".into(),
                });
            }
            let current: Option<String> = match &row {
                Some(row) => row.try_get("assignment_id")?,
                None => None,
            };
            if current.as_deref() != Some(h.origin.assignment_id.as_str()) {
                return reject(HandoverRejection::Stale {
                    message: "the origin assignment changed".into(),
                });
            }
            if t.worker_id == h.origin.worker_id {
                return reject(HandoverRejection::Stale {
                    message: "the target must differ from the origin worker".into(),
                });
            }
            let authorized: Option<String> = sqlx::query_scalar(
                "SELECT authorized_incarnation FROM workers WHERE id = $1 \
                     AND blocked_incarnation IS NULL",
            )
            .bind(&t.worker_id)
            .fetch_optional(&mut *tx)
            .await?;
            if authorized.as_deref() != Some(t.incarnation.as_str()) {
                return reject(HandoverRejection::Allocation(AllocationRejection::NotAuthorized));
            }
            if in_maintenance(&mut tx, &t.worker_id).await? {
                return reject(HandoverRejection::Allocation(AllocationRejection::Maintenance));
            }
            if let Err(r) = worker_fits(&t.worker_id, budget, t.reported_limit) {
                return reject(HandoverRejection::Allocation(r));
            }
            sqlx::query(
                "INSERT INTO target_holds (handover_id, pipeline_id, worker_id, incarnation) \
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(&t.handover_id)
            .bind(&pipeline)
            .bind(&t.worker_id)
            .bind(&t.incarnation)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE handovers SET phase = 'target_reserved', revision = revision + 1, \
                 target_worker_id = $2, target_incarnation = $3, blocker = NULL, \
                 blocker_message = NULL, updated_at = now() WHERE id = $1",
            )
            .bind(&t.handover_id)
            .bind(&t.worker_id)
            .bind(&t.incarnation)
            .execute(&mut *tx)
            .await?;
            let message = format!("target hold reserved on {}/{}", t.worker_id, t.incarnation);
            event(&mut tx, &t.handover_id, HandoverPhase::TargetReserved, &message).await?;
            let updated = fetch_handover(&mut tx, &t.handover_id).await?;
            tx.commit().await?;
            Ok(Ok(updated.ok_or(sqlx::Error::RowNotFound)?))
        };
        handover_result(self.retrying("reserve_target", work).await?, &t.handover_id)
    }

    async fn advance_handover(
        &self,
        id: &str,
        revision: Option<u64>,
        step: &Advance,
    ) -> Result<HandoverRecord, StoreError> {
        let m = Mutation::AdvanceHandover { id: id.to_owned(), revision, step: step.clone() };
        match self.run_mutation(&m).await? {
            Applied::Advanced(h) => Ok(h),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn cutover(&self, c: &Cutover) -> Result<HandoverRecord, StoreError> {
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            let found: Option<(String, Option<String>)> =
                sqlx::query_as("SELECT pipeline_id, target_worker_id FROM handovers WHERE id = $1")
                    .bind(&c.handover_id)
                    .fetch_optional(&mut *tx)
                    .await?;
            let Some((pipeline, Some(target))) = found else { return Ok(Err(None)) };
            // Lock order: worker budget, pipeline, handover.
            worker_budget(&mut tx, &target).await?;
            let Some(row) = lock_pipeline(&mut tx, &pipeline).await? else {
                return Ok(Err(None));
            };
            let Some(h) = lock_handover(&mut tx, &c.handover_id).await? else {
                return Ok(Err(None));
            };
            let reject = |r: HandoverRejection| Ok(Err(Some(r)));
            if h.phase != HandoverPhase::OriginSafe {
                return reject(HandoverRejection::Phase {
                    phase: h.phase,
                    message: "cutover requires accepted origin evidence".into(),
                });
            }
            if h.revision != c.revision {
                return reject(HandoverRejection::Stale {
                    message: "handover revision is stale".into(),
                });
            }
            let assignment: Option<String> = row.try_get("assignment_id")?;
            let agen: Option<i64> = row.try_get("assignment_generation")?;
            if assignment.as_deref() != Some(h.origin.assignment_id.as_str())
                || agen != Some(sql_generation(h.origin.assignment_generation))
            {
                return reject(HandoverRejection::Stale {
                    message: "the origin assignment changed".into(),
                });
            }
            let hold = h.hold.clone().filter(|hold| hold.worker_id == target);
            let authorized: Option<String> = sqlx::query_scalar(
                "SELECT authorized_incarnation FROM workers WHERE id = $1 \
                     AND blocked_incarnation IS NULL",
            )
            .bind(&target)
            .fetch_optional(&mut *tx)
            .await?;
            let valid = hold.as_ref().is_some_and(|hold| {
                hold.incarnation == c.target_incarnation
                    && authorized.as_deref() == Some(c.target_incarnation.as_str())
            });
            if !valid {
                return reject(HandoverRejection::Allocation(AllocationRejection::NotAuthorized));
            }
            if in_maintenance(&mut tx, &target).await? {
                return reject(HandoverRejection::Allocation(AllocationRejection::Maintenance));
            }
            let origin: String = row.try_get("assignment_origin")?;
            let assigned_at: chrono::DateTime<chrono::Utc> = row.try_get("assigned_at")?;
            sqlx::query(
                "INSERT INTO assignment_history (assignment_id, pipeline_id, assignment_generation, \
                 worker_id, origin, assigned_at, handover_id) VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&h.origin.assignment_id)
            .bind(&pipeline)
            .bind(agen)
            .bind(&h.origin.worker_id)
            .bind(&origin)
            .bind(assigned_at)
            .bind(&c.handover_id)
            .execute(&mut *tx)
            .await?;
            let next_gen = agen.unwrap_or(0) + 1;
            sqlx::query(
                "UPDATE pipelines SET worker_id = $2, assignment_id = $3, \
                 assignment_generation = $4, assigned_at = now(), assignment_origin = 'handover', \
                 dispatch_frozen_by = NULL, updated_at = now() WHERE id = $1",
            )
            .bind(&pipeline)
            .bind(&target)
            .bind(&c.new_assignment_id)
            .bind(next_gen)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE commands SET state = CASE WHEN may_have_escaped THEN 'superseded' \
                 ELSE 'superseded_unsent' END, last_outcome = 'superseded: cutover', \
                 updated_at = now() WHERE pipeline_id = $1 AND assignment_id = $2 \
                 AND kind = 'apply' AND state IN ('ready', 'awaiting_observation')",
            )
            .bind(&pipeline)
            .bind(&h.origin.assignment_id)
            .execute(&mut *tx)
            .await?;
            // The origin is safe: its unit and last command are history now.
            for table in ["dispatches", "execution_reservations"] {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE pipeline_id = $1"
                )))
                .bind(&pipeline)
                .execute(&mut *tx)
                .await?;
            }
            let desired: String = row.try_get("desired_state")?;
            let current_gen: i64 = row.try_get("generation")?;
            let failed: Option<i64> = row.try_get("failure_generation")?;
            let runnable = desired == "running" && failed != Some(current_gen);
            if runnable {
                sqlx::query(
                    "INSERT INTO execution_reservations (pipeline_id, worker_id, incarnation, \
                     generation, origin) VALUES ($1, $2, $3, $4, 'handover')",
                )
                .bind(&pipeline)
                .bind(&target)
                .bind(&c.target_incarnation)
                .bind(current_gen)
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query("DELETE FROM target_holds WHERE handover_id = $1")
                .bind(&c.handover_id)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "UPDATE handovers SET phase = 'cutover_committed', revision = revision + 1, \
                 new_assignment_id = $2, new_assignment_generation = $3, cutover_at = now(), \
                 target_incarnation = $4, blocker = NULL, blocker_message = NULL, \
                 updated_at = now() WHERE id = $1",
            )
            .bind(&c.handover_id)
            .bind(&c.new_assignment_id)
            .bind(next_gen)
            .bind(&c.target_incarnation)
            .execute(&mut *tx)
            .await?;
            let message = format!(
                "cutover: {} retired; {} (generation {next_gen}) on {target}; {}",
                h.origin.assignment_id,
                c.new_assignment_id,
                if runnable { "hold converted to the execution unit" } else { "hold released" }
            );
            event(&mut tx, &c.handover_id, HandoverPhase::CutoverCommitted, &message).await?;
            let updated = fetch_handover(&mut tx, &c.handover_id).await?;
            tx.commit().await?;
            Ok(Ok(updated.ok_or(sqlx::Error::RowNotFound)?))
        };
        handover_result(self.retrying("cutover", work).await?, &c.handover_id)
    }

    async fn set_handover_blocker(
        &self,
        id: &str,
        blocker: Option<(&str, &str)>,
    ) -> Result<(), StoreError> {
        let update = sqlx::query(
            "UPDATE handovers SET blocker = $2, blocker_message = $3, updated_at = now() \
             WHERE id = $1 AND phase NOT IN ('completed', 'cancelled') \
             AND (blocker, blocker_message) IS DISTINCT FROM ($2, $3)",
        )
        .bind(id)
        .bind(blocker.map(|b| b.0))
        .bind(blocker.map(|b| b.1))
        .execute(&self.pool);
        self.bounded(update).await.map(|_| ())
    }

    async fn assignment_history(
        &self,
        id: &PipelineId,
    ) -> Result<Vec<HistoricalAssignment>, StoreError> {
        let rows = self
            .bounded(
                sqlx::query(
                    "SELECT * FROM assignment_history WHERE pipeline_id = $1 \
                     ORDER BY assignment_generation",
                )
                .bind(id.as_str())
                .fetch_all(&self.pool),
            )
            .await?;
        rows.iter()
            .map(|row| {
                let get = |name: &str| corrupt(name);
                Ok(HistoricalAssignment {
                    assignment_id: row
                        .try_get("assignment_id")
                        .map_err(|_| get("assignment_id"))?,
                    generation: generation(
                        row.try_get("assignment_generation").map_err(|_| get("generation"))?,
                    )?,
                    worker_id: row.try_get("worker_id").map_err(|_| get("worker_id"))?,
                    origin: row.try_get("origin").map_err(|_| get("origin"))?,
                    assigned_at: row.try_get("assigned_at").map_err(|_| get("assigned_at"))?,
                    retired_at: row.try_get("retired_at").map_err(|_| get("retired_at"))?,
                    handover_id: row.try_get("handover_id").map_err(|_| get("handover_id"))?,
                })
            })
            .collect()
    }

    async fn set_maintenance(
        &self,
        worker_id: &str,
        on: bool,
        reason: &str,
    ) -> Result<(WorkerRecord, bool), StoreError> {
        let m = Mutation::Maintenance {
            worker_id: worker_id.to_owned(),
            on,
            reason: reason.to_owned(),
        };
        match self.run_mutation(&m).await? {
            Applied::Maintenance(w, c) => Ok((w, c)),
            other => Err(ops::unexpected(&other)),
        }
    }

    async fn ping(&self) -> Result<(), StoreError> {
        self.bounded(sqlx::query("SELECT 1").execute(&self.pool)).await.map(|_| ())
    }

    async fn mutate(
        &self,
        key: &RequestKey,
        mutation: Mutation,
        respond: impl Fn(&Applied) -> (u16, serde_json::Value) + Send + Sync,
    ) -> Result<Keyed, StoreError> {
        let (m, respond) = (&mutation, &respond);
        let work = || async move {
            let mut tx = self.pool.begin().await?;
            // A concurrent request with the same key waits here until the
            // first one commits or rolls back.
            let fresh = sqlx::query(
                "INSERT INTO api_requests (scope, key, fingerprint, status, response, controller) \
                 VALUES ($1, $2, $3, 0, 'null', $4) ON CONFLICT DO NOTHING",
            )
            .bind(&key.scope)
            .bind(&key.key)
            .bind(&key.fingerprint)
            .bind(&key.controller)
            .execute(&mut *tx)
            .await?
            .rows_affected()
                == 1;
            if !fresh {
                let row = sqlx::query(
                    "SELECT fingerprint, status, response, controller, created_at \
                     FROM api_requests WHERE scope = $1 AND key = $2",
                )
                .bind(&key.scope)
                .bind(&key.key)
                .fetch_one(&mut *tx)
                .await?;
                let fingerprint: String = row.try_get("fingerprint")?;
                if fingerprint != key.fingerprint {
                    return Ok(Err(StoreError::IdempotencyConflict));
                }
                let status: i32 = row.try_get("status")?;
                let Json(body): Json<serde_json::Value> = row.try_get("response")?;
                return Ok(Ok(Keyed::Replayed(StoredResponse {
                    status: u16::try_from(status).unwrap_or(500),
                    body,
                    controller: row.try_get("controller")?,
                    created_at: row.try_get("created_at")?,
                })));
            }
            let applied = match ops::apply_in(&mut tx, m).await? {
                Ok(applied) => applied,
                Err(err) => return Ok(Err(err)),
            };
            let (status, body) = respond(&applied);
            sqlx::query(
                "UPDATE api_requests SET status = $3, response = $4 WHERE scope = $1 AND key = $2",
            )
            .bind(&key.scope)
            .bind(&key.key)
            .bind(i32::from(status))
            .bind(Json(&body))
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(Ok(Keyed::Applied(Box::new(applied))))
        };
        self.retrying("keyed_mutation", work).await?
    }

    async fn apply(&self, mutation: Mutation) -> Result<Applied, StoreError> {
        self.run_mutation(&mutation).await
    }

    async fn stored_response(
        &self,
        key: &RequestKey,
    ) -> Result<Option<StoredResponse>, StoreError> {
        let row = sqlx::query(
            "SELECT fingerprint, status, response, controller, created_at FROM api_requests \
             WHERE scope = $1 AND key = $2",
        )
        .bind(&key.scope)
        .bind(&key.key)
        .fetch_optional(&self.pool);
        let Some(row) = self.bounded(row).await? else { return Ok(None) };
        let fingerprint: String = row.try_get("fingerprint").map_err(|_| corrupt("fingerprint"))?;
        if fingerprint != key.fingerprint {
            return Err(StoreError::IdempotencyConflict);
        }
        let status: i32 = row.try_get("status").map_err(|_| corrupt("status"))?;
        let Json(body): Json<serde_json::Value> =
            row.try_get("response").map_err(|_| corrupt("response"))?;
        Ok(Some(StoredResponse {
            status: u16::try_from(status).unwrap_or(500),
            body,
            controller: row.try_get("controller").map_err(|_| corrupt("controller"))?,
            created_at: row.try_get("created_at").map_err(|_| corrupt("created_at"))?,
        }))
    }

    async fn record_response(
        &self,
        key: &RequestKey,
        status: u16,
        body: &serde_json::Value,
    ) -> Result<(), StoreError> {
        let update = sqlx::query(
            "UPDATE api_requests SET status = $4, response = $5 \
             WHERE scope = $1 AND key = $2 AND fingerprint = $3",
        )
        .bind(&key.scope)
        .bind(&key.key)
        .bind(&key.fingerprint)
        .bind(i32::from(status))
        .bind(Json(body))
        .execute(&self.pool);
        self.bounded(update).await.map(|_| ())
    }

    async fn prepare_command(&self, command: &NewCommand) -> Result<CommandRecord, StoreError> {
        self.prepare_command_impl(command).await
    }

    async fn claim_command(&self, claim: &Claim) -> Result<ClaimOutcome, StoreError> {
        self.claim_command_impl(claim).await
    }

    async fn finish_attempt(&self, result: &AttemptResult) -> Result<bool, StoreError> {
        self.finish_attempt_impl(result).await
    }

    async fn resolve_commands(&self, command_ids: &[String]) -> Result<u64, StoreError> {
        self.resolve_commands_impl(command_ids).await
    }

    async fn supersede_stale_commands(&self) -> Result<u64, StoreError> {
        self.supersede_impl().await
    }

    async fn commands(
        &self,
        pipeline: Option<&PipelineId>,
        pending_only: bool,
        limit: usize,
    ) -> Result<Vec<CommandRecord>, StoreError> {
        self.commands_impl(pipeline, pending_only, limit).await
    }

    async fn command_events(&self, command_id: &str) -> Result<Vec<CommandEvent>, StoreError> {
        self.command_events_impl(command_id).await
    }

    async fn outbox_stats(&self) -> Result<OutboxStats, StoreError> {
        self.outbox_stats_impl().await
    }

    async fn release_claims(&self, controller: &str) -> Result<u64, StoreError> {
        self.release_claims_impl(controller).await
    }

    async fn publish_observation(
        &self,
        report: &ObservationReport,
    ) -> Result<ObservationOutcome, StoreError> {
        self.publish_observation_impl(report).await
    }

    async fn observations(&self) -> Result<Vec<SharedObservation>, StoreError> {
        self.observations_impl().await
    }

    async fn block_worker(
        &self,
        worker_id: &str,
        incarnation: &str,
        controller: &str,
    ) -> Result<bool, StoreError> {
        self.block_worker_impl(worker_id, incarnation, controller).await
    }

    async fn register_controller(&self, boot: &ControllerBoot) -> Result<(), StoreError> {
        self.register_controller_impl(boot).await
    }

    async fn heartbeat_controller(
        &self,
        incarnation: &str,
        stopped: bool,
    ) -> Result<(), StoreError> {
        self.heartbeat_impl(incarnation, stopped).await
    }

    async fn controllers(&self, limit: usize) -> Result<Vec<ControllerRecord>, StoreError> {
        self.controllers_impl(limit).await
    }

    async fn adopt_config(&self, adoption: &ConfigAdoption) -> Result<ConfigOutcome, StoreError> {
        self.adopt_config_impl(adoption).await
    }
}

type Fetched = Result<HandoverRecord, Option<HandoverRejection>>;

fn handover_result(result: Fetched, id: &str) -> Result<HandoverRecord, StoreError> {
    match result {
        Ok(h) => Ok(h),
        Err(None) => Err(StoreError::HandoverNotFound(id.to_owned())),
        Err(Some(r)) => Err(StoreError::HandoverRejected(r)),
    }
}

async fn fetch_handover(tx: &mut Tx<'_>, id: &str) -> Result<Option<HandoverRecord>, sqlx::Error> {
    let sql = format!(
        "SELECT {HANDOVER_COLUMNS} FROM handovers h \
         LEFT JOIN target_holds th ON th.handover_id = h.id WHERE h.id = $1"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id).fetch_optional(&mut **tx).await?;
    row.as_ref().map(decode_handover).transpose().map_err(|e| sqlx::Error::Protocol(e.to_string()))
}

async fn handover_by_request(
    tx: &mut Tx<'_>,
    request_id: &str,
) -> Result<Option<HandoverRecord>, sqlx::Error> {
    let id: Option<String> = sqlx::query_scalar("SELECT id FROM handovers WHERE request_id = $1")
        .bind(request_id)
        .fetch_optional(&mut **tx)
        .await?;
    match id {
        Some(id) => fetch_handover(tx, &id).await,
        None => Ok(None),
    }
}

async fn lock_handover(tx: &mut Tx<'_>, id: &str) -> Result<Option<HandoverRecord>, sqlx::Error> {
    sqlx::query("SELECT 1 FROM handovers WHERE id = $1 FOR UPDATE")
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?;
    fetch_handover(tx, id).await
}

/// Writes every mutable column of a handover decided by `handover::advance`.
async fn write_handover(tx: &mut Tx<'_>, h: &HandoverRecord) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE handovers SET phase = $2, revision = $3, retire_command_id = $4, \
         retire_dispatched_at = $5, evidence = $6, evidence_at = $7, blocker = $8, \
         blocker_message = $9, finished_at = $10, updated_at = $11 WHERE id = $1",
    )
    .bind(&h.id)
    .bind(h.phase.as_str())
    .bind(sql_generation(h.revision))
    .bind(&h.retire_command_id)
    .bind(h.retire_dispatched_at)
    .bind(h.evidence.as_ref().map(Json))
    .bind(h.evidence_at)
    .bind(&h.blocker)
    .bind(&h.blocker_message)
    .bind(h.finished_at)
    .bind(h.updated_at)
    .execute(&mut **tx)
    .await
    .map(|_| ())
}

async fn event(
    tx: &mut Tx<'_>,
    id: &str,
    phase: HandoverPhase,
    message: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO handover_events (handover_id, phase, message) VALUES ($1, $2, $3)")
        .bind(id)
        .bind(phase.as_str())
        .bind(message)
        .execute(&mut **tx)
        .await
        .map(|_| ())
}

fn decode_handover(row: &PgRow) -> Result<HandoverRecord, StoreError> {
    let text = |name: &str| row.try_get::<String, _>(name).map_err(|_| corrupt(name));
    let opt = |name: &str| row.try_get::<Option<String>, _>(name).map_err(|_| corrupt(name));
    let time = |name: &str| {
        row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(name).map_err(|_| corrupt(name))
    };
    let int = |name: &str| row.try_get::<i64, _>(name).map_err(|_| corrupt(name));
    let Json(request): Json<serde_json::Value> =
        row.try_get("request").map_err(|_| corrupt("request"))?;
    let evidence: Option<Json<serde_json::Value>> =
        row.try_get("evidence").map_err(|_| corrupt("evidence"))?;
    let new_gen: Option<i64> = row
        .try_get("new_assignment_generation")
        .map_err(|_| corrupt("new_assignment_generation"))?;
    Ok(HandoverRecord {
        id: text("id")?,
        pipeline_id: PipelineId::new(text("pipeline_id")?).map_err(|_| corrupt("pipeline_id"))?,
        request_id: text("request_id")?,
        request,
        mode: HandoverMode::parse(&text("mode")?).ok_or(corrupt("mode"))?,
        phase: HandoverPhase::parse(&text("phase")?).ok_or(corrupt("phase"))?,
        revision: generation(int("revision")?)?,
        reason: text("reason")?,
        origin: HandoverOrigin {
            worker_id: text("origin_worker_id")?,
            assignment_id: text("origin_assignment_id")?,
            assignment_generation: generation(int("origin_assignment_generation")?)?,
            incarnation: text("origin_incarnation")?,
        },
        requested_target: opt("requested_target")?,
        target_worker_id: opt("target_worker_id")?,
        target_incarnation: opt("target_incarnation")?,
        hold: match opt("th_worker")? {
            None => None,
            Some(worker_id) => Some(TargetHold {
                worker_id,
                incarnation: text("th_incarnation")?,
                reserved_at: row.try_get("th_at").map_err(|_| corrupt("th_at"))?,
            }),
        },
        retire_command_id: opt("retire_command_id")?,
        retire_dispatched_at: time("retire_dispatched_at")?,
        evidence: evidence.map(|Json(v)| v),
        evidence_at: time("evidence_at")?,
        new_assignment_id: opt("new_assignment_id")?,
        new_assignment_generation: new_gen.map(generation).transpose()?,
        blocker: opt("blocker")?,
        blocker_message: opt("blocker_message")?,
        cutover_at: time("cutover_at")?,
        finished_at: time("finished_at")?,
        created_at: row.try_get("created_at").map_err(|_| corrupt("created_at"))?,
        updated_at: row.try_get("updated_at").map_err(|_| corrupt("updated_at"))?,
    })
}

pub(crate) fn declare_outcome(
    record: PipelineRecord,
    resources: &Resources,
    updated: bool,
) -> Result<IntentChange, StoreError> {
    match &record.resources {
        Some(r) if r == resources => Ok(IntentChange { record, changed: updated }),
        Some(r) => Err(StoreError::ResourcesRejected(format!(
            "already declared as {} slot unit(s) on {}; declarations are immutable",
            r.slot_demand, r.source_cluster_id
        ))),
        None => Err(StoreError::ResourcesRejected("declaration was not stored".into())),
    }
}

pub(crate) fn retry_rejection(current: &PipelineRecord, expected: u64) -> RetryRejection {
    if current.desired != DesiredState::Running {
        RetryRejection::NotDesiredRunning
    } else if current.generation != expected {
        RetryRejection::StaleGeneration { current: current.generation }
    } else {
        RetryRejection::NotBlocked
    }
}

fn decode_worker(row: &PgRow) -> Result<WorkerRecord, StoreError> {
    let get = |name: &str| corrupt(name);
    Ok(WorkerRecord {
        id: row.try_get("id").map_err(|_| get("id"))?,
        authorized_incarnation: row
            .try_get("authorized_incarnation")
            .map_err(|_| get("authorized_incarnation"))?,
        authorized_at: row.try_get("authorized_at").map_err(|_| get("authorized_at"))?,
        previous_incarnation: row
            .try_get("previous_incarnation")
            .map_err(|_| get("previous_incarnation"))?,
        recovery_reason: row.try_get("recovery_reason").map_err(|_| get("recovery_reason"))?,
        recovered_at: row.try_get("recovered_at").map_err(|_| get("recovered_at"))?,
        maintenance: row.try_get("maintenance").map_err(|_| get("maintenance"))?,
        maintenance_since: row
            .try_get("maintenance_since")
            .map_err(|_| get("maintenance_since"))?,
        maintenance_reason: row
            .try_get("maintenance_reason")
            .map_err(|_| get("maintenance_reason"))?,
        blocked_incarnation: row
            .try_get("blocked_incarnation")
            .map_err(|_| get("blocked_incarnation"))?,
        blocked_at: row.try_get("blocked_at").map_err(|_| get("blocked_at"))?,
    })
}

pub(crate) fn assign_outcome(
    current: PipelineRecord,
    worker_id: &str,
) -> Result<IntentChange, StoreError> {
    match &current.assignment {
        Some(a) if a.worker_id == worker_id => Ok(IntentChange { record: current, changed: false }),
        Some(a) => Err(StoreError::AssignRejected(AssignRejection::AssignedElsewhere {
            worker_id: a.worker_id.clone(),
        })),
        None => Err(StoreError::AssignRejected(AssignRejection::NotStopped)),
    }
}

pub(crate) fn recovery_outcome(
    current: Option<WorkerRecord>,
    r: &Recovery,
) -> Result<(WorkerRecord, bool), StoreError> {
    match current {
        None => Err(StoreError::RecoveryRejected(RecoveryRejection::NeverAuthorized)),
        Some(w)
            if w.authorized_incarnation == r.replacement_incarnation
                && w.previous_incarnation.as_deref() == Some(r.expected_incarnation.as_str()) =>
        {
            Ok((w, false))
        }
        Some(w) => Err(StoreError::RecoveryRejected(RecoveryRejection::StaleExpected {
            current: w.authorized_incarnation,
        })),
    }
}
