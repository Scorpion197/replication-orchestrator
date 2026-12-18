use std::{future::Future, time::Duration};

use ro_common::{EtlPipelineId, PipelineId, RuntimeOptions, Secret};
use serde::Deserialize;
use sqlx::{
    PgPool, Row,
    postgres::{PgConnectOptions, PgPoolOptions, PgRow},
    types::Json,
};
use tracing::warn;

use crate::{
    AssignRejection, Assignment, Catalog, Created, DesiredState, Dispatch, FailureMarker,
    IdentityConflict, IntentChange, PipelineDefinition, PipelineRecord, Recovery,
    RecoveryRejection, RetryRejection, StoreError, WorkerRecord,
};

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
    d.worker_id AS d_worker_id, d.incarnation AS d_incarnation, d.generation AS d_generation, \
    d.intent AS d_intent, d.command_id AS d_command_id, d.dispatched_at AS d_dispatched_at";

/// `p` is either the table or a data-modifying CTE returning its rows.
const JOIN: &str = "LEFT JOIN dispatches d ON d.pipeline_id = p.id";

const WORKER_COLUMNS: &str = "id, authorized_incarnation, authorized_at, previous_incarnation, \
    recovery_reason, recovered_at";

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
        match tokio::time::timeout(self.op_timeout, op).await {
            Ok(result) => result.map_err(map_err),
            Err(_) => Err(StoreError::Unavailable("operation timed out; outcome unknown".into())),
        }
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
                assigned_at: row.try_get("assigned_at").map_err(|_| corrupt("assigned_at"))?,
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
        created_at: row.try_get("created_at").map_err(|_| corrupt("created_at"))?,
        updated_at: row.try_get("updated_at").map_err(|_| corrupt("updated_at"))?,
    })
}

impl Catalog for PgStore {
    async fn create(&self, definition: PipelineDefinition) -> Result<Created, StoreError> {
        let d = &definition;
        let sql = format!(
            "WITH p AS (INSERT INTO pipelines (id, etl_pipeline_id, publication, source_profile, \
             source_scope, state_profile, state_scope, destination_profile, destination_scope, \
             destination_namespace, options) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING *) \
             SELECT {COLUMNS} FROM p {JOIN}"
        );
        let insert = sqlx::query(sqlx::AssertSqlSafe(sql))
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
            .fetch_one(&self.pool);
        match self.bounded(insert).await {
            Ok(row) => Ok(Created::New(decode(&row)?)),
            Err(StoreError::Conflict(conflict)) => match self.fetch_optional(&d.id).await? {
                Some(existing) if existing.definition == definition => {
                    Ok(Created::Existing(existing))
                }
                Some(_) => Err(StoreError::Conflict(IdentityConflict::Id)),
                None => Err(StoreError::Conflict(conflict)),
            },
            Err(err) => Err(err),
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
        let sql = format!(
            "WITH p AS (UPDATE pipelines SET desired_state = $2, generation = generation + 1, \
             updated_at = now() WHERE id = $1 AND desired_state <> $2 RETURNING *) \
             SELECT {COLUMNS} FROM p {JOIN}"
        );
        let update = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id.as_str())
            .bind(desired.as_str())
            .fetch_optional(&self.pool);
        match self.bounded(update).await? {
            Some(row) => Ok(IntentChange { record: decode(&row)?, changed: true }),
            None => Ok(IntentChange { record: self.get(id).await?, changed: false }),
        }
    }

    async fn retry(
        &self,
        id: &PipelineId,
        expected_generation: u64,
    ) -> Result<PipelineRecord, StoreError> {
        let expected = i64::try_from(expected_generation)
            .map_err(|_| StoreError::RetryRejected(RetryRejection::NotBlocked))?;
        let sql = format!(
            "WITH p AS (UPDATE pipelines SET generation = generation + 1, updated_at = now() \
             WHERE id = $1 AND generation = $2 AND desired_state = 'running' \
             AND failure_generation = $2 RETURNING *) SELECT {COLUMNS} FROM p {JOIN}"
        );
        let update = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id.as_str())
            .bind(expected)
            .fetch_optional(&self.pool);
        if let Some(row) = self.bounded(update).await? {
            return decode(&row);
        }
        let current = self.get(id).await?;
        Err(StoreError::RetryRejected(retry_rejection(&current, expected_generation)))
    }

    async fn record_failure(
        &self,
        id: &PipelineId,
        marker: &FailureMarker,
    ) -> Result<bool, StoreError> {
        let generation = i64::try_from(marker.generation).map_err(|_| corrupt("generation"))?;
        let update = sqlx::query(
            "UPDATE pipelines SET failure_generation = $2, failure_run = $3, failure_kind = $4, \
             failure_message = $5, failure_cleanup = $6, failure_at = $7 \
             WHERE id = $1 AND generation = $2 AND desired_state = 'running' \
             AND failure_generation IS DISTINCT FROM $2",
        )
        .bind(id.as_str())
        .bind(generation)
        .bind(&marker.run)
        .bind(&marker.kind)
        .bind(&marker.message)
        .bind(if marker.cleanup_confirmed { "confirmed" } else { "unconfirmed" })
        .bind(marker.at)
        .execute(&self.pool);
        if self.bounded(update).await?.rows_affected() == 1 {
            return Ok(true);
        }
        let current = self.get(id).await?;
        Ok(current.is_blocked() && current.generation == marker.generation)
    }

    async fn assign(
        &self,
        id: &PipelineId,
        worker_id: &str,
        assignment_id: &str,
    ) -> Result<IntentChange, StoreError> {
        let sql = format!(
            "WITH p AS (UPDATE pipelines SET worker_id = $2, assignment_id = $3, \
             assigned_at = now() WHERE id = $1 AND worker_id IS NULL \
             AND desired_state = 'stopped' RETURNING *) SELECT {COLUMNS} FROM p {JOIN}"
        );
        let update = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id.as_str())
            .bind(worker_id)
            .bind(assignment_id)
            .fetch_optional(&self.pool);
        if let Some(row) = self.bounded(update).await? {
            return Ok(IntentChange { record: decode(&row)?, changed: true });
        }
        let current = self.get(id).await?;
        assign_outcome(current, worker_id)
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
             AND w.authorized_incarnation = $4 AND p.generation = $5 AND p.desired_state = $7 \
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
        let sql = format!(
            "UPDATE workers SET authorized_incarnation = $3, previous_incarnation = $2, \
             recovery_reason = $4, recovered_at = now(), authorized_at = now() \
             WHERE id = $1 AND authorized_incarnation = $2 RETURNING {WORKER_COLUMNS}"
        );
        let update = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&r.worker_id)
            .bind(&r.expected_incarnation)
            .bind(&r.replacement_incarnation)
            .bind(&r.reason)
            .fetch_optional(&self.pool);
        if let Some(row) = self.bounded(update).await? {
            return Ok((decode_worker(&row)?, true));
        }
        let current = self.workers().await?.into_iter().find(|w| w.id == r.worker_id);
        recovery_outcome(current, r)
    }

    async fn ping(&self) -> Result<(), StoreError> {
        self.bounded(sqlx::query("SELECT 1").execute(&self.pool)).await.map(|_| ())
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
