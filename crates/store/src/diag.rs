//! Read-only diagnostic queries for the collector. Every query runs in a
//! `READ ONLY` transaction with a statement timeout; nothing here writes.
//!
//! Missing values stay `None`: a NULL position or an unreadable column is
//! unknown, never zero.

use std::collections::BTreeMap;

use sqlx::{PgPool, Row, postgres::PgConnectOptions};

/// A failed diagnostic read: a fixed class and a detail without endpoints
/// or credentials.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{class}: {detail}")]
pub struct DiagError {
    pub class: &'static str,
    pub detail: String,
}

impl DiagError {
    pub fn new(class: &'static str, detail: impl Into<String>) -> Self {
        Self { class, detail: detail.into() }
    }
}

/// One consistent snapshot of the orchestration catalog.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CatalogSnapshot {
    /// (desired, condition) -> count.
    pub pipelines: BTreeMap<(String, String), u64>,
    /// work kind -> (count, oldest age in seconds; None when empty).
    pub pending: BTreeMap<String, (u64, Option<f64>)>,
    /// (phase, blocker or "none") -> count, active handovers only.
    pub handovers: BTreeMap<(String, String), u64>,
    /// phase -> oldest age in the phase, seconds.
    pub oldest_handover: BTreeMap<String, f64>,
    /// worker -> (limit, execution reservations, target holds).
    pub workers: BTreeMap<String, (u64, u64, u64)>,
    /// cluster -> (budget, reserved).
    pub sources: BTreeMap<String, (u64, u64)>,
    /// freshness -> roster workers.
    pub observations: BTreeMap<String, u64>,
    /// reason -> pipelines.
    pub blockers: BTreeMap<String, u64>,
    /// Pipelines observed running in a fresh shared observation:
    /// (source cluster, ETL pipeline id).
    pub observed_running: Vec<(String, String)>,
}

/// One managed logical slot on a source cluster.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotRow {
    pub slot_name: String,
    pub active: bool,
    /// `wal_status`, when the server reports it.
    pub wal_status: Option<String>,
    pub restart_distance: Option<i64>,
    pub flush_distance: Option<i64>,
}

/// Source diagnostics of one cluster, read on that cluster only.
#[derive(Debug, Clone, PartialEq)]
pub struct SourceSnapshot {
    /// Identifies the cluster's lineage; distances are never compared across lineages.
    pub system_identifier: Option<String>,
    pub in_recovery: bool,
    pub wal_position: Option<i64>,
    pub slots: Vec<SlotRow>,
}

/// Fresh means sampled within this many seconds (database clock).
pub const OBSERVATION_FRESH_SECONDS: f64 = 30.0;

fn db(err: sqlx::Error) -> DiagError {
    match &err {
        sqlx::Error::Database(e) => {
            let code = e.code().unwrap_or_default().into_owned();
            let class = match code.as_str() {
                "57014" => "timeout",
                "42501" => "permission",
                "42883" | "42P01" | "0A000" => "unsupported",
                "25006" => "permission",
                c if c.starts_with("08") || c.starts_with("57") || c.starts_with("53") => {
                    "unavailable"
                }
                _ => "other",
            };
            DiagError::new(class, format!("database error {code}"))
        }
        sqlx::Error::PoolTimedOut => DiagError::new("timeout", "no connection within the timeout"),
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::PoolClosed => {
            DiagError::new("unavailable", "connection failed")
        }
        _ => DiagError::new("other", "unexpected client error"),
    }
}

/// A small read-only pool for one diagnostic target.
pub fn pool(options: PgConnectOptions, timeout_ms: u64) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_millis(timeout_ms))
        .connect_lazy_with(options.application_name("ro-collector"))
}

async fn read_only(
    pool: &PgPool,
    timeout_ms: u64,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, DiagError> {
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query(sqlx::AssertSqlSafe(format!("SET LOCAL statement_timeout = {timeout_ms}")))
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    Ok(tx)
}

fn count(n: i64) -> u64 {
    u64::try_from(n).unwrap_or(0)
}

/// Reads every catalog aggregate in one repeatable-read snapshot.
pub async fn catalog(pool: &PgPool, timeout_ms: u64) -> Result<CatalogSnapshot, DiagError> {
    let mut tx = read_only(pool, timeout_ms).await?;
    let mut s = CatalogSnapshot::default();

    let rows = sqlx::query(
        "SELECT p.desired_state, CASE \
           WHEN p.failure_generation = p.generation THEN 'terminal_failure' \
           WHEN p.dispatch_frozen_by IS NOT NULL THEN 'handover' \
           WHEN p.desired_state = 'running' AND p.worker_id IS NULL THEN 'unplaced' \
           WHEN p.desired_state = 'running' AND er.pipeline_id IS NULL THEN 'waiting_admission' \
           WHEN p.desired_state = 'running' THEN 'admitted' \
           WHEN er.pipeline_id IS NOT NULL THEN 'stopping' \
           ELSE 'stopped' END AS condition, count(*) \
         FROM pipelines p LEFT JOIN execution_reservations er ON er.pipeline_id = p.id \
         GROUP BY 1, 2",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for r in rows {
        s.pipelines.insert((r.get(0), r.get(1)), count(r.get(2)));
    }

    // Pending work: every kind is listed, with a NULL age when empty.
    let rows = sqlx::query(
        "SELECT k.kind, count(x.at), EXTRACT(EPOCH FROM now() - min(x.at))::float8 FROM \
           (VALUES ('command_ready'), ('command_claimed'), ('command_awaiting'), \
                   ('admission_queue'), ('handover_active')) AS k(kind) \
         LEFT JOIN ( \
           SELECT 'command_' || CASE state WHEN 'awaiting_observation' THEN 'awaiting' \
                  ELSE state END AS kind, created_at AS at FROM commands \
             WHERE state IN ('ready', 'claimed', 'awaiting_observation') \
           UNION ALL SELECT 'admission_queue', queued_at FROM pipelines p \
             WHERE p.desired_state = 'running' AND p.queued_at IS NOT NULL \
             AND NOT EXISTS (SELECT 1 FROM execution_reservations er WHERE er.pipeline_id = p.id) \
           UNION ALL SELECT 'handover_active', created_at FROM handovers \
             WHERE phase NOT IN ('completed', 'cancelled') \
         ) x ON x.kind = k.kind GROUP BY k.kind",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for r in rows {
        s.pending.insert(r.get(0), (count(r.get(1)), r.get(2)));
    }

    let rows = sqlx::query(
        "SELECT phase, COALESCE(blocker, 'none'), count(*), \
         EXTRACT(EPOCH FROM now() - min(updated_at))::float8 \
         FROM handovers WHERE phase NOT IN ('completed', 'cancelled') GROUP BY 1, 2",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for r in rows {
        let phase: String = r.get(0);
        s.handovers.insert((phase.clone(), r.get(1)), count(r.get(2)));
        let age: f64 = r.get::<Option<f64>, _>(3).unwrap_or(0.0);
        let oldest = s.oldest_handover.entry(phase).or_insert(age);
        *oldest = oldest.max(age);
    }

    let rows = sqlx::query(
        "SELECT b.worker_id, b.execution_limit, \
         (SELECT count(*) FROM execution_reservations e WHERE e.worker_id = b.worker_id), \
         (SELECT count(*) FROM target_holds h WHERE h.worker_id = b.worker_id) \
         FROM worker_budgets b",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for r in rows {
        let limit: i32 = r.get(1);
        s.workers.insert(
            r.get(0),
            (u64::try_from(limit).unwrap_or(0), count(r.get(2)), count(r.get(3))),
        );
    }

    let rows = sqlx::query(
        "SELECT b.cluster_id, b.managed_slot_budget, \
         COALESCE((SELECT sum(slot_demand) FROM source_reservations r \
                   WHERE r.source_cluster_id = b.cluster_id), 0)::bigint \
         FROM source_budgets b",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for r in rows {
        let budget: i32 = r.get(1);
        s.sources.insert(r.get(0), (u64::try_from(budget).unwrap_or(0), count(r.get(2))));
    }

    let rows = sqlx::query(
        "SELECT CASE WHEN w.blocked_incarnation IS NOT NULL THEN 'blocked' \
           WHEN o.worker_id IS NULL THEN 'missing' \
           WHEN o.incarnation <> w.authorized_incarnation THEN 'stale' \
           WHEN EXTRACT(EPOCH FROM now() - o.sampled_at) <= $1 THEN 'fresh' ELSE 'stale' END, \
         count(*) FROM worker_budgets b LEFT JOIN workers w ON w.id = b.worker_id \
         LEFT JOIN worker_observations o ON o.worker_id = b.worker_id GROUP BY 1",
    )
    .bind(OBSERVATION_FRESH_SECONDS)
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for freshness in ["fresh", "stale", "missing", "blocked"] {
        s.observations.insert(freshness.to_owned(), 0);
    }
    for r in rows {
        s.observations.insert(r.get(0), count(r.get(1)));
    }

    let rows = sqlx::query(
        "SELECT 'terminal_failure', count(*) FROM pipelines WHERE failure_generation = generation \
         UNION ALL SELECT 'dispatch_frozen', count(*) FROM pipelines \
         WHERE dispatch_frozen_by IS NOT NULL \
         UNION ALL SELECT 'worker_recovery_required', count(*) FROM workers \
         WHERE blocked_incarnation IS NOT NULL",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    for r in rows {
        s.blockers.insert(r.get(0), count(r.get(1)));
    }

    // Inventories are decoded by the caller; here only the raw rows.
    let rows = sqlx::query(
        "SELECT o.inventory FROM worker_observations o JOIN workers w ON w.id = o.worker_id \
         WHERE o.incarnation = w.authorized_incarnation AND w.blocked_incarnation IS NULL \
         AND EXTRACT(EPOCH FROM now() - o.sampled_at) <= $1",
    )
    .bind(OBSERVATION_FRESH_SECONDS)
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    let inventories: Vec<Vec<u8>> = rows.iter().map(|r| r.get(0)).collect();
    let clusters = sqlx::query(
        "SELECT id, etl_pipeline_id, source_cluster_id FROM pipelines \
         WHERE source_cluster_id IS NOT NULL",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    tx.commit().await.map_err(db)?;
    let by_id: BTreeMap<String, (String, String)> = clusters
        .into_iter()
        .map(|r| (r.get::<String, _>(0), (r.get::<String, _>(2), r.get::<String, _>(1))))
        .collect();
    s.observed_running = running_from(&inventories, &by_id);
    Ok(s)
}

/// (cluster, ETL id) of every pipeline a fresh inventory reports running.
fn running_from(
    inventories: &[Vec<u8>],
    by_id: &BTreeMap<String, (String, String)>,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for bytes in inventories {
        let Some(ids) = running_ids(bytes) else { continue };
        for id in ids {
            if let Some(entry) = by_id.get(&id) {
                out.push(entry.clone());
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Decoder installed by the controller (the protocol crate is not a store
/// dependency). Returns ids of executions in the running state.
pub type InventoryDecoder = fn(&[u8]) -> Option<Vec<String>>;

static DECODER: std::sync::OnceLock<InventoryDecoder> = std::sync::OnceLock::new();

pub fn set_inventory_decoder(decoder: InventoryDecoder) {
    let _ = DECODER.set(decoder);
}

fn running_ids(bytes: &[u8]) -> Option<Vec<String>> {
    DECODER.get().and_then(|d| d(bytes))
}

/// Managed slots and WAL position of one source cluster. Distances are
/// computed by that server from its own current position.
pub async fn source(pool: &PgPool, timeout_ms: u64) -> Result<SourceSnapshot, DiagError> {
    let mut tx = read_only(pool, timeout_ms).await?;
    let in_recovery: bool =
        sqlx::query_scalar("SELECT pg_is_in_recovery()").fetch_one(&mut *tx).await.map_err(db)?;
    if in_recovery {
        // pg_current_wal_lsn() fails on a standby: a primary-only signal.
        return Err(DiagError::new(
            "unsupported",
            "the endpoint is a standby; slot diagnostics need the primary",
        ));
    }
    let system_identifier: Option<String> =
        sqlx::query_scalar("SELECT system_identifier::text FROM pg_control_system()")
            .fetch_optional(&mut *tx)
            .await
            .ok()
            .flatten();
    let wal_position: Option<i64> =
        sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint")
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
    let rows = sqlx::query(
        "SELECT slot_name::text, active, wal_status, \
         pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, \
         pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint \
         FROM pg_replication_slots WHERE slot_type = 'logical' \
         AND (slot_name LIKE 'supabase\\_etl\\_apply\\_%' \
           OR slot_name LIKE 'supabase\\_etl\\_table\\_sync\\_%') ORDER BY slot_name",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    tx.commit().await.map_err(db)?;
    let slots = rows
        .into_iter()
        .map(|r| SlotRow {
            slot_name: r.get(0),
            active: r.get(1),
            wal_status: r.get(2),
            restart_distance: r.get(3),
            flush_distance: r.get(4),
        })
        .collect();
    Ok(SourceSnapshot { system_identifier, in_recovery, wal_position, slots })
}
