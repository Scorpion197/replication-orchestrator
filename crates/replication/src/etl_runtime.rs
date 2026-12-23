use std::{
    num::NonZeroU16,
    sync::Arc,
    time::{Duration, Instant},
};

use etl::{
    config::{
        BatchConfig, IntoConnectOptions, InvalidatedSlotBehavior, MemoryBackpressureConfig,
        PgConnectionConfig, PipelineConfig, ReplicationSlotConfig, TableSyncCopyConfig,
        TcpKeepaliveConfig, TlsConfig,
    },
    error::{ErrorKind as EtlErrorKind, EtlError},
    pipeline::Pipeline,
    store::PostgresStore,
};
use etl_config::shared::ClickHouseEngine as EtlClickHouseEngine;
use etl_destinations::clickhouse::{
    ClickHouseClientConfig, ClickHouseDestination, ClickHouseInserterConfig,
};
use ro_common::{
    ClickHouseEngine, DestinationConfig, PipelineSpec, PostgresEndpoint, Secret, SecretRef,
    SecretResolver,
};
use sqlx::{Connection, postgres::PgConnectOptions};
use tracing::{info, warn};

use crate::{
    EffectsReport, ErrorKind, Phase, Redactor, ReplicationError, ReplicationRuntime, RunContext,
};

/// A drain this close to ETL's deadline may have been forced; ETL reports
/// forced and clean drains alike as `Ok`.
const FORCED_DRAIN_MARGIN: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
pub struct EtlRuntime {
    secrets: Arc<dyn SecretResolver>,
}

impl EtlRuntime {
    pub fn new(secrets: Arc<dyn SecretResolver>) -> Self {
        install_crypto_provider();
        Self { secrets }
    }
}

impl ReplicationRuntime for EtlRuntime {
    fn run(
        &self,
        spec: Arc<PipelineSpec>,
        ctx: RunContext,
    ) -> impl Future<Output = Result<(), ReplicationError>> + Send + 'static {
        let secrets = Arc::clone(&self.secrets);
        async move { execute(&spec, ctx, secrets.as_ref()).await }
    }

    fn verify_quiescence(
        &self,
        spec: Arc<PipelineSpec>,
    ) -> impl Future<Output = Result<String, String>> + Send + 'static {
        let secrets = Arc::clone(&self.secrets);
        async move { quiescence(&spec, secrets.as_ref()).await }
    }
}

fn install_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

fn etl_error(redactor: &Redactor, phase: Phase, err: &EtlError) -> ReplicationError {
    ReplicationError::new(phase, classify(err), redactor.redact(&err.to_string()))
}

fn classify(err: &EtlError) -> ErrorKind {
    let kind = err.kind();
    if matches!(kind, EtlErrorKind::ConfigError | EtlErrorKind::ValidationError) {
        return ErrorKind::Config;
    }
    let name = format!("{kind:?}");
    if name.starts_with("Source") {
        ErrorKind::Source
    } else if name.starts_with("Destination") {
        ErrorKind::Destination
    } else {
        ErrorKind::Engine
    }
}

struct ResolvedSecrets {
    source: Option<Secret>,
    state_store: Option<Secret>,
    destination: Option<Secret>,
}

fn resolve(
    resolver: &dyn SecretResolver,
    reference: Option<&SecretRef>,
    what: &str,
    redactor: &mut Redactor,
) -> Result<Option<Secret>, ReplicationError> {
    let Some(reference) = reference else { return Ok(None) };
    let secret = resolver.resolve(reference).map_err(|err| {
        ReplicationError::new(Phase::Startup, ErrorKind::Secret, format!("{what} password: {err}"))
    })?;
    redactor.add(&secret);
    Ok(Some(secret))
}

pub fn pg_connection_config(
    endpoint: &PostgresEndpoint,
    password: Option<&Secret>,
) -> PgConnectionConfig {
    PgConnectionConfig {
        host: endpoint.host.clone(),
        hostaddr: None,
        port: endpoint.port,
        name: endpoint.database.clone(),
        username: endpoint.user.clone(),
        password: password.map(|p| p.expose().to_owned().into()),
        tls: TlsConfig { trusted_root_certs: String::new(), enabled: false },
        keepalive: TcpKeepaliveConfig::default(),
    }
}

fn non_zero(value: Option<u16>, default: NonZeroU16) -> NonZeroU16 {
    value.and_then(NonZeroU16::new).unwrap_or(default)
}

fn pipeline_config(
    spec: &PipelineSpec,
    source: PgConnectionConfig,
    store: PgConnectionConfig,
) -> PipelineConfig {
    let o = &spec.options;
    PipelineConfig {
        id: spec.etl_pipeline_id.as_str().to_owned(),
        publication_name: spec.publication.clone(),
        pg_connection: source,
        store_pg_connection: Some(store),
        replication_slot: ReplicationSlotConfig::default(),
        batch: BatchConfig {
            max_fill_ms: o.batch_max_fill_ms.unwrap_or(BatchConfig::DEFAULT_MAX_FILL_MS),
            ..BatchConfig::default()
        },
        table_error_retry_delay_ms: o
            .table_error_retry_delay_ms
            .unwrap_or(PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS),
        table_error_retry_max_attempts: non_zero(
            o.table_error_retry_max_attempts,
            PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
        ),
        max_table_sync_workers: non_zero(
            o.max_table_sync_workers,
            PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS,
        ),
        max_copy_connections_per_table: non_zero(
            o.max_copy_connections_per_table,
            PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE,
        ),
        memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
        table_sync_monitor_refresh_interval_ms:
            PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
        replication_lag_refresh_interval_ms:
            PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
        settle_durable_interval_ms: None,
        memory_backpressure: match &o.memory_backpressure {
            None => Some(MemoryBackpressureConfig::default()),
            Some(settings) => settings.effective_thresholds().map(|(activate, resume)| {
                MemoryBackpressureConfig { activate_threshold: activate, resume_threshold: resume }
            }),
        },
        table_sync_copy: TableSyncCopyConfig::default(),
        invalidated_slot_behavior: InvalidatedSlotBehavior::Error,
        run_source_migrations: false,
        drain_on_shutdown: true,
        shutdown_drain_timeout_ms: o.effective_shutdown_drain_timeout_ms(),
        emit_egress_metrics: PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS,
    }
}

async fn execute(
    spec: &PipelineSpec,
    ctx: RunContext,
    resolver: &dyn SecretResolver,
) -> Result<(), ReplicationError> {
    let RunContext { shutdown, ready, effects, .. } = ctx;
    let DestinationConfig::Clickhouse(ch) = &spec.destination;

    let mut redactor = Redactor::new();
    let secrets = ResolvedSecrets {
        source: resolve(resolver, spec.source.password.as_ref(), "source", &mut redactor)?,
        state_store: resolve(
            resolver,
            spec.state_store.password.as_ref(),
            "state store",
            &mut redactor,
        )?,
        destination: resolve(resolver, ch.password.as_ref(), "destination", &mut redactor)?,
    };
    let source_config = pg_connection_config(&spec.source, secrets.source.as_ref());
    let store_config = pg_connection_config(&spec.state_store, secrets.state_store.as_ref());
    let config = pipeline_config(spec, source_config, store_config.clone());
    let url = url::Url::parse(&ch.url).map_err(|err| {
        ReplicationError::new(Phase::Startup, ErrorKind::Config, format!("destination url: {err}"))
    })?;
    let inserter = ClickHouseInserterConfig {
        engine: match ch.engine {
            ClickHouseEngine::ReplacingMergeTree => EtlClickHouseEngine::ReplacingMergeTree,
            ClickHouseEngine::MergeTree => EtlClickHouseEngine::MergeTree,
        },
        ..ClickHouseInserterConfig::default()
    };

    let state_config = store_config.clone();
    let init = async {
        let store = PostgresStore::new(spec.etl_pipeline_id.as_str(), store_config).await?;
        let destination = ClickHouseDestination::new(
            url,
            ch.user.clone(),
            secrets.destination.as_ref().map(|s| s.expose().to_owned()),
            ch.database.clone(),
            inserter,
            ClickHouseClientConfig::default(),
            store.clone(),
        )?;
        destination.validate_engine_support().await?;
        Ok::<_, EtlError>((store, destination))
    };
    let (store, destination) = tokio::select! {
        biased;
        () = shutdown.cancelled() => {
            info!("stop requested during initialisation; abandoned before ETL start");
            return Ok(());
        }
        result = init => result.map_err(|err| etl_error(&redactor, Phase::Startup, &err))?,
    };

    // ETL only warns when the apply slot of a pipeline with synchronized
    // tables is gone, then creates a fresh slot and skips the WAL between.
    tokio::select! {
        biased;
        () = shutdown.cancelled() => return Ok(()),
        result = check_resumable(spec, &secrets, &state_config) => result.map_err(|m| {
            ReplicationError::new(Phase::Startup, ErrorKind::Config, redactor.redact(&m))
        })?,
    }

    let mut pipeline = Pipeline::new(config, store, destination);
    let started = {
        let start = pipeline.start();
        tokio::pin!(start);
        tokio::select! {
            biased;
            () = shutdown.cancelled() => None,
            result = &mut start => Some(result),
        }
    };
    match started {
        None => {
            info!("stop requested during ETL start; running ETL teardown");
            return drain(&effects, spec, pipeline.shutdown_and_wait())
                .await
                .map_err(|err| etl_error(&redactor, Phase::Shutdown, &err));
        }
        Some(Err(err)) => {
            effects
                .unresolved("ETL start failed after it began; destination teardown not confirmed");
            let error = etl_error(&redactor, Phase::Startup, &err);
            if let Err(cleanup) = pipeline.shutdown_and_wait().await {
                warn!(
                    error = %redactor.redact(&cleanup.to_string()),
                    "ETL teardown after failed start also failed"
                );
            }
            return Err(error);
        }
        Some(Ok(())) => {}
    }

    info!(
        publication = %spec.publication,
        apply_slot = %spec.etl_pipeline_id.apply_slot_name(),
        "ETL pipeline started"
    );
    // Readiness = Pipeline::start() returned Ok; initial copy may still be running.
    ready.notify();

    // Keep this future alive through shutdown: dropping it aborts ETL and skips teardown.
    let wait = pipeline.wait();
    tokio::pin!(wait);
    tokio::select! {
        result = &mut wait => {
            return match result {
                Ok(()) => {
                    warn!("ETL pipeline completed without a stop request");
                    Ok(())
                }
                Err(err) => {
                    effects.unresolved(
                        "ETL exited with an error; its workers were aborted without a join",
                    );
                    Err(etl_error(&redactor, Phase::Execution, &err))
                }
            };
        }
        () = shutdown.cancelled() => {}
    }

    info!("stop requested; draining ETL pipeline");
    pipeline.shutdown();
    drain(&effects, spec, wait).await.map_err(|err| etl_error(&redactor, Phase::Shutdown, &err))?;
    info!("ETL pipeline drained and torn down");
    Ok(())
}

/// Awaits an ETL drain and marks the run's effects unresolved if it failed
/// or may have hit ETL's drain deadline (workers aborted mid-write).
async fn drain(
    effects: &EffectsReport,
    spec: &PipelineSpec,
    wait: impl Future<Output = Result<(), EtlError>>,
) -> Result<(), EtlError> {
    let started = Instant::now();
    let result = wait.await;
    let deadline = Duration::from_millis(spec.options.effective_shutdown_drain_timeout_ms());
    if result.is_err() {
        effects.unresolved("ETL shutdown failed; destination teardown not confirmed");
    } else if started.elapsed() + FORCED_DRAIN_MARGIN >= deadline {
        warn!(
            elapsed_ms = started.elapsed().as_millis() as u64,
            "ETL drain reached its deadline; in-flight writes may have been aborted"
        );
        effects.unresolved(format!(
            "ETL drain took {} ms of its {} ms deadline; workers may have been aborted mid-write",
            started.elapsed().as_millis(),
            deadline.as_millis()
        ));
    }
    result
}

async fn pg_connect(
    endpoint: &PostgresEndpoint,
    password: Option<&Secret>,
) -> Result<sqlx::PgConnection, String> {
    let config = pg_connection_config(endpoint, password);
    let options: PgConnectOptions = config.with_db(None);
    sqlx::PgConnection::connect_with(&options).await.map_err(|e| e.to_string())
}

fn slot_patterns(spec: &PipelineSpec) -> (String, String) {
    let id = spec.etl_pipeline_id.as_str();
    (spec.etl_pipeline_id.apply_slot_name(), format!("supabase_etl_table_sync_{id}_%"))
}

/// Refuses to start a pipeline whose synchronized tables would resume
/// without their apply slot.
async fn check_resumable(
    spec: &PipelineSpec,
    secrets: &ResolvedSecrets,
    store: &PgConnectionConfig,
) -> Result<(), String> {
    let mut state = sqlx::PgConnection::connect_with(&store.with_db(None))
        .await
        .map_err(|e| format!("ETL state store: {e}"))?;
    let synced: Result<i64, sqlx::Error> = sqlx::query_scalar(
        "SELECT count(*) FROM etl.replication_state WHERE pipeline_id_v2 = $1          AND is_current AND state IN ('sync_done', 'ready')",
    )
    .bind(spec.etl_pipeline_id.as_str())
    .fetch_one(&mut state)
    .await;
    let _ = state.close().await;
    let synced = match synced {
        Ok(n) => n,
        // No ETL schema yet: a pipeline that never ran.
        Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("42P01") => 0,
        Err(e) => return Err(format!("ETL state store: {e}")),
    };
    if synced == 0 {
        return Ok(());
    }
    let mut source = pg_connect(&spec.source, secrets.source.as_ref())
        .await
        .map_err(|e| format!("source: {e}"))?;
    let slot: Option<Option<String>> =
        sqlx::query_scalar("SELECT wal_status FROM pg_replication_slots WHERE slot_name = $1")
            .bind(spec.etl_pipeline_id.apply_slot_name())
            .fetch_optional(&mut source)
            .await
            .map_err(|e| format!("source: {e}"))?;
    let _ = source.close().await;
    match slot {
        None => Err(format!(
            "missing replication state: {synced} table(s) are synchronized but apply slot {} \
             does not exist; refusing to start, because ETL would create a fresh slot and skip \
             the WAL in between",
            spec.etl_pipeline_id.apply_slot_name()
        )),
        Some(Some(status)) if status == "lost" => Err(format!(
            "missing replication state: apply slot {} lost required WAL",
            spec.etl_pipeline_id.apply_slot_name()
        )),
        Some(_) => Ok(()),
    }
}

/// Read-only: no slot of this pipeline is active on the source and no
/// ClickHouse query touches its database. Run after the run's task ended.
async fn quiescence(spec: &PipelineSpec, resolver: &dyn SecretResolver) -> Result<String, String> {
    let DestinationConfig::Clickhouse(ch) = &spec.destination;
    let mut redactor = Redactor::new();
    let source_secret = resolve(resolver, spec.source.password.as_ref(), "source", &mut redactor)
        .map_err(|e| e.to_string())?;
    let ch_secret = resolve(resolver, ch.password.as_ref(), "destination", &mut redactor)
        .map_err(|e| e.to_string())?;
    let (apply, table_sync) = slot_patterns(spec);
    let mut source = pg_connect(&spec.source, source_secret.as_ref())
        .await
        .map_err(|e| redactor.redact(&format!("source unreachable: {e}")))?;
    let active: Vec<String> = sqlx::query_scalar(
        "SELECT slot_name::text FROM pg_replication_slots WHERE active \
         AND (slot_name = $1 OR slot_name LIKE $2)",
    )
    .bind(&apply)
    .bind(&table_sync)
    .fetch_all(&mut source)
    .await
    .map_err(|e| redactor.redact(&format!("source: {e}")))?;
    let _ = source.close().await;
    if !active.is_empty() {
        return Err(format!("source slot(s) still active: {}", active.join(", ")));
    }
    let mut client = clickhouse::Client::default().with_url(&ch.url).with_user(&ch.user);
    if let Some(secret) = &ch_secret {
        client = client.with_password(secret.expose());
    }
    let running: u64 = client
        .query(
            "SELECT count() FROM system.processes WHERE query_id != queryID() \
             AND (current_database = ? OR position(query, ?) > 0)",
        )
        .bind(&ch.database)
        .bind(format!("{}.", ch.database))
        .fetch_one()
        .await
        .map_err(|e| redactor.redact(&format!("destination unreachable: {e}")))?;
    if running > 0 {
        return Err(format!("{running} ClickHouse query(ies) still running on {}", ch.database));
    }
    Ok(format!(
        "no active slot matching {apply} or {table_sync}; no ClickHouse query on {}",
        ch.database
    ))
}

pub async fn prepare_source(
    admin: &PostgresEndpoint,
    admin_password: Option<&Secret>,
    replication_role: &str,
) -> Result<(), ReplicationError> {
    let mut redactor = Redactor::new();
    if let Some(secret) = admin_password {
        redactor.add(secret);
    }
    let fail = |err: String| {
        ReplicationError::new(Phase::Startup, ErrorKind::Source, redactor.redact(&err))
    };
    let config = pg_connection_config(admin, admin_password);
    etl::migrations::run_source_migrations(&config).await.map_err(|err| fail(err.to_string()))?;

    let options: PgConnectOptions = config.with_db(None);
    let mut conn =
        sqlx::PgConnection::connect_with(&options).await.map_err(|err| fail(err.to_string()))?;
    let role = format!("\"{}\"", replication_role.replace('"', "\"\""));
    for statement in [
        format!("GRANT USAGE ON SCHEMA etl TO {role}"),
        format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA etl TO {role}"),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
            .execute(&mut conn)
            .await
            .map_err(|err| fail(err.to_string()))?;
    }
    conn.close().await.map_err(|err| fail(err.to_string()))?;
    Ok(())
}
