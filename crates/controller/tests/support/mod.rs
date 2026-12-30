#![allow(dead_code)]

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ro_common::{PostgresEndpoint, Secret, SecretError, SecretRef, SecretResolver};
use ro_controller::AppConfig;
use ro_replication::etl_runtime::prepare_source;
use ro_store::{PgStore, StoreSettings};
use serde_json::{Value, json};
use sqlx::{
    AssertSqlSafe, Connection, Executor, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::{net::TcpListener, sync::OnceCell};
use tokio_util::sync::CancellationToken;

pub mod data;
pub mod ha;

pub const WRONG_PASSWORD: &str = "it-wrong-password-41c9e2";
pub const FLAKY_ENV: &str = "RO_IT_FLAKY_STATE_PASSWORD";

fn var(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

pub struct Env {
    pub source_host: String,
    pub source_port: u16,
    pub west_host: String,
    pub west_port: u16,
    pub state_host: String,
    pub state_port: u16,
    pub orch_host: String,
    pub orch_port: u16,
    pub clickhouse_url: String,
    pub source_password: String,
    pub state_password: String,
    pub clickhouse_password: String,
    pub admin_password: String,
}

pub fn env() -> Env {
    Env {
        source_host: var("RO_IT_SOURCE_HOST", "localhost"),
        source_port: var("RO_IT_SOURCE_PORT", "5440").parse().unwrap(),
        west_host: var("RO_IT_WEST_HOST", "localhost"),
        west_port: var("RO_IT_WEST_PORT", "5443").parse().unwrap(),
        state_host: var("RO_IT_STATE_HOST", "localhost"),
        state_port: var("RO_IT_STATE_PORT", "5441").parse().unwrap(),
        orch_host: var("RO_IT_ORCH_HOST", "localhost"),
        orch_port: var("RO_ORCH_PG_PORT", "5442").parse().unwrap(),
        clickhouse_url: var("RO_IT_CLICKHOUSE_URL", "http://localhost:8124"),
        source_password: var("RO_SOURCE_PASSWORD", "replicator-dev-password"),
        state_password: var("RO_STATE_PASSWORD", "etl-state-dev-password"),
        clickhouse_password: var("RO_CLICKHOUSE_PASSWORD", "clickhouse-dev-password"),
        admin_password: var("RO_SOURCE_ADMIN_PASSWORD", "postgres-dev-password"),
    }
}

pub fn secret_values() -> Vec<String> {
    let e = env();
    vec![
        e.source_password,
        e.state_password,
        e.clickhouse_password,
        e.admin_password,
        WRONG_PASSWORD.to_owned(),
    ]
}

/// Secret values for child processes and the in-process resolver.
pub fn secret_env(flaky_ok: bool) -> Vec<(String, String)> {
    let e = env();
    vec![
        ("RO_SOURCE_PASSWORD".into(), e.source_password),
        ("RO_STATE_PASSWORD".into(), e.state_password.clone()),
        ("RO_CLICKHOUSE_PASSWORD".into(), e.clickhouse_password),
        ("RO_IT_ORCH_PASSWORD".into(), e.admin_password),
        (FLAKY_ENV.into(), if flaky_ok { e.state_password } else { WRONG_PASSWORD.into() }),
    ]
}

/// Resolver whose values can be changed while executions run.
#[derive(Clone, Default)]
pub struct SwitchableSecrets(Arc<Mutex<HashMap<String, String>>>);

impl std::fmt::Debug for SwitchableSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SwitchableSecrets")
    }
}

impl SwitchableSecrets {
    pub fn new(flaky_ok: bool) -> Self {
        Self(Arc::new(Mutex::new(secret_env(flaky_ok).into_iter().collect())))
    }

    pub fn set(&self, name: &str, value: &str) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).insert(name.into(), value.into());
    }
}

impl SecretResolver for SwitchableSecrets {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, SecretError> {
        match reference {
            SecretRef::Env { env } => self
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(env)
                .map(Secret::new)
                .ok_or_else(|| SecretError::Missing { reference: reference.describe() }),
            SecretRef::Inline(_) => Err(SecretError::InlineRejected),
        }
    }
}

pub async fn wait_until<F, Fut>(deadline: Duration, mut condition: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let start = Instant::now();
    loop {
        if condition().await {
            return true;
        }
        if start.elapsed() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn unique_suffix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64;
    let mixed = nanos ^ (u64::from(std::process::id()) << 24);
    format!("{:06x}{}", mixed & 0xff_ffff, COUNTER.fetch_add(1, Ordering::Relaxed) % 10)
}

async fn admin_pool(host: &str, port: u16, database: &str) -> PgPool {
    let options = PgConnectOptions::new()
        .host(host)
        .port(port)
        .username("postgres")
        .password(&env().admin_password)
        .database(database);
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(options)
        .await
        .expect("cannot connect to PostgreSQL; is `docker compose up -d --wait` running?")
}

/// A throwaway orchestration database on the `orchestration-db` service.
pub struct OrchDb {
    pub name: String,
}

impl OrchDb {
    pub async fn new(suffix: &str) -> Self {
        let e = env();
        let name = format!("ro_it_{suffix}");
        let url = format!(
            "postgres://postgres:{}@{}:{}/postgres",
            e.admin_password, e.orch_host, e.orch_port
        );
        let mut admin = PgConnection::connect(&url).await.expect("orchestration-db unreachable");
        admin.execute(AssertSqlSafe(format!("CREATE DATABASE {name}"))).await.unwrap();
        Self { name }
    }

    pub fn settings(&self, port: u16) -> StoreSettings {
        StoreSettings {
            host: env().orch_host,
            port,
            database: self.name.clone(),
            user: "postgres".into(),
            password: Some(SecretRef::env("RO_IT_ORCH_PASSWORD")),
            connect_timeout_ms: 1_000,
            statement_timeout_ms: 2_000,
            max_connections: 8,
        }
    }

    pub async fn store(&self, port: u16) -> PgStore {
        let store =
            PgStore::connect_lazy(&self.settings(port), Some(&Secret::new(env().admin_password)));
        store.migrate().await.unwrap();
        store
    }

    pub async fn drop_db(self) {
        let e = env();
        let url = format!(
            "postgres://postgres:{}@{}:{}/postgres",
            e.admin_password, e.orch_host, e.orch_port
        );
        if let Ok(mut admin) = PgConnection::connect(&url).await {
            let _ = admin
                .execute(AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    self.name
                )))
                .await;
        }
    }
}

fn profiles_toml(west: bool) -> String {
    let e = env();
    let west = if west {
        format!(
            r#"
[profiles.source.source-west-it]
host = "{}"
port = {}
database = "source_db"
user = "replicator"
password = {{ env = "RO_SOURCE_PASSWORD" }}
"#,
            e.west_host, e.west_port
        )
    } else {
        String::new()
    };
    west + &format!(
        r#"
[profiles.source.source-it]
host = "{sh}"
port = {sp}
database = "source_db"
user = "replicator"
password = {{ env = "RO_SOURCE_PASSWORD" }}

[profiles.state.etl-state-it]
host = "{th}"
port = {tp}
database = "etl_state"
user = "etl_state"
password = {{ env = "RO_STATE_PASSWORD" }}

# Same state store; its password can be made wrong to force a terminal failure.
[profiles.state.etl-state-flaky]
host = "{th}"
port = {tp}
database = "etl_state"
user = "etl_state"
password = {{ env = "{FLAKY_ENV}" }}

[profiles.destination.clickhouse-it]
type = "clickhouse"
url = "{ch}"
user = "orchestrator"
password = {{ env = "RO_CLICKHOUSE_PASSWORD" }}
"#,
        sh = e.source_host,
        sp = e.source_port,
        th = e.state_host,
        tp = e.state_port,
        ch = e.clickhouse_url,
    )
}

/// A roster entry: id, endpoint and configured execution limit.
pub type RosterSpec = (String, String, usize);

/// Controller configuration with two source clusters: `pg-east` (source-it)
/// and `pg-west` (source-west-it).
pub fn config_toml(
    orch_db: &str,
    listen: SocketAddr,
    store_port: u16,
    roster: &[RosterSpec],
    budgets: (u32, u32),
) -> String {
    let e = env();
    let mut text = format!(
        r#"
[controller]
listen = "{listen}"
reconcile_interval_ms = 500
action_concurrency = 4
backoff_initial_ms = 100
backoff_max_ms = 1000
startup_timeout_ms = 20000
component_stop_timeout_ms = 5000
poll_interval_ms = 300
rpc_timeout_ms = 2000
unreachable_after = 3
poll_backoff_initial_ms = 100
poll_backoff_max_ms = 1000

[store]
host = "{oh}"
port = {store_port}
database = "{orch_db}"
user = "postgres"
password = {{ env = "RO_IT_ORCH_PASSWORD" }}
connect_timeout_ms = 1000
statement_timeout_ms = 2000

[pipeline_defaults]
batch_max_fill_ms = 300
max_table_sync_workers = 2
shutdown_drain_timeout_ms = 5000
table_error_retry_delay_ms = 2000
memory_backpressure = {{ enabled = false }}
"#,
        oh = e.orch_host,
    );
    text.push_str(&format!(
        "\n[scheduler]\ninterval_ms = 300\n\n[source_clusters.pg-east]\nmanaged_slot_budget = {}\n\
         profiles = [\"source-it\"]\n\n[source_clusters.pg-west]\nmanaged_slot_budget = {}\n\
         profiles = [\"source-west-it\"]\n",
        budgets.0, budgets.1
    ));
    for (id, endpoint, limit) in roster {
        text.push_str(&format!(
            "\n[[workers]]\nid = \"{id}\"\nendpoint = \"{endpoint}\"\nmax_executions = {limit}\n"
        ));
    }
    text + &profiles_toml(true)
}

pub fn config(orch_db: &str, store_port: u16, roster: &[RosterSpec]) -> AppConfig {
    let listen = SocketAddr::from(([127, 0, 0, 1], 0));
    AppConfig::from_toml_str(&config_toml(orch_db, listen, store_port, roster, (100, 100))).unwrap()
}

/// Managed-mode worker configuration. `west`: whether it can reach pg-west.
pub fn worker_toml(id: &str, listen: SocketAddr, max_active: usize, west: bool) -> String {
    format!(
        r#"
[agent]
id = "{id}"
listen = "{listen}"

[worker]
max_active_executions = {max_active}
[worker.shutdown]
stop_grace_period_ms = 20000
abort_timeout_ms = 5000
"#
    ) + &profiles_toml(west)
}

#[derive(Debug, Clone)]
pub struct Pipe {
    pub id: String,
    pub etl_id: String,
    pub table: String,
    pub publication: String,
    pub ch_db: String,
    /// On the pg-west source cluster.
    pub west: bool,
}

impl Pipe {
    pub fn body(&self, state_profile: &str) -> Value {
        json!({
            "id": self.id,
            "etl_identity": self.etl_id,
            "source_profile": if self.west { "source-west-it" } else { "source-it" },
            "publication": self.publication,
            "destination_profile": "clickhouse-it",
            "destination_namespace": self.ch_db,
            "state_profile": state_profile,
            // One table: 1 apply + 1 table-sync slot unit.
            "tables": 1,
        })
    }
}

/// Source tables, publications and destination databases for `count` pipelines.
pub struct Fixture {
    pub suffix: String,
    pub pipes: Vec<Pipe>,
    pub orch: OrchDb,
    /// Slot budgets of pg-east and pg-west, read by `Cluster::start`.
    pub budgets: (u32, u32),
    source: PgPool,
    west: Option<PgPool>,
    state: PgPool,
    ch: clickhouse::Client,
}

async fn prepare(host: String, port: u16) {
    let e = env();
    let admin = PostgresEndpoint {
        host,
        port,
        database: "source_db".to_owned(),
        user: "postgres".to_owned(),
        password: None,
    };
    prepare_source(&admin, Some(&Secret::new(e.admin_password)), "replicator")
        .await
        .expect("prepare-source failed");
}

async fn prepare_once() {
    static PREPARED: OnceCell<()> = OnceCell::const_new();
    PREPARED.get_or_init(|| async { prepare(env().source_host, env().source_port).await }).await;
}

async fn prepare_west_once() {
    static PREPARED: OnceCell<()> = OnceCell::const_new();
    PREPARED.get_or_init(|| async { prepare(env().west_host, env().west_port).await }).await;
}

impl Fixture {
    pub async fn new(count: usize, seed_rows: i64) -> Self {
        Self::split(count, 0, seed_rows).await
    }

    /// `east` pipelines on pg-east, then `west` on pg-west.
    pub async fn split(east: usize, west: usize, seed_rows: i64) -> Self {
        let count = east + west;
        prepare_once().await;
        let e = env();
        let suffix = unique_suffix();
        let source = admin_pool(&e.source_host, e.source_port, "source_db").await;
        let west_pool = if west > 0 {
            prepare_west_once().await;
            Some(admin_pool(&e.west_host, e.west_port, "source_db").await)
        } else {
            None
        };
        let state = admin_pool(&e.state_host, e.state_port, "etl_state").await;
        let ch = clickhouse::Client::default()
            .with_url(&e.clickhouse_url)
            .with_user("orchestrator")
            .with_password(&e.clickhouse_password);
        let mut pipes = Vec::new();
        for i in 0..count {
            let pipe = Pipe {
                id: format!("cp-{suffix}-{i}"),
                etl_id: format!("cp{suffix}p{i}"),
                table: format!("cp{suffix}t{i}"),
                publication: format!("cp{suffix}pub{i}"),
                ch_db: format!("cp{suffix}d{i}"),
                west: i >= east,
            };
            let t = &pipe.table;
            let sql = format!(
                "CREATE TABLE {t} (id bigint PRIMARY KEY, val text NOT NULL, n bigint NOT NULL);
                 ALTER TABLE {t} REPLICA IDENTITY FULL;
                 GRANT SELECT ON {t} TO replicator;
                 INSERT INTO {t} SELECT g, 'p{i}-seed-' || g, g FROM generate_series(1, {seed_rows}) g;
                 CREATE PUBLICATION {} FOR TABLE {t};",
                pipe.publication
            );
            let pool = if pipe.west { west_pool.as_ref().unwrap() } else { &source };
            sqlx::raw_sql(AssertSqlSafe(sql)).execute(pool).await.unwrap();
            ch.query(&format!("CREATE DATABASE {}", pipe.ch_db)).execute().await.unwrap();
            pipes.push(pipe);
        }
        let orch = OrchDb::new(&suffix).await;
        Self { suffix, pipes, orch, budgets: (100, 100), source, west: west_pool, state, ch }
    }

    /// The source database of pipeline `i`.
    fn pool(&self, i: usize) -> &PgPool {
        if self.pipes[i].west { self.west.as_ref().unwrap() } else { &self.source }
    }

    pub fn config(&self, store_port: u16, roster: &[RosterSpec]) -> AppConfig {
        config(&self.orch.name, store_port, roster)
    }

    pub fn path(&self, name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("ro-cp-it-{}-{name}.toml", self.suffix))
    }

    pub async fn exec(&self, sql: &str) {
        sqlx::raw_sql(AssertSqlSafe(sql.to_owned())).execute(&self.source).await.unwrap();
    }

    pub async fn source_rows(&self, i: usize) -> Vec<String> {
        let sql = format!(
            "SELECT id::text || E'\\t' || val || E'\\t' || n::text FROM {} ORDER BY id",
            self.pipes[i].table
        );
        sqlx::query_scalar::<_, String>(AssertSqlSafe(sql)).fetch_all(self.pool(i)).await.unwrap()
    }

    pub async fn dest_rows(&self, i: usize) -> Result<Vec<String>, clickhouse::error::Error> {
        let pipe = &self.pipes[i];
        let sql = format!(
            "SELECT id, val, n FROM {}.public_{}__current ORDER BY id",
            pipe.ch_db, pipe.table
        );
        let bytes = self.ch.query(&sql).fetch_bytes("TabSeparated")?.collect().await?;
        Ok(String::from_utf8_lossy(&bytes).lines().map(str::to_owned).collect())
    }

    pub async fn converged(&self, i: usize) -> bool {
        matches!(self.dest_rows(i).await, Ok(rows) if rows == self.source_rows(i).await)
    }

    pub async fn wait_converged(&self, i: usize, deadline: Duration) {
        let ok = wait_until(deadline, || self.converged(i)).await;
        if !ok {
            let src = self.source_rows(i).await.len();
            let dst = self.dest_rows(i).await.map(|r| r.len());
            panic!(
                "{} did not converge in {deadline:?}: source {src} rows, destination {dst:?}",
                self.pipes[i].id
            );
        }
    }

    pub async fn insert(&self, i: usize, from: i64, to: i64, tag: &str) {
        let sql = format!(
            "INSERT INTO {} SELECT g, '{tag}-' || g, g FROM generate_series({from}, {to}) g",
            self.pipes[i].table
        );
        sqlx::raw_sql(AssertSqlSafe(sql)).execute(self.pool(i)).await.unwrap();
    }

    pub async fn copy_history(&self, i: usize) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM etl.replication_state \
             WHERE pipeline_id_v2 = $1 AND state IN ('init', 'data_sync')",
        )
        .bind(&self.pipes[i].etl_id)
        .fetch_one(&self.state)
        .await
        .unwrap()
    }

    /// Current ETL table state of pipeline `i` (`init`, `data_sync`, `ready`, ...).
    pub async fn table_state(&self, i: usize) -> Option<String> {
        sqlx::query_scalar(
            "SELECT state::text FROM etl.replication_state WHERE pipeline_id_v2 = $1 AND is_current",
        )
        .bind(&self.pipes[i].etl_id)
        .fetch_optional(&self.state)
        .await
        .unwrap()
    }

    pub async fn wait_initial_sync_done(&self, i: usize, deadline: Duration) {
        let etl_id = &self.pipes[i].etl_id;
        let done = wait_until(deadline, || async {
            let state: Option<String> = sqlx::query_scalar(
                "SELECT state::text FROM etl.replication_state WHERE pipeline_id_v2 = $1 AND is_current",
            )
            .bind(etl_id)
            .fetch_optional(&self.state)
            .await
            .unwrap();
            matches!(state.as_deref(), Some("sync_done" | "ready"))
        })
        .await;
        assert!(done, "initial sync of {} did not complete", self.pipes[i].id);
    }

    pub async fn flush_lsn(&self, i: usize) -> Option<i64> {
        sqlx::query_scalar::<_, i64>(
            "SELECT (flush_lsn - '0/0'::pg_lsn)::bigint FROM etl.replication_progress \
             WHERE pipeline_id_v2 = $1 AND worker_type = 'apply'",
        )
        .bind(&self.pipes[i].etl_id)
        .fetch_optional(&self.state)
        .await
        .unwrap()
    }

    pub async fn slots(&self, i: usize) -> Vec<String> {
        let pattern = format!("supabase_etl_%{}%", self.pipes[i].etl_id);
        sqlx::query_scalar(
            "SELECT slot_name::text FROM pg_replication_slots WHERE slot_name LIKE $1 ORDER BY 1",
        )
        .bind(pattern)
        .fetch_all(self.pool(i))
        .await
        .unwrap()
    }

    /// Whether any slot of pipeline `i` has an active consumer.
    pub async fn slot_active(&self, i: usize) -> bool {
        let pattern = format!("supabase_etl_%{}%", self.pipes[i].etl_id);
        sqlx::query_scalar(
            "SELECT count(*) > 0 FROM pg_replication_slots WHERE slot_name LIKE $1 AND active",
        )
        .bind(pattern)
        .fetch_one(self.pool(i))
        .await
        .unwrap()
    }

    /// Queries running on the destination database of pipeline `i`.
    pub async fn destination_queries(&self, i: usize) -> u64 {
        let db = &self.pipes[i].ch_db;
        let sql = format!(
            "SELECT count() FROM system.processes WHERE query_id != queryID() \
             AND (current_database = '{db}' OR position(query, '{db}.') > 0)"
        );
        self.ch.query(&sql).fetch_one::<u64>().await.unwrap()
    }

    /// Sacrificial fixture only: drops the inactive apply slot of pipeline `i`.
    pub async fn drop_apply_slot(&self, i: usize) {
        let name = format!("supabase_etl_apply_{}", self.pipes[i].etl_id);
        sqlx::query("SELECT pg_drop_replication_slot($1)")
            .bind(name)
            .execute(self.pool(i))
            .await
            .unwrap();
    }

    pub async fn cleanup(self) {
        for (i, pipe) in self.pipes.iter().enumerate() {
            let pattern = format!("supabase_etl_%{}%", pipe.etl_id);
            let source = self.pool(i);
            wait_until(Duration::from_secs(30), || async {
                let active: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE $1 AND active",
                )
                .bind(&pattern)
                .fetch_one(source)
                .await
                .unwrap();
                active == 0
            })
            .await;
            let _ = sqlx::query(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                 WHERE slot_name LIKE $1 AND NOT active",
            )
            .bind(&pattern)
            .execute(source)
            .await;
            let sql = format!(
                "DROP PUBLICATION IF EXISTS {}; DROP TABLE IF EXISTS {};",
                pipe.publication, pipe.table
            );
            let _ = sqlx::raw_sql(AssertSqlSafe(sql)).execute(source).await;
            let _ =
                self.ch.query(&format!("DROP DATABASE IF EXISTS {}", pipe.ch_db)).execute().await;
            for table in [
                "replication_state",
                "replication_progress",
                "destination_tables_metadata",
                "table_schemas",
            ] {
                let sql = format!("DELETE FROM etl.{table} WHERE pipeline_id_v2 = $1");
                let _ =
                    sqlx::query(AssertSqlSafe(sql)).bind(&pipe.etl_id).execute(&self.state).await;
            }
        }
        self.orch.drop_db().await;
    }
}

#[derive(Debug, Clone)]
pub struct Client {
    pub base: String,
    http: reqwest::Client,
}

impl Client {
    pub fn new(base: String) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().unwrap();
        Self { base, http }
    }

    /// Retries transport errors: reads are safe, and writes carry an idempotency key.
    async fn execute(request: reqwest::RequestBuilder) -> reqwest::Response {
        for _ in 0..3 {
            match request.try_clone().expect("cloneable request").send().await {
                Ok(response) => return response,
                Err(err) if err.is_connect() || err.is_request() => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(err) => panic!("API request failed: {err:?}"),
            }
        }
        request.send().await.expect("API request failed")
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> (u16, Value) {
        let response = Self::execute(request).await;
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        for secret in secret_values() {
            assert!(!text.contains(&secret), "API response leaked a secret: {text}");
        }
        (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }

    pub async fn get(&self, path: &str) -> (u16, Value) {
        self.send(self.http.get(format!("{}{path}", self.base))).await
    }

    /// A fresh key: every helper call is a new logical request.
    fn fresh_key() -> String {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        format!("test-{}-{nanos:x}-{n}", std::process::id())
    }

    pub async fn post(&self, path: &str, body: Option<Value>) -> (u16, Value) {
        self.post_keyed(path, body, Some(&Self::fresh_key())).await
    }

    /// `key: None` sends no Idempotency-Key header.
    pub async fn post_keyed(
        &self,
        path: &str,
        body: Option<Value>,
        key: Option<&str>,
    ) -> (u16, Value) {
        self.post_with_headers(path, body, key).await.0
    }

    /// Also returns whether the response was replayed.
    pub async fn post_with_headers(
        &self,
        path: &str,
        body: Option<Value>,
        key: Option<&str>,
    ) -> ((u16, Value), bool) {
        let mut request = self.http.post(format!("{}{path}", self.base));
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = Self::execute(request).await;
        let replayed = response.headers().contains_key("idempotent-replayed");
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        for secret in secret_values() {
            assert!(!text.contains(&secret), "API response leaked a secret: {text}");
        }
        ((status, serde_json::from_str(&text).unwrap_or(Value::String(text))), replayed)
    }

    pub async fn put(&self, path: &str, body: Value) -> (u16, Value) {
        let request = self.http.put(format!("{}{path}", self.base)).json(&body);
        self.send(request.header("Idempotency-Key", Self::fresh_key())).await
    }

    pub async fn assign(&self, pipe: &Pipe, worker: &str) -> (u16, Value) {
        let path = format!("/v1/pipelines/{}/assignment", pipe.id);
        self.put(&path, json!({ "worker_id": worker })).await
    }

    /// Creates and binds a pipeline.
    pub async fn define(&self, pipe: &Pipe, state_profile: &str, worker: &str) {
        let (status, body) = self.create(pipe, state_profile).await;
        assert_eq!(status, 201, "{body}");
        let (status, body) = self.assign(pipe, worker).await;
        assert_eq!(status, 200, "{body}");
    }

    pub async fn worker(&self, id: &str) -> Value {
        let (status, body) = self.get(&format!("/v1/workers/{id}")).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    pub async fn wait_worker(
        &self,
        id: &str,
        deadline: Duration,
        predicate: impl Fn(&Value) -> bool,
    ) -> Value {
        let start = Instant::now();
        loop {
            let (status, body) = self.get(&format!("/v1/workers/{id}")).await;
            if status == 200 && predicate(&body) {
                return body;
            }
            assert!(start.elapsed() < deadline, "worker {id}: timed out; last {body}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    pub async fn create(&self, pipe: &Pipe, state_profile: &str) -> (u16, Value) {
        self.post("/v1/pipelines", Some(pipe.body(state_profile))).await
    }

    pub async fn start(&self, pipe: &Pipe) -> (u16, Value) {
        self.post(&format!("/v1/pipelines/{}/start", pipe.id), None).await
    }

    pub async fn stop(&self, pipe: &Pipe) -> (u16, Value) {
        self.post(&format!("/v1/pipelines/{}/stop", pipe.id), None).await
    }

    pub async fn pipeline(&self, pipe: &Pipe) -> Value {
        let (status, body) = self.get(&format!("/v1/pipelines/{}", pipe.id)).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    pub async fn wait_for(
        &self,
        pipe: &Pipe,
        deadline: Duration,
        what: &str,
        predicate: impl Fn(&Value) -> bool,
    ) -> Value {
        let start = Instant::now();
        loop {
            let (status, body) = self.get(&format!("/v1/pipelines/{}", pipe.id)).await;
            if status == 200 && predicate(&body) {
                return body;
            }
            assert!(
                start.elapsed() < deadline,
                "{}: timed out waiting for {what}; last {body}",
                pipe.id
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    pub async fn wait_running(&self, pipe: &Pipe) -> Value {
        self.wait_for(pipe, Duration::from_secs(60), "running", |v| {
            v["observed_state"] == "running" && v["condition"] == "converged"
        })
        .await
    }

    pub async fn wait_ready(&self, deadline: Duration) -> bool {
        wait_until(deadline, || async {
            let request = self.http.get(format!("{}/readyz", self.base)).send().await;
            request.is_ok_and(|r| r.status().as_u16() == 200)
        })
        .await
    }
}

pub fn run_id(view: &Value) -> String {
    view["run"]["run_id"].as_str().unwrap_or_default().to_owned()
}

/// TCP proxy in front of the orchestration store. Disabling it drops every
/// connection and refuses new ones: an outage of the store alone.
pub struct StoreProxy {
    pub port: u16,
    enabled: Arc<AtomicBool>,
    connections: Arc<Mutex<CancellationToken>>,
    stop: CancellationToken,
}

impl StoreProxy {
    pub async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let enabled = Arc::new(AtomicBool::new(true));
        let connections = Arc::new(Mutex::new(CancellationToken::new()));
        let stop = CancellationToken::new();
        let (en, conns, st) = (Arc::clone(&enabled), Arc::clone(&connections), stop.clone());
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    () = st.cancelled() => return,
                    accepted = listener.accept() => accepted,
                };
                let Ok((mut inbound, _)) = accepted else { continue };
                if !en.load(Ordering::SeqCst) {
                    continue;
                }
                let token = conns.lock().unwrap_or_else(PoisonError::into_inner).clone();
                tokio::spawn(async move {
                    let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await else {
                        return;
                    };
                    tokio::select! {
                        () = token.cancelled() => {}
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                    }
                });
            }
        });
        Self { port, enabled, connections, stop }
    }

    pub fn disable(&self) {
        self.enabled.store(false, Ordering::SeqCst);
        let mut token = self.connections.lock().unwrap_or_else(PoisonError::into_inner);
        token.cancel();
        *token = CancellationToken::new();
    }

    pub fn enable(&self) {
        self.enabled.store(true, Ordering::SeqCst);
    }
}

impl Drop for StoreProxy {
    fn drop(&mut self) {
        self.stop.cancel();
        self.disable();
    }
}

pub fn free_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// The real `ro-controller` binary.
pub struct ControllerProcess {
    child: tokio::process::Child,
    stderr: PathBuf,
    stdout: PathBuf,
    pub client: Client,
}

impl ControllerProcess {
    pub async fn spawn(config: &std::path::Path, listen: SocketAddr, flaky_ok: bool) -> Self {
        static RUN: AtomicU32 = AtomicU32::new(0);
        let n = RUN.fetch_add(1, Ordering::Relaxed);
        let stdout = config.with_extension(format!("run{n}.out"));
        let stderr = config.with_extension(format!("run{n}.err"));
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_ro-controller"));
        command
            .args(["run", "--config"])
            .arg(config)
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(&stdout).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .kill_on_drop(true);
        for (name, value) in secret_env(flaky_ok) {
            command.env(name, value);
        }
        let child = command.spawn().expect("cannot spawn ro-controller");
        let process =
            Self { child, stderr, stdout, client: Client::new(format!("http://{listen}")) };
        assert!(
            process.client.wait_ready(Duration::from_secs(30)).await,
            "controller did not become ready\n{}",
            process.stderr()
        );
        process
    }

    pub fn signal(&self, name: &str) {
        let pid = self.child.id().expect("controller already exited");
        let status = std::process::Command::new("kill")
            .arg(format!("-{name}"))
            .arg(pid.to_string())
            .status()
            .unwrap();
        assert!(status.success());
    }

    pub async fn wait_exit(&mut self, deadline: Duration) -> ExitStatus {
        match tokio::time::timeout(deadline, self.child.wait()).await {
            Ok(status) => status.unwrap(),
            Err(_) => {
                let _ = self.child.kill().await;
                panic!("controller did not exit within {deadline:?}\n{}", self.stderr());
            }
        }
    }

    pub fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    pub fn stdout(&self) -> String {
        std::fs::read_to_string(&self.stdout).unwrap_or_default()
    }
}

fn binary(name: &str) -> PathBuf {
    let controller = PathBuf::from(env!("CARGO_BIN_EXE_ro-controller"));
    controller.with_file_name(name)
}

/// Builds `ro-worker` once: tests of this package only get their own binaries.
fn build_worker() -> PathBuf {
    static BUILT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    BUILT
        .get_or_init(|| {
            let status = std::process::Command::new(env!("CARGO"))
                .args(["build", "-q", "-p", "ro-worker", "--bin", "ro-worker"])
                .status()
                .expect("cannot run cargo");
            assert!(status.success(), "building ro-worker failed");
            binary("ro-worker")
        })
        .clone()
}

/// A real `ro-worker serve` process.
pub struct WorkerProcess {
    pub id: String,
    pub incarnation: String,
    pub listen: SocketAddr,
    child: tokio::process::Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

impl WorkerProcess {
    pub async fn spawn(
        config: &std::path::Path,
        id: &str,
        listen: SocketAddr,
        flaky_ok: bool,
    ) -> Self {
        Self::spawn_with(config, id, listen, flaky_ok, &[]).await
    }

    /// With extra environment, for example `RO_METRICS=off`.
    pub async fn spawn_with(
        config: &std::path::Path,
        id: &str,
        listen: SocketAddr,
        flaky_ok: bool,
        extra: &[(String, String)],
    ) -> Self {
        static RUN: AtomicU32 = AtomicU32::new(0);
        let n = RUN.fetch_add(1, Ordering::Relaxed);
        let stdout = config.with_extension(format!("run{n}.out"));
        let stderr = config.with_extension(format!("run{n}.err"));
        let mut command = tokio::process::Command::new(build_worker());
        command
            .args(["serve", "--config"])
            .arg(config)
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(&stdout).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .kill_on_drop(true);
        for (name, value) in secret_env(flaky_ok) {
            command.env(name, value);
        }
        command.envs(extra.iter().cloned());
        let child = command.spawn().expect("cannot spawn ro-worker");
        let mut incarnation = None;
        let ok = wait_until(Duration::from_secs(30), || {
            let text = std::fs::read_to_string(&stdout).unwrap_or_default();
            incarnation = text
                .lines()
                .find_map(|l| l.split(" incarnation ").nth(1))
                .and_then(|rest| rest.split_whitespace().next())
                .map(str::to_owned);
            std::future::ready(incarnation.is_some())
        })
        .await;
        assert!(
            ok,
            "worker {id} did not start\n{}",
            std::fs::read_to_string(&stderr).unwrap_or_default()
        );
        Self { id: id.to_owned(), incarnation: incarnation.unwrap(), listen, child, stdout, stderr }
    }

    pub fn signal(&self, name: &str) {
        let pid = self.child.id().expect("worker already exited");
        let status = std::process::Command::new("kill")
            .arg(format!("-{name}"))
            .arg(pid.to_string())
            .status()
            .unwrap();
        assert!(status.success());
    }

    pub async fn wait_exit(&mut self, deadline: Duration) -> ExitStatus {
        match tokio::time::timeout(deadline, self.child.wait()).await {
            Ok(status) => status.unwrap(),
            Err(_) => {
                let _ = self.child.kill().await;
                panic!("worker did not exit within {deadline:?}\n{}", self.stderr());
            }
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// SIGKILL: no cleanup at all.
    pub async fn kill(&mut self) {
        self.signal("KILL");
        assert!(!self.wait_exit(Duration::from_secs(10)).await.success());
    }

    pub fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    pub fn stdout(&self) -> String {
        std::fs::read_to_string(&self.stdout).unwrap_or_default()
    }
}

/// Separate controller and worker processes over one fixture.
pub struct Cluster {
    pub controller: ControllerProcess,
    pub workers: BTreeMap<String, WorkerProcess>,
    /// Proxies between the controller and proxied workers (partition tests).
    pub proxies: BTreeMap<String, StoreProxy>,
    /// Between the controller and the orchestration database.
    pub store_proxy: StoreProxy,
    flaky_ok: bool,
    controller_config: PathBuf,
    listen: SocketAddr,
    worker_configs: BTreeMap<String, (PathBuf, SocketAddr)>,
    orch_db: String,
    roster: Vec<RosterSpec>,
}

/// One worker process of a cluster.
#[derive(Debug, Clone, Copy)]
pub struct WorkerSpec<'a> {
    pub id: &'a str,
    pub max_active: usize,
    pub proxied: bool,
    /// Whether it has the pg-west source profile.
    pub west: bool,
}

impl Cluster {
    /// `workers`: `(id, max_active, proxied)`.
    pub async fn start(fx: &Fixture, workers: &[(&str, usize, bool)]) -> Self {
        Self::start_with(fx, workers, true).await
    }

    /// `flaky_ok = false` gives workers a wrong password for `etl-state-flaky`.
    pub async fn start_with(fx: &Fixture, workers: &[(&str, usize, bool)], flaky_ok: bool) -> Self {
        let specs: Vec<WorkerSpec<'_>> = workers
            .iter()
            .map(|(id, max_active, proxied)| WorkerSpec {
                id,
                max_active: *max_active,
                proxied: *proxied,
                west: true,
            })
            .collect();
        Self::start_spec(fx, &specs, flaky_ok).await
    }

    pub async fn start_spec(fx: &Fixture, workers: &[WorkerSpec<'_>], flaky_ok: bool) -> Self {
        let mut roster = Vec::new();
        let mut proxies = BTreeMap::new();
        let mut worker_configs = BTreeMap::new();
        let mut processes = BTreeMap::new();
        for spec in workers {
            let (id, max_active, proxied) = (&spec.id, &spec.max_active, &spec.proxied);
            let listen = free_port();
            let path = fx.path(id);
            std::fs::write(&path, worker_toml(id, listen, *max_active, spec.west)).unwrap();
            processes
                .insert((*id).to_owned(), WorkerProcess::spawn(&path, id, listen, flaky_ok).await);
            worker_configs.insert((*id).to_owned(), (path, listen));
            let port = if *proxied {
                let proxy = StoreProxy::start(listen).await;
                let port = proxy.port;
                proxies.insert((*id).to_owned(), proxy);
                port
            } else {
                listen.port()
            };
            roster.push(((*id).to_owned(), format!("http://127.0.0.1:{port}"), *max_active));
        }
        let listen = free_port();
        let store_proxy =
            StoreProxy::start(SocketAddr::from(([127, 0, 0, 1], env().orch_port))).await;
        let controller_config = fx.path("controller");
        std::fs::write(
            &controller_config,
            config_toml(&fx.orch.name, listen, store_proxy.port, &roster, fx.budgets),
        )
        .unwrap();
        let controller = ControllerProcess::spawn(&controller_config, listen, true).await;
        Self {
            controller,
            workers: processes,
            proxies,
            store_proxy,
            flaky_ok,
            controller_config,
            listen,
            worker_configs,
            orch_db: fx.orch.name.clone(),
            roster,
        }
    }

    /// Rewrites the controller configuration; applied at its next start.
    pub fn set_budgets(&self, budgets: (u32, u32)) {
        let text =
            config_toml(&self.orch_db, self.listen, self.store_proxy.port, &self.roster, budgets);
        std::fs::write(&self.controller_config, text).unwrap();
    }

    pub fn client(&self) -> Client {
        self.controller.client.clone()
    }

    pub fn worker(&mut self, id: &str) -> &mut WorkerProcess {
        self.workers.get_mut(id).unwrap()
    }

    /// Starts a new process for `id` on the same endpoint.
    pub async fn respawn_worker(&mut self, id: &str) -> String {
        let (path, listen) = self.worker_configs[id].clone();
        let process = WorkerProcess::spawn(&path, id, listen, self.flaky_ok).await;
        let incarnation = process.incarnation.clone();
        self.workers.insert(id.to_owned(), process);
        incarnation
    }

    pub async fn kill_controller(&mut self) {
        self.controller.signal("KILL");
        assert!(!self.controller.wait_exit(Duration::from_secs(10)).await.success());
    }

    pub async fn stop_controller(&mut self) {
        self.controller.signal("TERM");
        let exit = self.controller.wait_exit(Duration::from_secs(30)).await;
        assert!(exit.success(), "{}", self.controller.stderr());
    }

    pub async fn start_controller(&mut self) {
        self.controller =
            ControllerProcess::spawn(&self.controller_config, self.listen, true).await;
    }

    /// Graceful shutdown of everything; returns whether every worker exited cleanly.
    pub async fn shutdown(mut self) -> bool {
        self.stop_controller().await;
        let mut clean = true;
        for worker in self.workers.values_mut() {
            worker.signal("TERM");
            clean &= worker.wait_exit(Duration::from_secs(60)).await.success();
        }
        clean
    }
}
