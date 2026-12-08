#![allow(dead_code)]

use std::{
    future::Future,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ro_common::{Config, PipelineId, PostgresEndpoint, Secret, StaticSecrets};
use ro_replication::etl_runtime::{EtlRuntime, prepare_source};
use ro_worker::PipelineManager;
use sqlx::{
    AssertSqlSafe, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::sync::OnceCell;

pub const WRONG_PASSWORD: &str = "it-wrong-password-6d1f0c";

fn var(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

struct Settings {
    source_host: String,
    source_port: u16,
    state_host: String,
    state_port: u16,
    clickhouse_url: String,
    source_password: String,
    state_password: String,
    clickhouse_password: String,
    admin_password: String,
}

fn settings() -> Settings {
    Settings {
        source_host: var("RO_IT_SOURCE_HOST", "localhost"),
        source_port: var("RO_IT_SOURCE_PORT", "5440").parse().unwrap(),
        state_host: var("RO_IT_STATE_HOST", "localhost"),
        state_port: var("RO_IT_STATE_PORT", "5441").parse().unwrap(),
        clickhouse_url: var("RO_IT_CLICKHOUSE_URL", "http://localhost:8124"),
        source_password: var("RO_SOURCE_PASSWORD", "replicator-dev-password"),
        state_password: var("RO_STATE_PASSWORD", "etl-state-dev-password"),
        clickhouse_password: var("RO_CLICKHOUSE_PASSWORD", "clickhouse-dev-password"),
        admin_password: var("RO_SOURCE_ADMIN_PASSWORD", "postgres-dev-password"),
    }
}

pub fn secret_values() -> Vec<String> {
    let s = settings();
    vec![s.source_password, s.state_password, s.clickhouse_password, WRONG_PASSWORD.to_owned()]
}

fn secrets() -> StaticSecrets {
    let s = settings();
    StaticSecrets::new()
        .with("RO_SOURCE_PASSWORD", s.source_password)
        .with("RO_STATE_PASSWORD", s.state_password)
        .with("RO_CLICKHOUSE_PASSWORD", s.clickhouse_password)
        .with("RO_IT_WRONG_PASSWORD", WRONG_PASSWORD)
}

fn env_for_child() -> Vec<(&'static str, String)> {
    let s = settings();
    vec![
        ("RO_SOURCE_PASSWORD", s.source_password),
        ("RO_STATE_PASSWORD", s.state_password),
        ("RO_CLICKHOUSE_PASSWORD", s.clickhouse_password),
    ]
}

async fn pool(host: &str, port: u16, database: &str, password: &str) -> PgPool {
    let options = PgConnectOptions::new()
        .host(host)
        .port(port)
        .username("postgres")
        .password(password)
        .database(database);
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(options)
        .await
        .expect("cannot connect to PostgreSQL; is `docker compose up -d --wait` running?")
}

async fn prepare_once() {
    static PREPARED: OnceCell<()> = OnceCell::const_new();
    PREPARED
        .get_or_init(|| async {
            let s = settings();
            let admin = PostgresEndpoint {
                host: s.source_host,
                port: s.source_port,
                database: "source_db".to_owned(),
                user: "postgres".to_owned(),
                password: None,
            };
            prepare_source(&admin, Some(&Secret::new(s.admin_password)), "replicator")
                .await
                .expect("prepare-source failed");
        })
        .await;
}

fn unique_suffix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64;
    let mixed = nanos ^ (u64::from(std::process::id()) << 24);
    format!("{:06x}{}", mixed & 0xff_ffff, COUNTER.fetch_add(1, Ordering::Relaxed) % 10)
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
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[derive(Debug, Clone)]
pub struct Pipe {
    pub id: PipelineId,
    pub etl_id: String,
    pub table: String,
    pub publication: String,
    pub ch_db: String,
}

impl Pipe {
    pub fn dest_table(&self) -> String {
        format!("public_{}", self.table)
    }
}

pub struct Fixture {
    pub suffix: String,
    pub pipes: Vec<Pipe>,
    source: PgPool,
    state: PgPool,
    ch: clickhouse::Client,
}

impl Fixture {
    pub async fn new(count: usize, seed_rows: i64) -> Self {
        prepare_once().await;
        let s = settings();
        let suffix = unique_suffix();
        let source = pool(&s.source_host, s.source_port, "source_db", &s.admin_password).await;
        let state = pool(&s.state_host, s.state_port, "etl_state", &s.admin_password).await;
        let ch = clickhouse::Client::default()
            .with_url(&s.clickhouse_url)
            .with_user("orchestrator")
            .with_password(&s.clickhouse_password);

        let mut pipes = Vec::new();
        for i in 0..count {
            let pipe = Pipe {
                id: PipelineId::new(format!("it-{suffix}-{i}")).unwrap(),
                etl_id: format!("it{suffix}p{i}"),
                table: format!("it{suffix}t{i}"),
                publication: format!("it{suffix}pub{i}"),
                ch_db: format!("it{suffix}d{i}"),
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
            sqlx::raw_sql(AssertSqlSafe(sql)).execute(&source).await.unwrap();
            ch.query(&format!("CREATE DATABASE {}", pipe.ch_db)).execute().await.unwrap();
            pipes.push(pipe);
        }
        Self { suffix, pipes, source, state, ch }
    }

    pub fn source_pool(&self) -> &PgPool {
        &self.source
    }

    pub fn config_toml(&self) -> String {
        let s = settings();
        let mut text = String::from(
            "[worker]\nmax_active_executions = 8\n[worker.shutdown]\n\
             stop_grace_period_ms = 20000\nabort_timeout_ms = 5000\n",
        );
        for pipe in &self.pipes {
            text.push_str(&format!(
                r#"
[[pipeline]]
id = "{id}"
etl_pipeline_id = "{etl}"
publication = "{publication}"
[pipeline.source]
host = "{sh}"
port = {sp}
database = "source_db"
user = "replicator"
password = {{ env = "RO_SOURCE_PASSWORD" }}
[pipeline.state_store]
host = "{th}"
port = {tp}
database = "etl_state"
user = "etl_state"
password = {{ env = "RO_STATE_PASSWORD" }}
[pipeline.destination]
type = "clickhouse"
url = "{ch}"
database = "{db}"
user = "orchestrator"
password = {{ env = "RO_CLICKHOUSE_PASSWORD" }}
[pipeline.options]
batch_max_fill_ms = 300
max_table_sync_workers = 2
shutdown_drain_timeout_ms = 5000
table_error_retry_delay_ms = 2000
memory_backpressure = {{ enabled = false }}
"#,
                id = pipe.id,
                etl = pipe.etl_id,
                publication = pipe.publication,
                sh = s.source_host,
                sp = s.source_port,
                th = s.state_host,
                tp = s.state_port,
                ch = s.clickhouse_url,
                db = pipe.ch_db,
            ));
        }
        text
    }

    pub fn config(&self) -> Config {
        Config::from_toml_str(&self.config_toml()).expect("fixture config is valid")
    }

    pub fn write_config_file(&self) -> PathBuf {
        let path = std::env::temp_dir().join(format!("ro-it-{}.toml", self.suffix));
        std::fs::write(&path, self.config_toml()).unwrap();
        path
    }

    pub fn manager(&self, config: Config) -> PipelineManager<EtlRuntime> {
        let runtime = EtlRuntime::new(Arc::new(secrets()));
        PipelineManager::new(runtime, config.worker, config.pipelines).unwrap()
    }

    pub async fn exec(&self, sql: &str) {
        sqlx::raw_sql(AssertSqlSafe(sql.to_owned())).execute(&self.source).await.unwrap();
    }

    pub async fn source_rows(&self, i: usize) -> Vec<String> {
        let sql = format!(
            "SELECT id::text || E'\\t' || val || E'\\t' || n::text FROM {} ORDER BY id",
            self.pipes[i].table
        );
        sqlx::query_scalar::<_, String>(AssertSqlSafe(sql)).fetch_all(&self.source).await.unwrap()
    }

    pub async fn dest_rows(&self, i: usize) -> Result<Vec<String>, clickhouse::error::Error> {
        let pipe = &self.pipes[i];
        let sql = format!(
            "SELECT id, val, n FROM {}.{}__current ORDER BY id",
            pipe.ch_db,
            pipe.dest_table()
        );
        let bytes = self.ch.query(&sql).fetch_bytes("TabSeparated")?.collect().await?;
        Ok(String::from_utf8_lossy(&bytes).lines().map(str::to_owned).collect())
    }

    pub async fn dest_tables(&self, i: usize) -> Vec<String> {
        let sql = format!(
            "SELECT name FROM system.tables WHERE database = '{}' AND engine NOT LIKE '%View' ORDER BY name",
            self.pipes[i].ch_db
        );
        let bytes =
            self.ch.query(&sql).fetch_bytes("TabSeparated").unwrap().collect().await.unwrap();
        String::from_utf8_lossy(&bytes).lines().map(str::to_owned).collect()
    }

    pub async fn wait_converged(&self, i: usize, deadline: Duration) {
        let start = Instant::now();
        loop {
            let expected = self.source_rows(i).await;
            let actual = self.dest_rows(i).await;
            if matches!(&actual, Ok(rows) if *rows == expected) {
                return;
            }
            if start.elapsed() < deadline {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            let actual = match actual {
                Ok(rows) => format!(
                    "{} rows, first {:?}",
                    rows.len(),
                    rows.iter().take(3).collect::<Vec<_>>()
                ),
                Err(err) => format!("query error: {err}"),
            };
            panic!(
                "pipeline {} did not converge within {deadline:?}: source has {} rows; destination {actual}",
                self.pipes[i].id,
                expected.len()
            );
        }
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

    pub async fn table_state(&self, i: usize) -> Option<String> {
        sqlx::query_scalar::<_, String>(
            "SELECT state::text FROM etl.replication_state \
             WHERE pipeline_id_v2 = $1 AND is_current",
        )
        .bind(&self.pipes[i].etl_id)
        .fetch_optional(&self.state)
        .await
        .unwrap()
    }

    pub async fn wait_initial_sync_done(&self, i: usize, deadline: Duration) {
        let done = wait_until(deadline, || async {
            matches!(self.table_state(i).await.as_deref(), Some("sync_done" | "ready"))
        })
        .await;
        assert!(done, "initial sync of {} did not complete", self.pipes[i].id);
    }

    pub async fn copy_histories(&self) -> Vec<i64> {
        let mut out = Vec::new();
        for i in 0..self.pipes.len() {
            out.push(self.copy_history(i).await);
        }
        out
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

    pub async fn wait_flush_lsn(&self, i: usize, deadline: Duration) -> i64 {
        let found = wait_until(deadline, || async { self.flush_lsn(i).await.is_some() }).await;
        assert!(found, "no durable apply checkpoint for {}", self.pipes[i].id);
        self.flush_lsn(i).await.unwrap()
    }

    pub async fn apply_slot_exists(&self, i: usize) -> bool {
        let slot = format!("supabase_etl_apply_{}", self.pipes[i].etl_id);
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
        )
        .bind(slot)
        .fetch_one(&self.source)
        .await
        .unwrap()
            == 1
    }

    pub async fn cleanup(self) {
        for pipe in &self.pipes {
            let pattern = format!("supabase_etl_%{}%", pipe.etl_id);
            let source = &self.source;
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
            .execute(&self.source)
            .await;
            let sql = format!(
                "DROP PUBLICATION IF EXISTS {}; DROP TABLE IF EXISTS {};",
                pipe.publication, pipe.table
            );
            let _ = sqlx::raw_sql(AssertSqlSafe(sql)).execute(&self.source).await;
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
    }
}

pub struct WorkerProcess {
    child: tokio::process::Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

impl WorkerProcess {
    pub fn spawn(config: &Path, start: &str) -> Self {
        static RUN: AtomicU32 = AtomicU32::new(0);
        let n = RUN.fetch_add(1, Ordering::Relaxed);
        let base = config.with_extension(format!("run{n}"));
        let stdout = base.with_extension(format!("run{n}.out"));
        let stderr = base.with_extension(format!("run{n}.err"));
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_ro-worker"));
        command
            .args(["run", "--config"])
            .arg(config)
            .args(["--start", start, "--no-console"])
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(&stdout).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .kill_on_drop(true);
        for (name, value) in env_for_child() {
            command.env(name, value);
        }
        let child = command.spawn().expect("cannot spawn ro-worker");
        Self { child, stdout, stderr }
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

    pub async fn kill(&mut self) {
        self.child.kill().await.unwrap();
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

    pub fn stdout(&self) -> String {
        std::fs::read_to_string(&self.stdout).unwrap_or_default()
    }

    pub fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }
}
