//! PostgreSQL store tests (DB-01..DB-06). Each test uses its own throwaway
//! database on the compose `orchestration-db` service.
//!
//! Run: docker compose up -d --wait orchestration-db
//!      cargo test -p ro-store --test pg -- --ignored --test-threads=4

use std::sync::atomic::{AtomicU32, Ordering};

use futures_util::future::join_all;
use ro_common::{EtlPipelineId, PipelineId, RuntimeOptions, Secret};
use ro_store::{
    Catalog, Created, DesiredState, FailureMarker, IdentityConflict, PgStore, PipelineDefinition,
    RetryRejection, StoreError, StoreSettings,
};
use sqlx::{Connection, Executor, PgConnection};

const ADMIN_PASSWORD: &str = "postgres-dev-password";

fn port() -> u16 {
    std::env::var("RO_ORCH_PG_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(5442)
}

struct TestDb {
    name: String,
    store: PgStore,
}

async fn admin() -> PgConnection {
    let url = format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/postgres", port());
    PgConnection::connect(&url).await.expect("orchestration-db is not reachable")
}

impl TestDb {
    async fn new() -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let name =
            format!("ro_store_test_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst));
        let mut admin = admin().await;
        admin.execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"))).await.unwrap();
        let store = Self::connect(&name);
        store.migrate().await.unwrap();
        Self { name, store }
    }

    fn connect(name: &str) -> PgStore {
        let settings = StoreSettings {
            host: "localhost".into(),
            port: port(),
            database: name.into(),
            user: "postgres".into(),
            password: None,
            connect_timeout_ms: 2_000,
            statement_timeout_ms: 3_000,
            max_connections: 16,
        };
        PgStore::connect_lazy(&settings, Some(&Secret::new(ADMIN_PASSWORD)))
    }

    async fn drop_db(self) {
        self.store.close().await;
        let mut admin = admin().await;
        admin
            .execute(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            )))
            .await
            .unwrap();
    }

    async fn sql(&self, statement: &str) -> Result<(), sqlx::Error> {
        let url =
            format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/{}", port(), self.name);
        let mut conn = PgConnection::connect(&url).await?;
        conn.execute(sqlx::AssertSqlSafe(statement.to_owned())).await.map(|_| ())
    }
}

fn definition(id: &str) -> PipelineDefinition {
    PipelineDefinition {
        id: PipelineId::new(id).unwrap(),
        etl_pipeline_id: EtlPipelineId::new(format!("ro_{}", id.replace('-', "_"))).unwrap(),
        publication: format!("{id}_pub"),
        source_profile: "source-local".into(),
        source_scope: "localhost:5440".into(),
        state_profile: "etl-state-local".into(),
        state_scope: "localhost:5441/etl_state".into(),
        destination_profile: "clickhouse-local".into(),
        destination_scope: "http://localhost:8124".into(),
        destination_namespace: format!("d_{}", id.replace('-', "_")),
        options: RuntimeOptions { batch_max_fill_ms: Some(1000), ..Default::default() },
    }
}

fn marker(generation: u64, run: &str) -> FailureMarker {
    FailureMarker {
        generation,
        run: run.into(),
        kind: "StartupFailed".into(),
        message: "boom".into(),
        cleanup_confirmed: true,
        at: chrono::Utc::now(),
    }
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db01_migrations_are_versioned_and_reapplicable() {
    let db = TestDb::new().await;
    // A second process applying the same migrations is a no-op.
    let again = TestDb::connect(&db.name);
    again.migrate().await.unwrap();
    again.close().await;

    let id = PipelineId::new("orders").unwrap();
    db.store.create(definition("orders")).await.unwrap();
    // The schema itself refuses definition changes and generation regressions.
    assert!(
        db.sql("UPDATE pipelines SET publication = 'other' WHERE id = 'orders'").await.is_err()
    );
    assert!(db.sql("UPDATE pipelines SET generation = 0 WHERE id = 'orders'").await.is_err());
    assert!(
        db.sql("UPDATE pipelines SET desired_state = 'paused' WHERE id = 'orders'").await.is_err()
    );
    let record = db.store.get(&id).await.unwrap();
    assert_eq!((record.desired, record.generation), (DesiredState::Stopped, 1));
    assert_eq!(record.definition, definition("orders"));
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db02_concurrent_create_with_same_id() {
    let db = TestDb::new().await;
    let publication = |i: usize| {
        if i.is_multiple_of(2) { "orders_pub".to_owned() } else { format!("other_{i}_pub") }
    };
    let results = join_all((0..16).map(|i| {
        let store = db.store.clone();
        let mut d = definition("orders");
        d.publication = publication(i);
        async move { (i, store.create(d).await) }
    }))
    .await;
    let new = results.iter().filter(|(_, r)| matches!(r, Ok(Created::New(_)))).count();
    assert_eq!(new, 1);
    let winner = db.store.get(&PipelineId::new("orders").unwrap()).await.unwrap();
    for (i, result) in &results {
        let identical = publication(*i) == winner.definition.publication;
        match result {
            Ok(Created::New(r) | Created::Existing(r)) => {
                assert!(identical);
                assert_eq!(r.definition, winner.definition);
            }
            Err(StoreError::Conflict(IdentityConflict::Id)) => assert!(!identical),
            Err(other) => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(db.store.list().await.unwrap().len(), 1);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db03_conflicting_identities_are_rejected_by_the_database() {
    let db = TestDb::new().await;
    type Mutate = fn(&mut PipelineDefinition);
    let cases: [(&str, Mutate, IdentityConflict); 3] = [
        (
            "slot",
            |d| d.etl_pipeline_id = EtlPipelineId::new("ro_base").unwrap(),
            IdentityConflict::SlotNamespace,
        ),
        (
            "state",
            |d| {
                d.etl_pipeline_id = EtlPipelineId::new("ro_base").unwrap();
                d.source_scope = "other-source:5432".into();
            },
            IdentityConflict::StateNamespace,
        ),
        (
            "dest",
            |d| d.destination_namespace = "d_base".into(),
            IdentityConflict::DestinationTarget,
        ),
    ];
    db.store.create(definition("base")).await.unwrap();
    for (name, mutate, expected) in cases {
        let results = join_all((0..8).map(|i| {
            let store = db.store.clone();
            let mut d = definition(&format!("{name}-{i}"));
            mutate(&mut d);
            async move { store.create(d).await }
        }))
        .await;
        for result in results {
            assert!(
                matches!(result, Err(StoreError::Conflict(c)) if c == expected),
                "{name}: {result:?}"
            );
        }
    }
    // Same source, different ETL identities and namespaces is allowed.
    db.store.create(definition("independent")).await.unwrap();
    assert_eq!(db.store.list().await.unwrap().len(), 2);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db04_intent_writes_are_atomic_and_monotonic() {
    let db = TestDb::new().await;
    let id = PipelineId::new("orders").unwrap();
    db.store.create(definition("orders")).await.unwrap();

    let repeat = db.store.set_desired(&id, DesiredState::Stopped).await.unwrap();
    assert!(!repeat.changed);
    assert_eq!(repeat.record.generation, 1);

    let results = join_all((0..40).map(|i| {
        let store = db.store.clone();
        let id = id.clone();
        let desired = if i % 2 == 0 { DesiredState::Running } else { DesiredState::Stopped };
        async move { store.set_desired(&id, desired).await.unwrap() }
    }))
    .await;
    let mut generations: Vec<u64> =
        results.iter().filter(|c| c.changed).map(|c| c.record.generation).collect();
    let changes = generations.len() as u64;
    generations.sort_unstable();
    generations.dedup();
    assert_eq!(generations.len() as u64, changes, "each change gets its own generation");
    let last = db.store.get(&id).await.unwrap();
    assert_eq!(last.generation, 1 + changes);
    let again = db.store.set_desired(&id, last.desired).await.unwrap();
    assert_eq!((again.changed, again.record.generation), (false, last.generation));
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db05_stale_failure_writes_are_rejected() {
    let db = TestDb::new().await;
    let id = PipelineId::new("orders").unwrap();
    db.store.create(definition("orders")).await.unwrap();
    let running = db.store.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;

    // Not current: generation 1 was a stopped intent.
    assert!(!db.store.record_failure(&id, &marker(1, "a-1")).await.unwrap());
    assert!(db.store.record_failure(&id, &marker(running, "a-2")).await.unwrap());
    // Idempotent, and never overwritten by another report for the same generation.
    assert!(db.store.record_failure(&id, &marker(running, "a-3")).await.unwrap());
    let record = db.store.get(&id).await.unwrap();
    assert!(record.is_blocked());
    assert_eq!(record.failure.as_ref().unwrap().run, "a-2");

    // After new intent, an outcome of the old generation cannot block it.
    db.store.set_desired(&id, DesiredState::Stopped).await.unwrap();
    let newer = db.store.set_desired(&id, DesiredState::Running).await.unwrap().record;
    assert!(!newer.is_blocked());
    assert!(!db.store.record_failure(&id, &marker(running, "a-4")).await.unwrap());
    assert!(!db.store.get(&id).await.unwrap().is_blocked());
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db06_concurrent_retries_accept_one_generation() {
    let db = TestDb::new().await;
    let id = PipelineId::new("orders").unwrap();
    db.store.create(definition("orders")).await.unwrap();
    assert!(matches!(
        db.store.retry(&id, 1).await,
        Err(StoreError::RetryRejected(RetryRejection::NotDesiredRunning))
    ));
    let g = db.store.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;
    assert!(matches!(
        db.store.retry(&id, g).await,
        Err(StoreError::RetryRejected(RetryRejection::NotBlocked))
    ));
    db.store.record_failure(&id, &marker(g, "a-1")).await.unwrap();

    let results = join_all((0..16).map(|_| {
        let store = db.store.clone();
        let id = id.clone();
        async move { store.retry(&id, g).await }
    }))
    .await;
    let accepted: Vec<u64> =
        results.iter().filter_map(|r| r.as_ref().ok()).map(|r| r.generation).collect();
    assert_eq!(accepted, [g + 1]);
    for result in &results {
        if let Err(err) = result {
            assert_eq!(
                *err,
                StoreError::RetryRejected(RetryRejection::StaleGeneration { current: g + 1 })
            );
        }
    }
    assert!(!db.store.get(&id).await.unwrap().is_blocked());
    db.drop_db().await;
}
