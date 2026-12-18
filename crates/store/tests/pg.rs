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

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn c01_m2_catalog_survives_the_m3_upgrade() {
    static N: AtomicU32 = AtomicU32::new(0);
    let name =
        format!("ro_store_upgrade_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst));
    admin().await.execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"))).await.unwrap();
    let url = format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/{name}", port());
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let dir = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations"));
    let mut m2 = sqlx::migrate::Migrator::new(dir).await.unwrap();
    m2.migrations =
        m2.migrations.iter().filter(|m| m.version == 1).cloned().collect::<Vec<_>>().into();
    m2.run(&mut conn).await.unwrap();

    // An M2 catalog: one running, one blocked by a terminal failure, one stopped.
    let db = TestDb { name: name.clone(), store: TestDb::connect(&name) };
    let m2_store = &db.store;
    for id in ["running", "blocked", "stopped"] {
        sqlx_insert(&mut conn, &definition(id)).await;
    }
    conn.execute("UPDATE pipelines SET desired_state = 'running', generation = 4 WHERE id IN ('running', 'blocked')")
        .await
        .unwrap();
    conn.execute(
        "UPDATE pipelines SET failure_generation = 4, failure_run = 'r7', failure_kind = 'StartupFailed', \
         failure_message = 'boom', failure_cleanup = 'confirmed', failure_at = now() WHERE id = 'blocked'",
    )
    .await
    .unwrap();
    conn.close().await.unwrap();

    m2_store.migrate().await.unwrap();
    let records = m2_store.list().await.unwrap();
    assert_eq!(records.len(), 3);
    for record in &records {
        assert_eq!(record.definition, definition(record.id().as_str()));
        assert!(record.assignment.is_none(), "no binding invented: nothing may execute");
        assert!(record.dispatch.is_none());
    }
    let get = |id: &str| records.iter().find(|r| r.id().as_str() == id).unwrap();
    assert_eq!((get("running").desired, get("running").generation), (DesiredState::Running, 4));
    assert!(get("blocked").is_blocked());
    assert_eq!(get("blocked").failure.as_ref().unwrap().run, "r7");
    assert_eq!(get("stopped").desired, DesiredState::Stopped);
    assert!(m2_store.workers().await.unwrap().is_empty());
    // Running pipelines cannot be bound without stopping them first.
    let rejected = m2_store.assign(get("running").id(), "worker-a", "t1").await;
    assert!(matches!(rejected, Err(StoreError::AssignRejected(_))), "{rejected:?}");
    db.drop_db().await;
}

async fn sqlx_insert(conn: &mut PgConnection, d: &PipelineDefinition) {
    sqlx::query(
        "INSERT INTO pipelines (id, etl_pipeline_id, publication, source_profile, source_scope, \
         state_profile, state_scope, destination_profile, destination_scope, destination_namespace, \
         options) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    )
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
    .bind(sqlx::types::Json(&d.options))
    .execute(conn)
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db07_bindings_dispatches_and_recovery_are_conditional() {
    let db = TestDb::new().await;
    let s = &db.store;
    let id = PipelineId::new("orders").unwrap();
    s.create(definition("orders")).await.unwrap();

    // Concurrent bindings to different workers: exactly one wins.
    let results =
        join_all([s.assign(&id, "worker-a", "ta"), s.assign(&id, "worker-b", "tb")]).await;
    assert_eq!(results.iter().filter(|r| r.as_ref().is_ok_and(|c| c.changed)).count(), 1);
    let bound = s.get(&id).await.unwrap().assignment.unwrap();
    let replay = s.assign(&id, &bound.worker_id, "other-token").await.unwrap();
    assert!(!replay.changed);
    assert_eq!(replay.record.assignment.unwrap().assignment_id, bound.assignment_id);
    assert!(
        db.sql("UPDATE pipelines SET worker_id = 'worker-z' WHERE id = 'orders'").await.is_err()
    );

    let w = bound.worker_id.clone();
    let first = s.authorize_worker(&w, "inc-1").await.unwrap();
    assert_eq!(first.authorized_incarnation, "inc-1");
    let again = s.authorize_worker(&w, "inc-2").await.unwrap();
    assert_eq!(again.authorized_incarnation, "inc-1", "first authorization only");

    let change = s.set_desired(&id, DesiredState::Running).await.unwrap();
    let dispatch = |incarnation: &str, generation: u64| ro_store::Dispatch {
        worker_id: w.clone(),
        incarnation: incarnation.into(),
        generation,
        intent: DesiredState::Running,
        command_id: format!("{}/{incarnation}/{generation}/running", bound.assignment_id),
        dispatched_at: chrono::Utc::now(),
    };
    let g = change.record.generation;
    assert!(s.record_dispatch(&id, &bound.assignment_id, &dispatch("inc-1", g)).await.unwrap());
    assert!(
        !s.record_dispatch(&id, &bound.assignment_id, &dispatch("inc-1", g - 1)).await.unwrap()
    );
    assert!(
        !s.record_dispatch(&id, &bound.assignment_id, &dispatch("inc-2", g)).await.unwrap(),
        "unauthorized incarnation"
    );
    assert!(!s.record_dispatch(&id, "wrong-assignment", &dispatch("inc-1", g)).await.unwrap());
    assert_eq!(s.get(&id).await.unwrap().dispatch.unwrap().generation, g);

    let recovery = |expected: &str| ro_store::Recovery {
        worker_id: w.clone(),
        expected_incarnation: expected.into(),
        replacement_incarnation: "inc-2".into(),
        reason: "verified dead".into(),
    };
    assert!(matches!(
        s.recover_worker(&recovery("inc-0")).await,
        Err(StoreError::RecoveryRejected(_))
    ));
    let (record, changed) = s.recover_worker(&recovery("inc-1")).await.unwrap();
    assert!(changed);
    assert_eq!(
        (record.authorized_incarnation.as_str(), record.previous_incarnation.as_deref()),
        ("inc-2", Some("inc-1"))
    );
    let (_, changed) = s.recover_worker(&recovery("inc-1")).await.unwrap();
    assert!(!changed, "identical replay");
    let kept = s.get(&id).await.unwrap();
    assert_eq!((kept.generation, kept.assignment.unwrap().assignment_id), (g, bound.assignment_id));
    db.drop_db().await;
}
