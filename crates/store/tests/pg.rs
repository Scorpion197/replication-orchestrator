//! PostgreSQL store tests (DB-01..DB-06). Each test uses its own throwaway
//! database on the compose `orchestration-db` service.
//!
//! Run: docker compose up -d --wait orchestration-db
//!      cargo test -p ro-store --test pg -- --ignored --test-threads=4

use std::sync::atomic::{AtomicU32, Ordering};

use futures_util::future::join_all;
use ro_common::{EtlPipelineId, PipelineId, RuntimeOptions, Secret};
use ro_store::{
    Admission, AdmitOutcome, Advance, AllocationRejection, AssignRejection, AssignmentOrigin,
    Budgets, Catalog, Created, Cutover, DesiredState, Dispatch, FailureMarker, HandoverMode,
    HandoverPhase, HandoverRecord, HandoverRejection, HandoverRequest, IdentityConflict, PgStore,
    PipelineDefinition, PlaceOutcome, Placement, Recovery, Resources, RetryRejection, StoreError,
    StoreSettings, TargetReservation,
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

fn resources(demand: u32) -> Resources {
    Resources {
        source_cluster_id: "pg-east".into(),
        slot_demand: demand,
        basis: format!("declared slot demand {demand}"),
    }
}

fn budgets(source: u32, workers: &[(&str, u32)]) -> Budgets {
    Budgets {
        revision: "test".into(),
        sources: [("pg-east".to_owned(), source)].into(),
        workers: workers.iter().map(|(w, l)| ((*w).to_owned(), *l)).collect(),
    }
}

fn placement(id: &str, generation: u64, worker: &str) -> Placement {
    Placement {
        pipeline_id: PipelineId::new(id).unwrap(),
        expected_generation: generation,
        worker_id: worker.into(),
        assignment_id: format!("{id}-{worker}"),
        incarnation: format!("{worker}-inc"),
        reported_limit: 100,
        decision: serde_json::json!({ "worker": worker }),
    }
}

/// Creates `n` running, unassigned pipelines and authorizes `workers`.
async fn running_queue(s: &PgStore, n: usize, demand: u32, workers: &[&str]) -> Vec<u64> {
    for w in workers {
        s.authorize_worker(w, &format!("{w}-inc")).await.unwrap();
    }
    let mut generations = Vec::new();
    for i in 0..n {
        let id = format!("p{i}");
        s.create(definition(&id), Some(resources(demand))).await.unwrap();
        let id = PipelineId::new(&id).unwrap();
        let change = s.set_desired(&id, DesiredState::Running).await.unwrap();
        generations.push(change.record.generation);
    }
    generations
}

async fn count(db: &TestDb, sql: &str) -> i64 {
    let url = format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/{}", port(), db.name);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned())).fetch_one(&mut conn).await.unwrap()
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
    db.store.create(definition("orders"), Some(resources(2))).await.unwrap();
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
        async move { (i, store.create(d, Some(resources(2))).await) }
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
    db.store.create(definition("base"), Some(resources(2))).await.unwrap();
    for (name, mutate, expected) in cases {
        let results = join_all((0..8).map(|i| {
            let store = db.store.clone();
            let mut d = definition(&format!("{name}-{i}"));
            mutate(&mut d);
            async move { store.create(d, Some(resources(2))).await }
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
    db.store.create(definition("independent"), Some(resources(2))).await.unwrap();
    assert_eq!(db.store.list().await.unwrap().len(), 2);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db04_intent_writes_are_atomic_and_monotonic() {
    let db = TestDb::new().await;
    let id = PipelineId::new("orders").unwrap();
    db.store.create(definition("orders"), Some(resources(2))).await.unwrap();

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
    db.store.create(definition("orders"), Some(resources(2))).await.unwrap();
    db.store.sync_budgets(&budgets(100, &[("worker-a", 2)])).await.unwrap();
    db.store.assign(&id, "worker-a", "a1").await.unwrap();
    let running = db.store.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;

    // Not current: generation 1 was a stopped intent.
    assert!(!db.store.record_failure(&id, "a1", &marker(1, "a-1")).await.unwrap());
    assert!(db.store.record_failure(&id, "a1", &marker(running, "a-2")).await.unwrap());
    // Idempotent, and never overwritten by another report for the same generation.
    assert!(db.store.record_failure(&id, "a1", &marker(running, "a-3")).await.unwrap());
    let record = db.store.get(&id).await.unwrap();
    assert!(record.is_blocked());
    assert_eq!(record.failure.as_ref().unwrap().run, "a-2");

    // After new intent, an outcome of the old generation cannot block it.
    db.store.set_desired(&id, DesiredState::Stopped).await.unwrap();
    let newer = db.store.set_desired(&id, DesiredState::Running).await.unwrap().record;
    assert!(!newer.is_blocked());
    assert!(!db.store.record_failure(&id, "a1", &marker(running, "a-4")).await.unwrap());
    assert!(!db.store.get(&id).await.unwrap().is_blocked());
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db06_concurrent_retries_accept_one_generation() {
    let db = TestDb::new().await;
    let id = PipelineId::new("orders").unwrap();
    db.store.create(definition("orders"), Some(resources(2))).await.unwrap();
    db.store.sync_budgets(&budgets(100, &[("worker-a", 2)])).await.unwrap();
    db.store.assign(&id, "worker-a", "a1").await.unwrap();
    assert!(matches!(
        db.store.retry(&id, 1).await,
        Err(StoreError::RetryRejected(RetryRejection::NotDesiredRunning))
    ));
    let g = db.store.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;
    assert!(matches!(
        db.store.retry(&id, g).await,
        Err(StoreError::RetryRejected(RetryRejection::NotBlocked))
    ));
    db.store.record_failure(&id, "a1", &marker(g, "a-1")).await.unwrap();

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
    s.sync_budgets(&budgets(4, &[("worker-a", 2), ("worker-b", 2)])).await.unwrap();
    s.create(definition("orders"), Some(resources(2))).await.unwrap();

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
    assert!(
        !s.record_dispatch(&id, &bound.assignment_id, &dispatch("inc-1", g)).await.unwrap(),
        "no start without an execution reservation"
    );
    let admission = Admission {
        pipeline_id: id.clone(),
        assignment_id: bound.assignment_id.clone(),
        worker_id: w.clone(),
        incarnation: "inc-1".into(),
        generation: g,
        reported_limit: 4,
    };
    assert_eq!(s.admit(&admission).await.unwrap(), AdmitOutcome::Reserved);
    assert_eq!(s.admit(&admission).await.unwrap(), AdmitOutcome::AlreadyReserved);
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
    assert_eq!(kept.execution_reservation.as_ref().unwrap().incarnation, "inc-2", "carried over");
    assert_eq!((kept.generation, kept.assignment.unwrap().assignment_id), (g, bound.assignment_id));
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c01_concurrent_placements_claim_the_last_worker_units() {
    let db = TestDb::new().await;
    let s = &db.store;
    s.sync_budgets(&budgets(100, &[("worker-a", 2)])).await.unwrap();
    let generations = running_queue(s, 8, 1, &["worker-a"]).await;
    let results = join_all(generations.iter().enumerate().map(|(i, g)| {
        let s = s.clone();
        let p = placement(&format!("p{i}"), *g, "worker-a");
        async move { s.place(&p).await.unwrap() }
    }))
    .await;
    let placed = results.iter().filter(|r| matches!(r, PlaceOutcome::Placed(_))).count();
    assert_eq!(placed, 2);
    for r in &results {
        if let PlaceOutcome::Rejected(r) = r {
            assert!(matches!(r, AllocationRejection::NoWorkerCapacity { reserved: 2, limit: 2 }));
        }
    }
    assert_eq!(count(&db, "SELECT count(*) FROM execution_reservations").await, 2);
    assert_eq!(count(&db, "SELECT count(*) FROM pipelines WHERE worker_id IS NOT NULL").await, 2);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c02_placements_on_different_workers_share_the_last_source_quota() {
    let db = TestDb::new().await;
    let s = &db.store;
    let workers: Vec<String> = (0..6).map(|i| format!("w{i}")).collect();
    let names: Vec<&str> = workers.iter().map(String::as_str).collect();
    let limits: Vec<(&str, u32)> = names.iter().map(|w| (*w, 4)).collect();
    s.sync_budgets(&budgets(5, &limits)).await.unwrap();
    let generations = running_queue(s, 6, 2, &names).await;
    let results = join_all(generations.iter().enumerate().map(|(i, g)| {
        let s = s.clone();
        let p = placement(&format!("p{i}"), *g, &format!("w{i}"));
        async move { s.place(&p).await.unwrap() }
    }))
    .await;
    assert_eq!(results.iter().filter(|r| matches!(r, PlaceOutcome::Placed(_))).count(), 2);
    let reserved =
        count(&db, "SELECT COALESCE(sum(slot_demand), 0)::bigint FROM source_reservations");
    assert_eq!(reserved.await, 4, "budget 5, demand 2 each: never overcommitted");
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c03_manual_and_automatic_binding_race() {
    let db = TestDb::new().await;
    let s = &db.store;
    s.sync_budgets(&budgets(100, &[("worker-a", 50), ("worker-b", 50)])).await.unwrap();
    s.authorize_worker("worker-a", "worker-a-inc").await.unwrap();
    for i in 0..20 {
        let id = PipelineId::new(format!("r{i}")).unwrap();
        s.create(definition(id.as_str()), Some(resources(1))).await.unwrap();
        let manual = s.assign(&id, "worker-b", "manual");
        let automatic = async {
            let g = s.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;
            s.place(&placement(id.as_str(), g, "worker-a")).await
        };
        let (_, _) = tokio::join!(manual, automatic);
        let record = s.get(&id).await.unwrap();
        let binding = record.assignment.expect("one of them wins");
        let origin = if binding.worker_id == "worker-a" {
            AssignmentOrigin::Automatic
        } else {
            AssignmentOrigin::Manual
        };
        assert_eq!(binding.origin, origin);
        assert_eq!(record.source_reservation.unwrap().slot_demand, 1);
        assert_eq!(record.execution_reservation.is_some(), origin == AssignmentOrigin::Automatic);
    }
    assert_eq!(count(&db, "SELECT count(*) FROM source_reservations").await, 20);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c04_duplicate_placement_of_one_pipeline() {
    let db = TestDb::new().await;
    let s = &db.store;
    let workers: Vec<String> = (0..8).map(|i| format!("w{i}")).collect();
    let names: Vec<&str> = workers.iter().map(String::as_str).collect();
    let limits: Vec<(&str, u32)> = names.iter().map(|w| (*w, 4)).collect();
    s.sync_budgets(&budgets(100, &limits)).await.unwrap();
    let g = running_queue(s, 1, 2, &names).await[0];
    let results = join_all(names.iter().map(|w| {
        let s = s.clone();
        let p = placement("p0", g, w);
        async move { s.place(&p).await.unwrap() }
    }))
    .await;
    assert_eq!(results.iter().filter(|r| matches!(r, PlaceOutcome::Placed(_))).count(), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM execution_reservations").await, 1);
    assert_eq!(count(&db, "SELECT count(*) FROM source_reservations").await, 1);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c05_stale_placements_and_releases_are_rejected() {
    let db = TestDb::new().await;
    let s = &db.store;
    s.sync_budgets(&budgets(100, &[("worker-a", 4)])).await.unwrap();
    let g = running_queue(s, 1, 1, &["worker-a"]).await[0];
    let id = PipelineId::new("p0").unwrap();
    // Stop commits before the placement transaction.
    s.set_desired(&id, DesiredState::Stopped).await.unwrap();
    let stale = s.place(&placement("p0", g, "worker-a")).await.unwrap();
    assert!(matches!(stale, PlaceOutcome::Rejected(AllocationRejection::Stale { .. })));
    let g = s.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;
    assert!(matches!(
        s.place(&placement("p0", g, "worker-a")).await.unwrap(),
        PlaceOutcome::Placed(_)
    ));
    let aid = s.get(&id).await.unwrap().assignment.unwrap().assignment_id;
    let aid = aid.as_str();
    // Desired running: nothing to release.
    assert!(!s.release_execution(&id, aid, g).await.unwrap());
    let stopped = s.set_desired(&id, DesiredState::Stopped).await.unwrap().record.generation;
    assert!(!s.release_execution(&id, aid, g).await.unwrap(), "older generation");
    let results = join_all((0..4).map(|_| s.release_execution(&id, aid, stopped))).await;
    assert_eq!(results.iter().filter(|r| *r.as_ref().unwrap()).count(), 1, "released once");
    // A newer admission survives a stale release.
    let g = s.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;
    let bound = s.get(&id).await.unwrap().assignment.unwrap();
    let admission = Admission {
        pipeline_id: id.clone(),
        assignment_id: bound.assignment_id,
        worker_id: "worker-a".into(),
        incarnation: "worker-a-inc".into(),
        generation: g,
        reported_limit: 4,
    };
    assert_eq!(s.admit(&admission).await.unwrap(), AdmitOutcome::Reserved);
    assert!(!s.release_execution(&id, aid, stopped).await.unwrap());
    assert!(s.get(&id).await.unwrap().execution_reservation.is_some());
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c06_lowered_budgets_keep_reservations_and_block_new_ones() {
    let db = TestDb::new().await;
    let s = &db.store;
    s.sync_budgets(&budgets(4, &[("worker-a", 4)])).await.unwrap();
    let generations = running_queue(s, 3, 2, &["worker-a"]).await;
    for (i, g) in generations.iter().enumerate().take(2) {
        let placed = s.place(&placement(&format!("p{i}"), *g, "worker-a")).await.unwrap();
        assert!(matches!(placed, PlaceOutcome::Placed(_)));
    }
    s.sync_budgets(&budgets(2, &[("worker-a", 1)])).await.unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM source_reservations").await, 2, "not evicted");
    let blocked = s.place(&placement("p2", generations[2], "worker-a")).await.unwrap();
    assert!(matches!(blocked, PlaceOutcome::Rejected(AllocationRejection::NoSourceQuota { .. })));
    // An existing binding still re-admits with its own source quota, but the
    // worker limit is now below its reservations.
    let id = PipelineId::new("p0").unwrap();
    s.set_desired(&id, DesiredState::Stopped).await.unwrap();
    let current = s.get(&id).await.unwrap();
    let (stopped, aid) = (current.generation, current.assignment.unwrap().assignment_id);
    assert!(s.release_execution(&id, &aid, stopped).await.unwrap());
    let g = s.set_desired(&id, DesiredState::Running).await.unwrap().record.generation;
    let bound = s.get(&id).await.unwrap().assignment.unwrap();
    let admission = Admission {
        pipeline_id: id.clone(),
        assignment_id: bound.assignment_id,
        worker_id: "worker-a".into(),
        incarnation: "worker-a-inc".into(),
        generation: g,
        reported_limit: 4,
    };
    assert!(matches!(
        s.admit(&admission).await.unwrap(),
        AdmitOutcome::Rejected(AllocationRejection::NoWorkerCapacity { reserved: 1, limit: 1 })
    ));
    s.sync_budgets(&budgets(2, &[("worker-a", 2)])).await.unwrap();
    assert_eq!(s.admit(&admission).await.unwrap(), AdmitOutcome::Reserved);
    db.drop_db().await;
}

/// A database at M3 (migrations 1 and 2) with rows in every interesting state.
async fn m3_database() -> (TestDb, PgConnection) {
    static N: AtomicU32 = AtomicU32::new(0);
    let name = format!("ro_store_m3_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst));
    admin().await.execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"))).await.unwrap();
    let url = format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/{name}", port());
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let dir = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations"));
    let mut m3 = sqlx::migrate::Migrator::new(dir).await.unwrap();
    m3.migrations =
        m3.migrations.iter().filter(|m| m.version <= 2).cloned().collect::<Vec<_>>().into();
    m3.run(&mut conn).await.unwrap();
    for id in ["running", "ambiguous", "stopped", "unbound", "orphan"] {
        sqlx_insert(&mut conn, &definition(id)).await;
    }
    conn.execute(
        "INSERT INTO workers (id, authorized_incarnation) VALUES ('worker-a', 'inc-a'); \
         UPDATE pipelines SET desired_state = 'running', generation = 2 \
           WHERE id IN ('running', 'unbound', 'orphan'); \
         UPDATE pipelines SET desired_state = 'stopped', generation = 3 WHERE id = 'ambiguous'; \
         UPDATE pipelines SET worker_id = 'worker-a', assignment_id = 'asg-' || id, \
           assigned_at = now() WHERE id IN ('running', 'ambiguous', 'stopped'); \
         UPDATE pipelines SET worker_id = 'worker-gone', assignment_id = 'asg-orphan', \
           assigned_at = now() WHERE id = 'orphan'; \
         INSERT INTO dispatches (pipeline_id, worker_id, incarnation, generation, intent, command_id) \
           VALUES ('running', 'worker-a', 'inc-a', 2, 'running', 'asg-running/inc-a/2/running'), \
                  ('ambiguous', 'worker-a', 'inc-a', 2, 'running', 'asg-ambiguous/inc-a/2/running');",
    )
    .await
    .unwrap();
    (TestDb { name: name.clone(), store: TestDb::connect(&name) }, conn)
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c24_populated_m3_catalog_migrates_conservatively() {
    let (db, conn) = m3_database().await;
    conn.close().await.unwrap();
    let s = &db.store;
    s.migrate().await.unwrap();
    let records = s.list().await.unwrap();
    let get = |id: &str| records.iter().find(|r| r.id().as_str() == id).cloned().unwrap();
    let running = get("running");
    assert_eq!(running.definition, definition("running"), "ETL identity unchanged");
    assert_eq!((running.desired, running.generation), (DesiredState::Running, 2));
    let binding = running.assignment.as_ref().unwrap();
    assert_eq!(
        (binding.assignment_id.as_str(), binding.origin),
        ("asg-running", AssignmentOrigin::Manual)
    );
    assert_eq!(running.dispatch.as_ref().unwrap().command_id, "asg-running/inc-a/2/running");
    assert_eq!(running.execution_reservation.as_ref().unwrap().origin, "migrated");
    assert!(running.queue.is_some());
    // A start may have escaped before the stop: the unit stays held.
    let ambiguous = get("ambiguous");
    assert_eq!(ambiguous.execution_reservation.as_ref().unwrap().incarnation, "inc-a");
    let stopped = get("stopped");
    assert!(stopped.execution_reservation.is_none(), "never dispatched, nothing to hold");
    let unbound = get("unbound");
    assert!(unbound.assignment.is_none() && unbound.execution_reservation.is_none());
    for record in [&running, &ambiguous, &stopped, &unbound] {
        assert!(record.resources.is_none() && record.source_reservation.is_none());
    }
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m4_c25_undeclared_or_unknown_scopes_fail_closed() {
    let (db, conn) = m3_database().await;
    conn.close().await.unwrap();
    let s = &db.store;
    s.migrate().await.unwrap();
    s.sync_budgets(&budgets(2, &[("worker-a", 4)])).await.unwrap();
    let id = PipelineId::new("running").unwrap();
    let admission = Admission {
        pipeline_id: id.clone(),
        assignment_id: "asg-running".into(),
        worker_id: "worker-a".into(),
        incarnation: "inc-a".into(),
        generation: 2,
        reported_limit: 4,
    };
    assert!(matches!(
        s.admit(&admission).await.unwrap(),
        AdmitOutcome::Rejected(AllocationRejection::NotConfigured { .. })
    ));
    // Existing commitments are recorded even beyond the budget.
    s.declare_resources(&id, &resources(2)).await.unwrap();
    let ambiguous = PipelineId::new("ambiguous").unwrap();
    s.declare_resources(&ambiguous, &resources(2)).await.unwrap();
    let reserved =
        count(&db, "SELECT COALESCE(sum(slot_demand), 0)::bigint FROM source_reservations");
    assert_eq!(reserved.await, 4, "over a budget of 2: visible, not refused");
    assert!(matches!(
        s.declare_resources(&id, &resources(3)).await,
        Err(StoreError::ResourcesRejected(_))
    ));
    assert!(!s.declare_resources(&id, &resources(2)).await.unwrap().changed, "replay");
    assert_eq!(s.admit(&admission).await.unwrap(), AdmitOutcome::AlreadyReserved);
    // Undeclared stopped pipelines cannot be bound; unknown sources are refused.
    let unbound = PipelineId::new("unbound").unwrap();
    s.set_desired(&unbound, DesiredState::Stopped).await.unwrap();
    assert_eq!(
        s.assign(&unbound, "worker-a", "t").await,
        Err(StoreError::AssignRejected(AssignRejection::MissingResources))
    );
    let mut north = resources(1);
    north.source_cluster_id = "pg-north".into();
    s.declare_resources(&unbound, &north).await.unwrap();
    assert!(matches!(
        s.assign(&unbound, "worker-a", "t").await,
        Err(StoreError::AssignRejected(AssignRejection::Allocation(
            AllocationRejection::NotConfigured { .. }
        )))
    ));
    db.drop_db().await;
}

// ---- Milestone 5: handover workflow ----

/// `n` pipelines placed and running on worker-a; worker-b authorized.
async fn placed(s: &PgStore, n: usize, b_limit: u32) -> Vec<PipelineId> {
    s.sync_budgets(&budgets(100, &[("worker-a", 10), ("worker-b", b_limit)])).await.unwrap();
    let generations = running_queue(s, n, 1, &["worker-a", "worker-b"]).await;
    let mut ids = Vec::new();
    for (i, g) in generations.iter().enumerate() {
        let outcome = s.place(&placement(&format!("p{i}"), *g, "worker-a")).await.unwrap();
        assert!(matches!(outcome, PlaceOutcome::Placed(_)));
        ids.push(PipelineId::new(format!("p{i}")).unwrap());
    }
    ids
}

fn handover_request(id: &PipelineId, key: &str) -> HandoverRequest {
    HandoverRequest {
        handover_id: format!("h-{key}"),
        pipeline_id: id.clone(),
        request_id: key.into(),
        request: serde_json::json!({ "key": key }),
        mode: HandoverMode::Planned,
        reason: "test".into(),
        expected_assignment_id: format!("{id}-worker-a"),
        expected_assignment_generation: 1,
        target: None,
    }
}

fn hold_on_b(handover_id: &str, revision: u64) -> TargetReservation {
    TargetReservation {
        handover_id: handover_id.into(),
        revision,
        worker_id: "worker-b".into(),
        incarnation: "worker-b-inc".into(),
        reported_limit: 100,
    }
}

/// Requests, reserves on worker-b, retires and accepts evidence.
async fn origin_safe(s: &PgStore, id: &PipelineId, key: &str) -> HandoverRecord {
    let (h, _) = s.request_handover(&handover_request(id, key)).await.unwrap();
    let h = s.reserve_target(&hold_on_b(&h.id, h.revision)).await.unwrap();
    let retire = Advance::BeginRetirement { command_id: format!("retire/{}", h.id) };
    let h = s.advance_handover(&h.id, Some(h.revision), &retire).await.unwrap();
    let evidence = Advance::AcceptEvidence { evidence: serde_json::json!({ "class": "test" }) };
    s.advance_handover(&h.id, Some(h.revision), &evidence).await.unwrap()
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c01_populated_m4_catalog_migrates_with_first_generations() {
    let (db, mut conn) = m3_database().await;
    let dir = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations"));
    let mut m4 = sqlx::migrate::Migrator::new(dir).await.unwrap();
    m4.migrations =
        m4.migrations.iter().filter(|m| m.version <= 3).cloned().collect::<Vec<_>>().into();
    m4.run(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let s = &db.store;
    s.migrate().await.unwrap();
    let records = s.list().await.unwrap();
    for r in &records {
        match &r.assignment {
            Some(a) => assert_eq!(a.generation, 1, "{}", r.id()),
            None => assert_eq!(r.id().as_str(), "unbound"),
        }
        assert!(r.handover.is_none() && r.dispatch_frozen_by.is_none());
    }
    let running = records.iter().find(|r| r.id().as_str() == "running").unwrap();
    assert_eq!(running.dispatch.as_ref().unwrap().command_id, "asg-running/inc-a/2/running");
    assert_eq!(running.execution_reservation.as_ref().unwrap().origin, "migrated");
    assert!(s.handovers(false, 10).await.unwrap().is_empty());
    assert!(!s.workers().await.unwrap()[0].maintenance);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c02_concurrent_requests_leave_one_active_handover() {
    let db = TestDb::new().await;
    let s = &db.store;
    let id = placed(s, 1, 4).await.remove(0);
    let results = join_all((0..8).map(|i| {
        let s = s.clone();
        let r = handover_request(&id, &format!("k{i}"));
        async move { s.request_handover(&r).await }
    }))
    .await;
    assert_eq!(results.iter().filter(|r| r.as_ref().is_ok_and(|(_, new)| *new)).count(), 1);
    for r in results.iter().filter(|r| r.is_err()) {
        assert!(matches!(r, Err(StoreError::HandoverRejected(_))), "{r:?}");
    }
    assert_eq!(count(&db, "SELECT count(*) FROM handovers").await, 1);
    // Replay of the winner's request.
    let winner = results.into_iter().find_map(Result::ok).unwrap().0;
    let replay = HandoverRequest {
        request: winner.request.clone(),
        ..handover_request(&id, &winner.request_id)
    };
    let (again, new) = s.request_handover(&replay).await.unwrap();
    assert!(!new);
    assert_eq!(again.id, winner.id);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c05_holds_compete_for_the_last_unit_and_count_as_executions() {
    let db = TestDb::new().await;
    let s = &db.store;
    let ids = placed(s, 3, 1).await;
    let mut handovers = Vec::new();
    for (i, id) in ids.iter().take(2).enumerate() {
        handovers
            .push(s.request_handover(&handover_request(id, &format!("k{i}"))).await.unwrap().0);
    }
    let results = join_all(handovers.iter().map(|h| {
        let s = s.clone();
        let t = hold_on_b(&h.id, h.revision);
        async move { s.reserve_target(&t).await }
    }))
    .await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM target_holds").await, 1);
    // A new placement on worker-b sees the hold.
    s.create(definition("fresh"), Some(resources(1))).await.unwrap();
    let fresh = PipelineId::new("fresh").unwrap();
    let g = s.set_desired(&fresh, DesiredState::Running).await.unwrap().record.generation;
    assert!(matches!(
        s.place(&placement("fresh", g, "worker-b")).await.unwrap(),
        PlaceOutcome::Rejected(AllocationRejection::NoWorkerCapacity { .. })
    ));
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c07_cancel_and_retirement_dispatch_serialize() {
    let db = TestDb::new().await;
    let s = &db.store;
    let ids = placed(s, 6, 10).await;
    for (i, id) in ids.iter().enumerate() {
        let (h, _) = s.request_handover(&handover_request(id, &format!("k{i}"))).await.unwrap();
        let h = s.reserve_target(&hold_on_b(&h.id, h.revision)).await.unwrap();
        let retire = Advance::BeginRetirement { command_id: format!("retire/{i}") };
        let (cancel, retire) = tokio::join!(
            s.advance_handover(&h.id, None, &Advance::Cancel),
            s.advance_handover(&h.id, Some(h.revision), &retire)
        );
        assert!(cancel.is_ok() != retire.is_ok(), "exactly one wins");
        let r = s.get(id).await.unwrap();
        let after = s.handover(&h.id).await.unwrap();
        if retire.is_ok() {
            assert_eq!(after.phase, HandoverPhase::RetiringOrigin);
            assert_eq!(r.dispatch_frozen_by.as_deref(), Some(h.id.as_str()));
            assert!(s.advance_handover(&h.id, None, &Advance::Cancel).await.is_err());
        } else {
            assert_eq!(after.phase, HandoverPhase::Cancelled);
            assert!(r.dispatch_frozen_by.is_none() && after.hold.is_none());
        }
    }
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c14_cutover_transfers_authority_and_accounting_atomically() {
    let db = TestDb::new().await;
    let s = &db.store;
    let id = placed(s, 1, 4).await.remove(0);
    let g = s.get(&id).await.unwrap().generation;
    let dispatch = Dispatch {
        worker_id: "worker-a".into(),
        incarnation: "worker-a-inc".into(),
        generation: g,
        intent: DesiredState::Running,
        command_id: "c1".into(),
        dispatched_at: chrono::Utc::now(),
    };
    assert!(s.record_dispatch(&id, "p0-worker-a", &dispatch).await.unwrap());
    let h = origin_safe(s, &id, "move").await;
    // Frozen: no dispatch, admission or release for the origin assignment.
    assert!(!s.record_dispatch(&id, "p0-worker-a", &dispatch).await.unwrap());
    let admission = Admission {
        pipeline_id: id.clone(),
        assignment_id: "p0-worker-a".into(),
        worker_id: "worker-a".into(),
        incarnation: "worker-a-inc".into(),
        generation: g,
        reported_limit: 10,
    };
    assert!(matches!(s.admit(&admission).await.unwrap(), AdmitOutcome::Rejected(_)));
    // A stale target incarnation cannot cut over.
    let mut cutover = Cutover {
        handover_id: h.id.clone(),
        revision: h.revision,
        new_assignment_id: "p0-worker-b".into(),
        target_incarnation: "other".into(),
    };
    assert!(s.cutover(&cutover).await.is_err());
    cutover.target_incarnation = "worker-b-inc".into();
    let done = s.cutover(&cutover).await.unwrap();
    assert_eq!(done.phase, HandoverPhase::CutoverCommitted);
    assert!(s.cutover(&cutover).await.is_err(), "no second cutover");
    let r = s.get(&id).await.unwrap();
    let a = r.assignment.as_ref().unwrap();
    assert_eq!(
        (a.worker_id.as_str(), a.generation, a.origin),
        ("worker-b", 2, AssignmentOrigin::Handover)
    );
    assert!(r.dispatch.is_none() && r.dispatch_frozen_by.is_none() && r.handover.is_some());
    let e = r.execution_reservation.as_ref().unwrap();
    assert_eq!((e.worker_id.as_str(), e.origin.as_str()), ("worker-b", "handover"));
    assert_eq!(count(&db, "SELECT count(*) FROM target_holds").await, 0);
    assert_eq!(count(&db, "SELECT count(*) FROM execution_reservations").await, 1);
    assert_eq!(count(&db, "SELECT count(*) FROM source_reservations").await, 1);
    let history = s.assignment_history(&id).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!((history[0].assignment_id.as_str(), history[0].generation), ("p0-worker-a", 1));
    // Old outcomes cannot touch the new assignment.
    assert!(!s.record_failure(&id, "p0-worker-a", &marker(g, "old")).await.unwrap());
    // The database itself refuses any other kind of reassignment.
    let url = format!("postgres://postgres:{ADMIN_PASSWORD}@localhost:{}/{}", port(), db.name);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    for sql in [
        "UPDATE pipelines SET worker_id = 'worker-a' WHERE id = 'p0'",
        "UPDATE pipelines SET assignment_id = 'p0-worker-a', assignment_generation = 3 WHERE id = 'p0'",
        "UPDATE pipelines SET assignment_id = 'fresh', assignment_generation = 4 WHERE id = 'p0'",
    ] {
        assert!(conn.execute(sql).await.is_err(), "{sql}");
    }
    let done = s.advance_handover(&h.id, None, &Advance::Complete).await.unwrap();
    assert_eq!(done.phase, HandoverPhase::Completed);
    assert!(s.get(&id).await.unwrap().handover.is_none());
    assert_eq!(s.handover_events(&h.id).await.unwrap().len(), 6);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c20_stopped_cutover_releases_the_hold_without_a_runnable_unit() {
    let db = TestDb::new().await;
    let s = &db.store;
    let id = placed(s, 1, 4).await.remove(0);
    let h = origin_safe(s, &id, "move").await;
    s.set_desired(&id, DesiredState::Stopped).await.unwrap();
    let cutover = Cutover {
        handover_id: h.id.clone(),
        revision: h.revision,
        new_assignment_id: "p0-worker-b".into(),
        target_incarnation: "worker-b-inc".into(),
    };
    s.cutover(&cutover).await.unwrap();
    let r = s.get(&id).await.unwrap();
    assert!(r.execution_reservation.is_none());
    assert_eq!(count(&db, "SELECT count(*) FROM target_holds").await, 0);
    assert_eq!(count(&db, "SELECT count(*) FROM source_reservations").await, 1);
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m5_c22_recovery_moves_holds_and_maintenance_blocks_new_units() {
    let db = TestDb::new().await;
    let s = &db.store;
    let ids = placed(s, 2, 4).await;
    let (h, _) = s.request_handover(&handover_request(&ids[0], "k0")).await.unwrap();
    s.reserve_target(&hold_on_b(&h.id, h.revision)).await.unwrap();
    let recovery = Recovery {
        worker_id: "worker-b".into(),
        expected_incarnation: "worker-b-inc".into(),
        replacement_incarnation: "worker-b-inc2".into(),
        reason: "restarted".into(),
    };
    s.recover_worker(&recovery).await.unwrap();
    let h = s.handover(&h.id).await.unwrap();
    assert_eq!(h.hold.as_ref().unwrap().incarnation, "worker-b-inc2");
    let (w, changed) = s.set_maintenance("worker-b", true, "drain").await.unwrap();
    assert!(w.maintenance && changed);
    assert!(!s.set_maintenance("worker-b", true, "drain").await.unwrap().1);
    let (h2, _) = s.request_handover(&handover_request(&ids[1], "k1")).await.unwrap();
    let mut t = hold_on_b(&h2.id, h2.revision);
    t.incarnation = "worker-b-inc2".into();
    assert!(matches!(
        s.reserve_target(&t).await,
        Err(StoreError::HandoverRejected(HandoverRejection::Allocation(
            AllocationRejection::Maintenance
        )))
    ));
    assert!(s.set_maintenance("worker-b", false, "").await.unwrap().1);
    s.reserve_target(&t).await.unwrap();
    db.drop_db().await;
}
