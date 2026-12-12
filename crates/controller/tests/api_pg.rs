//! API and recovery tests against a real orchestration database, with the fake
//! replication runtime (DB-07..DB-10).
//!
//! Run: docker compose up -d --wait orchestration-db
//!      cargo test -p ro-controller --test api_pg -- --ignored

mod support;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use ro_common::{LifecycleState, PipelineId};
use ro_controller::{AppConfig, ControlPlane, Controller, LocalRuntime, PlaneOptions, Profiles};
use ro_replication::fake::{FakeRuns, FakeRuntime};
use ro_store::{Catalog, PgStore};
use ro_worker::PipelineManager;
use serde_json::json;
use support::{Client, OrchDb, StoreProxy, env};

type FakeCtl = Controller<PgStore, LocalRuntime<FakeRuntime>>;

struct FakeApp {
    manager: PipelineManager<FakeRuntime>,
    fake: FakeRuntime,
    runs: FakeRuns,
    runtime: LocalRuntime<FakeRuntime>,
    store: PgStore,
    config: AppConfig,
}

impl FakeApp {
    fn new(config: AppConfig, store: PgStore) -> Self {
        let (fake, runs) = FakeRuntime::new();
        let manager =
            PipelineManager::new(fake.clone(), config.worker.clone(), Vec::new()).unwrap();
        let runtime = LocalRuntime::new(manager.clone(), ro_controller::new_incarnation());
        Self { manager, fake, runs, runtime, store, config }
    }

    async fn plane(
        &self,
        reconcile: bool,
    ) -> (ControlPlane<PgStore, LocalRuntime<FakeRuntime>>, Client) {
        let controller: Arc<FakeCtl> = Arc::new(Controller::new(
            self.store.clone(),
            self.runtime.clone(),
            Arc::new(Profiles::from_config(&self.config)),
        ));
        let plane = ControlPlane::start(
            controller,
            self.config.controller.clone(),
            PlaneOptions { listen: Some(SocketAddr::from(([127, 0, 0, 1], 0))), reconcile },
        )
        .await
        .unwrap();
        let client = Client::new(format!("http://{}", plane.local_addr().unwrap()));
        (plane, client)
    }
}

fn body(id: &str) -> serde_json::Value {
    json!({
        "id": id,
        "etl_identity": format!("ro_{}", id.replace('-', "_")),
        "source_profile": "source-it",
        "publication": format!("{}_pub", id.replace('-', "_")),
        "destination_profile": "clickhouse-it",
        "destination_namespace": format!("d_{}", id.replace('-', "_")),
        "state_profile": "etl-state-it",
    })
}

async fn setup(name: &str) -> (OrchDb, AppConfig, PgStore) {
    let suffix = format!("{name}_{}", std::process::id());
    let db = OrchDb::new(&suffix).await;
    let config = support::config(&db.name, env().orch_port, 2);
    let store = db.store(env().orch_port).await;
    (db, config, store)
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db07_committed_intent_is_discovered_without_notification() {
    let (db, config, store) = setup("db07").await;
    let mut app = FakeApp::new(config, store);
    // API only: the reconciler that would be woken does not exist.
    let (plane, client) = app.plane(false).await;
    assert_eq!(client.post("/v1/pipelines", Some(body("orders"))).await.0, 201);
    assert_eq!(client.post("/v1/pipelines/orders/start", None).await.0, 202);
    plane.stop().await;
    assert_eq!(app.fake.started(), 0);

    // A fresh control plane finds the durable intent by scanning the catalog.
    let (plane, _) = app.plane(true).await;
    let run = tokio::time::timeout(Duration::from_secs(5), app.runs.next()).await.unwrap();
    assert_eq!(run.pipeline_id.as_str(), "orders");
    app.manager
        .wait_for(&run.pipeline_id, Duration::from_secs(5), |s| s.state == LifecycleState::Running)
        .await
        .unwrap();
    plane.stop().await;
    app.manager.shutdown().await;
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db08_unavailable_store_never_acknowledges_or_acts() {
    let (db, config, store) = setup("db08").await;
    store
        .create(
            serde_json::from_value::<ro_controller::CreatePipeline>(body("orders"))
                .map(|r| Profiles::from_config(&config).define(r).unwrap())
                .unwrap(),
        )
        .await
        .unwrap();

    let target = SocketAddr::from(([127, 0, 0, 1], env().orch_port));
    let proxy = StoreProxy::start(target).await;
    proxy.disable();
    let broken = PgStore::connect_lazy(
        &db.settings(proxy.port),
        Some(&ro_common::Secret::new(env().admin_password)),
    );
    let app = FakeApp::new(config, broken);
    let (plane, client) = app.plane(true).await;
    for path in ["/v1/pipelines/orders/start", "/v1/pipelines/orders/stop"] {
        let (status, body) = client.post(path, None).await;
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (503, Some("store_unavailable")),
            "{body}"
        );
    }
    let (status, body) = client.post("/v1/pipelines", Some(body("other"))).await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(client.get("/v1/pipelines").await.0, 503);
    assert_eq!(client.get("/readyz").await.0, 503);
    assert_eq!(client.get("/healthz").await.0, 200);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(app.fake.started(), 0);

    // After recovery the committed state is what counts: nothing was changed.
    proxy.enable();
    assert!(client.wait_ready(Duration::from_secs(10)).await);
    let (status, view) = client.get("/v1/pipelines/orders").await;
    assert_eq!(status, 200);
    assert_eq!(
        (view["desired_state"].as_str(), view["generation"].as_u64()),
        (Some("stopped"), Some(1))
    );
    assert_eq!(client.get("/v1/pipelines/other").await.0, 404);
    plane.stop().await;
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db09_api_error_and_status_contracts() {
    let (db, config, store) = setup("db09").await;
    let app = FakeApp::new(config, store);
    let (plane, client) = app.plane(true).await;

    let (status, created) = client.post("/v1/pipelines", Some(body("orders"))).await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(
        (created["desired_state"].as_str(), created["generation"].as_u64()),
        (Some("stopped"), Some(1))
    );
    assert_eq!(client.post("/v1/pipelines", Some(body("orders"))).await.0, 200, "identical replay");

    let mut changed = body("orders");
    changed["publication"] = json!("other_pub");
    let (status, err) = client.post("/v1/pipelines", Some(changed)).await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("pipeline_exists")));

    let mut clash = body("orders2");
    clash["destination_namespace"] = json!("d_orders");
    let (status, err) = client.post("/v1/pipelines", Some(clash)).await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("identity_conflict")));

    let mut invalid = body("bad");
    invalid["etl_identity"] = json!("users-01");
    invalid["source_profile"] = json!("nope");
    let (status, err) = client.post("/v1/pipelines", Some(invalid)).await;
    assert_eq!((status, err["error"]["code"].as_str()), (422, Some("invalid_definition")));
    assert_eq!(err["error"]["issues"].as_array().unwrap().len(), 2, "{err}");

    let mut smuggled = body("leak");
    smuggled["password"] = json!("hunter2-secret");
    let (status, err) = client.post("/v1/pipelines", Some(smuggled)).await;
    assert_eq!(status, 422, "{err}");
    let mut wrong_type = body("leak");
    wrong_type["publication"] = json!(["hunter2-secret"]);
    let (_, err2) = client.post("/v1/pipelines", Some(wrong_type)).await;
    let mut misplaced = body("leak");
    misplaced["etl_identity"] = json!(42);
    misplaced["id"] = json!({"x": "hunter2-secret"});
    let (_, err3) = client.post("/v1/pipelines", Some(misplaced)).await;
    for e in [&err, &err2, &err3] {
        assert!(!e.to_string().contains("hunter2"), "{e}");
    }

    assert_eq!(client.get("/v1/pipelines/missing").await.0, 404);
    assert_eq!(client.get("/v1/pipelines/Not%20Valid").await.0, 404);
    assert_eq!(client.post("/v1/pipelines/missing/start", None).await.0, 404);

    let (status, intent) = client.post("/v1/pipelines/orders/start", None).await;
    assert_eq!(
        (status, intent["generation"].as_u64(), intent["changed"].as_bool()),
        (202, Some(2), Some(true))
    );
    let (status, intent) = client.post("/v1/pipelines/orders/start", None).await;
    assert_eq!(
        (status, intent["generation"].as_u64(), intent["changed"].as_bool()),
        (200, Some(2), Some(false))
    );

    let (status, err) =
        client.post("/v1/pipelines/orders/retry", Some(json!({"expected_generation": 2}))).await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("retry_rejected")));
    assert_eq!(client.post("/v1/pipelines/orders/retry", None).await.0 / 100, 4);

    let (status, list) = client.get("/v1/pipelines").await;
    assert_eq!(status, 200);
    let ids: Vec<_> =
        list["pipelines"].as_array().unwrap().iter().map(|p| p["id"].clone()).collect();
    assert_eq!(ids, [json!("orders")]);
    let text = list.to_string();
    assert!(!text.contains("localhost") && !text.contains("RO_"), "{text}");
    plane.stop().await;
    app.manager.shutdown().await;
    db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db10_restart_restores_catalog_intent_and_failure() {
    let (db, config, store) = setup("db10").await;
    let mut first = FakeApp::new(config.clone(), store.clone());
    let (plane, client) = first.plane(true).await;
    for id in ["blocked", "stopped", "running"] {
        assert_eq!(client.post("/v1/pipelines", Some(body(id))).await.0, 201);
    }
    client.post("/v1/pipelines/blocked/start", None).await;
    client.post("/v1/pipelines/running/start", None).await;
    let mut failed = None;
    for _ in 0..2 {
        let run = tokio::time::timeout(Duration::from_secs(5), first.runs.next()).await.unwrap();
        if run.pipeline_id.as_str() == "blocked" {
            failed = Some(run);
        }
    }
    let failed = failed.unwrap();
    failed.fail("injected terminal failure");
    let blocked_id = PipelineId::new("blocked").unwrap();
    assert!(
        support::wait_until(Duration::from_secs(5), || async {
            store.get(&blocked_id).await.unwrap().is_blocked()
        })
        .await
    );
    plane.stop().await;
    assert!(first.manager.shutdown().await.is_clean());

    // A new process: empty runtime, same catalog.
    let mut second = FakeApp::new(config, store.clone());
    let (plane, client) = second.plane(true).await;
    let run = tokio::time::timeout(Duration::from_secs(5), second.runs.next()).await.unwrap();
    assert_eq!(run.pipeline_id.as_str(), "running");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(second.fake.started(), 1, "only the running pipeline resumes");

    let blocked = client.get("/v1/pipelines/blocked").await.1;
    assert_eq!(
        (
            blocked["desired_state"].as_str(),
            blocked["condition"].as_str(),
            blocked["reason"].as_str()
        ),
        (Some("running"), Some("blocked"), Some("terminal_failure"))
    );
    assert_eq!(blocked["failure"]["generation"], blocked["generation"]);
    assert_eq!(blocked["failure"]["blocking"], json!(true));
    let stopped = client.get("/v1/pipelines/stopped").await.1;
    assert_eq!(
        (stopped["desired_state"].as_str(), stopped["condition"].as_str()),
        (Some("stopped"), Some("converged"))
    );
    plane.stop().await;
    second.manager.shutdown().await;
    db.drop_db().await;
}
