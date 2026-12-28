//! API tests against a real orchestration database, with in-process workers
//! over the fake replication runtime.
//!
//! Run: docker compose up -d --wait orchestration-db
//!      cargo test -p ro-controller --test api_pg -- --ignored

mod fleet;
mod support;

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use fleet::{Process, Remote, controller_with, roster};
use ro_controller::{ControlPlane, PlaneOptions};
use ro_store::{Catalog, PgStore};
use serde_json::json;
use support::{Client, OrchDb, StoreProxy, env};

fn body(id: &str) -> serde_json::Value {
    json!({
        "id": id,
        "etl_identity": format!("ro_{}", id.replace('-', "_")),
        "source_profile": "source-local",
        "publication": format!("{}_pub", id.replace('-', "_")),
        "destination_profile": "clickhouse-local",
        "destination_namespace": format!("d_{}", id.replace('-', "_")),
        "state_profile": "etl-state-local",
        "slot_demand": 1,
    })
}

struct App {
    db: OrchDb,
    store: PgStore,
    remotes: BTreeMap<String, Remote>,
}

impl App {
    async fn new(name: &str) -> Self {
        let db = OrchDb::new(&format!("{name}_{}", std::process::id())).await;
        let store = db.store(env().orch_port).await;
        let remotes = ["worker-a", "worker-b"]
            .into_iter()
            .map(|id| (id.to_owned(), Remote::new(Process::start(id, 2))))
            .collect();
        Self { db, store, remotes }
    }

    async fn plane_with<S: Catalog>(
        &self,
        store: S,
        reconcile: bool,
    ) -> (ControlPlane<S, Remote>, Client) {
        let roster = roster(&["worker-a", "worker-b"]);
        let controller = controller_with(store, &roster, &self.remotes);
        // As at startup: budgets are in the store before the API serves.
        let _ = controller.store.sync_budgets(&controller.placement.budgets).await;
        let plane = ControlPlane::start(
            controller,
            PlaneOptions { listen: Some(SocketAddr::from(([127, 0, 0, 1], 0))), reconcile },
        )
        .await
        .unwrap();
        let client = Client::new(format!("http://{}", plane.local_addr().unwrap()));
        (plane, client)
    }

    async fn plane(&self, reconcile: bool) -> (ControlPlane<PgStore, Remote>, Client) {
        self.plane_with(self.store.clone(), reconcile).await
    }

    fn started(&self, worker: &str) -> usize {
        self.remotes[worker].process().lock().unwrap().fake.started()
    }

    async fn wait_started(&self, worker: &str, n: usize) {
        assert!(
            support::wait_until(Duration::from_secs(5), || async { self.started(worker) >= n })
                .await,
            "{worker} did not start {n} run(s)"
        );
    }
}

async fn define(client: &Client, id: &str, worker: &str) {
    assert_eq!(client.post("/v1/pipelines", Some(body(id))).await.0, 201);
    let (status, view) =
        client.put(&format!("/v1/pipelines/{id}/assignment"), json!({ "worker_id": worker })).await;
    assert_eq!(status, 200, "{view}");
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db08_committed_intent_is_discovered_without_notification() {
    let app = App::new("db08").await;
    // API only: no reconciler exists to be woken.
    let (plane, client) = app.plane(false).await;
    define(&client, "orders", "worker-a").await;
    assert_eq!(client.post("/v1/pipelines/orders/start", None).await.0, 202);
    plane.stop().await;
    assert_eq!(app.started("worker-a"), 0);

    // A fresh control plane finds the durable intent by scanning the catalog.
    let (plane, client) = app.plane(true).await;
    app.wait_started("worker-a", 1).await;
    let view = client
        .wait_for(&pipe("orders"), Duration::from_secs(10), "running", |v| {
            v["observed_state"] == "running"
        })
        .await;
    assert_eq!(view["assignment"]["worker_id"], "worker-a");
    assert_eq!(view["dispatch"]["intent"], "running");
    assert_eq!(app.started("worker-b"), 0);
    plane.stop().await;
    app.db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db09_unavailable_store_never_acknowledges_or_dispatches() {
    let app = App::new("db09").await;
    let (plane, client) = app.plane(false).await;
    define(&client, "orders", "worker-a").await;
    plane.stop().await;

    let target = SocketAddr::from(([127, 0, 0, 1], env().orch_port));
    let proxy = StoreProxy::start(target).await;
    proxy.disable();
    let broken = PgStore::connect_lazy(
        &app.db.settings(proxy.port),
        Some(&ro_common::Secret::new(env().admin_password)),
    );
    let (plane, client) = app.plane_with(broken, true).await;
    for path in ["/v1/pipelines/orders/start", "/v1/pipelines/orders/stop"] {
        let (status, body) = client.post(path, None).await;
        assert_eq!((status, body["error"]["code"].as_str()), (503, Some("store_unavailable")));
    }
    let (status, _) =
        client.put("/v1/pipelines/orders/assignment", json!({"worker_id": "worker-b"})).await;
    assert_eq!(status, 503);
    assert_eq!(client.post("/v1/pipelines", Some(body("other"))).await.0, 503);
    assert_eq!(client.get("/readyz").await.0, 503);
    assert_eq!(client.get("/healthz").await.0, 200);
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(app.started("worker-a"), 0);
    assert_eq!(app.remotes["worker-a"].applies(), 0, "nothing dispatched without the store");

    proxy.enable();
    assert!(client.wait_ready(Duration::from_secs(10)).await);
    let view = client.pipeline(&pipe("orders")).await;
    assert_eq!(
        (view["desired_state"].as_str(), view["generation"].as_u64()),
        (Some("stopped"), Some(1))
    );
    plane.stop().await;
    app.db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db10_api_error_and_status_contracts() {
    let app = App::new("db10").await;
    let (plane, client) = app.plane(true).await;

    let (status, created) = client.post("/v1/pipelines", Some(body("orders"))).await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(
        (created["desired_state"].as_str(), created["assignment"].is_null()),
        (Some("stopped"), true)
    );
    assert_eq!(client.post("/v1/pipelines", Some(body("orders"))).await.0, 200, "identical replay");
    let mut changed = body("orders");
    changed["publication"] = json!("other_pub");
    let (status, err) = client.post("/v1/pipelines", Some(changed)).await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("pipeline_exists")));
    let mut smuggled = body("leak");
    smuggled["password"] = json!("hunter2-secret");
    let (status, err) = client.post("/v1/pipelines", Some(smuggled)).await;
    assert_eq!(status, 422, "{err}");
    assert!(!err.to_string().contains("hunter2"));

    // Assignment.
    let assign = |worker: &str| {
        client.put("/v1/pipelines/orders/assignment", json!({ "worker_id": worker }))
    };
    let (status, err) = assign("worker-z").await;
    assert_eq!((status, err["error"]["code"].as_str()), (404, Some("worker_not_found")));
    let (status, first) = assign("worker-a").await;
    assert_eq!((status, first["changed"].as_bool()), (200, Some(true)));
    let (status, replay) = assign("worker-a").await;
    assert_eq!((status, replay["changed"].as_bool()), (200, Some(false)));
    assert_eq!(first["assignment_id"], replay["assignment_id"]);
    let (status, err) = assign("worker-b").await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("assignment_rejected")));
    let (status, _) = client
        .put("/v1/pipelines/orders/assignment", json!({"worker_id": "worker-a", "x": 1}))
        .await;
    assert_eq!(status / 100, 4);

    // Intent.
    let (status, intent) = client.post("/v1/pipelines/orders/start", None).await;
    assert_eq!((status, intent["generation"].as_u64()), (202, Some(2)));
    let (status, intent) = client.post("/v1/pipelines/orders/start", None).await;
    assert_eq!((status, intent["changed"].as_bool()), (200, Some(false)));
    client
        .wait_for(&pipe("orders"), Duration::from_secs(10), "running", |v| {
            v["observed_state"] == "running" && v["observation_fresh"] == true
        })
        .await;
    let (status, err) =
        client.post("/v1/pipelines/orders/retry", Some(json!({"expected_generation": 2}))).await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("retry_rejected")));

    // Workers and recovery.
    let (status, list) = client.get("/v1/workers").await;
    assert_eq!(status, 200);
    assert_eq!(list["workers"].as_array().unwrap().len(), 2);
    let worker = client.worker("worker-a").await;
    assert_eq!(worker["status"], "reachable");
    assert_eq!(worker["assigned_pipelines"], json!(["orders"]));
    assert_eq!(worker["authorized_incarnation"], worker["observed_incarnation"]);
    assert_eq!(client.get("/v1/workers/worker-z").await.0, 404);
    let incarnation = worker["observed_incarnation"].as_str().unwrap();
    let (status, err) = client
        .post(
            "/v1/workers/worker-a/recover",
            Some(json!({
                "expected_incarnation": incarnation,
                "replacement_incarnation": "unseen",
                "previous_process_terminated": true,
                "reason": "test",
            })),
        )
        .await;
    assert_eq!((status, err["error"]["code"].as_str()), (409, Some("recovery_rejected")));
    let (status, _) = client.post("/v1/workers/worker-a/recover", Some(json!({}))).await;
    assert_eq!(status / 100, 4);

    let (_, ready) = client.get("/readyz").await;
    assert_eq!(ready["workers"]["worker-a"], "reachable");
    let text = client.get("/v1/pipelines").await.1.to_string();
    assert!(!text.contains("localhost") && !text.contains("RO_"), "{text}");
    plane.stop().await;
    app.db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn db11_controller_restart_restores_intent_failure_and_runs() {
    let app = App::new("db11").await;
    let (plane, client) = app.plane(true).await;
    for (id, worker) in [("blocked", "worker-a"), ("stopped", "worker-b"), ("running", "worker-b")]
    {
        define(&client, id, worker).await;
    }
    client.post("/v1/pipelines/blocked/start", None).await;
    client.post("/v1/pipelines/running/start", None).await;
    let process = app.remotes["worker-a"].process();
    let mut runs = std::mem::replace(
        &mut process.lock().unwrap().runs,
        ro_replication::fake::FakeRuntime::new().1,
    );
    let run = tokio::time::timeout(Duration::from_secs(5), runs.next()).await.unwrap();
    run.fail("injected terminal failure");
    client
        .wait_for(&pipe("blocked"), Duration::from_secs(10), "blocked", |v| {
            v["reason"] == "terminal_failure"
        })
        .await;
    let running = client
        .wait_for(&pipe("running"), Duration::from_secs(10), "running", |v| {
            v["observed_state"] == "running"
        })
        .await;
    plane.stop().await;

    // A new controller; the workers kept running.
    let (plane, client) = app.plane(true).await;
    let again = client
        .wait_for(&pipe("running"), Duration::from_secs(10), "running", |v| {
            v["observed_state"] == "running" && v["observation_fresh"] == true
        })
        .await;
    assert_eq!(again["run"]["run_id"], running["run"]["run_id"]);
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!((app.started("worker-a"), app.started("worker-b")), (1, 1));
    let blocked = client.pipeline(&pipe("blocked")).await;
    assert_eq!(
        (blocked["condition"].as_str(), blocked["reason"].as_str()),
        (Some("blocked"), Some("terminal_failure"))
    );
    assert_eq!(blocked["failure"]["blocking"], json!(true));
    let stopped = client.pipeline(&pipe("stopped")).await;
    assert_eq!(stopped["condition"], "converged");
    plane.stop().await;
    app.db.drop_db().await;
}

fn pipe(id: &str) -> support::Pipe {
    support::Pipe {
        id: id.into(),
        etl_id: String::new(),
        table: String::new(),
        publication: String::new(),
        ch_db: String::new(),
        west: false,
    }
}

/// A replica over its own connection pool, configured with `revision`.
async fn replica(
    app: &App,
    revision: &str,
) -> (
    ControlPlane<PgStore, Remote>,
    Client,
    std::sync::Arc<ro_controller::Controller<PgStore, Remote>>,
) {
    let roster = roster(&["worker-a", "worker-b"]);
    let mut placement = fleet::placement(&roster, 1_000);
    placement.budgets.revision = revision.into();
    let store = app.db.store(env().orch_port).await;
    let controller = fleet::build(store, &roster, &app.remotes, placement);
    let plane = ControlPlane::start(
        std::sync::Arc::clone(&controller),
        PlaneOptions { listen: Some(SocketAddr::from(([127, 0, 0, 1], 0))), reconcile: false },
    )
    .await
    .unwrap();
    let client = Client::new(format!("http://{}", plane.local_addr().unwrap()));
    (plane, client, controller)
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m6_c01_c03_one_key_through_two_replicas_is_one_mutation() {
    let app = App::new("m6_keys").await;
    let (pa, a, _) = replica(&app, "test").await;
    let (pb, b, _) = replica(&app, "test").await;
    assert_eq!(a.post("/v1/pipelines", Some(body("orders"))).await.0, 201);
    let path = "/v1/pipelines/orders/start";

    let ((x, rx), (y, ry)) = tokio::join!(
        a.post_with_headers(path, None, Some("start-1")),
        b.post_with_headers(path, None, Some("start-1")),
    );
    assert_eq!((x.0, y.0), (202, 202), "{x:?} {y:?}");
    assert!(rx ^ ry, "exactly one replica applied, the other replayed");
    let ((again, replayed), _) = (b.post_with_headers(path, None, Some("start-1")).await, ());
    assert!(replayed);
    assert_eq!(again, if rx { y.clone() } else { x.clone() }, "the original response");
    let (_, view) = a.get("/v1/pipelines/orders").await;
    assert_eq!(view["generation"], 2, "one generation for one key");

    let reuse =
        a.post_keyed(path, Some(json!({ "expected_generation": 9 })), Some("start-1")).await;
    assert_eq!((reuse.0, reuse.1["error"]["code"].as_str()), (409, Some("idempotency_key_reused")));
    let unkeyed = a.post_keyed("/v1/pipelines/orders/stop", None, None).await;
    assert_eq!(
        (unkeyed.0, unkeyed.1["error"]["code"].as_str()),
        (428, Some("idempotency_key_required"))
    );
    let stale =
        b.post("/v1/pipelines/orders/stop", Some(json!({ "expected_generation": 1 }))).await;
    assert_eq!((stale.0, stale.1["error"]["code"].as_str()), (409, Some("stale_intent")));
    let ok = b.post("/v1/pipelines/orders/stop", Some(json!({ "expected_generation": 2 }))).await;
    assert_eq!((ok.0, ok.1["generation"].as_u64()), (202, Some(3)));
    // The old start retried after the newer stop: historical answer, no new intent.
    let (old, replayed) = a.post_with_headers(path, None, Some("start-1")).await;
    assert!(replayed && old.0 == 202);
    assert_eq!(a.get("/v1/pipelines/orders").await.1["desired_state"], "stopped");

    let listed = support::wait_until(Duration::from_secs(5), || async {
        a.get("/v1/controllers").await.1["controllers"].as_array().is_some_and(|c| c.len() == 2)
    })
    .await;
    assert!(listed, "both replicas registered");
    pa.stop().await;
    pb.stop().await;
    app.db.drop_db().await;
}

#[tokio::test]
#[ignore = "requires docker compose orchestration-db"]
async fn m6_config_mismatch_makes_a_replica_unready_until_explicit_adoption() {
    let app = App::new("m6_config").await;
    let (pa, a, _) = replica(&app, "rev-1").await;
    assert!(config_ok(&a).await);
    let (pb, b, ctl_b) = replica(&app, "rev-2").await;
    let mismatch = support::wait_until(Duration::from_secs(5), || async {
        b.get("/readyz").await.1["config"].as_str().is_some_and(|c| c.contains("rev-1"))
    })
    .await;
    assert!(mismatch, "{:?}", b.get("/readyz").await);
    assert_eq!(b.get("/readyz").await.1["ready"], false);
    let refused = b.post("/v1/pipelines", Some(body("orders"))).await;
    assert_eq!((refused.0, refused.1["error"]["code"].as_str()), (503, Some("config_mismatch")));
    assert_eq!(a.post("/v1/pipelines", Some(body("orders"))).await.0, 201);

    // An explicit adoption moves the shared revision; the other replica notices.
    ctl_b.adopt_config(true).await.unwrap();
    assert!(config_ok(&b).await);
    let stale = support::wait_until(Duration::from_secs(6), || async {
        a.get("/readyz").await.1["config"].as_str().is_some_and(|c| c.contains("rev-2"))
    })
    .await;
    assert!(stale, "replica with the replaced revision becomes unready");
    pa.stop().await;
    pb.stop().await;
    app.db.drop_db().await;
}

/// Waits until the replica reports a compatible configuration.
async fn config_ok(client: &Client) -> bool {
    support::wait_until(Duration::from_secs(5), || async {
        client.get("/readyz").await.1["config"] == "ok"
    })
    .await
}
