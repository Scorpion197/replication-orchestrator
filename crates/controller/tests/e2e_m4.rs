//! M4 end-to-end tests: automatic placement with real `ro-controller` and
//! `ro-worker serve` processes running Supabase ETL, two source clusters.
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test e2e_m4 -- --ignored --test-threads=2

mod support;

use std::time::Duration;

use serde_json::{Value, json};
use support::{Client, Cluster, Fixture, Pipe, WorkerSpec, run_id};

const CONVERGE: Duration = Duration::from_secs(90);
const A: &str = "worker-a";
const B: &str = "worker-b";
const C: &str = "worker-c";

fn spec(id: &str, max_active: usize, west: bool) -> WorkerSpec<'_> {
    WorkerSpec { id, max_active, proxied: false, west }
}

async fn running(c: &Client, pipe: &Pipe) -> Value {
    c.wait_for(pipe, CONVERGE, "running", |v| {
        v["observed_state"] == "running" && v["condition"] == "converged"
    })
    .await
}

async fn waiting(c: &Client, pipe: &Pipe, reason: &str) -> Value {
    c.wait_for(pipe, CONVERGE, reason, |v| v["scheduling"]["condition"] == reason).await
}

async fn reachable(c: &Client, workers: &[&str]) {
    for w in workers {
        c.wait_worker(w, CONVERGE, |v| v["status"] == "reachable").await;
    }
}

async fn start(c: &Client, pipe: &Pipe) -> Value {
    let (status, created) = c.create(pipe, "etl-state-it").await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(c.start(pipe).await.0, 202);
    c.wait_for(pipe, CONVERGE, "placed", |v| !v["assignment"].is_null()).await
}

fn worker_of(view: &Value) -> &str {
    view["assignment"]["worker_id"].as_str().unwrap()
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e01_auto_placement_spreads_three_pipelines() {
    let fx = Fixture::new(3, 20).await;
    let cluster =
        Cluster::start_spec(&fx, &[spec(A, 2, true), spec(B, 2, true), spec(C, 2, true)], true)
            .await;
    let c = cluster.client();
    reachable(&c, &[A, B, C]).await;
    // Equal limits: lowest projected utilization, ties by worker id.
    let mut placed = Vec::new();
    for pipe in &fx.pipes {
        let view = start(&c, pipe).await;
        assert_eq!(view["assignment"]["origin"], "automatic");
        assert_eq!(view["assignment"]["placement"]["policy"], "spread-projected-utilization/v1");
        placed.push(worker_of(&view).to_owned());
    }
    assert_eq!(placed, [A, B, C]);
    for (i, pipe) in fx.pipes.iter().enumerate() {
        running(&c, pipe).await;
        fx.insert(i, 1_000, 1_010, "cdc").await;
    }
    for i in 0..fx.pipes.len() {
        fx.wait_converged(i, CONVERGE).await;
    }
    let (_, budgets) = c.get("/v1/source-budgets").await;
    let east = &budgets["source_budgets"][0];
    assert_eq!(
        (east["cluster_id"].as_str(), east["reserved_slot_units"].as_u64()),
        (Some("pg-east"), Some(6))
    );
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e03_capacity_wait_then_admission_after_a_confirmed_stop() {
    let fx = Fixture::new(2, 10).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, 1, true)], true).await;
    let c = cluster.client();
    reachable(&c, &[A]).await;
    start(&c, &fx.pipes[0]).await;
    running(&c, &fx.pipes[0]).await;
    c.create(&fx.pipes[1], "etl-state-it").await;
    c.start(&fx.pipes[1]).await;
    let view = waiting(&c, &fx.pipes[1], "waiting_for_capacity").await;
    assert!(view["assignment"].is_null());
    let (_, queue) = c.get("/v1/scheduling/queue").await;
    assert_eq!(queue["entries"][0]["id"], fx.pipes[1].id.as_str());

    c.stop(&fx.pipes[0]).await;
    let first = c
        .wait_for(&fx.pipes[0], CONVERGE, "released", |v| {
            v["observed_state"] == "stopped" && v["scheduling"]["execution_reserved"] == false
        })
        .await;
    assert_eq!(worker_of(&first), A, "binding kept");
    assert_eq!(first["scheduling"]["source_reserved"], true, "source quota kept");
    let second = running(&c, &fx.pipes[1]).await;
    assert_eq!(worker_of(&second), A);
    fx.wait_converged(1, CONVERGE).await;
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e02_e04_e05_source_quota_profiles_and_independent_clusters() {
    let mut fx = Fixture::split(2, 1, 10).await;
    fx.budgets = (2, 4); // one east pipeline (2 units each), two west
    let cluster = Cluster::start_spec(&fx, &[spec(A, 2, true), spec(B, 2, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let east = start(&c, &fx.pipes[0]).await;
    assert_eq!(worker_of(&east), A);
    running(&c, &fx.pipes[0]).await;

    // E04: workers have spare capacity, the source has none.
    c.create(&fx.pipes[1], "etl-state-it").await;
    c.start(&fx.pipes[1]).await;
    let view = waiting(&c, &fx.pipes[1], "waiting_for_source_budget").await;
    assert_eq!(view["scheduling"]["source_cluster_id"], "pg-east");
    assert_eq!(view["scheduling"]["required_slot_units"], 2);
    assert_eq!(view["scheduling"]["available_slot_units"], 0);

    // E05 + E02: pg-west has quota; worker-b is emptier but lacks the profile.
    let west = start(&c, &fx.pipes[2]).await;
    assert_eq!(worker_of(&west), A);
    running(&c, &fx.pipes[2]).await;
    fx.wait_converged(2, CONVERGE).await;

    // Stopping the east pipeline does not free its source quota.
    c.stop(&fx.pipes[0]).await;
    c.wait_for(&fx.pipes[0], CONVERGE, "stopped", |v| v["observed_state"] == "stopped").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let view = c.pipeline(&fx.pipes[1]).await;
    assert_eq!(view["scheduling"]["condition"], "waiting_for_source_budget");
    assert!(view["assignment"].is_null());
    let (_, budgets) = c.get("/v1/source-budgets").await;
    assert_eq!(budgets["source_budgets"][0]["reserved_slot_units"], 2);
    assert_eq!(budgets["source_budgets"][1]["reserved_slot_units"], 2);
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e06_controller_restart_keeps_placements_runs_and_queue() {
    let fx = Fixture::new(2, 10).await;
    let mut cluster = Cluster::start_spec(&fx, &[spec(A, 1, true)], true).await;
    let c = cluster.client();
    reachable(&c, &[A]).await;
    start(&c, &fx.pipes[0]).await;
    let before = running(&c, &fx.pipes[0]).await;
    c.create(&fx.pipes[1], "etl-state-it").await;
    c.start(&fx.pipes[1]).await;
    let queued = waiting(&c, &fx.pipes[1], "waiting_for_capacity").await;

    cluster.kill_controller().await;
    cluster.start_controller().await;
    let c = cluster.client();
    let after = running(&c, &fx.pipes[0]).await;
    assert_eq!(after["assignment"], before["assignment"]);
    assert_eq!(run_id(&after), run_id(&before), "same live run");
    let still = waiting(&c, &fx.pipes[1], "waiting_for_capacity").await;
    assert_eq!(still["scheduling"]["queue_position"], queued["scheduling"]["queue_position"]);
    let worker = c.worker(A).await;
    assert_eq!(worker["budget"]["reserved_executions"], 1);
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e10_terminal_failure_releases_the_unit_and_keeps_the_quota() {
    let fx = Fixture::new(1, 10).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, 2, true)], false).await;
    let c = cluster.client();
    reachable(&c, &[A]).await;
    let pipe = &fx.pipes[0];
    assert_eq!(c.create(pipe, "etl-state-flaky").await.0, 201);
    c.start(pipe).await;
    let blocked = c
        .wait_for(pipe, CONVERGE, "released after failure", |v| {
            v["reason"] == "terminal_failure" && v["scheduling"]["execution_reserved"] == false
        })
        .await;
    assert_eq!(blocked["scheduling"]["source_reserved"], true);
    let generation = blocked["generation"].as_u64().unwrap();
    let path = format!("/v1/pipelines/{}/retry", pipe.id);
    let (status, _) = c.post(&path, Some(json!({ "expected_generation": generation }))).await;
    assert_eq!(status, 202);
    let again = c
        .wait_for(pipe, CONVERGE, "failed again", |v| {
            v["failure"]["generation"] == json!(generation + 1)
                && v["scheduling"]["execution_reserved"] == false
        })
        .await;
    assert_eq!(worker_of(&again), A, "same binding");
    assert!(again["dispatch"]["generation"] == json!(generation + 1), "re-admitted for the retry");
    let (_, budgets) = c.get("/v1/source-budgets").await;
    assert_eq!(budgets["source_budgets"][0]["reserved_slot_units"], 2);
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}
