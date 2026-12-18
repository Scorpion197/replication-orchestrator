//! End-to-end tests (E01..E12): a real `ro-controller` process and real
//! `ro-worker serve` processes running Supabase ETL. Each test has its own
//! tables, publications, ETL identities, ClickHouse databases and catalog.
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test e2e -- --ignored --test-threads=2

mod support;

use std::time::Duration;

use serde_json::{Value, json};
use support::{Client, Cluster, Fixture, Pipe, run_id};

const CONVERGE: Duration = Duration::from_secs(90);
const A: &str = "worker-a";
const B: &str = "worker-b";

async fn running(c: &Client, pipe: &Pipe) -> Value {
    c.wait_for(pipe, CONVERGE, "running", |v| {
        v["observed_state"] == "running" && v["condition"] == "converged"
    })
    .await
}

async fn stopped(c: &Client, pipe: &Pipe) -> Value {
    c.wait_for(pipe, CONVERGE, "stopped", |v| {
        v["observed_state"] == "stopped" && v["condition"] == "converged"
    })
    .await
}

/// Defines, binds and starts every pipe; pipe `i` goes to `workers[i]`.
async fn launch(c: &Client, fx: &Fixture, workers: &[&str]) -> Vec<String> {
    for (pipe, worker) in fx.pipes.iter().zip(workers) {
        c.define(pipe, "etl-state-it", worker).await;
        assert_eq!(c.start(pipe).await.0, 202);
    }
    let mut runs = Vec::new();
    for (i, pipe) in fx.pipes.iter().enumerate() {
        runs.push(run_id(&running(c, pipe).await));
        fx.wait_converged(i, CONVERGE).await;
    }
    runs
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e01_e02_three_pipelines_across_two_workers_with_cdc() {
    let fx = Fixture::new(3, 20).await;
    let cluster = Cluster::start(&fx, &[(A, 2, false), (B, 2, false)]).await;
    let c = cluster.client();
    for pipe in &fx.pipes {
        let (status, view) = c.create(pipe, "etl-state-it").await;
        assert_eq!((status, view["assignment"].is_null()), (201, true), "{view}");
    }
    // Unbound and running: waits, nothing replicates.
    c.start(&fx.pipes[0]).await;
    let waiting = c
        .wait_for(&fx.pipes[0], CONVERGE, "waiting", |v| v["condition"] == "waiting_for_assignment")
        .await;
    assert!(waiting["run"].is_null());
    assert!(fx.slots(0).await.is_empty());
    c.stop(&fx.pipes[0]).await;

    let workers = [A, A, B];
    for (pipe, worker) in fx.pipes.iter().zip(workers) {
        assert_eq!(c.assign(pipe, worker).await.0, 200);
        c.start(pipe).await;
    }
    for (i, pipe) in fx.pipes.iter().enumerate() {
        let view = running(&c, pipe).await;
        assert_eq!(view["assignment"]["worker_id"].as_str(), Some(workers[i]));
        assert!(run_id(&view).starts_with(&cluster.workers[workers[i]].incarnation));
        fx.wait_converged(i, CONVERGE).await;
    }
    for (i, pipe) in fx.pipes.iter().enumerate() {
        fx.exec(&format!(
            "INSERT INTO {t} VALUES (1001, 'cdc', 1); UPDATE {t} SET val = 'upd' WHERE id = 3; \
             DELETE FROM {t} WHERE id = 4;",
            t = pipe.table
        ))
        .await;
        fx.wait_converged(i, CONVERGE).await;
        let apply = format!("supabase_etl_apply_{}", pipe.etl_id);
        assert!(fx.slots(i).await.contains(&apply), "each pipeline has its own slot");
    }
    let a = c.worker(A).await;
    assert_eq!(
        (a["status"].as_str(), a["capacity"]["active_executions"].as_u64()),
        (Some("reachable"), Some(2))
    );
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e03_e04_stop_one_remote_pipeline_then_resume() {
    let fx = Fixture::new(3, 10).await;
    let cluster = Cluster::start(&fx, &[(A, 3, false), (B, 3, false)]).await;
    let c = cluster.client();
    let runs = launch(&c, &fx, &[A, A, B]).await;
    for i in 0..3 {
        fx.wait_initial_sync_done(i, CONVERGE).await;
    }
    let history = fx.copy_history(1).await;
    let slots = fx.slots(1).await;

    assert_eq!(c.stop(&fx.pipes[1]).await.0, 202);
    let view = stopped(&c, &fx.pipes[1]).await;
    assert!(view["run"].is_null() || view["run"]["cleanup"] == "confirmed", "{view}");
    for i in 0..3 {
        fx.insert(i, 500, 505, "while-stopped").await;
    }
    fx.wait_converged(0, CONVERGE).await;
    fx.wait_converged(2, CONVERGE).await;
    assert!(!fx.converged(1).await, "a stopped pipeline applies nothing");
    assert_eq!(run_id(&c.pipeline(&fx.pipes[0]).await), runs[0], "neighbour untouched");
    assert_eq!(run_id(&c.pipeline(&fx.pipes[2]).await), runs[2]);

    assert_eq!(c.start(&fx.pipes[1]).await.0, 202);
    running(&c, &fx.pipes[1]).await;
    fx.wait_converged(1, CONVERGE).await;
    assert_eq!(fx.copy_history(1).await, history, "resumed without a new initial copy");
    assert_eq!(fx.slots(1).await, slots, "same replication identity");
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e05_controller_kill_and_restart_keeps_runs() {
    let fx = Fixture::new(2, 10).await;
    let mut cluster = Cluster::start(&fx, &[(A, 2, false), (B, 2, false)]).await;
    let runs = launch(&cluster.client(), &fx, &[A, B]).await;

    cluster.kill_controller().await;
    fx.insert(0, 200, 220, "no-controller").await;
    fx.insert(1, 200, 220, "no-controller").await;
    fx.wait_converged(0, CONVERGE).await;
    fx.wait_converged(1, CONVERGE).await;

    cluster.start_controller().await;
    let c = cluster.client();
    for (i, pipe) in fx.pipes.iter().enumerate() {
        let view = running(&c, pipe).await;
        assert_eq!(run_id(&view), runs[i], "run identity survives a controller restart");
    }
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e06_e07_partition_from_one_worker() {
    let fx = Fixture::new(2, 10).await;
    let cluster = Cluster::start(&fx, &[(A, 2, true), (B, 2, false)]).await;
    let c = cluster.client();
    let runs = launch(&c, &fx, &[A, B]).await;
    let proxy = &cluster.proxies[A];

    proxy.disable();
    c.wait_worker(A, CONVERGE, |w| w["status"] == "unreachable").await;
    let view = c.pipeline(&fx.pipes[0]).await;
    assert_eq!(view["observed_state"], "unknown");
    assert_eq!(view["assignment"]["worker_id"], A, "no takeover");
    assert!(view["run"].is_null() && run_id(&json!({"run": view["last_known_run"]})) == runs[0]);
    fx.insert(0, 300, 320, "partitioned").await;
    fx.wait_converged(0, CONVERGE).await;

    // B stays manageable.
    c.stop(&fx.pipes[1]).await;
    stopped(&c, &fx.pipes[1]).await;
    c.start(&fx.pipes[1]).await;
    running(&c, &fx.pipes[1]).await;

    // E07: a stop committed during the partition waits for it to heal.
    let (status, intent) = c.stop(&fx.pipes[0]).await;
    assert_eq!(status, 202);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let view = c.pipeline(&fx.pipes[0]).await;
    assert_eq!(
        (view["desired_state"].as_str(), view["condition"].as_str()),
        (Some("stopped"), Some("unknown"))
    );
    fx.insert(0, 400, 410, "still-running").await;
    fx.wait_converged(0, CONVERGE).await;

    proxy.enable();
    let view = stopped(&c, &fx.pipes[0]).await;
    assert_eq!(view["generation"], intent["generation"]);
    fx.insert(0, 500, 510, "after-stop").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!fx.converged(0).await);
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e08_orchestration_db_outage() {
    let fx = Fixture::new(1, 10).await;
    let cluster = Cluster::start(&fx, &[(A, 2, false)]).await;
    let c = cluster.client();
    let runs = launch(&c, &fx, &[A]).await;

    cluster.store_proxy.disable();
    fx.insert(0, 700, 720, "outage").await;
    fx.wait_converged(0, CONVERGE).await;
    let (status, ready) = c.get("/readyz").await;
    assert_eq!((status, ready["store"].as_str()), (503, Some("unavailable")));
    let (status, err) = c.stop(&fx.pipes[0]).await;
    assert_eq!((status, err["error"]["code"].as_str()), (503, Some("store_unavailable")));

    cluster.store_proxy.enable();
    assert!(c.wait_ready(Duration::from_secs(30)).await);
    let view = running(&c, &fx.pipes[0]).await;
    assert_eq!(run_id(&view), runs[0], "store outage restarts nothing");
    assert_eq!(view["desired_state"], "running", "the failed stop was never committed");
    assert_eq!(c.stop(&fx.pipes[0]).await.0, 202);
    stopped(&c, &fx.pipes[0]).await;
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e09_e10_worker_replacement_needs_explicit_recovery() {
    let fx = Fixture::new(2, 20).await;
    let mut cluster = Cluster::start(&fx, &[(A, 2, false), (B, 2, false)]).await;
    let c = cluster.client();
    launch(&c, &fx, &[A, B]).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    let history = fx.copy_history(0).await;
    let slots = fx.slots(0).await;
    let old = cluster.workers[A].incarnation.clone();

    fx.insert(0, 1000, 1100, "burst").await;
    cluster.worker(A).kill().await;
    fx.insert(0, 2000, 2050, "after-crash").await;
    let new = cluster.respawn_worker(A).await;
    assert_ne!(old, new);

    let worker = c.wait_worker(A, CONVERGE, |w| w["status"] == "recovery_required").await;
    assert_eq!(worker["authorized_incarnation"].as_str(), Some(old.as_str()));
    assert_eq!(worker["observed_incarnation"].as_str(), Some(new.as_str()));
    let view = c.pipeline(&fx.pipes[0]).await;
    assert_eq!(view["reason"], "worker_recovery_required");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!fx.converged(0).await, "no automatic start on the new process");
    fx.insert(1, 3000, 3010, "b-healthy").await;
    fx.wait_converged(1, CONVERGE).await;

    // E10: the operator verified the old process is gone.
    let request = json!({
        "expected_incarnation": old,
        "replacement_incarnation": new,
        "previous_process_terminated": true,
        "reason": "SIGKILLed in test; verified exited",
        "acknowledge_uncertainty": true,
    });
    let (status, body) = c.post(&format!("/v1/workers/{A}/recover"), Some(request.clone())).await;
    assert_eq!((status, body["changed"].as_bool()), (200, Some(true)), "{body}");
    let (status, body) = c.post(&format!("/v1/workers/{A}/recover"), Some(request)).await;
    assert_eq!((status, body["changed"].as_bool()), (200, Some(false)));
    let view = running(&c, &fx.pipes[0]).await;
    assert!(run_id(&view).starts_with(&new));
    fx.wait_converged(0, CONVERGE).await;
    assert_eq!(fx.copy_history(0).await, history, "resumed from durable progress");
    assert_eq!(fx.slots(0).await, slots, "same replication identity");
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e11_terminal_failure_survives_controller_restart() {
    let fx = Fixture::new(2, 10).await;
    let mut cluster = Cluster::start_with(&fx, &[(A, 2, false)], false).await;
    let c = cluster.client();
    c.define(&fx.pipes[0], "etl-state-flaky", A).await;
    c.define(&fx.pipes[1], "etl-state-it", A).await;
    c.start(&fx.pipes[0]).await;
    c.start(&fx.pipes[1]).await;
    let blocked = c
        .wait_for(&fx.pipes[0], CONVERGE, "terminal failure", |v| v["reason"] == "terminal_failure")
        .await;
    let generation = blocked["generation"].as_u64().unwrap();
    assert_eq!(blocked["failure"]["generation"].as_u64(), Some(generation));
    running(&c, &fx.pipes[1]).await;
    fx.wait_converged(1, CONVERGE).await;

    cluster.stop_controller().await;
    cluster.start_controller().await;
    let c = cluster.client();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let view = c.pipeline(&fx.pipes[0]).await;
    assert_eq!(
        (view["reason"].as_str(), view["generation"].as_u64()),
        (Some("terminal_failure"), Some(generation))
    );
    running(&c, &fx.pipes[1]).await;

    let path = format!("/v1/pipelines/{}/retry", fx.pipes[0].id);
    let (status, accepted) =
        c.post(&path, Some(json!({ "expected_generation": generation }))).await;
    assert_eq!((status, accepted["generation"].as_u64()), (202, Some(generation + 1)));
    let again = c
        .wait_for(&fx.pipes[0], CONVERGE, "failed again", |v| {
            v["reason"] == "terminal_failure" && v["failure"]["generation"] == json!(generation + 1)
        })
        .await;
    assert_eq!(again["generation"].as_u64(), Some(generation + 1));
    let (status, _) = c.post(&path, Some(json!({ "expected_generation": generation }))).await;
    assert_eq!(status, 409, "a replayed retry authorizes nothing");
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e12_worker_shutdown_cleans_up_controller_shutdown_does_not() {
    let fx = Fixture::new(2, 10).await;
    let mut cluster = Cluster::start(&fx, &[(A, 2, false), (B, 2, false)]).await;
    let c = cluster.client();
    let runs = launch(&c, &fx, &[A, B]).await;

    cluster.stop_controller().await;
    fx.insert(0, 100, 120, "no-controller").await;
    fx.wait_converged(0, CONVERGE).await;

    let worker = cluster.worker(B);
    worker.signal("TERM");
    let exit = worker.wait_exit(Duration::from_secs(60)).await;
    assert!(exit.success(), "{}", worker.stderr());
    assert!(worker.stdout().contains("clean=true"), "{}", worker.stdout());
    let apply = format!("supabase_etl_apply_{}", fx.pipes[1].etl_id);
    assert!(fx.slots(1).await.contains(&apply), "the slot is kept for a later resume");

    cluster.start_controller().await;
    let c = cluster.client();
    let view = running(&c, &fx.pipes[0]).await;
    assert_eq!(run_id(&view), runs[0]);
    c.wait_worker(B, CONVERGE, |w| w["status"] == "unreachable").await;
    assert_eq!(c.pipeline(&fx.pipes[1]).await["observed_state"], "unknown");
    cluster.workers.remove(B);
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}
