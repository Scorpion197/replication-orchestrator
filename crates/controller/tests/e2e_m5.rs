//! M5 end-to-end tests: handover between real `ro-worker serve` processes
//! running Supabase ETL into ClickHouse.
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test e2e_m5 -- --ignored --test-threads=2

mod support;

use std::time::Duration;

use serde_json::{Value, json};
use support::{Client, Cluster, Fixture, Pipe, WorkerSpec, wait_until};

const CONVERGE: Duration = Duration::from_secs(90);
const A: &str = "worker-a";
const B: &str = "worker-b";
const C: &str = "worker-c";

fn spec(id: &str, proxied: bool) -> WorkerSpec<'_> {
    WorkerSpec { id, max_active: 2, proxied, west: false }
}

async fn reachable(c: &Client, workers: &[&str]) {
    for w in workers {
        c.wait_worker(w, CONVERGE, |v| v["status"] == "reachable").await;
    }
}

async fn running(c: &Client, pipe: &Pipe) -> Value {
    c.wait_for(pipe, CONVERGE, "running", |v| {
        v["observed_state"] == "running" && v["condition"] == "converged"
    })
    .await
}

/// Creates the pipeline bound to `worker` and starts it.
async fn start_on(c: &Client, pipe: &Pipe, worker: &str) -> Value {
    c.define(pipe, "etl-state-it", worker).await;
    assert_eq!(c.start(pipe).await.0, 202);
    running(c, pipe).await
}

/// Requests a handover of `pipe` from its current assignment.
async fn handover(
    c: &Client,
    pipe: &Pipe,
    mode: &str,
    target: Option<&str>,
    key: &str,
) -> (u16, Value) {
    let view = c.pipeline(pipe).await;
    let a = &view["assignment"];
    let body = json!({
        "mode": mode,
        "target_worker_id": target,
        "expected_assignment_id": a["assignment_id"],
        "expected_assignment_generation": a["assignment_generation"],
        "request_id": key,
        "reason": "e2e handover",
    });
    c.post(&format!("/v1/pipelines/{}/handover", pipe.id), Some(body)).await
}

async fn wait_handover(c: &Client, id: &str, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
    let deadline = tokio::time::Instant::now() + CONVERGE;
    loop {
        let (_, view) = c.get(&format!("/v1/handovers/{id}")).await;
        if pred(&view) {
            return view;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "handover {id} never became {what}: {view:#}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn evidence(incarnation: &str, destination_verified: bool) -> Value {
    json!({
        "expected_origin_incarnation": incarnation,
        "process_identity": "e2e worker process (SIGKILL)",
        "process_terminated": true,
        "restart_prevented": true,
        "procedure": "docs/manual-testing-m5.md#crash-recovery",
        "checks": {
            "source_sessions": { "verified": true, "detail": "no active slot for the pipeline" },
            "destination_writes": {
                "verified": destination_verified,
                "detail": "system.processes shows no query on the pipeline database",
            },
            "state_store_writes": { "verified": true, "detail": "the process is gone" },
        },
        "operator": "e2e",
        "reason": "controlled crash test",
    })
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e01_e02_e12_planned_round_trip_keeps_identity_and_data() {
    let fx = Fixture::new(1, 50).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, false), spec(B, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let pipe = &fx.pipes[0];
    let before = start_on(&c, pipe, A).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.wait_converged(0, CONVERGE).await;
    let slots = fx.slots(0).await;
    let copies = fx.copy_history(0).await;
    let a1 = before["assignment"]["assignment_id"].as_str().unwrap().to_owned();

    // E01 + E02: changes keep arriving across the handover gap.
    let (status, h) = handover(&c, pipe, "planned", Some(B), "e01-to-b").await;
    assert_eq!(status, 202, "{h}");
    let table = &pipe.table;
    fx.insert(0, 1_000, 1_020, "gap").await;
    fx.exec(&format!("UPDATE {table} SET val = 'updated', n = n + 1 WHERE id <= 10")).await;
    fx.exec(&format!("DELETE FROM {table} WHERE id BETWEEN 11 AND 15")).await;
    let done = wait_handover(&c, h["handover_id"].as_str().unwrap(), "completed", |v| {
        v["phase"] == "completed"
    })
    .await;
    assert_eq!(done["evidence"]["class"], "retirement");
    assert_eq!(done["evidence"]["cleanup_confirmed"], true);
    let on_b = running(&c, pipe).await;
    assert_eq!(on_b["assignment"]["worker_id"], B);
    assert_eq!(on_b["assignment"]["assignment_generation"], 2);
    assert_eq!(on_b["etl_identity"], before["etl_identity"]);
    fx.insert(0, 2_000, 2_010, "after").await;
    fx.wait_converged(0, CONVERGE).await;
    assert_eq!(fx.slots(0).await, slots, "same apply slot, no new identity");
    assert_eq!(fx.copy_history(0).await, copies, "resumed, not re-snapshotted");

    // E12: back to A with a fresh assignment.
    let (status, h) = handover(&c, pipe, "planned", Some(A), "e12-to-a").await;
    assert_eq!(status, 202, "{h}");
    wait_handover(&c, h["handover_id"].as_str().unwrap(), "completed", |v| {
        v["phase"] == "completed"
    })
    .await;
    let back = running(&c, pipe).await;
    assert_eq!(back["assignment"]["worker_id"], A);
    assert_eq!(back["assignment"]["assignment_generation"], 3);
    assert_ne!(back["assignment"]["assignment_id"], a1.as_str());
    fx.insert(0, 3_000, 3_010, "home").await;
    fx.wait_converged(0, CONVERGE).await;
    let (_, history) = c.get(&format!("/v1/pipelines/{}/assignments", pipe.id)).await;
    assert_eq!(history["history"].as_array().unwrap().len(), 2);
    let worker = c.worker(A).await;
    assert!(worker["retirements"].as_u64().unwrap() >= 1, "tombstone kept: {worker}");
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e03_move_during_initial_copy_recopies_or_blocks() {
    const COPY: Duration = Duration::from_secs(240);
    // Large enough that the copy is still running when the move starts.
    let fx = Fixture::new(1, 2_000_000).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, false), spec(B, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let pipe = &fx.pipes[0];
    c.define(pipe, "etl-state-it", A).await;
    assert_eq!(c.start(pipe).await.0, 202);
    // Wait until ETL is actually copying, then move at once.
    let copying =
        wait_until(CONVERGE, || async { fx.table_state(0).await.as_deref() == Some("data_sync") })
            .await;
    assert!(copying, "inconclusive: the copy never observed in data_sync");
    let (status, h) = handover(&c, pipe, "planned", Some(B), "e03").await;
    assert_eq!(status, 202, "{h}");
    let id = h["handover_id"].as_str().unwrap().to_owned();
    let retired = wait_handover(&c, &id, "past retirement", |v| {
        v["phase"] != "waiting_for_target"
            && v["phase"] != "target_reserved"
            && (v["phase"] != "retiring_origin"
                || v["blocker"]["code"] == "ExternalEffectsUnresolved"
                || v["blocker"]["code"] == "OriginRetirementUnconfirmed")
    })
    .await;
    let state = fx.table_state(0).await;
    assert!(
        matches!(state.as_deref(), Some("init" | "data_sync" | "finished_copy")),
        "inconclusive: the copy finished before the origin was retired ({state:?})"
    );

    if retired["phase"] == "retiring_origin" {
        // Explicit safety block: the origin keeps the assignment, the target never starts.
        eprintln!("e03: blocked path, blocker {}", retired["blocker"]["code"]);
        tokio::time::sleep(Duration::from_secs(5)).await;
        let view = c.pipeline(pipe).await;
        assert_eq!(view["assignment"]["worker_id"], A);
        assert_eq!(c.get(&format!("/v1/handovers/{id}")).await.1["phase"], "retiring_origin");
        assert!(c.worker(B).await["assigned_pipelines"].as_array().unwrap().is_empty());
    } else {
        // Supported path: the origin is quiet, the target re-copies the unfinished table.
        let done = wait_handover(&c, &id, "completed", |v| v["phase"] == "completed").await;
        assert_eq!(done["evidence"]["cleanup_confirmed"], true);
        let view = running(&c, pipe).await;
        assert_eq!(view["assignment"]["worker_id"], B);
        eprintln!("e03: supported path, table state at retirement {state:?}");
        fx.wait_initial_sync_done(0, COPY).await;
        fx.insert(0, 3_000_000, 3_000_010, "after-copy").await;
        fx.wait_converged(0, COPY).await;
        let apply = format!("supabase_etl_apply_{}", pipe.etl_id);
        assert!(fx.slots(0).await.contains(&apply), "same apply slot");
    }
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e04_stopped_pipeline_moves_without_starting() {
    let fx = Fixture::new(1, 10).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, false), spec(B, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let pipe = &fx.pipes[0];
    c.define(pipe, "etl-state-it", A).await;
    let (status, h) = handover(&c, pipe, "planned", Some(B), "e04").await;
    assert_eq!(status, 202, "{h}");
    wait_handover(&c, h["handover_id"].as_str().unwrap(), "completed", |v| {
        v["phase"] == "completed"
    })
    .await;
    let view = c.pipeline(pipe).await;
    assert_eq!(view["assignment"]["worker_id"], B);
    assert_eq!(view["observed_state"], "stopped");
    assert_eq!(view["scheduling"]["source_reserved"], true);
    assert_eq!(view["scheduling"]["execution_reserved"], false);
    assert!(fx.slots(0).await.is_empty(), "never executed anywhere");
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e07_management_partition_keeps_replicating_and_never_takes_over() {
    let fx = Fixture::new(1, 10).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, true), spec(B, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let pipe = &fx.pipes[0];
    start_on(&c, pipe, A).await;
    fx.wait_converged(0, CONVERGE).await;
    cluster.proxies[A].disable();
    c.wait_worker(A, CONVERGE, |v| v["status"] == "unreachable").await;
    fx.insert(0, 500, 520, "partition").await;
    fx.wait_converged(0, CONVERGE).await;
    let (status, refused) = handover(&c, pipe, "planned", Some(B), "e07").await;
    assert_eq!(status, 409, "{refused}");
    let (_, list) = c.get("/v1/handovers").await;
    assert!(list["handovers"].as_array().unwrap().is_empty());
    assert_eq!(c.pipeline(pipe).await["assignment"]["worker_id"], A);
    cluster.proxies[A].enable();
    reachable(&c, &[A]).await;
    let (status, h) = handover(&c, pipe, "planned", Some(B), "e07").await;
    assert_eq!(status, 202, "{h}");
    wait_handover(&c, h["handover_id"].as_str().unwrap(), "completed", |v| {
        v["phase"] == "completed"
    })
    .await;
    fx.insert(0, 600, 610, "healed").await;
    fx.wait_converged(0, CONVERGE).await;
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e09_e10_crash_recovery_needs_complete_evidence() {
    let fx = Fixture::new(1, 20).await;
    let mut cluster = Cluster::start_spec(&fx, &[spec(A, false), spec(B, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let pipe = &fx.pipes[0];
    start_on(&c, pipe, A).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.wait_converged(0, CONVERGE).await;
    let incarnation = cluster.workers[A].incarnation.clone();
    let slots = fx.slots(0).await;

    // Controlled crash: no new writes, then the process is killed.
    cluster.worker(A).kill().await;
    cluster.workers.remove(A);
    c.wait_worker(A, CONVERGE, |v| v["status"] == "unreachable").await;
    fx.insert(0, 700, 720, "after-crash").await;
    let (status, h) = handover(&c, pipe, "recovery", Some(B), "e09").await;
    assert_eq!(status, 202, "{h}");
    let id = h["handover_id"].as_str().unwrap().to_owned();
    wait_handover(&c, &id, "awaiting evidence", |v| v["phase"] == "awaiting_evidence").await;

    // E10: unverified destination effects are refused; nothing starts on B.
    let path = format!("/v1/handovers/{id}/recovery-evidence");
    let (status, refused) = c.post(&path, Some(evidence(&incarnation, false))).await;
    assert_eq!(status, 409, "{refused}");
    assert_eq!(c.pipeline(pipe).await["assignment"]["worker_id"], A);

    // The operator checks: no active slot and no destination query, read-only.
    assert!(wait_until(CONVERGE, || async { !fx.slot_active(0).await }).await);
    assert_eq!(fx.destination_queries(0).await, 0);
    let (status, accepted) = c.post(&path, Some(evidence(&incarnation, true))).await;
    assert_eq!(status, 200, "{accepted}");
    wait_handover(&c, &id, "completed", |v| v["phase"] == "completed").await;
    let view = running(&c, pipe).await;
    assert_eq!(view["assignment"]["worker_id"], B);
    fx.wait_converged(0, CONVERGE).await;
    assert_eq!(fx.slots(0).await, slots, "same replication identity");
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e13_drain_moves_every_binding_and_blocks_new_placement() {
    let fx = Fixture::new(3, 10).await;
    let cluster =
        Cluster::start_spec(&fx, &[spec(A, false), spec(B, false), spec(C, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B, C]).await;
    start_on(&c, &fx.pipes[0], A).await;
    start_on(&c, &fx.pipes[1], A).await;
    let (status, drain) =
        c.post(&format!("/v1/workers/{A}/drain"), Some(json!({ "reason": "e13" }))).await;
    assert_eq!(status, 202, "{drain}");
    assert_eq!(drain["bindings"].as_array().unwrap().len(), 2);
    let drained = wait_until(CONVERGE, || async {
        let (_, list) = c.get("/v1/handovers?active=true").await;
        let pipelines = [c.pipeline(&fx.pipes[0]).await, c.pipeline(&fx.pipes[1]).await];
        list["handovers"].as_array().unwrap().is_empty()
            && pipelines.iter().all(|v| v["assignment"]["worker_id"] != A)
    })
    .await;
    assert!(drained);
    for i in 0..2 {
        running(&c, &fx.pipes[i]).await;
        fx.insert(i, 900, 905, "drained").await;
        fx.wait_converged(i, CONVERGE).await;
    }
    let worker = c.worker(A).await;
    assert_eq!(worker["maintenance"], true);
    assert!(worker["assigned_pipelines"].as_array().unwrap().is_empty());
    // A new pipeline is placed elsewhere.
    c.create(&fx.pipes[2], "etl-state-it").await;
    c.start(&fx.pipes[2]).await;
    let placed = running(&c, &fx.pipes[2]).await;
    assert_ne!(placed["assignment"]["worker_id"], A);
    let (status, undrained) = c.post(&format!("/v1/workers/{A}/undrain"), None).await;
    assert_eq!((status, &undrained["maintenance"]), (200, &json!(false)));
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e14_missing_apply_slot_blocks_resume_without_a_new_slot() {
    let fx = Fixture::new(1, 10).await;
    let cluster = Cluster::start_spec(&fx, &[spec(A, false), spec(B, false)], true).await;
    let c = cluster.client();
    reachable(&c, &[A, B]).await;
    let pipe = &fx.pipes[0];
    start_on(&c, pipe, A).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.wait_converged(0, CONVERGE).await;
    c.stop(pipe).await;
    c.wait_for(pipe, CONVERGE, "stopped", |v| v["observed_state"] == "stopped").await;
    assert!(wait_until(CONVERGE, || async { !fx.slot_active(0).await }).await);
    let (status, h) = handover(&c, pipe, "planned", Some(B), "e14").await;
    assert_eq!(status, 202, "{h}");
    wait_handover(&c, h["handover_id"].as_str().unwrap(), "completed", |v| {
        v["phase"] == "completed"
    })
    .await;
    // Sacrificial fixture: the slot disappears while nothing runs.
    fx.drop_apply_slot(0).await;
    c.start(pipe).await;
    let blocked =
        c.wait_for(pipe, CONVERGE, "missing state", |v| v["reason"] == "terminal_failure").await;
    let message = blocked["failure"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("missing replication state"), "{blocked:#}");
    assert!(
        !fx.slots(0).await.iter().any(|s| s.starts_with("supabase_etl_apply_")),
        "no fresh apply slot was created"
    );
    assert!(cluster.shutdown().await);
    fx.cleanup().await;
}
