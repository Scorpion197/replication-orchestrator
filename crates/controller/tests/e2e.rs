//! End-to-end tests with real Supabase ETL, managed through the REST API
//! (IT-01..IT-10). Each test has its own tables, publications, ETL identities,
//! ClickHouse databases and orchestration database.
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test e2e -- --ignored --test-threads=3

mod support;

use std::time::Duration;

use serde_json::json;
use support::{App, ControllerProcess, Fixture, StoreProxy, SwitchableSecrets, env, run_id};

const CONVERGE: Duration = Duration::from_secs(60);

async fn app(fx: &Fixture, max_active: usize) -> App {
    let store = fx.orch.store(env().orch_port).await;
    App::start(fx.config(env().orch_port, max_active), store, SwitchableSecrets::new(true)).await
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it01_create_and_start_through_rest() {
    let fx = Fixture::new(1, 25).await;
    let app = app(&fx, 3).await;
    let c = &app.client;
    let pipe = &fx.pipes[0];

    let (status, view) = c.create(pipe, "etl-state-it").await;
    assert_eq!(status, 201, "{view}");
    assert_eq!(
        (view["desired_state"].as_str(), view["observed_state"].as_str()),
        (Some("stopped"), Some("stopped"))
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(fx.slots(0).await.is_empty(), "creation must not start replication");

    let (status, intent) = c.start(pipe).await;
    assert_eq!((status, intent["generation"].as_u64()), (202, Some(2)));
    let view = c.wait_running(pipe).await;
    assert_eq!(view["run"]["generation"].as_u64(), Some(2));
    fx.wait_converged(0, CONVERGE).await;

    fx.exec(&format!(
        "INSERT INTO {t} VALUES (1001, 'cdc', 1); UPDATE {t} SET val = 'upd' WHERE id = 3; DELETE FROM {t} WHERE id = 4;",
        t = pipe.table
    ))
    .await;
    fx.wait_converged(0, CONVERGE).await;
    assert!(fx.slots(0).await.contains(&format!("supabase_etl_apply_{}", pipe.etl_id)));
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it02_three_pipelines_managed_through_api() {
    let fx = Fixture::new(3, 15).await;
    let app = app(&fx, 3).await;
    let c = &app.client;
    for pipe in &fx.pipes {
        assert_eq!(c.create(pipe, "etl-state-it").await.0, 201);
        assert_eq!(c.start(pipe).await.0, 202);
    }
    for (i, pipe) in fx.pipes.iter().enumerate() {
        c.wait_running(pipe).await;
        fx.insert(i, 100, 110, &format!("p{i}")).await;
    }
    for i in 0..3 {
        fx.wait_converged(i, CONVERGE).await;
        let apply = format!("supabase_etl_apply_{}", fx.pipes[i].etl_id);
        assert!(fx.slots(i).await.contains(&apply), "each pipeline has its own apply slot");
    }
    let (_, ready) = c.get("/readyz").await;
    assert_eq!(ready["worker"]["active_executions"].as_u64(), Some(3));
    let (_, list) = c.get("/v1/pipelines").await;
    let ids: Vec<_> = list["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["id"].as_str().unwrap().to_owned())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(ids, sorted, "list is ordered by id");
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it03_stop_one_then_resume_from_durable_state() {
    let fx = Fixture::new(3, 10).await;
    let app = app(&fx, 3).await;
    let c = &app.client;
    for pipe in &fx.pipes {
        c.create(pipe, "etl-state-it").await;
        c.start(pipe).await;
    }
    for (i, pipe) in fx.pipes.iter().enumerate() {
        c.wait_running(pipe).await;
        fx.wait_converged(i, CONVERGE).await;
        fx.wait_initial_sync_done(i, CONVERGE).await;
    }
    let before = run_id(&c.pipeline(&fx.pipes[0]).await);
    let history = fx.copy_history(1).await;

    assert_eq!(c.stop(&fx.pipes[1]).await.0, 202);
    c.wait_for(&fx.pipes[1], CONVERGE, "stopped", |v| {
        v["observed_state"] == "stopped" && v["condition"] == "converged"
    })
    .await;
    for i in 0..3 {
        fx.insert(i, 500, 505, "while-stopped").await;
    }
    fx.wait_converged(0, CONVERGE).await;
    fx.wait_converged(2, CONVERGE).await;
    assert!(!fx.converged(1).await, "a stopped pipeline must not apply changes");
    assert_eq!(run_id(&c.pipeline(&fx.pipes[0]).await), before, "others are not restarted");

    assert_eq!(c.start(&fx.pipes[1]).await.0, 202);
    c.wait_running(&fx.pipes[1]).await;
    fx.wait_converged(1, CONVERGE).await;
    assert_eq!(fx.copy_history(1).await, history, "resumed without a new initial copy");
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it04_waiting_for_capacity_then_admitted() {
    let fx = Fixture::new(3, 10).await;
    let app = app(&fx, 2).await;
    let c = &app.client;
    for pipe in &fx.pipes {
        c.create(pipe, "etl-state-it").await;
        c.start(pipe).await;
    }
    c.wait_running(&fx.pipes[0]).await;
    c.wait_running(&fx.pipes[1]).await;
    let waiting = c
        .wait_for(&fx.pipes[2], CONVERGE, "waiting", |v| v["condition"] == "waiting_for_capacity")
        .await;
    assert_eq!(waiting["reason"].as_str(), Some("worker_capacity_exhausted"));
    assert!(fx.slots(2).await.is_empty());

    c.stop(&fx.pipes[0]).await;
    c.wait_running(&fx.pipes[2]).await;
    fx.wait_converged(2, CONVERGE).await;
    let (_, ready) = c.get("/readyz").await;
    assert!(ready["worker"]["active_executions"].as_u64().unwrap() <= 2);
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it05_management_restart_keeps_runs() {
    let fx = Fixture::new(2, 10).await;
    let mut app = app(&fx, 3).await;
    for pipe in &fx.pipes {
        app.client.create(pipe, "etl-state-it").await;
        app.client.start(pipe).await;
    }
    let mut runs = Vec::new();
    for (i, pipe) in fx.pipes.iter().enumerate() {
        runs.push(run_id(&app.client.wait_running(pipe).await));
        fx.wait_converged(i, CONVERGE).await;
    }

    app.stop_components().await;
    // Replication continues without the management components.
    fx.insert(0, 200, 220, "no-controller").await;
    fx.wait_converged(0, CONVERGE).await;
    app.start_components().await;

    fx.insert(1, 200, 220, "new-controller").await;
    for (i, pipe) in fx.pipes.iter().enumerate() {
        let view = app.client.wait_running(pipe).await;
        assert_eq!(run_id(&view), runs[i], "run identity must survive a management restart");
        fx.wait_converged(i, CONVERGE).await;
    }
    let status = app.manager.status(&ro_common::PipelineId::new(&fx.pipes[0].id).unwrap()).unwrap();
    assert_eq!(status.run.unwrap().attempt, 1);
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it06_graceful_full_restart_with_mixed_intent() {
    let fx = Fixture::new(3, 10).await;
    let listen = support::free_port();
    let config = fx.write_config(listen, 3);
    let mut process = ControllerProcess::spawn(&config, listen, false).await;
    let c = process.client.clone();
    let [running, stopped, blocked] = [&fx.pipes[0], &fx.pipes[1], &fx.pipes[2]];
    c.create(running, "etl-state-it").await;
    c.create(stopped, "etl-state-it").await;
    c.create(blocked, "etl-state-flaky").await;
    for pipe in [running, stopped, blocked] {
        c.start(pipe).await;
    }
    c.wait_running(running).await;
    c.wait_running(stopped).await;
    fx.wait_converged(0, CONVERGE).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    c.stop(stopped).await;
    let failed =
        c.wait_for(blocked, CONVERGE, "blocked", |v| v["reason"] == "terminal_failure").await;
    let blocked_generation = failed["generation"].clone();
    let history = fx.copy_history(0).await;

    process.signal("TERM");
    let exit = process.wait_exit(Duration::from_secs(60)).await;
    assert!(exit.success(), "{}", process.stderr());
    assert!(process.stdout().contains("clean=true"));

    fx.insert(0, 300, 310, "while-down").await;
    let mut process = ControllerProcess::spawn(&config, listen, false).await;
    let c = process.client.clone();
    c.wait_running(running).await;
    fx.wait_converged(0, CONVERGE).await;
    assert_eq!(fx.copy_history(0).await, history, "resumed without a new initial copy");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let s = c.pipeline(stopped).await;
    assert_eq!(
        (s["desired_state"].as_str(), s["observed_state"].as_str()),
        (Some("stopped"), Some("stopped"))
    );
    assert!(s["run"].is_null(), "stopped pipeline must not run: {s}");
    let b = c.pipeline(blocked).await;
    assert_eq!(
        (b["reason"].as_str(), &b["generation"]),
        (Some("terminal_failure"), &blocked_generation)
    );
    assert!(b["run"].is_null(), "blocked pipeline must not restart: {b}");
    process.signal("TERM");
    assert!(process.wait_exit(Duration::from_secs(60)).await.success());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it07_kill_after_committed_intent() {
    let fx = Fixture::new(2, 10).await;
    let listen = support::free_port();
    let config = fx.write_config(listen, 3);
    let mut process = ControllerProcess::spawn(&config, listen, true).await;
    let c = process.client.clone();
    for pipe in &fx.pipes {
        c.create(pipe, "etl-state-it").await;
    }
    c.start(&fx.pipes[0]).await;
    c.wait_running(&fx.pipes[0]).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;

    // Accepted commands, then an immediate crash.
    assert_eq!(c.stop(&fx.pipes[0]).await.0, 202);
    assert_eq!(c.start(&fx.pipes[1]).await.0, 202);
    process.signal("KILL");
    let exit = process.wait_exit(Duration::from_secs(10)).await;
    assert!(!exit.success());

    let process = ControllerProcess::spawn(&config, listen, true).await;
    let c = process.client.clone();
    c.wait_running(&fx.pipes[1]).await;
    fx.wait_converged(1, CONVERGE).await;
    let a = c.wait_for(&fx.pipes[0], CONVERGE, "stopped", |v| v["condition"] == "converged").await;
    assert_eq!(
        (a["desired_state"].as_str(), a["observed_state"].as_str()),
        (Some("stopped"), Some("stopped"))
    );
    process.signal("TERM");
    let mut process = process;
    assert!(process.wait_exit(Duration::from_secs(60)).await.success());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it08_orchestration_store_outage_during_cdc() {
    let fx = Fixture::new(1, 10).await;
    let proxy =
        StoreProxy::start(std::net::SocketAddr::from(([127, 0, 0, 1], env().orch_port))).await;
    let store = fx.orch.store(proxy.port).await;
    let app = App::start(fx.config(proxy.port, 3), store, SwitchableSecrets::new(true)).await;
    let c = &app.client;
    let pipe = &fx.pipes[0];
    c.create(pipe, "etl-state-it").await;
    c.start(pipe).await;
    let run = run_id(&c.wait_running(pipe).await);
    fx.wait_converged(0, CONVERGE).await;

    proxy.disable();
    fx.insert(0, 700, 720, "outage").await;
    fx.wait_converged(0, CONVERGE).await;
    let (status, ready) = c.get("/readyz").await;
    assert_eq!((status, ready["store"].as_str()), (503, Some("unavailable")));
    let (status, err) = c.stop(pipe).await;
    assert_eq!((status, err["error"]["code"].as_str()), (503, Some("store_unavailable")));
    assert_eq!(c.get(&format!("/v1/pipelines/{}", pipe.id)).await.0, 503);
    let id = ro_common::PipelineId::new(&pipe.id).unwrap();
    assert_eq!(app.manager.status(&id).unwrap().state, ro_common::LifecycleState::Running);

    proxy.enable();
    assert!(c.wait_ready(Duration::from_secs(30)).await);
    let view = c.pipeline(pipe).await;
    assert_eq!(run_id(&view), run, "management outage must not restart the pipeline");
    assert_eq!(
        view["desired_state"].as_str(),
        Some("running"),
        "the failed stop was never committed"
    );
    assert_eq!(c.stop(pipe).await.0, 202);
    c.wait_for(pipe, CONVERGE, "stopped", |v| v["observed_state"] == "stopped").await;
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it09_terminal_failure_and_explicit_retry() {
    let fx = Fixture::new(1, 10).await;
    let pipe = &fx.pipes[0];
    let store = fx.orch.store(env().orch_port).await;
    let secrets = SwitchableSecrets::new(false);
    let app = App::start(fx.config(env().orch_port, 3), store.clone(), secrets.clone()).await;
    app.client.create(pipe, "etl-state-flaky").await;
    app.client.start(pipe).await;
    let blocked = app
        .client
        .wait_for(pipe, CONVERGE, "terminal failure", |v| v["reason"] == "terminal_failure")
        .await;
    let generation = blocked["generation"].as_u64().unwrap();
    assert_eq!(blocked["failure"]["generation"].as_u64(), Some(generation));
    assert_eq!(blocked["desired_state"].as_str(), Some("running"));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let id = ro_common::PipelineId::new(&pipe.id).unwrap();
    assert_eq!(app.manager.status(&id).unwrap().run.unwrap().attempt, 1, "no automatic retry");
    app.shutdown().await;

    // The block survives a restart, even with the cause fixed.
    secrets.set(support::FLAKY_ENV, &env().state_password);
    let app = App::start(fx.config(env().orch_port, 3), store, secrets).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let view = app.client.pipeline(pipe).await;
    assert_eq!((view["reason"].as_str(), view["run"].is_null()), (Some("terminal_failure"), true));

    let path = format!("/v1/pipelines/{}/retry", pipe.id);
    let retry = |g: u64| app.client.post(&path, Some(json!({ "expected_generation": g })));
    let (status, accepted) = retry(generation).await;
    assert_eq!((status, accepted["generation"].as_u64()), (202, Some(generation + 1)));
    app.client.wait_running(pipe).await;
    fx.wait_converged(0, CONVERGE).await;
    let (status, _) = retry(generation).await;
    assert_eq!(status, 409, "a replayed retry must not authorise another run");
    assert!(app.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn it10_abrupt_termination_during_replication() {
    let fx = Fixture::new(1, 20).await;
    let listen = support::free_port();
    let config = fx.write_config(listen, 3);
    let mut process = ControllerProcess::spawn(&config, listen, true).await;
    let pipe = &fx.pipes[0];
    process.client.create(pipe, "etl-state-it").await;
    process.client.start(pipe).await;
    process.client.wait_running(pipe).await;
    fx.wait_converged(0, CONVERGE).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    let history = fx.copy_history(0).await;
    let slots = fx.slots(0).await;
    let lsn_before = fx.flush_lsn(0).await.unwrap_or(0);

    fx.insert(0, 1000, 1200, "burst").await;
    process.signal("KILL");
    assert!(!process.wait_exit(Duration::from_secs(10)).await.success());
    fx.insert(0, 2000, 2100, "after-crash").await;
    fx.exec(&format!("UPDATE {} SET val = 'post-crash' WHERE id <= 5", pipe.table)).await;

    let mut process = ControllerProcess::spawn(&config, listen, true).await;
    process
        .client
        .wait_for(pipe, Duration::from_secs(120), "running", |v| v["observed_state"] == "running")
        .await;
    fx.wait_converged(0, Duration::from_secs(120)).await;
    assert_eq!(fx.copy_history(0).await, history, "no unexpected initial re-copy");
    assert_eq!(fx.slots(0).await, slots, "same replication identity");
    assert!(
        support::wait_until(CONVERGE, || async { fx.flush_lsn(0).await.unwrap_or(0) > lsn_before })
            .await,
        "replication progress must advance"
    );
    process.signal("TERM");
    assert!(process.wait_exit(Duration::from_secs(60)).await.success());
    fx.cleanup().await;
}
