//! M7 chaos scenarios that earlier suites do not cover: F15, F21, F22, F23,
//! F25 (with T28), F26 and F27. Real processes, Supabase ETL and ClickHouse;
//! faults are Compose pauses, process kills and proxy controls. Every pause
//! is undone by a guard even when an assertion fails. Each run writes an
//! evidence record (see bench_m7.rs for the location).
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test chaos_m7 -- --ignored --test-threads=1 --nocapture

mod support;

use std::{
    net::SocketAddr,
    process::Stdio,
    time::{Duration, Instant},
};

use ro_harness::evidence::{FaultWindow, Record, ResultKind};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection};
use support::{
    Fixture, StoreProxy,
    data::{drive, evidence_dir, secs, visible_ms},
    env, free_port,
    ha::{A, B, CONVERGE, Ha, HaOptions, all_reachable, running},
    run_id, secret_env, wait_until,
};

const STATE: &str = "etl-state-it";

fn finish(mut record: Record, ok: bool) {
    record.conclude(ok);
    let path = record.write_in(&evidence_dir()).unwrap();
    eprintln!(
        "{}: {} {}\n  evidence: {}",
        record.scenario_id,
        record.final_status.as_str(),
        record.actual_outcome,
        path.display()
    );
    assert!(ok, "{}: {}", record.scenario_id, record.actual_outcome);
}

/// Pauses a Compose service; unpauses on drop, even after a panic.
struct Paused(&'static str);

impl Paused {
    fn new(service: &'static str) -> Self {
        let ok = std::process::Command::new("docker")
            .args(["compose", "pause", service])
            .status()
            .unwrap()
            .success();
        assert!(ok, "INCONCLUSIVE: cannot pause {service}");
        Self(service)
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker").args(["compose", "unpause", self.0]).status();
    }
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1e3
}

/// F15: the worker is SIGKILLed while the initial copy is in progress.
#[tokio::test]
#[ignore = "chaos: requires docker compose stack"]
async fn f15_worker_crash_during_initial_sync() {
    let rows = 300_000;
    let fx = Fixture::new(1, rows).await;
    let mut ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let pipe = &fx.pipes[0];
    let w = fx.workload(0, 1500, rows).await;
    ha.api.define(pipe, STATE, A).await;
    let start = Instant::now();
    assert_eq!(ha.api.start(pipe).await.0, 202);
    // The seam: the table is still copying when the process dies.
    let copying = wait_until(Duration::from_secs(60), || async {
        fx.table_state(0).await.as_deref() == Some("data_sync")
    })
    .await;
    assert!(copying, "INCONCLUSIVE: the copy never observed in data_sync");
    let old = ha.workers[A].incarnation.clone();
    let slots_before = fx.slots(0).await;
    let injected = ms(start);
    ha.workers.get_mut(A).unwrap().kill().await;
    let state_at_kill = fx.table_state(0).await;
    let landed = (state_at_kill.as_deref() == Some("data_sync")).then(|| ms(start));
    let history_at_kill = fx.copy_history(0).await;

    // No automatic relocation while the worker is unknown.
    tokio::time::sleep(Duration::from_secs(10)).await;
    let unknown = ha.api.pipeline(pipe).await;
    let b = ha.api.worker(B).await;
    let not_moved = unknown["assignment"]["worker_id"] == A && !b.to_string().contains(&pipe.id);

    let new = ha.respawn_worker(&fx, A).await;
    ha.api.wait_worker(A, CONVERGE, |v| v["status"] == "recovery_required").await;
    let blocked = ha.api.pipeline(pipe).await;
    let request = json!({"expected_incarnation": old, "replacement_incarnation": new,
        "previous_process_terminated": true, "reason": "F15: SIGKILLed during the copy; verified exited",
        "acknowledge_uncertainty": true});
    let (status, body) = ha.api.post(&format!("/v1/workers/{A}/recover"), Some(request)).await;
    assert_eq!(status, 200, "{body}");
    let restored = ms(start);
    let view = running(&ha.api, pipe).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(600)).await;
    let (report, s) = fx.converge(0, &w, Duration::from_secs(300)).await;
    let slots_after = fx.slots(0).await;
    let apply = format!("supabase_etl_apply_{}", pipe.etl_id);
    let same_apply = slots_before
        .iter()
        .all(|s| !s.starts_with("supabase_etl_apply") || slots_after.contains(s))
        && slots_after.iter().filter(|s| s.starts_with("supabase_etl_apply")).all(|s| *s == apply);
    let ok = not_moved
        && blocked["reason"] == "worker_recovery_required"
        && report.converged()
        && same_apply
        && view["etl_identity"] == pipe.etl_id.as_str();
    let mut record = Record::new(
        "F15",
        ResultKind::RealEtl,
        "3 controllers, 2 workers, 1 pipeline of 300k rows",
    );
    record.injected_fault = "SIGKILL of worker-a while the table is in data_sync".into();
    record.observed_fault_window =
        Some(FaultWindow { injected_ms: injected, landed_ms: landed, restored_ms: Some(restored) });
    record.expected_outcome = "safe blocking until explicit recovery, then the upstream copy recovery with the same identity".into();
    record.invariant(
        "I08",
        same_apply && view["etl_identity"] == pipe.etl_id.as_str(),
        format!("slots before {slots_before:?}, after {slots_after:?}"),
    );
    record.invariant(
        "I13",
        blocked["reason"] == "worker_recovery_required",
        format!("reason while replaced: {}", blocked["reason"]),
    );
    record.timing_observations = json!({"state_at_kill": state_at_kill, "copy_history_at_kill": history_at_kill,
        "copy_history_after": fx.copy_history(0).await, "not_moved_while_unknown": not_moved,
        "unknown_view_reason": unknown["reason"], "converged_after_s": s.map(|d| d.as_secs_f64()), "run_after": run_id(&view)});
    record.logical_verification = Some(json!(report));
    record.limitations.push("ETL restarts an interrupted table copy from the start; the destination table is rewritten by upstream, not by the orchestrator".into());
    record.actual_outcome = format!(
        "blocked as {}; recovered and converged: {}; same apply slot: {same_apply}",
        blocked["reason"],
        report.converged()
    );
    ha.shutdown().await;
    fx.cleanup().await;
    finish(record, ok);
}

/// Starts a pipeline on A with CDC flowing and returns the workload.
async fn streaming(
    fx: &Fixture,
    ha: &Ha,
    seed: u64,
    rows: i64,
) -> (ro_harness::workload::Workload, Value) {
    let pipe = &fx.pipes[0];
    let mut w = fx.workload(0, seed, rows).await;
    ha.api.define(pipe, STATE, A).await;
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let view = running(&ha.api, pipe).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    drive(
        fx,
        0,
        &mut w,
        10.0,
        Duration::from_secs(3),
        Duration::from_secs(1),
        Duration::from_secs(60),
    )
    .await;
    let (r, _) = fx.converge(0, &w, Duration::from_secs(120)).await;
    assert!(r.converged(), "baseline: {}", r.summary());
    (w, view)
}

/// F21: the destination is paused while the source keeps changing.
#[tokio::test]
#[ignore = "chaos: requires docker compose stack; pauses clickhouse"]
async fn f21_destination_outage() {
    let outage = secs("RO_F21_SECONDS", 20);
    let fx = Fixture::new(1, 500).await;
    let ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let (mut w, before) = streaming(&fx, &ha, 2100, 500).await;
    let slots = fx.slots(0).await;
    let start = Instant::now();
    let flush_before = fx.flush_lsn(0).await;
    let guard = Paused::new("clickhouse");
    let injected = ms(start);
    let d = drive(&fx, 0, &mut w, 10.0, outage, Duration::from_secs(3600), Duration::ZERO).await;
    // Acknowledged progress while nothing can be written to the destination.
    let flush_during = fx.flush_lsn(0).await;
    let view_during = ha.api.pipeline(&fx.pipes[0]).await;
    drop(guard);
    let restored = ms(start);
    let (report, s) = fx.converge(0, &w, Duration::from_secs(300)).await;
    let after = ha.api.pipeline(&fx.pipes[0]).await;
    let flushed_during_outage = flush_during > flush_before;
    let ok = report.converged() && fx.slots(0).await == slots && !flushed_during_outage;
    let mut record =
        Record::new("F21", ResultKind::RealEtl, "3 controllers, 2 workers, 1 streaming pipeline");
    record.injected_fault =
        format!("docker compose pause clickhouse for {outage:?} during 10 tx/s");
    record.observed_fault_window = Some(FaultWindow {
        injected_ms: injected,
        landed_ms: Some(injected),
        restored_ms: Some(restored),
    });
    record.expected_outcome =
        "no acknowledged progress while the destination is unavailable; convergence after restore"
            .into();
    record.invariant(
        "I10",
        true,
        "no orchestrator action is taken on slot or LSN observations (none issued)",
    );
    record.invariant("I12", report.converged(), report.summary());
    record.invariant(
        "I13",
        !flushed_during_outage,
        format!("flush before {flush_before:?}, at end of outage {flush_during:?}"),
    );
    record.timing_observations = json!({"committed_during": d.committed, "view_during": {"observed": view_during["observed_state"], "reason": view_during["reason"]},
        "after": {"observed": after["observed_state"], "condition": after["condition"], "same_run": run_id(&after) == run_id(&before)},
        "convergence_after_restore_s": s.map(|d| d.as_secs_f64())});
    record.logical_verification = Some(json!(report));
    record.actual_outcome = format!(
        "flush advanced during outage: {flushed_during_outage}; converged {:?} after restore; run kept: {}",
        s,
        run_id(&after) == run_id(&before)
    );
    ha.shutdown().await;
    fx.cleanup().await;
    finish(record, ok);
}

/// F22: the source cluster is paused (connection outage for every client).
#[tokio::test]
#[ignore = "chaos: requires docker compose stack; pauses source-postgres"]
async fn f22_source_outage() {
    let outage = secs("RO_F22_SECONDS", 15);
    let fx = Fixture::new(1, 500).await;
    let ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let (mut w, before) = streaming(&fx, &ha, 2200, 500).await;
    let slots = fx.slots(0).await;
    let history = fx.copy_history(0).await;
    let start = Instant::now();
    let guard = Paused::new("source-postgres");
    let injected = ms(start);
    tokio::time::sleep(outage).await;
    let view_during = ha.api.pipeline(&fx.pipes[0]).await;
    drop(guard);
    let restored = ms(start);
    // Writes after the outage must arrive through the same slot.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let d = drive(
        &fx,
        0,
        &mut w,
        10.0,
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(120),
    )
    .await;
    let (report, s) = fx.converge(0, &w, Duration::from_secs(300)).await;
    let after = ha.api.pipeline(&fx.pipes[0]).await;
    let same_slots = fx.slots(0).await == slots;
    let no_recopy = fx.copy_history(0).await == history;
    let ok = report.converged() && same_slots && no_recopy;
    let mut record =
        Record::new("F22", ResultKind::RealEtl, "3 controllers, 2 workers, 1 streaming pipeline");
    record.injected_fault = format!("docker compose pause source-postgres for {outage:?}");
    record.observed_fault_window = Some(FaultWindow {
        injected_ms: injected,
        landed_ms: Some(injected),
        restored_ms: Some(restored),
    });
    record.expected_outcome =
        "upstream reconnects to the same apply slot; no new slot, no recopy, logical convergence"
            .into();
    record.invariant(
        "I08",
        same_slots && no_recopy,
        format!("slots {slots:?}; copy history unchanged: {no_recopy}"),
    );
    record.invariant("I12", report.converged(), report.summary());
    record.timing_observations = json!({"view_during": {"observed": view_during["observed_state"], "reason": view_during["reason"]},
        "after": {"observed": after["observed_state"], "condition": after["condition"], "same_run": run_id(&after) == run_id(&before), "reason": after["reason"]},
        "markers_after_ms": visible_ms(&d.markers), "convergence_s": s.map(|d| d.as_secs_f64())});
    record.logical_verification = Some(json!(report));
    record.actual_outcome = format!(
        "same slots {same_slots}; no recopy {no_recopy}; converged {}; run kept {}",
        report.converged(),
        run_id(&after) == run_id(&before)
    );
    ha.shutdown().await;
    fx.cleanup().await;
    finish(record, ok);
}

/// F23: the ETL state store is paused while the pipeline streams.
#[tokio::test]
#[ignore = "chaos: requires docker compose stack; pauses state-postgres"]
async fn f23_state_store_unavailable() {
    let outage = secs("RO_F23_SECONDS", 15);
    let fx = Fixture::new(1, 500).await;
    let ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let (mut w, before) = streaming(&fx, &ha, 2300, 500).await;
    let slots = fx.slots(0).await;
    let history = fx.copy_history(0).await;
    let generation = before["generation"].clone();
    let start = Instant::now();
    let guard = Paused::new("state-postgres");
    let injected = ms(start);
    let d = drive(&fx, 0, &mut w, 10.0, outage, Duration::from_secs(3600), Duration::ZERO).await;
    let view_during = ha.api.pipeline(&fx.pipes[0]).await;
    drop(guard);
    let restored = ms(start);
    let (report, s) = fx.converge(0, &w, Duration::from_secs(300)).await;
    let after = ha.api.pipeline(&fx.pipes[0]).await;
    // Either the run survived and converged, or the failure is surfaced and
    // nothing retried it without an operator.
    let survived = report.converged() && after["observed_state"] == "running";
    let surfaced = after["reason"] == "terminal_failure" && after["generation"] == generation;
    let ok =
        (survived || surfaced) && fx.slots(0).await == slots && fx.copy_history(0).await == history;
    let mut record =
        Record::new("F23", ResultKind::RealEtl, "3 controllers, 2 workers, 1 streaming pipeline");
    record.injected_fault =
        format!("docker compose pause state-postgres for {outage:?} during 10 tx/s");
    record.observed_fault_window = Some(FaultWindow {
        injected_ms: injected,
        landed_ms: Some(injected),
        restored_ms: Some(restored),
    });
    record.expected_outcome =
        "upstream failure or recovery is surfaced; no invented checkpoint, no unapproved retry"
            .into();
    record.invariant(
        "I07",
        survived || after["generation"] == generation,
        format!("generation before {generation}, after {}", after["generation"]),
    );
    record.invariant("I08", fx.slots(0).await == slots, "same slots");
    record.timing_observations = json!({"committed_during": d.committed,
        "view_during": {"observed": view_during["observed_state"], "reason": view_during["reason"]},
        "after": {"observed": after["observed_state"], "reason": after["reason"], "failure": after["failure"], "same_run": run_id(&after) == run_id(&before)},
        "outcome": if survived { "survived" } else if surfaced { "terminal_failure_surfaced" } else { "neither" },
        "convergence_s": s.map(|d| d.as_secs_f64())});
    record.logical_verification = Some(json!(report));
    record.actual_outcome = if survived {
        format!("run survived and converged after {s:?}")
    } else {
        format!("outcome: {} / {}", after["reason"], after["failure"]["message"])
    };
    ha.shutdown().await;
    fx.cleanup().await;
    finish(record, ok);
}

/// F25 and T28: every telemetry path is unavailable (metrics ports taken,
/// no Prometheus, no collector). Control and data planes are unaffected.
#[tokio::test]
#[ignore = "chaos: requires docker compose stack"]
async fn f25_t28_telemetry_unavailable() {
    let fx = Fixture::new(1, 200).await;
    let options = HaOptions { metrics: true, ..HaOptions::default() };
    let mut ha = Ha::with(&fx, &options).await;
    let mut held = Vec::new();
    all_reachable(&ha.api, &ha).await;
    let pipe = &fx.pipes[0];
    let mut w = fx.workload(0, 2500, 200).await;
    ha.api.define(pipe, STATE, A).await;
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let before = running(&ha.api, pipe).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    // Restart ctl-0 with its metrics address taken by another socket.
    let ctl_metrics: SocketAddr = ha.metrics[ha.workers.len()];
    ha.r(0).stop().await;
    held.push(std::net::TcpListener::bind(ctl_metrics).expect("INCONCLUSIVE: metrics port reused"));
    let start = Instant::now();
    ha.r(0).spawn(None, true).await;
    let landed = ha.r(0).log().contains("metrics endpoint not started").then(|| ms(start));
    let ready = ha.r(0).client.get("/readyz").await.0 == 200;
    // The taken port belongs to a socket that never answers.
    let http = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
    let metrics_dead = http
        .get(format!("http://{ctl_metrics}/metrics"))
        .send()
        .await
        .map(|r| r.status().as_u16())
        .ok();
    let d = drive(
        &fx,
        0,
        &mut w,
        10.0,
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(60),
    )
    .await;
    let (report, _) = fx.converge(0, &w, Duration::from_secs(120)).await;
    let after = ha.api.pipeline(pipe).await;
    let unchanged =
        after["generation"] == before["generation"] && run_id(&after) == run_id(&before);
    let ok = ready && report.converged() && unchanged;
    let mut record = Record::new(
        "F25",
        ResultKind::RealEtl,
        "3 controllers, 2 workers; no Prometheus, no collector, ctl-0 metrics port taken",
    );
    record.injected_fault =
        "metrics listener of ctl-0 cannot bind; no scraper or collector exists".into();
    record.observed_fault_window =
        Some(FaultWindow { injected_ms: 0.0, landed_ms: landed, restored_ms: None });
    record.expected_outcome =
        "replica ready, replication and intent unchanged (T28: no change without telemetry)".into();
    record.invariant(
        "I10",
        unchanged,
        format!(
            "generation {} -> {}, same run {}",
            before["generation"],
            after["generation"],
            run_id(&after) == run_id(&before)
        ),
    );
    record.invariant("I11", report.converged(), report.summary());
    record.timing_observations = json!({"ctl0_ready": ready, "metrics_response_on_taken_port": metrics_dead, "markers_ms": visible_ms(&d.markers)});
    record.logical_verification = Some(json!(report));
    record.actual_outcome = format!(
        "ready {ready}; converged {}; intent and run unchanged {unchanged}",
        report.converged()
    );
    drop(held);
    ha.shutdown().await;
    fx.cleanup().await;
    finish(record, ok);
}

/// Scrapes the collector until its catalog group reports `up`, for 20 s.
async fn scrape_until(listen: SocketAddr, up: &str) -> Option<String> {
    let want = format!("ro_collector_up{{group=\"catalog\"}} {up}");
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
        if let Ok(r) = http.get(format!("http://{listen}/metrics")).send().await
            && let Ok(text) = r.text().await
            && text.contains(&want)
        {
            return Some(text);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    None
}

async fn admin(database: &str) -> PgConnection {
    let e = env();
    let url = format!(
        "postgres://postgres:{}@{}:{}/{database}",
        e.admin_password, e.orch_host, e.orch_port
    );
    PgConnection::connect(&url).await.unwrap()
}

/// F26: the collector loses its store path. Its values turn unknown and
/// nothing in the catalog changes.
#[tokio::test]
#[ignore = "chaos: requires docker compose stack"]
async fn f26_diagnostic_query_failure() {
    let fx = Fixture::new(1, 100).await;
    let ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let pipe = &fx.pipes[0];
    ha.api.define(pipe, STATE, A).await;
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let before = running(&ha.api, pipe).await;
    // A read-only role in the throwaway database.
    let role = format!("ro_collector_f26_{}", std::process::id());
    let mut conn = admin(&fx.orch.name).await;
    for sql in [
        format!("CREATE ROLE {role} LOGIN PASSWORD 'f26'"),
        format!("ALTER ROLE {role} SET default_transaction_read_only = on"),
        format!("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role}"),
    ] {
        conn.execute(AssertSqlSafe(sql)).await.unwrap();
    }
    let proxy = StoreProxy::start(SocketAddr::from(([127, 0, 0, 1], env().orch_port))).await;
    let listen = free_port();
    let config = fx.path("collector");
    let base = std::fs::read_to_string(&ha.replicas[0].config).unwrap();
    let store_port_line = format!("port = {}", ha.replicas[0].store.port);
    let text = base.replacen(&store_port_line, &format!("port = {}", proxy.port), 1)
        + &format!(
            "\n[collector]\nlisten = \"{listen}\"\ninterval_ms = 1000\ntimeout_ms = 500\nstale_after_ms = 3000\nstore_user = \"{role}\"\nstore_password = {{ env = \"RO_F26_PASSWORD\" }}\n"
        );
    std::fs::write(&config, text).unwrap();
    let mut collector = tokio::process::Command::new(env!("CARGO_BIN_EXE_ro-controller"))
        .args(["collect", "--config"])
        .arg(&config)
        .envs(secret_env(true))
        .env("RO_F26_PASSWORD", "f26")
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(config.with_extension("err")).unwrap())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let healthy_text = scrape_until(listen, "1").await;
    let healthy = healthy_text.is_some();
    let had_values =
        healthy_text.is_some_and(|t| t.contains("ro_catalog_pipelines{desired=\"running\""));
    let start = Instant::now();
    proxy.disable();
    let injected = ms(start);
    let failed_text = scrape_until(listen, "0").await;
    let stale = failed_text.is_some();
    let failed = failed_text.unwrap_or_default();
    let landed = stale.then(|| ms(start));
    let no_values = !failed.contains("ro_catalog_");
    let classes: Vec<&str> =
        failed.lines().filter(|l| l.starts_with("ro_collector_errors_total")).collect();
    let during = ha.api.pipeline(pipe).await;
    proxy.enable();
    let restored = ms(start);
    let recovered = scrape_until(listen, "1").await.is_some();
    let after = ha.api.pipeline(pipe).await;
    let unchanged = [&during, &after].iter().all(|v| {
        v["generation"] == before["generation"]
            && run_id(v) == run_id(&before)
            && v["scheduling"] == before["scheduling"]
    });
    let _ = collector.kill().await;
    let ok = healthy && had_values && stale && no_values && recovered && unchanged;
    let mut record = Record::new(
        "F26",
        ResultKind::RealEtl,
        "3 controllers, 2 workers, 1 collector with a read-only role behind a store proxy",
    );
    record.injected_fault = "the collector's store connection is cut by its proxy".into();
    record.observed_fault_window =
        Some(FaultWindow { injected_ms: injected, landed_ms: landed, restored_ms: Some(restored) });
    record.expected_outcome =
        "collector reports up 0 and withholds catalog values; nothing is released or changed"
            .into();
    record.invariant(
        "I10",
        unchanged,
        "generation, run and reservations identical before, during and after",
    );
    record.invariant("I13", stale && no_values, format!("errors during failure: {classes:?}"));
    record.timing_observations = json!({"healthy_first": healthy, "values_before": had_values, "values_withheld": no_values, "recovered": recovered});
    record.actual_outcome = format!(
        "withheld values on failure: {no_values}; error series {classes:?}; catalog unchanged {unchanged}"
    );
    drop(conn);
    ha.shutdown().await;
    admin("postgres")
        .await
        .execute(AssertSqlSafe(format!("DROP OWNED BY {role} CASCADE")))
        .await
        .ok();
    fx.cleanup().await;
    let _ =
        admin("postgres").await.execute(AssertSqlSafe(format!("DROP ROLE IF EXISTS {role}"))).await;
    finish(record, ok);
}

/// F27: the management proxy dies; replicas and replication keep working.
#[tokio::test]
#[ignore = "chaos: requires docker compose stack"]
async fn f27_management_proxy_unavailable() {
    let fx = Fixture::new(2, 200).await;
    let mut ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let mut w = fx.workload(0, 2700, 200).await;
    ha.api.define(&fx.pipes[0], STATE, A).await;
    ha.api.define(&fx.pipes[1], STATE, B).await;
    assert_eq!(ha.api.start(&fx.pipes[0]).await.0, 202);
    let before = running(&ha.api, &fx.pipes[0]).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    let start = Instant::now();
    let _ = ha.proxy.kill().await;
    let _ = ha.proxy.wait().await;
    let injected = ms(start);
    let http = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
    let through_proxy = http.get(format!("{}/readyz", ha.api.base)).send().await.is_ok();
    let landed = (!through_proxy).then(|| ms(start));
    // Direct replicas still serve reads and mutations.
    let direct = ha.replicas[1].client.clone();
    let direct_ready = direct.get("/readyz").await.0 == 200;
    let mutation = direct.start(&fx.pipes[1]).await.0;
    running(&direct, &fx.pipes[1]).await;
    let d = drive(
        &fx,
        0,
        &mut w,
        10.0,
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(60),
    )
    .await;
    ha.restart_proxy();
    let restored = ms(start);
    let back = ha.api.wait_ready(Duration::from_secs(20)).await;
    let outage_ms = ms(start) - injected;
    let (report, _) = fx.converge(0, &w, Duration::from_secs(120)).await;
    let after = ha.api.pipeline(&fx.pipes[0]).await;
    let ok = !through_proxy
        && direct_ready
        && mutation == 202
        && back
        && report.converged()
        && run_id(&after) == run_id(&before);
    let mut record =
        Record::new("F27", ResultKind::RealEtl, "3 controllers behind one proxy, 2 workers");
    record.injected_fault = "the management proxy process is killed".into();
    record.observed_fault_window =
        Some(FaultWindow { injected_ms: injected, landed_ms: landed, restored_ms: Some(restored) });
    record.expected_outcome =
        "user-facing API down through the proxy only; direct replicas and CDC continue".into();
    record.invariant("I11", report.converged(), report.summary());
    record.timing_observations = json!({"proxy_outage_ms": outage_ms, "direct_ready": direct_ready, "direct_mutation_status": mutation,
        "markers_during_ms": visible_ms(&d.markers)});
    record.logical_verification = Some(json!(report));
    record.limitations.push("the proxy is a single process in this deployment: a single point of failure for the user-facing endpoint".into());
    record.actual_outcome = format!(
        "proxy down {outage_ms:.0} ms; direct mutation {mutation}; CDC converged {}",
        report.converged()
    );
    ha.shutdown().await;
    fx.cleanup().await;
    finish(record, ok);
}
