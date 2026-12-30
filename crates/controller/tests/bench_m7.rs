//! M7 benchmarks B01–B11 on the local Compose stack: real `ro-controller`
//! and `ro-worker` processes, Supabase ETL into ClickHouse. Each run writes
//! an evidence record with raw samples to `$RO_EVIDENCE_DIR` (default
//! `target/evidence/adhoc`) and prints a one-line summary.
//!
//! Defaults are short so the suite fits a laptop; raise them with the
//! `RO_B*` variables documented in docs/benchmark-report.md. Results are
//! evidence about this local configuration only.
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test bench_m7 -- --ignored --test-threads=1 --nocapture

mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use ro_harness::{
    evidence::{FaultWindow, Record, ResultKind},
    stats::{Summary, variation},
    timing::{OpenLoopReport, Outcome, open_loop},
};
use serde_json::{Value, json};
use support::{
    Fixture, Pipe,
    data::{Drive, Resources, drive, evidence_dir, num, resources, secs, visible_ms},
    ha::{A, B, C, CONVERGE, Ha, HaOptions, all_reachable, running},
    run_id, wait_until,
};

const STATE: &str = "etl-state-it";

fn reps() -> u64 {
    num("RO_REPS", 3)
}

fn finish(mut record: Record, ok: bool, line: &str) {
    record.conclude(ok);
    let path = record.write_in(&evidence_dir()).unwrap();
    eprintln!(
        "{}: {} {line}\n  evidence: {}",
        record.scenario_id,
        record.final_status.as_str(),
        path.display()
    );
    assert!(ok, "{}: {line}", record.scenario_id);
}

fn drive_json(d: &Drive) -> Value {
    json!({
        "offered_rate": d.offered_rate, "achieved_rate": d.achieved_rate, "seconds": d.seconds,
        "scheduled": d.scheduled, "dropped": d.dropped, "committed": d.committed,
        "rolled_back": d.rolled_back, "ambiguous": d.ambiguous,
        "scheduling_delay_ms": Summary::of(&d.scheduling_delay_ms),
        "marker_visible_upper_ms": Summary::of(&visible_ms(&d.markers)),
        "markers_timed_out": d.markers.iter().filter(|m| m.timed_out).count(),
        "markers": d.markers,
    })
}

fn delta(before: Option<Resources>, after: Option<Resources>) -> Value {
    match (before, after) {
        (Some(b), Some(a)) => json!({"cpu_s": a.cpu_s - b.cpu_s, "rss_kb": a.rss_kb}),
        _ => Value::Null,
    }
}

/// Starts `pipe` on `worker` and returns (management convergence, view).
async fn start_on(ha: &Ha, pipe: &Pipe, worker: &str) -> (Duration, Value) {
    ha.api.define(pipe, STATE, worker).await;
    let t = Instant::now();
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let view = running(&ha.api, pipe).await;
    (t.elapsed(), view)
}

/// B01: one controller, one worker, one pipeline. Initial sync, then steady
/// CDC with markers, then full logical verification.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b01_real_etl_baseline() {
    let rows = num("RO_B01_ROWS", 20_000) as i64;
    let rate = num("RO_B01_RATE", 20) as f64;
    let duration = secs("RO_B01_SECONDS", 30);
    let mut runs = Vec::new();
    let mut ok = true;
    for rep in 0..reps() {
        let fx = Fixture::new(1, rows).await;
        let options =
            HaOptions { workers: vec![(A, 2)], replicas: 1, started: 1, ..HaOptions::default() };
        let ha = Ha::with(&fx, &options).await;
        all_reachable(&ha.api, &ha).await;
        let mut w = fx.workload(0, 100 + rep, rows).await;
        let t = Instant::now();
        let (start_s, _) = start_on(&ha, &fx.pipes[0], A).await;
        fx.wait_initial_sync_done(0, Duration::from_secs(600)).await;
        let sync_s = t.elapsed();
        let (initial, initial_s) = fx.converge(0, &w, Duration::from_secs(600)).await;
        let worker = ha.workers[A].pid();
        let ctl = ha.replicas[0].pid();
        let (wb, cb) = (resources(worker), resources(ctl));
        let d =
            drive(&fx, 0, &mut w, rate, duration, Duration::from_secs(1), Duration::from_secs(60))
                .await;
        let (wa, ca) = (resources(worker), resources(ctl));
        let (report, converge_s) = fx.converge(0, &w, Duration::from_secs(120)).await;
        ok &= initial.converged() && report.converged();
        runs.push(json!({
            "rep": rep, "rows": rows,
            "start_to_running_s": start_s.as_secs_f64(),
            "start_to_sync_done_s": sync_s.as_secs_f64(),
            "initial_converged_s": initial_s.map(|d| d.as_secs_f64() + sync_s.as_secs_f64()),
            "cdc": drive_json(&d),
            "post_quiesce_convergence_s": converge_s.map(|d| d.as_secs_f64()),
            "verification": report, "worker": delta(wb, wa), "controller": delta(cb, ca),
        }));
        ha.shutdown().await;
        fx.cleanup().await;
    }
    let syncs: Vec<f64> = runs.iter().filter_map(|r| r["start_to_sync_done_s"].as_f64()).collect();
    let achieved: Vec<f64> =
        runs.iter().filter_map(|r| r["cdc"]["achieved_rate"].as_f64()).collect();
    let mut record = Record::new(
        "B01",
        ResultKind::RealEtl,
        "1 controller, 1 worker, 1 pipeline, pg-east -> ClickHouse",
    );
    record.preconditions = vec![
        format!("{rows} seed rows"),
        format!("CDC {rate} tx/s for {duration:?}, mixed insert/update/delete, 1 marker/s"),
    ];
    record.expected_outcome = "initial sync and CDC converge logically".into();
    record.timing_observations = json!({"runs": runs, "sync_s": Summary::of(&syncs), "sync_variation": variation(&syncs), "achieved_rate_variation": variation(&achieved)});
    record.actual_outcome = format!(
        "sync {} ; CDC achieved {}",
        Summary::of(&syncs).short("s"),
        Summary::of(&achieved).short("tx/s")
    );
    record.logical_verification =
        Some(json!(runs.iter().map(|r| r["verification"].clone()).collect::<Vec<_>>()));
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// B02: three controllers, three workers, four pipelines on two source
/// clusters, streaming at once.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b02_concurrent_replication() {
    let rows = num("RO_B02_ROWS", 2_000) as i64;
    let rate = num("RO_B02_RATE", 10) as f64;
    let duration = secs("RO_B02_SECONDS", 30);
    let fx = Fixture::split(2, 2, rows).await;
    let options = HaOptions { workers: vec![(A, 2), (B, 2), (C, 2)], ..HaOptions::default() };
    let ha = Ha::with(&fx, &options).await;
    all_reachable(&ha.api, &ha).await;
    let placement = [A, B, C, A];
    let mut workloads = Vec::new();
    let mut starts = Vec::new();
    for (i, pipe) in fx.pipes.iter().enumerate() {
        // Each through a different replica.
        let c = &ha.replicas[i % 3].client;
        c.define(pipe, STATE, placement[i]).await;
        let t = Instant::now();
        assert_eq!(c.start(pipe).await.0, 202);
        running(c, pipe).await;
        starts.push(t.elapsed().as_secs_f64());
        workloads.push(fx.workload(i, 200 + i as u64, rows).await);
    }
    for i in 0..fx.pipes.len() {
        fx.wait_initial_sync_done(i, Duration::from_secs(300)).await;
    }
    let pids: Vec<Option<u32>> = [A, B, C].iter().map(|w| ha.workers[*w].pid()).collect();
    let before: Vec<Option<Resources>> = pids.iter().map(|p| resources(*p)).collect();
    let drives = futures_util::future::join_all(workloads.iter_mut().enumerate().map(|(i, w)| {
        drive(&fx, i, w, rate, duration, Duration::from_secs(1), Duration::from_secs(60))
    }))
    .await;
    let after: Vec<Option<Resources>> = pids.iter().map(|p| resources(*p)).collect();
    let mut ok = true;
    let mut verification = Vec::new();
    for (i, w) in workloads.iter().enumerate() {
        let (r, s) = fx.converge(i, w, Duration::from_secs(120)).await;
        ok &= r.converged();
        verification
            .push(json!({"pipeline": i, "report": r, "convergence_s": s.map(|d| d.as_secs_f64())}));
    }
    let all_markers: Vec<f64> = drives.iter().flat_map(|d| visible_ms(&d.markers)).collect();
    let mut record = Record::new(
        "B02",
        ResultKind::RealEtl,
        "3 controllers, 3 workers (limit 2), 4 pipelines on pg-east and pg-west",
    );
    record.preconditions = vec![
        format!("{rows} seed rows each"),
        format!("{rate} tx/s per pipeline for {duration:?}"),
    ];
    record.expected_outcome = "independent pipelines converge concurrently".into();
    record.timing_observations = json!({
        "start_to_running_s": starts, "drives": drives.iter().map(drive_json).collect::<Vec<_>>(),
        "worker_resources": before.iter().zip(&after).map(|(b, a)| delta(*b, *a)).collect::<Vec<_>>(),
    });
    record.logical_verification = Some(json!(verification));
    record.actual_outcome = format!(
        "aggregate {:.1} tx/s committed; marker visibility {}",
        drives.iter().map(|d| d.achieved_rate).sum::<f64>(),
        Summary::of(&all_markers).short("ms")
    );
    ha.shutdown().await;
    fx.cleanup().await;
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// Synthetic catalog records: definitions only, never started.
fn synthetic(fx: &Fixture, n: usize) -> Vec<Pipe> {
    (0..n)
        .map(|i| Pipe {
            id: format!("syn-{}-{i}", fx.suffix),
            etl_id: format!("syn{}p{i}", fx.suffix),
            table: format!("syn{}t{i}", fx.suffix),
            publication: format!("syn{}pub{i}", fx.suffix),
            ch_db: format!("syn{}d{i}", fx.suffix),
            west: false,
        })
        .collect()
}

async fn create_catalog(ha: &Ha, pipes: &[Pipe]) -> f64 {
    let t = Instant::now();
    for chunk in pipes.chunks(16) {
        let results = futures_util::future::join_all(chunk.iter().enumerate().map(|(k, p)| {
            let c = &ha.replicas[k % ha.replicas.len()].client;
            async move { c.create(p, STATE).await.0 }
        }))
        .await;
        assert!(results.iter().all(|s| *s == 201), "{results:?}");
    }
    pipes.len() as f64 / t.elapsed().as_secs_f64()
}

/// Open-loop management load: 80 % reads, 20 % keyed stops (durable no-ops),
/// rotating over `bases`.
async fn management_load(
    bases: Vec<String>,
    ids: Arc<Vec<String>>,
    rate: f64,
    duration: Duration,
) -> OpenLoopReport {
    let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    let run =
        format!("{:x}", std::process::id() as u64 ^ Instant::now().elapsed().as_nanos() as u64);
    open_loop(rate, duration, 256, move |i| {
        let base = bases[i as usize % bases.len()].clone();
        let id = ids[(i as usize * 7919) % ids.len()].clone();
        let http = http.clone();
        let key = format!("b03-{run}-{i}");
        async move {
            let req = if i % 5 == 0 {
                http.post(format!("{base}/v1/pipelines/{id}/stop")).header("Idempotency-Key", key)
            } else {
                http.get(format!("{base}/v1/pipelines/{id}"))
            };
            match req.send().await {
                Ok(r) if r.status().is_success() => Outcome::Ok,
                Ok(r) if r.status().as_u16() == 409 => Outcome::Rejected,
                Ok(_) => Outcome::Failed,
                Err(e) if e.is_timeout() => Outcome::TimedOut,
                Err(_) => Outcome::Failed,
            }
        }
    })
    .await
}

fn load_json(r: &OpenLoopReport) -> Value {
    json!({
        "offered_rate": r.offered_rate, "achieved_rate": r.achieved_rate, "scheduled": r.scheduled,
        "issued": r.issued, "dropped": r.dropped, "ok": r.ok, "rejected": r.rejected,
        "failed": r.failed, "timed_out": r.timed_out,
        "latency_ms": Summary::of(&r.latency_ms), "service_ms": Summary::of(&r.service_ms),
        "scheduling_delay_ms": Summary::of(&r.scheduling_delay_ms),
    })
}

fn rates(name: &str, default: &str) -> Vec<f64> {
    std::env::var(name)
        .unwrap_or_else(|_| default.into())
        .split(',')
        .filter_map(|r| r.parse().ok())
        .collect()
}

/// B03: management throughput over synthetic catalogs of several sizes.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b03_management_throughput() {
    let sizes: Vec<usize> = rates("RO_B03_SIZES", "100,1000").iter().map(|s| *s as usize).collect();
    let stage = secs("RO_B03_STAGE_SECONDS", 10);
    let mut results = Vec::new();
    let mut ok = true;
    for size in sizes {
        let fx = Fixture::new(0, 0).await;
        let options = HaOptions { workers: vec![(A, 2)], ..HaOptions::default() };
        let ha = Ha::with(&fx, &options).await;
        let pipes = synthetic(&fx, size);
        let create_rate = create_catalog(&ha, &pipes).await;
        let ids = Arc::new(pipes.iter().map(|p| p.id.clone()).collect::<Vec<_>>());
        let bases: Vec<String> = ha.replicas.iter().map(|r| r.client.base.clone()).collect();
        let mut stages = Vec::new();
        for rate in rates("RO_B03_RATES", "50,200,500") {
            let r = management_load(bases.clone(), Arc::clone(&ids), rate, stage).await;
            let saturated = r.failed + r.timed_out > r.scheduled / 10 || r.dropped > 0;
            stages.push(load_json(&r));
            // Stop raising the load past saturation.
            if saturated {
                break;
            }
        }
        // Every no-op stop kept the records stopped; nothing was started.
        let view = ha.api.get(&format!("/v1/pipelines/{}", ids[0])).await.1;
        ok &= view["desired_state"] == "stopped" && view["generation"] == 1;
        results.push(
            json!({"catalog_records": size, "create_rate_per_s": create_rate, "stages": stages}),
        );
        ha.shutdown().await;
        fx.cleanup().await;
    }
    let mut record = Record::new(
        "B03",
        ResultKind::SyntheticCatalog,
        "3 controllers (direct, rotating), 1 worker, synthetic records only",
    );
    record.preconditions = vec![
        "catalog records are definitions only: no ETL runtime or slot".into(),
        format!("open loop, {stage:?} per stage, 80% GET / 20% keyed POST stop"),
    ];
    record.expected_outcome = "reported rates, latency and errors per stage".into();
    record.timing_observations = json!(results);
    record.actual_outcome = results
        .iter()
        .map(|r| {
            let last = r["stages"].as_array().and_then(|s| s.last()).cloned().unwrap_or_default();
            format!(
                "{} records: up to {:.0} req/s achieved at {} offered",
                r["catalog_records"],
                last["achieved_rate"].as_f64().unwrap_or(0.0),
                last["offered_rate"]
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// B04: identical management load against one replica and against three.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b04_control_plane_scaling() {
    let size = num("RO_B04_RECORDS", 1000) as usize;
    let rate = num("RO_B04_RATE", 300) as f64;
    let duration = secs("RO_B04_SECONDS", 15);
    let mut by_topology = Vec::new();
    for rep in 0..reps() {
        for replicas in [1usize, 3] {
            let fx = Fixture::new(0, 0).await;
            let options = HaOptions {
                workers: vec![(A, 2)],
                replicas,
                started: replicas,
                ..HaOptions::default()
            };
            let ha = Ha::with(&fx, &options).await;
            let pipes = synthetic(&fx, size);
            create_catalog(&ha, &pipes).await;
            let ids = Arc::new(pipes.iter().map(|p| p.id.clone()).collect::<Vec<_>>());
            let bases: Vec<String> = ha.replicas.iter().map(|r| r.client.base.clone()).collect();
            let r = management_load(bases, ids, rate, duration).await;
            by_topology.push(json!({"rep": rep, "replicas": replicas, "store_pool_connections": replicas * 8, "load": load_json(&r)}));
            ha.shutdown().await;
            fx.cleanup().await;
        }
    }
    let p95 = |n: u64| -> Vec<f64> {
        by_topology
            .iter()
            .filter(|r| r["replicas"] == n)
            .filter_map(|r| r["load"]["latency_ms"]["p95"].as_f64())
            .collect()
    };
    let mut record = Record::new(
        "B04",
        ResultKind::SyntheticCatalog,
        "1 vs 3 controllers, same load and catalog",
    );
    record.preconditions = vec![
        format!("{size} synthetic records"),
        format!("{rate} req/s open loop for {duration:?}"),
        "store pool: 8 connections per replica, so the total budget changes (8 vs 24)".into(),
    ];
    record.expected_outcome = "a measured comparison, no target".into();
    record.timing_observations = json!(by_topology);
    record.actual_outcome = format!(
        "p95 latency, 1 replica: {} ; 3 replicas: {}",
        Summary::of(&p95(1)).short("ms"),
        Summary::of(&p95(3)).short("ms")
    );
    let line = record.actual_outcome.clone();
    finish(record, true, &line);
}

/// B05: four pipelines contend for two execution units; releasing a unit by
/// a confirmed stop admits the next queued pipeline.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b05_saturated_capacity() {
    let fx = Fixture::new(4, 500).await;
    let options = HaOptions { workers: vec![(A, 1), (B, 1)], ..HaOptions::default() };
    let ha = Ha::with(&fx, &options).await;
    all_reachable(&ha.api, &ha).await;
    for pipe in &fx.pipes {
        assert_eq!(ha.api.create(pipe, STATE).await.0, 201);
    }
    let t = Instant::now();
    for (i, pipe) in fx.pipes.iter().enumerate() {
        assert_eq!(ha.replicas[i % 3].client.start(pipe).await.0, 202);
    }
    let running_count = || async {
        let mut n = 0;
        for p in &fx.pipes {
            if ha.api.pipeline(p).await["observed_state"] == "running" {
                n += 1;
            }
        }
        n
    };
    assert!(wait_until(CONVERGE, || async { running_count().await == 2 }).await, "two admitted");
    let admit_two_s = t.elapsed().as_secs_f64();
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (_, queue) = ha.api.get("/v1/scheduling/queue").await;
    let waiting: Vec<&Pipe> = {
        let mut v = Vec::new();
        for p in &fx.pipes {
            if ha.api.pipeline(p).await["observed_state"] != "running" {
                v.push(p);
            }
        }
        v
    };
    let still_two = running_count().await == 2;
    // Release: stop one running pipeline, measure until a waiting one runs.
    let victim = {
        let mut found = None;
        for p in &fx.pipes {
            if ha.api.pipeline(p).await["observed_state"] == "running" {
                found = Some(p);
                break;
            }
        }
        found.unwrap()
    };
    let t = Instant::now();
    assert_eq!(ha.api.stop(victim).await.0, 202);
    let progressed = wait_until(CONVERGE, || async {
        for p in &waiting {
            if ha.api.pipeline(p).await["observed_state"] == "running" {
                return true;
            }
        }
        false
    })
    .await;
    let release_to_admit_s = t.elapsed().as_secs_f64();
    let ok = still_two && progressed && waiting.len() == 2;
    let mut record = Record::new(
        "B05",
        ResultKind::RealEtl,
        "3 controllers, 2 workers with limit 1, 4 pipelines",
    );
    record.expected_outcome =
        "exactly two admitted while saturated; a confirmed stop admits the next".into();
    record.timing_observations = json!({"start_to_two_running_s": admit_two_s, "stop_to_next_running_s": release_to_admit_s, "queue": queue});
    record.actual_outcome = format!(
        "2 admitted after {admit_two_s:.1}s; next admitted {release_to_admit_s:.1}s after the stop"
    );
    ha.shutdown().await;
    fx.cleanup().await;
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// B06: stepped CDC rates on one pipeline with marker probes.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b06_sustained_cdc() {
    let steps = rates("RO_B06_RATES", "10,50,100");
    let step = secs("RO_B06_STEP_SECONDS", 20);
    let mut runs = Vec::new();
    let mut ok = true;
    for rep in 0..reps() {
        let fx = Fixture::new(1, 1000).await;
        let options =
            HaOptions { workers: vec![(A, 2)], replicas: 1, started: 1, ..HaOptions::default() };
        let ha = Ha::with(&fx, &options).await;
        all_reachable(&ha.api, &ha).await;
        let mut w = fx.workload(0, 600 + rep, 1000).await;
        start_on(&ha, &fx.pipes[0], A).await;
        fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
        fx.converge(0, &w, Duration::from_secs(120)).await;
        let mut stages = Vec::new();
        for rate in &steps {
            let before = resources(ha.workers[A].pid());
            let d =
                drive(&fx, 0, &mut w, *rate, step, Duration::from_secs(1), Duration::from_secs(60))
                    .await;
            let after = resources(ha.workers[A].pid());
            let lag = fx.restart_distance(0).await;
            let p95 = Summary::of(&visible_ms(&d.markers)).p95;
            let stop = d.dropped * 10 > d.scheduled || d.markers.iter().any(|m| m.timed_out);
            stages.push(json!({"cdc": drive_json(&d), "worker": delta(before, after), "restart_distance_bytes": lag, "marker_p95_ms": p95}));
            if stop {
                break;
            }
        }
        let (report, s) = fx.converge(0, &w, Duration::from_secs(180)).await;
        ok &= report.converged();
        runs.push(json!({"rep": rep, "stages": stages, "verification": report, "convergence_s": s.map(|d| d.as_secs_f64())}));
        ha.shutdown().await;
        fx.cleanup().await;
    }
    let mut record = Record::new("B06", ResultKind::RealEtl, "1 controller, 1 worker, 1 pipeline");
    record.preconditions = vec![
        format!("rates {steps:?} tx/s, {step:?} each, single writer, markers 1/s"),
        "a stage stops the ramp when >10% of writes drop or a marker times out".into(),
    ];
    record.expected_outcome = "logical convergence after every ramp".into();
    record.timing_observations = json!(runs);
    record.logical_verification =
        Some(json!(runs.iter().map(|r| r["verification"].clone()).collect::<Vec<_>>()));
    record.actual_outcome = steps
        .iter()
        .enumerate()
        .map(|(k, rate)| {
            let achieved: Vec<f64> = runs
                .iter()
                .filter_map(|r| r["stages"][k]["cdc"]["achieved_rate"].as_f64())
                .collect();
            let p95: Vec<f64> =
                runs.iter().filter_map(|r| r["stages"][k]["marker_p95_ms"].as_f64()).collect();
            format!(
                "{rate}/s -> {} achieved, marker p95 {}",
                Summary::of(&achieved).short("tx/s"),
                Summary::of(&p95).short("ms")
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// Unpauses a container even if the test panics.
struct Paused(&'static str);

impl Paused {
    fn new(service: &'static str) -> Self {
        let ok = std::process::Command::new("docker")
            .args(["compose", "pause", service])
            .status()
            .unwrap()
            .success();
        assert!(ok, "cannot pause {service}");
        Self(service)
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker").args(["compose", "unpause", self.0]).status();
    }
}

/// B07: the destination is paused while the source keeps writing; measure
/// retained WAL and catch-up after restoration.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack; pauses the clickhouse service"]
async fn b07_backlog_and_catch_up() {
    let pause = secs("RO_B07_PAUSE_SECONDS", 20);
    let rate = num("RO_B07_RATE", 20) as f64;
    let fx = Fixture::new(1, 1000).await;
    let options =
        HaOptions { workers: vec![(A, 2)], replicas: 1, started: 1, ..HaOptions::default() };
    let ha = Ha::with(&fx, &options).await;
    all_reachable(&ha.api, &ha).await;
    let mut w = fx.workload(0, 700, 1000).await;
    let (_, before_view) = start_on(&ha, &fx.pipes[0], A).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    fx.converge(0, &w, Duration::from_secs(120)).await;
    let slot_before = fx.slots(0).await;
    let distance_before = fx.restart_distance(0).await;
    let start = Instant::now();
    let guard = Paused::new("clickhouse");
    let injected = start.elapsed().as_secs_f64() * 1e3;
    let mut distances = Vec::new();
    let mut d_total = Drive::default();
    let ticks = pause.as_secs().max(1);
    for _ in 0..ticks {
        let d = drive(
            &fx,
            0,
            &mut w,
            rate,
            Duration::from_secs(1),
            Duration::from_secs(3600),
            Duration::ZERO,
        )
        .await;
        d_total.committed += d.committed;
        d_total.scheduled += d.scheduled;
        distances.push(fx.restart_distance(0).await);
    }
    drop(guard);
    let restored = start.elapsed().as_secs_f64() * 1e3;
    let restored_at = Instant::now();
    let (report, catch_up) = fx.converge(0, &w, Duration::from_secs(300)).await;
    let after_view = ha.api.pipeline(&fx.pipes[0]).await;
    let distance_after = fx.restart_distance(0).await;
    let same_slot = fx.slots(0).await == slot_before;
    let same_run = run_id(&after_view) == run_id(&before_view);
    let ok = report.converged() && same_slot;
    let max = distances.iter().flatten().max().copied();
    let mut record = Record::new(
        "B07",
        ResultKind::RealEtl,
        "1 controller, 1 worker, 1 pipeline; clickhouse service paused",
    );
    record.injected_fault =
        format!("docker compose pause clickhouse for {pause:?} while writing {rate} tx/s");
    record.observed_fault_window = Some(FaultWindow {
        injected_ms: injected,
        landed_ms: Some(injected),
        restored_ms: Some(restored),
    });
    record.expected_outcome = "WAL is retained on the same slot during the outage and the destination catches up after it".into();
    record.timing_observations = json!({
        "committed_during_outage": d_total.committed, "restart_distance_before": distance_before,
        "restart_distance_during": distances, "restart_distance_after": distance_after,
        "catch_up_after_restore_s": catch_up.map(|d| d.as_secs_f64()), "restore_to_check_s": restored_at.elapsed().as_secs_f64(),
        "same_run": same_run, "observed_state_after": after_view["observed_state"], "condition_after": after_view["condition"],
    });
    record.logical_verification = Some(json!(report));
    record.limitations.push("ETL's own retry behaviour decides whether the run survives the outage; the run identity is recorded, not required".into());
    record.actual_outcome = format!(
        "max retained {max:?} bytes; full convergence {catch_up:?} after restore; same slot {same_slot}; same run {same_run}"
    );
    ha.shutdown().await;
    fx.cleanup().await;
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// B08: planned handover of a streaming pipeline under writes.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b08_planned_relocation() {
    let rate = num("RO_B08_RATE", 20) as f64;
    let fx = Fixture::new(1, 2000).await;
    let ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let pipe = &fx.pipes[0];
    let mut w = fx.workload(0, 800, 2000).await;
    let (_, before) = start_on(&ha, pipe, A).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    fx.converge(0, &w, Duration::from_secs(120)).await;
    let slots_before = fx.slots(0).await;
    let a = &before["assignment"];
    let body = json!({"mode": "planned", "target_worker_id": B, "expected_assignment_id": a["assignment_id"],
        "expected_assignment_generation": a["assignment_generation"], "request_id": "b08", "reason": "b08 relocation"});
    let writing = Arc::new(AtomicBool::new(true));
    let mut phases: Vec<(String, f64)> = Vec::new();
    let mut distances = Vec::new();
    let start = Instant::now();
    let handover = async {
        let (status, h) =
            ha.api.post(&format!("/v1/pipelines/{}/handover", pipe.id), Some(body)).await;
        assert_eq!(status, 202, "{h}");
        let id = h["handover_id"].as_str().unwrap().to_owned();
        let deadline = Instant::now() + CONVERGE * 2;
        loop {
            let view = ha.api.get(&format!("/v1/handovers/{id}")).await.1;
            let phase = view["phase"].as_str().unwrap_or("").to_owned();
            if phases.last().map(|p| &p.0) != Some(&phase) {
                phases.push((phase.clone(), start.elapsed().as_secs_f64()));
            }
            distances.push(fx.restart_distance(0).await);
            if matches!(phase.as_str(), "completed" | "cancelled")
                || view["blocker"].is_string()
                || Instant::now() > deadline
            {
                writing.store(false, Ordering::SeqCst);
                return view;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let writes = async {
        let mut d = Drive::default();
        while writing.load(Ordering::SeqCst) {
            let part = drive(
                &fx,
                0,
                &mut w,
                rate,
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(90),
            )
            .await;
            d.committed += part.committed;
            d.markers.extend(part.markers);
        }
        d
    };
    let (view, d) = tokio::join!(handover, writes);
    let completed = view["phase"] == "completed";
    let after = running(&ha.api, pipe).await;
    let (report, catch_up) = fx.converge(0, &w, Duration::from_secs(180)).await;
    let same_slots = fx.slots(0).await == slots_before;
    let ok = completed && report.converged() && same_slots && after["assignment"]["worker_id"] == B;
    let mut record = Record::new(
        "B08",
        ResultKind::RealEtl,
        "3 controllers, 2 workers, 1 streaming pipeline A -> B",
    );
    record.preconditions = vec![format!("{rate} tx/s during the move")];
    record.expected_outcome =
        "handover completes with the same slot identity and the destination catches up".into();
    record.timing_observations = json!({
        "phases_s": phases, "restart_distance_bytes": distances, "committed_during": d.committed,
        "marker_visible_upper_ms": Summary::of(&visible_ms(&d.markers)), "markers": d.markers,
        "run_before": run_id(&before), "run_after": run_id(&after), "assignment_after": after["assignment"],
        "catch_up_s": catch_up.map(|d| d.as_secs_f64()), "handover": view,
    });
    record.logical_verification = Some(json!(report));
    let total = phases.last().map_or(0.0, |p| p.1);
    record.actual_outcome = format!(
        "phases {:?} in {total:.1}s; same slots {same_slots}; max retained {:?} bytes",
        phases.iter().map(|p| p.0.as_str()).collect::<Vec<_>>(),
        distances.iter().flatten().max()
    );
    ha.shutdown().await;
    fx.cleanup().await;
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// Probes `GET /readyz`-backed reads through `base` at `rate` until stopped.
fn probe_api(
    base: String,
    path: String,
    rate: f64,
    duration: Duration,
) -> tokio::task::JoinHandle<OpenLoopReport> {
    let http = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
    tokio::spawn(open_loop(rate, duration, 64, move |_| {
        let req = http.get(format!("{base}{path}"));
        async move {
            match req.send().await {
                Ok(r) if r.status().is_success() => Outcome::Ok,
                Ok(_) => Outcome::Failed,
                Err(e) if e.is_timeout() => Outcome::TimedOut,
                Err(_) => Outcome::Failed,
            }
        }
    }))
}

/// B09: kill one controller during CDC and API load.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b09_controller_crash_under_load() {
    let duration = secs("RO_B09_SECONDS", 30);
    let fx = Fixture::new(2, 500).await;
    let mut ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let mut w = fx.workload(0, 900, 500).await;
    let (_, before) = start_on(&ha, &fx.pipes[0], A).await;
    ha.api.define(&fx.pipes[1], STATE, B).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    let path = format!("/v1/pipelines/{}", fx.pipes[0].id);
    let probe = probe_api(ha.api.base.clone(), path, 20.0, duration);
    let start = Instant::now();
    let (d, kill) = tokio::join!(
        drive(&fx, 0, &mut w, 20.0, duration, Duration::from_secs(1), Duration::from_secs(60)),
        async {
            tokio::time::sleep(duration / 3).await;
            let at = start.elapsed().as_secs_f64() * 1e3;
            ha.r(0).kill().await;
            // A mutation right after the kill, through the proxy.
            let t = Instant::now();
            let (status, _) = ha.api.start(&fx.pipes[1]).await;
            let v = running(&ha.api, &fx.pipes[1]).await;
            (at, status, t.elapsed().as_secs_f64(), run_id(&v))
        }
    );
    let api = probe.await.unwrap();
    let (report, _) = fx.converge(0, &w, Duration::from_secs(120)).await;
    let after = ha.api.pipeline(&fx.pipes[0]).await;
    let same_run = run_id(&after) == run_id(&before);
    let ok = report.converged() && same_run && kill.1 == 202;
    let mut record =
        Record::new("B09", ResultKind::RealEtl, "3 controllers behind the proxy, 2 workers");
    record.injected_fault = "SIGKILL of ctl-0 at one third of the run".into();
    record.observed_fault_window =
        Some(FaultWindow { injected_ms: kill.0, landed_ms: Some(kill.0), restored_ms: None });
    record.expected_outcome =
        "API stays available through the proxy; CDC continues; a new mutation converges".into();
    record.request_counts = load_json(&api);
    record.timing_observations = json!({"cdc": drive_json(&d), "mutation_after_kill_to_running_s": kill.2, "same_run": same_run});
    record.logical_verification = Some(json!(report));
    record.actual_outcome = format!(
        "API {} ok / {} failed / {} timed out of {}; mutation converged in {:.1}s; CDC markers {}",
        api.ok,
        api.failed,
        api.timed_out,
        api.issued,
        kill.2,
        Summary::of(&visible_ms(&d.markers)).short("ms")
    );
    ha.shutdown().await;
    fx.cleanup().await;
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// B10: every controller stopped for a bounded interval.
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b10_all_controllers_unavailable() {
    let outage = secs("RO_B10_OUTAGE_SECONDS", 20);
    let fx = Fixture::new(1, 500).await;
    let mut ha = Ha::with(&fx, &HaOptions::default()).await;
    all_reachable(&ha.api, &ha).await;
    let mut w = fx.workload(0, 1000, 500).await;
    let (_, before) = start_on(&ha, &fx.pipes[0], A).await;
    fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
    let path = format!("/v1/pipelines/{}", fx.pipes[0].id);
    let total = outage + Duration::from_secs(30);
    let probe = probe_api(ha.api.base.clone(), path, 10.0, total);
    let start = Instant::now();
    let (d, timeline) = tokio::join!(
        drive(&fx, 0, &mut w, 10.0, total, Duration::from_secs(1), Duration::from_secs(60)),
        async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let stopped = start.elapsed().as_secs_f64();
            for i in 0..3 {
                ha.r(i).stop().await;
            }
            tokio::time::sleep(outage).await;
            let restart = start.elapsed().as_secs_f64();
            ha.r(1).spawn(None, true).await;
            let ready = start.elapsed().as_secs_f64();
            (stopped, restart, ready)
        }
    );
    let api = probe.await.unwrap();
    let (report, _) = fx.converge(0, &w, Duration::from_secs(120)).await;
    let after = running(&ha.api, &fx.pipes[0]).await;
    let same_run = run_id(&after) == run_id(&before);
    // Markers committed while no controller ran.
    let during: Vec<f64> = d
        .markers
        .iter()
        .enumerate()
        .filter(|(k, _)| (*k as f64) > timeline.0 && (*k as f64) < timeline.1)
        .filter_map(|(_, m)| m.first_hit_ms)
        .collect();
    let ok = report.converged() && same_run && !during.is_empty();
    let mut record =
        Record::new("B10", ResultKind::RealEtl, "3 controllers, all stopped; 2 workers");
    record.injected_fault = format!("SIGTERM to all replicas for {outage:?}, then one restart");
    record.observed_fault_window = Some(FaultWindow {
        injected_ms: timeline.0 * 1e3,
        landed_ms: Some(timeline.0 * 1e3),
        restored_ms: Some(timeline.1 * 1e3),
    });
    record.expected_outcome =
        "management unavailable, replication continues, one restart recovers management".into();
    record.request_counts = load_json(&api);
    record.timing_observations = json!({"cdc": drive_json(&d), "stop_s": timeline.0, "restart_s": timeline.1, "ready_s": timeline.2,
        "markers_during_outage_visible_ms": during, "same_run": same_run});
    record.logical_verification = Some(json!(report));
    record.actual_outcome = format!(
        "API failed {} + timed out {} of {}; {} markers committed during the outage became visible ({}); management back {:.1}s after restart",
        api.failed,
        api.timed_out,
        api.issued,
        during.len(),
        Summary::of(&during).short("ms"),
        timeline.2 - timeline.1
    );
    ha.shutdown().await;
    fx.cleanup().await;
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}

/// B11: the same workload with telemetry exported and scraped, and with the
/// recorder disabled (`RO_METRICS=off`).
#[tokio::test]
#[ignore = "benchmark: requires docker compose stack"]
async fn b11_instrumentation_overhead() {
    let rate = num("RO_B11_RATE", 50) as f64;
    let duration = secs("RO_B11_SECONDS", 30);
    let mut runs = Vec::new();
    let mut ok = true;
    for rep in 0..reps() {
        for enabled in [true, false] {
            let fx = Fixture::new(1, 1000).await;
            let env = if enabled {
                Vec::new()
            } else {
                vec![("RO_METRICS".to_owned(), "off".to_owned())]
            };
            let options = HaOptions {
                workers: vec![(A, 2)],
                replicas: 1,
                started: 1,
                env,
                metrics: enabled,
                ..HaOptions::default()
            };
            let ha = Ha::with(&fx, &options).await;
            all_reachable(&ha.api, &ha).await;
            let mut w = fx.workload(0, 1100 + rep, 1000).await;
            start_on(&ha, &fx.pipes[0], A).await;
            fx.wait_initial_sync_done(0, Duration::from_secs(300)).await;
            fx.converge(0, &w, Duration::from_secs(120)).await;
            let scrape = ha.metrics.clone();
            let scraping = Arc::new(AtomicBool::new(true));
            let flag = Arc::clone(&scraping);
            let scraper = tokio::spawn(async move {
                let http = reqwest::Client::new();
                let mut n = 0u64;
                while flag.load(Ordering::SeqCst) {
                    for m in &scrape {
                        if http
                            .get(format!("http://{m}/metrics"))
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                        {
                            n += 1;
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                n
            });
            let (worker, ctl) = (ha.workers[A].pid(), ha.replicas[0].pid());
            let (wb, cb) = (resources(worker), resources(ctl));
            let d = drive(
                &fx,
                0,
                &mut w,
                rate,
                duration,
                Duration::from_secs(1),
                Duration::from_secs(60),
            )
            .await;
            let (wa, ca) = (resources(worker), resources(ctl));
            scraping.store(false, Ordering::SeqCst);
            let scrapes = scraper.await.unwrap();
            let (report, _) = fx.converge(0, &w, Duration::from_secs(120)).await;
            ok &= report.converged() && (!enabled || scrapes > 0);
            runs.push(
                json!({"rep": rep, "telemetry": enabled, "scrapes": scrapes, "cdc": drive_json(&d),
                "worker": delta(wb, wa), "controller": delta(cb, ca)}),
            );
            ha.shutdown().await;
            fx.cleanup().await;
        }
    }
    let cpu = |on: bool| -> Vec<f64> {
        runs.iter()
            .filter(|r| r["telemetry"] == on)
            .filter_map(|r| r["worker"]["cpu_s"].as_f64())
            .collect()
    };
    let rss = |on: bool| -> Vec<f64> {
        runs.iter()
            .filter(|r| r["telemetry"] == on)
            .filter_map(|r| r["worker"]["rss_kb"].as_f64())
            .collect()
    };
    let p95 = |on: bool| -> Vec<f64> {
        runs.iter()
            .filter(|r| r["telemetry"] == on)
            .filter_map(|r| r["cdc"]["marker_visible_upper_ms"]["p95"].as_f64())
            .collect()
    };
    let mut record = Record::new(
        "B11",
        ResultKind::RealEtl,
        "1 controller, 1 worker, 1 pipeline; telemetry on (scraped every 5 s) vs RO_METRICS=off",
    );
    record.preconditions =
        vec![format!("{rate} tx/s for {duration:?} per run, alternating on/off")];
    record.expected_outcome = "a measured comparison of CPU, RSS and visibility".into();
    record.timing_observations = json!({"runs": runs});
    record.actual_outcome = format!(
        "worker CPU on {} vs off {}; RSS on {} vs off {}; marker p95 on {} vs off {}",
        Summary::of(&cpu(true)).short("s"),
        Summary::of(&cpu(false)).short("s"),
        Summary::of(&rss(true)).short("kB"),
        Summary::of(&rss(false)).short("kB"),
        Summary::of(&p95(true)).short("ms"),
        Summary::of(&p95(false)).short("ms")
    );
    let line = record.actual_outcome.clone();
    finish(record, ok, &line);
}
