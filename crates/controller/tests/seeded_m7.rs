//! M7 §10.3 seeded adversarial runner: three controller replicas over one
//! catalog and three in-process workers on the fake runtime. A fixed seed
//! picks a bounded sequence of intents, duplicate requests, replica pauses
//! and restarts, delayed and lost replies, stale observation replays,
//! partitions and handover requests. Safety invariants (I01–I07) are checked
//! after every action and on the exact effect history; liveness is checked
//! separately after every fault is restored.
//!
//! Run one seed:  RO_SEED=7 RO_ACTIONS=60 cargo test -p ro-controller --test seeded_m7 -- --exact seeded_adversarial_run --nocapture
//! Many seeds:    cargo run -p ro-harness -- seeded --seeds 1-10 --actions 60
//! A seed fixes the action sequence, not OS scheduling: the trace records the
//! order actually applied.

mod fleet;

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use fleet::{Ctl, Harness, Remote};
use ro_common::PipelineId;
use ro_controller::{fleet::poll, handover::HandoverBody, reconciler, scheduling};
use ro_harness::{
    evidence::{Record, ResultKind, Status},
    invariants::{EffectEvent, Observer, PipelineSnap, Snapshot},
    rng::Rng,
};
use ro_protocol::Inventory;
use ro_replication::fake::Witness;
use ro_store::{Catalog, DesiredState, HandoverMode};
use serde_json::json;
use tokio_util::sync::CancellationToken;

const WORKERS: [&str; 3] = ["worker-a", "worker-b", "worker-c"];
const PIPELINES: usize = 5;
const LIMIT: u32 = 2;
const SOURCE_BUDGET: u32 = 4;

struct Replica {
    ctl: Arc<Ctl>,
    cursor: usize,
    /// Paused replicas take no steps (a process pause, not a kill).
    paused_for: u32,
    isolated: Option<BTreeMap<String, Remote>>,
}

async fn step(r: &mut Replica, cancel: &CancellationToken) {
    let ctl = &r.ctl;
    for w in WORKERS {
        poll(ctl.fleet.get(w).unwrap(), &ctl.store, &ctl.settings).await;
    }
    let _ = scheduling::pass(ctl, &mut r.cursor).await;
    let _ = ctl.handover_pass().await;
    for w in WORKERS {
        let _ = reconciler::pass(ctl, ctl.fleet.get(w).unwrap(), cancel).await;
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    for w in WORKERS {
        poll(ctl.fleet.get(w).unwrap(), &ctl.store, &ctl.settings).await;
    }
}

async fn snapshot(h: &Harness, label: &str) -> Snapshot {
    let records = h.store.list().await.unwrap();
    let mut s = Snapshot { label: label.into(), ..Snapshot::default() };
    for w in WORKERS {
        s.worker_limits.insert(w.into(), u64::from(LIMIT));
        s.worker_used.insert(w.into(), 0);
    }
    s.source_budget.insert("pg-east".into(), u64::from(SOURCE_BUDGET));
    let mut source_used = 0;
    for r in &records {
        if let Some(e) = &r.execution_reservation {
            *s.worker_used.entry(e.worker_id.clone()).or_default() += 1;
        }
        if let Some(hold) = r.handover.as_ref().and_then(|h| h.hold.as_ref()) {
            *s.worker_used.entry(hold.worker_id.clone()).or_default() += 1;
        }
        if let Some(sr) = &r.source_reservation {
            source_used += u64::from(sr.slot_demand);
        }
        s.pipelines.push(PipelineSnap {
            id: r.definition.id.to_string(),
            assignment: r
                .assignment
                .as_ref()
                .map(|a| (a.assignment_id.clone(), a.worker_id.clone())),
            generation: r.generation,
            failure_generation: r.failure.as_ref().map(|f| f.generation),
            source_reserved: r.source_reservation.is_some(),
            execution_on: r.execution_reservation.as_ref().map(|e| e.worker_id.clone()),
        });
    }
    s.source_used.insert("pg-east".into(), source_used);
    s
}

fn history(w: &Witness) -> Vec<EffectEvent> {
    w.effects()
        .into_iter()
        .map(|e| EffectEvent {
            seq: e.seq,
            process: e.process,
            pipeline: e.pipeline_id.to_string(),
            run: e.run_id.to_string(),
            started: e.started,
        })
        .collect()
}

fn trace(path: &Option<String>, line: serde_json::Value) {
    if let Some(p) = path {
        let _ = ro_harness::evidence::append_jsonl(std::path::Path::new(p), &line);
    }
}

#[tokio::test]
async fn seeded_adversarial_run() {
    let seed: u64 = std::env::var("RO_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(1);
    let actions: u32 = std::env::var("RO_ACTIONS").ok().and_then(|s| s.parse().ok()).unwrap_or(40);
    let trace_path = std::env::var("RO_TRACE").ok();
    if let Some(p) = &trace_path {
        let _ = std::fs::remove_file(p);
    }
    let mut rng = Rng::new(seed);
    let cancel = CancellationToken::new();

    let mut h = Harness::new(&WORKERS, 8);
    for entry in &mut h.roster {
        entry.max_executions = LIMIT;
    }
    h.source_budget = SOURCE_BUDGET;
    h.restart_controller();
    let witness = Witness::default();
    for w in WORKERS {
        h.process(w).lock().unwrap().fake.set_witness(witness.clone(), w);
    }
    let isolated = h.isolated_paths();
    let mut replicas = vec![
        Replica { ctl: Arc::clone(&h.ctl), cursor: 0, paused_for: 0, isolated: None },
        Replica { ctl: h.peer(None), cursor: 0, paused_for: 0, isolated: None },
        Replica {
            ctl: h.peer(Some(&isolated)),
            cursor: 0,
            paused_for: 0,
            isolated: Some(isolated),
        },
    ];
    let mut ids: Vec<PipelineId> = Vec::new();
    // All but the last are bound; the last contends for the source budget
    // through automatic placement.
    for i in 0..PIPELINES - 1 {
        ids.push(h.bound(&format!("s{i}"), WORKERS[i % WORKERS.len()]).await);
    }
    ids.push(h.create(&format!("s{}", PIPELINES - 1)).await);
    let mut observer = Observer::new();
    let mut saved: BTreeMap<&str, Inventory> = BTreeMap::new();
    // Faults still in force: (worker, kind, actions left).
    let mut faults: Vec<(&str, u8, u32)> = Vec::new();
    let mut counts: BTreeMap<&str, u64> = BTreeMap::new();

    for n in 0..actions {
        let r = rng.below(replicas.len() as u64) as usize;
        let pipe = &ids[rng.below(ids.len() as u64) as usize];
        let worker = WORKERS[rng.below(WORKERS.len() as u64) as usize];
        let action = rng.weighted(&[6, 2, 14, 2, 2, 2, 2, 2, 2, 2, 1]);
        let name = [
            "desire",
            "duplicate",
            "step",
            "pause",
            "restart",
            "partition",
            "drop_replies",
            "hold",
            "stale_inventory",
            "handover",
            "asymmetric",
        ][action];
        *counts.entry(name).or_default() += 1;
        let mut detail = json!({});
        match action {
            0 | 1 => {
                let d =
                    if rng.below(2) == 0 { DesiredState::Running } else { DesiredState::Stopped };
                let res = replicas[r].ctl.set_desired(pipe, d).await.map(|v| v.generation);
                if action == 1 {
                    // The same request through another replica.
                    let other = (r + 1) % replicas.len();
                    let again =
                        replicas[other].ctl.set_desired(pipe, d).await.map(|v| v.generation);
                    detail = json!({"desired": format!("{d:?}"), "first": format!("{res:?}"), "replay": format!("{again:?}")});
                } else {
                    detail = json!({"desired": format!("{d:?}"), "result": format!("{res:?}")});
                }
            }
            2 => {
                if replicas[r].paused_for == 0 {
                    step(&mut replicas[r], &cancel).await;
                }
            }
            3 => {
                replicas[r].paused_for = 1 + rng.below(4) as u32;
                detail = json!({"for": replicas[r].paused_for});
            }
            4 => {
                let paths = replicas[r].isolated.clone();
                replicas[r] = Replica {
                    ctl: h.peer(paths.as_ref()),
                    cursor: 0,
                    paused_for: 0,
                    isolated: paths,
                };
            }
            5 => {
                h.remote(worker).set_down(true);
                faults.push((worker, 0, 1 + rng.below(4) as u32));
            }
            6 => {
                h.remote(worker).set_drop_replies(true);
                faults.push((worker, 1, 1 + rng.below(3) as u32));
            }
            7 => {
                h.remote(worker).set_hold(true);
                faults.push((worker, 2, 1 + rng.below(3) as u32));
            }
            8 => match saved.get(worker) {
                // An older snapshot delivered after newer ones.
                Some(old) => {
                    h.remote(worker).replay_inventory(Some(old.clone()));
                    faults.push((worker, 3, 1));
                }
                None => {
                    saved.insert(worker, h.remote(worker).agent_inventory());
                }
            },
            9 => {
                let record = h.store.get(pipe).await.unwrap();
                if let Some(a) = record.assignment {
                    let target = WORKERS.iter().find(|w| **w != a.worker_id).copied();
                    let body = HandoverBody {
                        mode: HandoverMode::Planned,
                        target_worker_id: target.map(Into::into),
                        expected_assignment_id: a.assignment_id,
                        expected_assignment_generation: a.generation,
                        request_id: format!("seed{seed}-{n}"),
                        reason: "seeded run".into(),
                    };
                    let res = replicas[r].ctl.request_handover(pipe, body).await.map(|(c, _)| c);
                    detail = json!({"target": target, "result": format!("{res:?}")});
                }
            }
            _ => {
                // Only the isolated replica loses its path to this worker.
                if let Some(paths) = &replicas[2].isolated {
                    paths[worker].set_down(true);
                    faults.push((worker, 4, 1 + rng.below(4) as u32));
                }
            }
        }
        for rep in &mut replicas {
            rep.paused_for = rep.paused_for.saturating_sub(u32::from(action == 2));
        }
        // Age and clear faults.
        let mut kept = Vec::new();
        for (w, kind, left) in faults.drain(..) {
            if left <= 1 {
                clear(&h, &replicas, w, kind);
            } else {
                kept.push((w, kind, left - 1));
            }
        }
        faults = kept;
        let label = format!("seed {seed} action {n}");
        let snap = snapshot(&h, &label).await;
        observer.snapshot(&snap);
        trace(
            &trace_path,
            json!({"seed": seed, "n": n, "replica": r, "action": name,
            "pipeline": pipe.to_string(), "worker": worker, "detail": detail,
            "effects": witness.effects().len(), "violations": observer.violations().len()}),
        );
    }

    // Restore every dependency, then let all replicas settle.
    for (w, kind, _) in faults.drain(..) {
        clear(&h, &replicas, w, kind);
    }
    for rep in &mut replicas {
        rep.paused_for = 0;
    }
    let mut settled = false;
    for _ in 0..60 {
        for rep in &mut replicas {
            step(rep, &cancel).await;
        }
        let views = settled_views(&replicas[0].ctl, &ids).await;
        if views.iter().all(|(_, ok)| *ok) {
            settled = true;
            break;
        }
    }
    let effects = history(&witness);
    let snap = snapshot(&h, "quiescent").await;
    observer.snapshot(&snap);
    observer.coverage(&effects, &snap);
    observer.effects(&effects);
    let liveness = settled_views(&replicas[0].ctl, &ids).await;

    let mut record = Record::new(
        "SEEDED",
        ResultKind::FakeRuntime,
        "3 controllers (one with isolated paths), 3 workers, 5 pipelines, budget 4, MemStore",
    );
    record.seed = Some(seed);
    record.injected_fault = "seeded mix: pauses, restarts, partitions, lost and held replies, stale inventories, handovers".into();
    record.expected_outcome = "safety invariants hold throughout; after restoration each pipeline converges or stays explicitly blocked".into();
    record.invariant_results = observer.results();
    record.request_counts = json!(counts);
    record.timing_observations = json!({"actions": actions, "effects": effects.len()});
    record.actual_outcome = format!(
        "settled: {settled}; unsettled pipelines: {:?}",
        liveness.iter().filter(|(_, ok)| !ok).map(|(id, _)| id).collect::<Vec<_>>()
    );
    record.limitations = vec![
        "MemStore catalog: PostgreSQL concurrency is covered by ro-store pg tests and e2e_m6"
            .into(),
        "a seed fixes the action order, not task interleaving inside one action".into(),
    ];
    let safe = observer.violations().is_empty();
    let status = record.conclude(safe);
    if std::env::var_os("RO_EVIDENCE_DIR").is_some() {
        let _ = record.write();
    }
    trace(
        &trace_path,
        json!({"seed": seed, "final": status.as_str(), "settled": settled,
        "violations": observer.violations()}),
    );
    assert!(safe, "seed {seed}: invariant violations {:#?}", observer.violations());
    assert_eq!(status, Status::Pass);
    // Liveness: safe blocking is acceptable only when it is explicit.
    for (id, ok) in &liveness {
        assert!(ok, "seed {seed}: {id} neither converged nor explicitly blocked");
    }
}

fn clear(h: &Harness, replicas: &[Replica], worker: &str, kind: u8) {
    let remote = h.remote(worker);
    match kind {
        0 => remote.set_down(false),
        1 => remote.set_drop_replies(false),
        2 => {
            remote.set_hold(false);
            let _ = remote.release_held();
        }
        3 => remote.replay_inventory(None),
        _ => {
            if let Some(paths) = &replicas[2].isolated {
                paths[worker].set_down(false);
            }
        }
    }
}

/// Per pipeline: converged to its intent, or in an explicit waiting or
/// blocked condition (capacity, budget, terminal failure, handover).
async fn settled_views(ctl: &Ctl, ids: &[PipelineId]) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    for id in ids {
        let v = ctl.get(id).await.unwrap();
        let value = serde_json::to_value(&v).unwrap_or_default();
        let condition = value["condition"].as_str().unwrap_or("").to_owned();
        // Waiting for capacity or budget is an explicit, declared state.
        let explicit = matches!(
            condition.as_str(),
            "converged"
                | "blocked"
                | "waiting_for_capacity"
                | "waiting_for_assignment"
                | "waiting_for_source_budget"
        );
        let ok = explicit || value["handover"].is_object();
        if !ok {
            eprintln!(
                "unsettled {id}: condition {condition}, reason {}, observed {}, detail {}",
                value["reason"], value["observed_state"], value["detail"]
            );
        }
        out.push((id.to_string(), ok));
    }
    out
}

/// F30: a long storm of flapping worker faults under three replicas. Retries
/// stay bounded by backoff, pending work stays observable, the healthy
/// worker is not starved and everything converges after restoration.
#[tokio::test]
async fn f30_fault_storm_is_bounded_and_does_not_starve() {
    const A: &str = "worker-a";
    const B: &str = "worker-b";
    let h = Harness::new(&[A, B], 4);
    let cancel = CancellationToken::new();
    let mut replicas: Vec<Replica> = (0..3)
        .map(|i| Replica {
            ctl: if i == 0 { Arc::clone(&h.ctl) } else { h.peer(None) },
            cursor: 0,
            paused_for: 0,
            isolated: None,
        })
        .collect();
    let storm = h.bound("storma", A).await;
    let healthy = h.bound("stormb", B).await;
    h.desire(&storm, DesiredState::Running).await;
    h.desire(&healthy, DesiredState::Running).await;
    for _ in 0..20 {
        for r in &mut replicas {
            step2(r, &cancel, &[A, B]).await;
        }
    }
    let converged = |v: &serde_json::Value| v["condition"] == "converged";
    let reader = Arc::clone(&replicas[0].ctl);
    let view = |id: &PipelineId| {
        let ctl = Arc::clone(&reader);
        let id = id.clone();
        async move { serde_json::to_value(ctl.get(&id).await.unwrap()).unwrap() }
    };
    assert!(converged(&view(&storm).await) && converged(&view(&healthy).await), "baseline");

    let mut rng = Rng::new(30);
    let rounds = 150;
    let started = std::time::Instant::now();
    let before = h.remote(A).applies();
    let polls_before = h.remote(A).inventories();
    // A new intent for the storm worker, and intent churn on the healthy one.
    h.desire(&storm, DesiredState::Stopped).await;
    let mut healthy_rounds = Vec::new();
    let mut flips = 0;
    let mut pending_seen = 0;
    for round in 0..rounds {
        h.remote(A).set_down(rng.below(10) != 0);
        for r in &mut replicas {
            step2(r, &cancel, &[A, B]).await;
        }
        if round % 30 == 0 {
            let d = if flips % 2 == 0 { DesiredState::Stopped } else { DesiredState::Running };
            flips += 1;
            h.desire(&healthy, d).await;
            let t = round;
            let mut k = 0;
            while !converged(&view(&healthy).await) && k < 40 {
                for r in &mut replicas {
                    step2(r, &cancel, &[A, B]).await;
                }
                k += 1;
            }
            healthy_rounds.push((t, k));
        }
        let v = view(&storm).await;
        if v["condition"] != "converged" {
            pending_seen += 1;
        }
    }
    let attempts = h.remote(A).applies() - before;
    let polls = h.remote(A).inventories() - polls_before;
    let elapsed_ms = started.elapsed().as_millis() as usize;
    let backoff_initial = h.ctl.settings.backoff_initial_ms as usize;
    h.remote(A).set_down(false);
    for _ in 0..40 {
        for r in &mut replicas {
            step2(r, &cancel, &[A, B]).await;
        }
    }
    let after = view(&storm).await;
    eprintln!(
        "F30: {attempts} apply attempts and {polls} polls to the flapping worker in {rounds} rounds x 3 replicas ({} poll calls offered) over {elapsed_ms} ms; healthy convergence rounds {healthy_rounds:?}; pending observed in {pending_seen} rounds; after: {} {}",
        rounds * 3 * 2,
        after["condition"],
        after["observed_state"]
    );
    // Not one attempt per replica per pass: backoff and claims bound it.
    assert!(attempts < rounds * 3, "retry storm: {attempts} attempts");
    // Poll backoff: far fewer calls than the passes that asked for one.
    assert!(polls * 4 < rounds * 3 * 2, "poll storm: {polls} polls");
    assert!(
        attempts <= elapsed_ms / backoff_initial + 3,
        "faster than the initial backoff: {attempts}"
    );
    assert!(
        healthy_rounds.iter().all(|(_, k)| *k < 40),
        "healthy worker starved: {healthy_rounds:?}"
    );
    assert!(pending_seen > 0, "pending work was observable during the storm");
    assert!(converged(&after) && after["observed_state"] == "stopped", "{after}");

    let mut record = Record::new(
        "F30",
        ResultKind::FakeRuntime,
        "3 controllers, 2 workers; worker-a down 90% of 150 rounds",
    );
    record.injected_fault = "seeded flapping unavailability of worker-a with a pending stop".into();
    record.expected_outcome = "bounded retries, no starvation of worker-b, observable pending work, convergence after restore".into();
    record.request_counts = json!({"apply_attempts": attempts, "poll_attempts": polls, "poll_calls_offered": rounds * 3 * 2, "rounds": rounds, "replicas": 3, "elapsed_ms": elapsed_ms});
    record.timing_observations =
        json!({"healthy_convergence_rounds": healthy_rounds, "pending_rounds": pending_seen});
    record.actual_outcome = format!(
        "{attempts} apply attempts and {polls} of {} offered polls in {elapsed_ms} ms; healthy pipeline converged within {:?} rounds each time",
        rounds * 3 * 2,
        healthy_rounds.iter().map(|(_, k)| k).max()
    );
    record.limitations.push("in-process transport and MemStore; the PostgreSQL claim path is covered by ro-store m6 tests".into());
    record.conclude(true);
    if std::env::var_os("RO_EVIDENCE_DIR").is_some() {
        let _ = record.write();
    }
}

async fn step2(r: &mut Replica, cancel: &CancellationToken, workers: &[&str]) {
    let ctl = &r.ctl;
    for w in workers {
        poll(ctl.fleet.get(w).unwrap(), &ctl.store, &ctl.settings).await;
    }
    let _ = scheduling::pass(ctl, &mut r.cursor).await;
    for w in workers {
        let _ = reconciler::pass(ctl, ctl.fleet.get(w).unwrap(), cancel).await;
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
}
