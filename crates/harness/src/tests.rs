use std::{collections::BTreeMap, time::Duration};

use crate::{
    evidence::{FaultWindow, Record, ResultKind, Status},
    invariants::{EffectEvent, Observer, PipelineSnap, Snapshot},
    stats::Summary,
    timing::{Outcome, observe_marker, open_loop},
    verify::{parse_rows, verify},
    workload::{Commit, MARKER_BASE, Mix, Row, Workload, statements},
};

fn run(seed: u64, txs: usize) -> (Vec<Vec<String>>, BTreeMap<i64, Row>) {
    let mut w = Workload::new("r1", seed, Mix::default(), "seed-", 50);
    let mut sql = Vec::new();
    for _ in 0..txs {
        let tx = w.next_tx();
        sql.push(statements(&tx, "t", "t_txlog"));
        w.settle(&tx, Commit::Committed, None);
    }
    (sql, w.expected().clone())
}

#[test]
fn t16_same_seed_and_fixture_give_the_same_changes() {
    let (a, ea) = run(42, 200);
    let (b, eb) = run(42, 200);
    let (c, _) = run(43, 200);
    assert_eq!(a, b);
    assert_eq!(ea, eb);
    assert_ne!(a, c);
    assert!(a.iter().flatten().any(|s| s.starts_with("DELETE")));
    assert!(a.iter().flatten().any(|s| s.starts_with("UPDATE")));
    assert!(a.iter().all(|tx| tx.last().unwrap().contains("t_txlog")));
}

fn rows(expected: &BTreeMap<i64, Row>) -> Vec<(i64, Row)> {
    expected.iter().map(|(k, v)| (*k, v.clone())).collect()
}

#[test]
fn t17_verifier_names_missing_unexpected_and_stale_keys() {
    let (_, expected) = run(7, 50);
    let mut observed = rows(&expected);
    let missing = observed.remove(3).0;
    observed.push((999_999, Row { val: "ghost".into(), n: 1 }));
    let stale_key = observed[5].0;
    observed[5].1.val = "old".into();
    let r = verify(&expected, &observed, &[]);
    assert!(!r.converged());
    assert_eq!(r.missing, vec![missing]);
    assert_eq!(r.unexpected, vec![999_999]);
    assert_eq!(r.stale, vec![stale_key]);
    assert!(verify(&expected, &rows(&expected), &[]).converged());
}

#[test]
fn t18_identical_replay_copies_are_logical_duplicates_only() {
    let (_, expected) = run(9, 20);
    let mut observed = rows(&expected);
    observed.push(observed[0].clone());
    observed.push(observed[1].clone());
    let r = verify(&expected, &observed, &[]);
    assert!(r.converged(), "{}", r.summary());
    assert_eq!(r.physical_duplicates, 2);
    // Copies that disagree are a divergence.
    let mut bad = rows(&expected);
    let mut other = bad[0].clone();
    other.1.n += 100;
    bad.push(other);
    assert_eq!(verify(&expected, &bad, &[]).conflicting, vec![bad[0].0]);
}

#[test]
fn t19_a_visible_marker_does_not_hide_another_divergence() {
    let mut w = Workload::new("r1", 5, Mix::default(), "seed-", 10);
    let (marker, tx) = w.marker();
    w.settle(&tx, Commit::Committed, None);
    assert!(marker >= MARKER_BASE);
    let mut observed = rows(w.expected());
    observed.retain(|(k, _)| *k != 4);
    let r = verify(w.expected(), &observed, &[]);
    assert!(observed.iter().any(|(k, _)| *k == marker));
    assert!(!r.converged());
    assert_eq!(r.missing, vec![4]);
}

#[tokio::test(start_paused = true)]
async fn t20_marker_bounds_and_timeouts_are_kept() {
    let committed = tokio::time::Instant::now();
    let mut calls = 0;
    let s =
        observe_marker(1, committed, Duration::from_millis(100), Duration::from_secs(5), || {
            calls += 1;
            let hit = calls >= 4;
            async move { Ok(hit) }
        })
        .await;
    assert_eq!(s.probes, 4);
    let (lower, upper) = s.bounds();
    assert_eq!(lower, Some(200.0));
    assert_eq!(upper, Some(300.0));
    assert!(!s.timed_out);

    let first = observe_marker(
        2,
        committed,
        Duration::from_millis(100),
        Duration::from_secs(1),
        || async { Ok(true) },
    )
    .await;
    assert_eq!(first.bounds().0, None, "visible at the first probe: unknown lower bound");

    let start = tokio::time::Instant::now();
    let never =
        observe_marker(3, start, Duration::from_millis(100), Duration::from_secs(1), || async {
            Err::<bool, _>("clickhouse down".to_owned())
        })
        .await;
    assert!(never.timed_out);
    assert_eq!(never.first_hit_ms, None);
    assert!(never.probe_errors > 0);
    assert_eq!(never.last_miss_ms, None, "an error is not a miss");
}

#[test]
fn t21_ambiguous_commit_counts_only_after_read_back() {
    let mut w = Workload::new("r1", 11, Mix::default(), "seed-", 10);
    let before = w.expected().clone();
    let tx = w.next_tx();
    assert_eq!(w.settle(&tx, Commit::Ambiguous, None), None);
    assert_eq!(w.expected(), &before, "unresolved: not applied");
    assert_eq!(w.counts.ambiguous_unresolved, 1);
    let tx = w.next_tx();
    assert_eq!(w.settle(&tx, Commit::Ambiguous, Some(false)), Some(false));
    assert_eq!(w.expected(), &before);
    let tx = w.next_tx();
    assert_eq!(w.settle(&tx, Commit::Ambiguous, Some(true)), Some(true));
    assert_ne!(w.expected(), &before);
    assert_eq!(w.counts.ambiguous_committed, 1);
    let sql = crate::workload::read_back_sql(&tx, "t_txlog");
    assert!(sql.contains(&tx.tx_id));
}

#[tokio::test(start_paused = true)]
async fn t22_open_loop_reports_drops_and_scheduling_delay() {
    // 100/s for 1 s against a service taking 50 ms, at most 2 in flight.
    let report = open_loop(100.0, Duration::from_secs(1), 2, |_| async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Outcome::Ok
    })
    .await;
    assert_eq!(report.scheduled, 100);
    assert!(report.dropped > 50, "{report:?}");
    assert_eq!(report.issued + report.dropped, report.scheduled);
    assert_eq!(report.ok, report.issued);
    assert!(report.achieved_rate < report.offered_rate);
    assert_eq!(report.latency_ms.len() as u64, report.issued);
}

#[test]
fn t23_result_kinds_are_distinct() {
    let real = Record::new("B01", ResultKind::RealEtl, "1c/1w");
    let synth = Record::new("B03", ResultKind::SyntheticCatalog, "3c/0w");
    let a = serde_json::to_value(&real).unwrap();
    let b = serde_json::to_value(&synth).unwrap();
    assert_eq!(a["result_kind"], "real_etl");
    assert_eq!(b["result_kind"], "synthetic_catalog");
}

#[test]
fn t24_an_unobserved_fault_seam_is_inconclusive() {
    let mut r = Record::new("F04", ResultKind::FakeRuntime, "1c/1w");
    r.observed_fault_window =
        Some(FaultWindow { injected_ms: 10.0, landed_ms: None, restored_ms: Some(20.0) });
    assert_eq!(r.conclude(true), Status::Inconclusive);
    r.invariant("I03", false, "second run");
    assert_eq!(r.conclude(true), Status::Fail, "an invariant failure is never inconclusive");
    let mut ok = Record::new("F04", ResultKind::FakeRuntime, "1c/1w");
    ok.observed_fault_window =
        Some(FaultWindow { injected_ms: 10.0, landed_ms: Some(12.0), restored_ms: None });
    assert_eq!(ok.conclude(true), Status::Pass);
    assert_eq!(ok.conclude(false), Status::Fail);
}

fn snap(label: &str, asg: &str, worker: &str, gen_: u64, reserved: bool) -> Snapshot {
    Snapshot {
        label: label.into(),
        pipelines: vec![PipelineSnap {
            id: "p".into(),
            assignment: Some((asg.into(), worker.into())),
            generation: gen_,
            failure_generation: None,
            source_reserved: reserved,
            execution_on: reserved.then(|| worker.to_owned()),
        }],
        worker_limits: BTreeMap::from([("a".into(), 1), ("b".into(), 1)]),
        worker_used: BTreeMap::from([(worker.to_owned(), u64::from(reserved))]),
        source_budget: BTreeMap::from([("east".into(), 2)]),
        source_used: BTreeMap::from([("east".into(), 2)]),
    }
}

fn effect(seq: u64, process: &str, run: &str, started: bool) -> EffectEvent {
    EffectEvent { seq, process: process.into(), pipeline: "p".into(), run: run.into(), started }
}

#[test]
fn t26_observer_reports_invalid_transitions_with_evidence() {
    let mut o = Observer::new();
    o.snapshot(&snap("s1", "asg-1", "a", 1, true));
    o.snapshot(&snap("s2", "asg-2", "b", 2, true));
    // Retired assignment back, generation regression, oversubscription.
    let mut bad = snap("s3", "asg-1", "a", 1, true);
    bad.worker_used.insert("a".into(), 2);
    o.snapshot(&bad);
    // Origin still active when the target starts: overlap the catalog never shows.
    let history = vec![
        effect(0, "a", "r1", true),
        effect(1, "b", "r2", true),
        effect(2, "a", "r1", false),
        effect(3, "c", "r3", true),
    ];
    o.effects(&history);
    let mut released = snap("s4", "asg-2", "b", 2, false);
    released.pipelines[0].source_reserved = false;
    o.coverage(&history, &released);
    let failed: Vec<String> =
        o.results().into_iter().filter(|r| r.status == Status::Fail).map(|r| r.id).collect();
    assert_eq!(failed, ["I01", "I02", "I04", "I05", "I06", "I07"]);
    let i04 = o.violations().iter().find(|v| v.invariant == "I04").unwrap();
    assert_eq!(i04.at, "effect #1");
    assert!(i04.detail.contains("r2") && i04.detail.contains("r1"));

    let mut clean = Observer::new();
    clean.snapshot(&snap("s1", "asg-1", "a", 1, true));
    clean.snapshot(&snap("s2", "asg-2", "b", 2, true));
    let ok =
        vec![effect(0, "a", "r1", true), effect(1, "a", "r1", false), effect(2, "b", "r2", true)];
    clean.effects(&ok);
    clean.coverage(&ok, &snap("s3", "asg-2", "b", 2, true));
    assert!(clean.violations().is_empty(), "{:?}", clean.violations());
}

#[test]
fn stats_report_percentiles_only_with_enough_samples() {
    let few = Summary::of(&[3.0, 1.0, 2.0]);
    assert_eq!((few.p50, few.p95), (None, None));
    assert_eq!(few.values, Some(vec![1.0, 2.0, 3.0]));
    let many: Vec<f64> = (1..=100).map(f64::from).collect();
    let s = Summary::of(&many);
    assert_eq!((s.p50, s.p95, s.p99), (Some(50.0), Some(95.0), Some(99.0)));
    assert_eq!(s.values, None);
}

#[test]
fn destination_rows_parse_from_tab_separated() {
    let rows = parse_rows(&["1\tseed-1\t1".into(), "2\ta\tb c\t3".into()]);
    assert!(rows.is_err());
    let rows = parse_rows(&["1\tseed-1\t1".into()]).unwrap();
    assert_eq!(rows[0], (1, Row { val: "seed-1".into(), n: 1 }));
}
