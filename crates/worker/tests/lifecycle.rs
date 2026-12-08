use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use ro_common::{CleanupState, Config, FailureKind, LifecycleState, PipelineId, WorkerSettings};
use ro_replication::fake::{Behavior, FakeRun, FakeRuns, FakeRuntime, OnShutdown};
use ro_worker::{ManagerError, PipelineManager, StopOutcome, WaitError};
use tokio::sync::Barrier;

const DEADLINE: Duration = Duration::from_secs(5);

fn pipeline_toml(id: &str) -> String {
    format!(
        r#"
[[pipeline]]
id = "{id}"
etl_pipeline_id = "ro_{etl}"
publication = "{etl}_pub"
[pipeline.source]
host = "localhost"
database = "source_db"
user = "replicator"
password = {{ env = "SRC_PW" }}
[pipeline.state_store]
host = "localhost"
database = "etl_state"
user = "etl_state"
[pipeline.destination]
type = "clickhouse"
url = "http://localhost:8123"
database = "d_{etl}"
user = "default"
[pipeline.options]
shutdown_drain_timeout_ms = 100
"#,
        etl = id.replace('-', "_")
    )
}

fn config(ids: &[&str], capacity: usize, grace_ms: u64, abort_ms: u64) -> Config {
    let mut text = format!(
        "[worker]\nmax_active_executions = {capacity}\n[worker.shutdown]\n\
         stop_grace_period_ms = {grace_ms}\nabort_timeout_ms = {abort_ms}\n"
    );
    for id in ids {
        text.push_str(&pipeline_toml(id));
    }
    Config::from_toml_str(&text).expect("valid test config")
}

struct Harness {
    manager: PipelineManager<FakeRuntime>,
    fake: FakeRuntime,
    runs: FakeRuns,
}

fn harness_with(ids: &[&str], capacity: usize, grace_ms: u64, behavior: Behavior) -> Harness {
    let config = config(ids, capacity, grace_ms, 500);
    let (fake, runs) = FakeRuntime::new();
    fake.set_default(behavior);
    let manager = PipelineManager::new(fake.clone(), config.worker, config.pipelines).unwrap();
    Harness { manager, fake, runs }
}

fn harness(ids: &[&str]) -> Harness {
    harness_with(ids, 8, 2_000, Behavior::default())
}

fn manual() -> Behavior {
    Behavior { auto_ready: false, on_shutdown: OnShutdown::Cooperate }
}

fn pid(id: &str) -> PipelineId {
    PipelineId::new(id).unwrap()
}

async fn wait_state(
    h: &Harness,
    id: &PipelineId,
    state: LifecycleState,
) -> ro_common::PipelineStatus {
    h.manager
        .wait_for(id, DEADLINE, |s| s.state == state)
        .await
        .unwrap_or_else(|e| panic!("waiting for {id} -> {state}: {e}"))
}

async fn next_run(runs: &mut FakeRuns) -> FakeRun {
    tokio::time::timeout(DEADLINE, runs.next()).await.expect("execution was not started")
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < DEADLINE, "condition not reached before deadline");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[test]
fn ut01_manager_rejects_invalid_definitions() {
    let mut cfg = config(&["a"], 2, 1_000, 100);
    let duplicate = cfg.pipelines[0].clone();
    cfg.pipelines.push(duplicate);
    let (fake, _runs) = FakeRuntime::new();
    let err = PipelineManager::new(fake.clone(), cfg.worker.clone(), cfg.pipelines).unwrap_err();
    assert!(err.to_string().contains("duplicate pipeline id"), "{err}");

    let settings = WorkerSettings { max_active_executions: 0, ..WorkerSettings::default() };
    let err = PipelineManager::new(fake, settings, Vec::new()).unwrap_err();
    assert!(err.to_string().contains("max_active_executions"), "{err}");
}

#[tokio::test]
async fn ut02_unknown_pipeline_is_not_found() {
    let h = harness(&["a"]);
    let ghost = pid("ghost");
    assert_eq!(h.manager.start(&ghost), Err(ManagerError::NotFound(ghost.clone())));
    assert_eq!(h.manager.stop(&ghost), Err(ManagerError::NotFound(ghost.clone())));
    assert_eq!(h.manager.status(&ghost), Err(ManagerError::NotFound(ghost.clone())));
    assert!(matches!(
        h.manager.wait_for(&ghost, DEADLINE, |_| true).await,
        Err(WaitError::Manager(ManagerError::NotFound(_)))
    ));
}

#[tokio::test]
async fn ut03_start_and_clean_stop() {
    let mut h = harness_with(&["a"], 4, 2_000, manual());
    let a = pid("a");
    assert_eq!(h.manager.status(&a).unwrap().state, LifecycleState::Pending);

    let accepted = h.manager.start(&a).unwrap();
    assert_eq!(accepted.attempt, 1);
    assert_eq!(h.manager.status(&a).unwrap().state, LifecycleState::Starting);
    let run = next_run(&mut h.runs).await;
    assert_eq!(run.run_id, accepted.run_id);

    run.ready();
    let status = wait_state(&h, &a, LifecycleState::Running).await;
    assert!(status.run.as_ref().unwrap().ready_at.is_some());

    assert_eq!(h.manager.stop(&a), Ok(StopOutcome::Requested { run_id: accepted.run_id }));
    assert_eq!(h.manager.status(&a).unwrap().state, LifecycleState::Stopping);
    let status = wait_state(&h, &a, LifecycleState::Stopped).await;

    assert_eq!(h.fake.active(), 0);
    assert_eq!(h.manager.worker_status().active_executions, 0);
    assert_eq!(status.cleanup, CleanupState::Confirmed);
    assert!(status.last_error.is_none());
    assert!(status.run.unwrap().ended_at.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ut04_simultaneous_starts_admit_exactly_one() {
    let h = harness(&["a"]);
    let a = pid("a");
    let contenders = 32;
    let barrier = Arc::new(Barrier::new(contenders));
    let mut tasks = Vec::new();
    for _ in 0..contenders {
        let (manager, barrier, a) = (h.manager.clone(), Arc::clone(&barrier), a.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            manager.start(&a)
        }));
    }
    let mut accepted = 0;
    for task in tasks {
        match task.await.unwrap() {
            Ok(_) => accepted += 1,
            Err(ManagerError::AlreadyActive { .. }) => {}
            Err(other) => panic!("unexpected error {other}"),
        }
    }
    assert_eq!(accepted, 1);
    wait_state(&h, &a, LifecycleState::Running).await;
    assert_eq!(h.fake.started(), 1);
    assert_eq!(h.fake.max_active_for(&a), 1);
}

#[tokio::test]
async fn ut05_stop_while_starting() {
    let mut h = harness_with(&["a"], 4, 2_000, manual());
    let a = pid("a");
    h.manager.start(&a).unwrap();
    let run = next_run(&mut h.runs).await;
    assert_eq!(h.manager.status(&a).unwrap().state, LifecycleState::Starting);

    assert!(matches!(h.manager.stop(&a), Ok(StopOutcome::Requested { .. })));
    assert_eq!(h.manager.status(&a).unwrap().state, LifecycleState::Stopping);
    tokio::time::timeout(DEADLINE, run.wait_shutdown_requested()).await.unwrap();

    let status = wait_state(&h, &a, LifecycleState::Stopped).await;
    assert_eq!(status.cleanup, CleanupState::Confirmed);
    assert_eq!(h.fake.active(), 0, "no orphaned execution task");
    assert_eq!(h.manager.worker_status().active_executions, 0);
}

#[tokio::test]
async fn ut05_readiness_after_stop_request_does_not_resurrect_running() {
    let mut h = harness_with(
        &["a"],
        4,
        2_000,
        Behavior { auto_ready: false, on_shutdown: OnShutdown::Ignore },
    );
    let a = pid("a");
    h.manager.start(&a).unwrap();
    let run = next_run(&mut h.runs).await;
    h.manager.stop(&a).unwrap();
    run.ready();
    let status = h
        .manager
        .wait_for(&a, DEADLINE, |s| s.run.as_ref().is_some_and(|r| r.ready_at.is_some()))
        .await
        .unwrap();
    assert_eq!(status.state, LifecycleState::Stopping, "readiness must not override Stopping");
    run.complete();
    let status = wait_state(&h, &a, LifecycleState::Stopped).await;
    assert!(status.run.unwrap().ready_at.is_some());
    assert_ne!(h.manager.status(&a).unwrap().state, LifecycleState::Running);
}

#[tokio::test]
async fn ut06_start_while_stopping_is_rejected_until_terminated() {
    let mut h = harness_with(
        &["a"],
        4,
        5_000,
        Behavior { auto_ready: true, on_shutdown: OnShutdown::Ignore },
    );
    let a = pid("a");
    let first = h.manager.start(&a).unwrap();
    let run = next_run(&mut h.runs).await;
    wait_state(&h, &a, LifecycleState::Running).await;
    h.manager.stop(&a).unwrap();

    for _ in 0..3 {
        assert_eq!(
            h.manager.start(&a),
            Err(ManagerError::AlreadyActive { id: a.clone(), state: LifecycleState::Stopping })
        );
    }
    assert_eq!(h.fake.started(), 1);

    run.complete();
    wait_state(&h, &a, LifecycleState::Stopped).await;
    let second = h.manager.start(&a).unwrap();
    assert!(second.run_id > first.run_id);
    next_run(&mut h.runs).await;
    assert_eq!(h.fake.max_active_for(&a), 1, "executions never overlapped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ut07_repeated_stops_are_idempotent() {
    let mut h = harness_with(
        &["a", "b", "c"],
        4,
        5_000,
        Behavior { auto_ready: true, on_shutdown: OnShutdown::Ignore },
    );
    let (a, b, c) = (pid("a"), pid("b"), pid("c"));

    assert_eq!(h.manager.stop(&b), Ok(StopOutcome::StoppedBeforeStart));
    assert_eq!(h.manager.stop(&b), Ok(StopOutcome::AlreadyStopped));
    assert_eq!(h.fake.started(), 0);

    let accepted = h.manager.start(&a).unwrap();
    let run = next_run(&mut h.runs).await;
    wait_state(&h, &a, LifecycleState::Running).await;

    let barrier = Arc::new(Barrier::new(16));
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let (manager, barrier, a) = (h.manager.clone(), Arc::clone(&barrier), a.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            manager.stop(&a).unwrap()
        }));
    }
    let mut requested = 0;
    for task in tasks {
        match task.await.unwrap() {
            StopOutcome::Requested { run_id } => {
                assert_eq!(run_id, accepted.run_id);
                requested += 1;
            }
            StopOutcome::AlreadyStopping { run_id } => assert_eq!(run_id, accepted.run_id),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(requested, 1, "exactly one stop initiated cleanup");
    run.complete();
    wait_state(&h, &a, LifecycleState::Stopped).await;
    assert_eq!(h.manager.stop(&a), Ok(StopOutcome::AlreadyStopped));

    h.manager.start(&c).unwrap();
    let run_c = next_run(&mut h.runs).await;
    run_c.fail("boom");
    wait_state(&h, &c, LifecycleState::Failed).await;
    let before = h.manager.status(&c).unwrap();
    assert_eq!(h.manager.stop(&c), Ok(StopOutcome::NotActive));
    assert_eq!(h.manager.status(&c).unwrap(), before);
}

#[tokio::test]
async fn ut08_startup_failure_is_reported_and_cleaned_up() {
    let mut h = harness_with(&["a"], 4, 2_000, manual());
    let a = pid("a");
    let accepted = h.manager.start(&a).unwrap();
    let run = next_run(&mut h.runs).await;
    run.fail_startup("source refused connection");

    let status = wait_state(&h, &a, LifecycleState::Failed).await;
    let error = status.last_error.expect("error is visible");
    assert_eq!(error.kind, FailureKind::StartupFailed);
    assert_eq!(error.run_id, accepted.run_id);
    assert!(error.message.contains("source refused connection"), "{}", error.message);
    assert_eq!(status.cleanup, CleanupState::Confirmed);
    assert_eq!(h.fake.active(), 0);
    assert_eq!(h.manager.worker_status().active_executions, 0);

    h.manager.start(&a).unwrap();
}

#[tokio::test]
async fn ut09_unexpected_completion_error_and_panic_are_observed() {
    let mut h = harness(&["done", "err", "boom"]);
    let (done, err, boom) = (pid("done"), pid("err"), pid("boom"));
    for id in [&done, &err, &boom] {
        h.manager.start(id).unwrap();
    }
    let mut handles = std::collections::HashMap::new();
    for _ in 0..3 {
        let run = next_run(&mut h.runs).await;
        handles.insert(run.pipeline_id.clone(), run);
    }
    for id in [&done, &err, &boom] {
        wait_state(&h, id, LifecycleState::Running).await;
    }

    handles[&done].complete();
    handles[&err].fail("destination rejected batch");
    handles[&boom].panic();

    let s = wait_state(&h, &done, LifecycleState::Failed).await;
    assert_eq!(s.last_error.unwrap().kind, FailureKind::UnexpectedCompletion);
    assert_eq!(s.cleanup, CleanupState::Confirmed);

    let s = wait_state(&h, &err, LifecycleState::Failed).await;
    let e = s.last_error.unwrap();
    assert_eq!(e.kind, FailureKind::ExecutionError);
    assert!(e.message.contains("destination rejected batch"));

    let s = wait_state(&h, &boom, LifecycleState::Failed).await;
    let e = s.last_error.unwrap();
    assert_eq!(e.kind, FailureKind::Panicked);
    assert!(e.message.contains("injected fake execution panic"), "{}", e.message);
    assert_eq!(s.cleanup, CleanupState::Unconfirmed);
    assert_eq!(h.manager.start(&boom), Err(ManagerError::CleanupUnconfirmed { id: boom.clone() }));

    assert_eq!(h.fake.active(), 0);
    assert_eq!(h.manager.worker_status().active_executions, 0);
}

#[tokio::test]
async fn ut10_failure_is_isolated() {
    let mut h = harness(&["a", "b", "c"]);
    let ids = [pid("a"), pid("b"), pid("c")];
    for id in &ids {
        h.manager.start(id).unwrap();
    }
    let mut handles = std::collections::HashMap::new();
    for _ in 0..3 {
        let run = next_run(&mut h.runs).await;
        handles.insert(run.pipeline_id.clone(), run);
    }
    for id in &ids {
        wait_state(&h, id, LifecycleState::Running).await;
    }
    handles[&ids[1]].panic();
    handles[&ids[2]].fail("boom");
    wait_state(&h, &ids[1], LifecycleState::Failed).await;
    wait_state(&h, &ids[2], LifecycleState::Failed).await;

    assert_eq!(h.manager.status(&ids[0]).unwrap().state, LifecycleState::Running);
    assert!(!handles[&ids[0]].shutdown_requested(), "healthy execution was not asked to stop");
    assert_eq!(h.fake.active(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ut11_concurrent_starts_respect_capacity() {
    let names: Vec<String> = (0..12).map(|i| format!("p{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut h = harness_with(&refs, 3, 2_000, Behavior::default());
    let barrier = Arc::new(Barrier::new(names.len()));
    let mut tasks = Vec::new();
    for name in &names {
        let (manager, barrier, id) = (h.manager.clone(), Arc::clone(&barrier), pid(name));
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            (id.clone(), manager.start(&id))
        }));
    }
    let mut accepted = Vec::new();
    for task in tasks {
        match task.await.unwrap() {
            (id, Ok(_)) => accepted.push(id),
            (_, Err(ManagerError::CapacityExhausted { limit: 3 })) => {}
            (_, Err(other)) => panic!("unexpected {other}"),
        }
    }
    assert_eq!(accepted.len(), 3);
    for _ in 0..3 {
        next_run(&mut h.runs).await;
    }
    assert!(h.fake.max_active() <= 3);
    assert_eq!(h.manager.worker_status().active_executions, 3);

    h.manager.stop(&accepted[0]).unwrap();
    wait_state(&h, &accepted[0], LifecycleState::Stopped).await;
    let waiting = names.iter().map(|n| pid(n)).find(|id| !accepted.contains(id)).unwrap();
    h.manager.start(&waiting).unwrap();
    assert!(h.fake.max_active() <= 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ut11_capacity_holds_under_start_stop_churn() {
    let names: Vec<String> = (0..10).map(|i| format!("p{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let h = harness_with(&refs, 4, 2_000, Behavior::default());
    let mut tasks = Vec::new();
    for (i, name) in names.iter().enumerate() {
        let (manager, id) = (h.manager.clone(), pid(name));
        tasks.push(tokio::spawn(async move {
            for round in 0..200 {
                if (round + i).is_multiple_of(3) {
                    let _ = manager.stop(&id);
                } else {
                    let _ = manager.start(&id);
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert!(h.fake.max_active() <= 4, "max active {}", h.fake.max_active());
    for name in &names {
        assert!(h.fake.max_active_for(&pid(name)) <= 1);
    }
    let report = h.manager.shutdown().await;
    assert!(report.is_clean(), "{report:?}");
    assert_eq!(h.fake.active(), 0);
}

#[tokio::test]
async fn ut12_restart_keeps_identity_and_ignores_stale_runs() {
    let mut h = harness(&["a"]);
    let a = pid("a");
    let etl_id = h.manager.status(&a).unwrap().etl_pipeline_id;

    let r1 = h.manager.start(&a).unwrap();
    let run1 = next_run(&mut h.runs).await;
    run1.fail("transient");
    wait_state(&h, &a, LifecycleState::Failed).await;

    let r2 = h.manager.start(&a).unwrap();
    assert!(r2.run_id > r1.run_id);
    assert_eq!(r2.attempt, 2);
    let run2 = next_run(&mut h.runs).await;
    wait_state(&h, &a, LifecycleState::Running).await;
    h.manager.stop(&a).unwrap();
    wait_state(&h, &a, LifecycleState::Stopped).await;

    let r3 = h.manager.start(&a).unwrap();
    assert_eq!(r3.attempt, 3);
    let _run3 = next_run(&mut h.runs).await;
    let status = wait_state(&h, &a, LifecycleState::Running).await;
    assert_eq!(status.etl_pipeline_id, etl_id, "ETL identity unchanged");
    assert_eq!(status.run.as_ref().unwrap().run_id, r3.run_id);

    run1.fail("stale failure");
    run2.panic();
    run2.complete();
    tokio::task::yield_now().await;
    let after = h.manager.status(&a).unwrap();
    assert_eq!(after.state, LifecycleState::Running);
    assert_eq!(after.run.unwrap().run_id, r3.run_id);
    assert_eq!(after.last_error.unwrap().run_id, r1.run_id, "error history still names run 1");
    assert_eq!(h.fake.max_active_for(&a), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ut13_shutdown_races_with_starts() {
    let names: Vec<String> = (0..16).map(|i| format!("p{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let h = harness_with(&refs, 16, 2_000, Behavior::default());
    let barrier = Arc::new(Barrier::new(names.len() + 1));
    let mut tasks = Vec::new();
    for name in &names {
        let (manager, barrier, id) = (h.manager.clone(), Arc::clone(&barrier), pid(name));
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut results = Vec::new();
            for _ in 0..50 {
                results.push(manager.start(&id));
                tokio::task::yield_now().await;
            }
            (id, results)
        }));
    }
    let manager = h.manager.clone();
    let shutdown = tokio::spawn({
        let barrier = Arc::clone(&barrier);
        async move {
            barrier.wait().await;
            manager.shutdown().await
        }
    });

    let mut admitted = HashSet::new();
    for task in tasks {
        let (id, results) = task.await.unwrap();
        let mut saw_shutdown = false;
        for result in results {
            match result {
                Ok(accepted) => {
                    assert!(!saw_shutdown, "start admitted after shutdown was observed");
                    admitted.insert((id.clone(), accepted.run_id));
                }
                Err(ManagerError::ShuttingDown) => saw_shutdown = true,
                Err(ManagerError::AlreadyActive { .. }) => {}
                Err(other) => panic!("unexpected {other}"),
            }
        }
    }
    let report = tokio::time::timeout(DEADLINE, shutdown).await.unwrap().unwrap();
    assert!(report.is_clean(), "{report:?}");

    let reported: HashSet<_> = report.outcomes.iter().map(|o| (o.id.clone(), o.run_id)).collect();
    assert_eq!(reported, admitted);
    for (id, _) in &admitted {
        assert_eq!(h.manager.status(id).unwrap().state, LifecycleState::Stopped);
    }
    assert_eq!(h.fake.active(), 0);
    assert_eq!(h.manager.worker_status().active_executions, 0);
    assert_eq!(h.manager.start(&pid("p0")), Err(ManagerError::ShuttingDown));
}

#[tokio::test]
async fn ut14_non_responsive_execution_on_worker_shutdown() {
    let mut h = harness_with(
        &["stuck", "ok"],
        4,
        200,
        Behavior { auto_ready: true, on_shutdown: OnShutdown::Cooperate },
    );
    let (stuck, ok) = (pid("stuck"), pid("ok"));
    h.fake.set_behavior(&stuck, Behavior { auto_ready: true, on_shutdown: OnShutdown::Ignore });
    h.manager.start(&stuck).unwrap();
    h.manager.start(&ok).unwrap();
    next_run(&mut h.runs).await;
    next_run(&mut h.runs).await;
    wait_state(&h, &stuck, LifecycleState::Running).await;
    wait_state(&h, &ok, LifecycleState::Running).await;

    let started = Instant::now();
    let report = h.manager.shutdown().await;
    assert!(started.elapsed() < DEADLINE);
    assert!(!report.is_clean(), "must not claim a clean shutdown");

    let stuck_outcome = report.outcomes.iter().find(|o| o.id == stuck).unwrap();
    assert_eq!(stuck_outcome.final_state, LifecycleState::Failed);
    assert_eq!(stuck_outcome.cleanup, CleanupState::Unconfirmed);
    assert_eq!(stuck_outcome.error.as_ref().unwrap().kind, FailureKind::ForcedCancellation);
    let ok_outcome = report.outcomes.iter().find(|o| o.id == ok).unwrap();
    assert_eq!(ok_outcome.final_state, LifecycleState::Stopped);

    wait_until(|| h.fake.active() == 0).await;
    assert_eq!(report.unconfirmed_tasks, 0);
}

#[tokio::test]
async fn ut14_non_responsive_individual_stop_is_quarantined() {
    let mut h = harness_with(
        &["stuck", "other"],
        4,
        200,
        Behavior { auto_ready: true, on_shutdown: OnShutdown::Ignore },
    );
    let (stuck, other) = (pid("stuck"), pid("other"));
    h.manager.start(&stuck).unwrap();
    h.manager.start(&other).unwrap();
    next_run(&mut h.runs).await;
    next_run(&mut h.runs).await;
    wait_state(&h, &stuck, LifecycleState::Running).await;
    h.manager.stop(&stuck).unwrap();

    let status = wait_state(&h, &stuck, LifecycleState::Failed).await;
    assert_eq!(status.cleanup, CleanupState::Unconfirmed);
    assert_eq!(status.last_error.unwrap().kind, FailureKind::ForcedCancellation);
    assert_eq!(
        h.manager.start(&stuck),
        Err(ManagerError::CleanupUnconfirmed { id: stuck.clone() }),
        "no unsafe local reuse"
    );
    assert_eq!(h.manager.status(&other).unwrap().state, LifecycleState::Running);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ut15_status_and_list_stay_responsive_and_consistent() {
    let names: Vec<String> = (0..8).map(|i| format!("p{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let h = harness_with(&refs, 5, 2_000, Behavior::default());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut churn = Vec::new();
    for name in &names {
        let (manager, id, stop) = (h.manager.clone(), pid(name), Arc::clone(&stop));
        churn.push(tokio::spawn(async move {
            let mut i = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                if i.is_multiple_of(2) {
                    let _ = manager.start(&id);
                } else {
                    let _ = manager.stop(&id);
                }
                i += 1;
                tokio::task::yield_now().await;
            }
        }));
    }

    let mut slowest = Duration::ZERO;
    let deadline = Instant::now() + Duration::from_millis(500);
    let mut snapshots = 0;
    while Instant::now() < deadline {
        let t = Instant::now();
        let list = h.manager.list();
        let one = h.manager.status(&pid("p3")).unwrap();
        slowest = slowest.max(t.elapsed());
        snapshots += 1;

        assert_eq!(list.len(), names.len());
        let active = list.iter().filter(|s| s.state.is_active()).count();
        assert!(active <= 5, "snapshot shows {active} active executions");
        for status in list.iter().chain(std::iter::once(&one)) {
            match status.state {
                LifecycleState::Pending => assert!(status.run.is_none()),
                s if s.is_active() => {
                    let run = status.run.as_ref().expect("active status has a run");
                    assert!(run.ended_at.is_none());
                    assert_eq!(run.stop_requested, s == LifecycleState::Stopping);
                }
                LifecycleState::Stopped => {
                    if let Some(run) = &status.run {
                        assert!(run.ended_at.is_some());
                    }
                }
                _ => assert!(status.run.as_ref().unwrap().ended_at.is_some()),
            }
        }
        tokio::task::yield_now().await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for task in churn {
        task.await.unwrap();
    }
    assert!(snapshots > 10);
    assert!(slowest < Duration::from_millis(100), "slowest snapshot took {slowest:?}");
    let report = h.manager.shutdown().await;
    assert!(report.is_clean(), "{report:?}");
}
