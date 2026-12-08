mod support;

use std::time::Duration;

use ro_common::{CleanupState, FailureKind, LifecycleState, SecretRef};
use ro_worker::StopOutcome;
use support::{Fixture, WorkerProcess};

const START_DEADLINE: Duration = Duration::from_secs(60);
const CONVERGE_DEADLINE: Duration = Duration::from_secs(90);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it01_initial_snapshot() {
    let fx = Fixture::new(1, 25).await;
    let manager = fx.manager(fx.config());
    let id = &fx.pipes[0].id;
    manager.start(id).unwrap();
    manager.wait_for(id, START_DEADLINE, |s| s.state == LifecycleState::Running).await.unwrap();
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    assert_eq!(fx.dest_rows(0).await.unwrap().len(), 25);
    assert!(manager.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it02_ongoing_changes_converge() {
    let fx = Fixture::new(1, 20).await;
    let manager = fx.manager(fx.config());
    manager.start(&fx.pipes[0].id).unwrap();
    fx.wait_converged(0, CONVERGE_DEADLINE).await;

    let t = &fx.pipes[0].table;
    fx.exec(&format!("INSERT INTO {t} SELECT g, 'new-' || g, g FROM generate_series(100, 109) g"))
        .await;
    fx.exec(&format!("UPDATE {t} SET val = 'updated', n = n + 1000 WHERE id <= 5")).await;
    fx.exec(&format!("DELETE FROM {t} WHERE id BETWEEN 15 AND 20")).await;
    fx.exec(&format!("UPDATE {t} SET id = 500 WHERE id = 6")).await;
    fx.wait_converged(0, CONVERGE_DEADLINE).await;

    let rows = fx.dest_rows(0).await.unwrap();
    assert_eq!(rows.len(), 20 + 10 - 6);
    assert!(rows.iter().any(|r| r.starts_with("500\t")));
    assert!(manager.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it03_three_concurrent_pipelines_are_isolated() {
    let fx = Fixture::new(3, 15).await;
    let manager = fx.manager(fx.config());
    for pipe in &fx.pipes {
        manager.start(&pipe.id).unwrap();
    }
    for i in 0..3 {
        let t = &fx.pipes[i].table;
        fx.exec(&format!(
            "INSERT INTO {t} SELECT g, 'p{i}-cdc-' || g, g FROM generate_series(1000, 1004) g"
        ))
        .await;
    }
    for i in 0..3 {
        fx.wait_converged(i, CONVERGE_DEADLINE).await;
        assert_eq!(fx.dest_tables(i).await, vec![fx.pipes[i].dest_table()]);
        for row in fx.dest_rows(i).await.unwrap() {
            assert!(row.contains(&format!("p{i}-")), "foreign row {row:?} in pipeline {i}");
        }
    }
    assert_eq!(manager.worker_status().active_executions, 3);
    assert!(manager.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it04_stop_one_pipeline_others_continue() {
    let fx = Fixture::new(3, 10).await;
    let manager = fx.manager(fx.config());
    for pipe in &fx.pipes {
        manager.start(&pipe.id).unwrap();
    }
    for i in 0..3 {
        fx.wait_converged(i, CONVERGE_DEADLINE).await;
    }

    let stopped = &fx.pipes[1].id;
    assert!(matches!(manager.stop(stopped), Ok(StopOutcome::Requested { .. })));
    let status = manager
        .wait_for(stopped, Duration::from_secs(30), |s| s.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(status.state, LifecycleState::Stopped, "{status}");
    assert_eq!(status.cleanup, CleanupState::Confirmed);

    for i in 0..3 {
        let t = &fx.pipes[i].table;
        fx.exec(&format!(
            "INSERT INTO {t} SELECT g, 'p{i}-after-' || g, g FROM generate_series(200, 209) g"
        ))
        .await;
    }
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    fx.wait_converged(2, CONVERGE_DEADLINE).await;
    for i in [0, 2] {
        assert_eq!(manager.status(&fx.pipes[i].id).unwrap().state, LifecycleState::Running);
    }
    assert_eq!(fx.dest_rows(1).await.unwrap().len(), 10);
    assert!(manager.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it05_restart_resumes_from_durable_state() {
    let fx = Fixture::new(1, 10).await;
    let manager = fx.manager(fx.config());
    let id = &fx.pipes[0].id;
    let t = &fx.pipes[0].table;
    manager.start(id).unwrap();
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    fx.exec(&format!("INSERT INTO {t} SELECT g, 'cdc-' || g, g FROM generate_series(100, 104) g"))
        .await;
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    let lsn_before = fx.wait_flush_lsn(0, CONVERGE_DEADLINE).await;
    fx.wait_initial_sync_done(0, CONVERGE_DEADLINE).await;
    let copies_before = fx.copy_history(0).await;

    manager.stop(id).unwrap();
    manager
        .wait_for(id, Duration::from_secs(30), |s| s.state == LifecycleState::Stopped)
        .await
        .unwrap();
    assert!(fx.apply_slot_exists(0).await, "ordinary stop must keep the replication slot");

    fx.exec(&format!(
        "INSERT INTO {t} SELECT g, 'while-stopped-' || g, g FROM generate_series(300, 319) g"
    ))
    .await;
    fx.exec(&format!("UPDATE {t} SET val = 'changed-while-stopped' WHERE id <= 3")).await;
    fx.exec(&format!("DELETE FROM {t} WHERE id = 10")).await;

    let restarted = manager.start(id).unwrap();
    assert_eq!(restarted.attempt, 2);
    fx.wait_converged(0, CONVERGE_DEADLINE).await;

    assert_eq!(fx.copy_history(0).await, copies_before, "restart must not re-run the initial copy");
    let lsn_after = fx.wait_flush_lsn(0, CONVERGE_DEADLINE).await;
    assert!(lsn_after >= lsn_before, "checkpoint went backwards: {lsn_before} -> {lsn_after}");
    assert!(manager.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it06_worker_restart_reuses_identity_and_state() {
    let fx = Fixture::new(3, 10).await;
    let manager = fx.manager(fx.config());
    for pipe in &fx.pipes {
        manager.start(&pipe.id).unwrap();
    }
    for i in 0..3 {
        fx.wait_converged(i, CONVERGE_DEADLINE).await;
    }
    for i in 0..3 {
        fx.wait_initial_sync_done(i, CONVERGE_DEADLINE).await;
    }
    let copies = fx.copy_histories().await;
    let report = manager.shutdown().await;
    assert!(report.is_clean(), "{report:?}");
    drop(manager);

    for i in 0..3 {
        let t = &fx.pipes[i].table;
        fx.exec(&format!(
            "INSERT INTO {t} SELECT g, 'p{i}-offline-' || g, g FROM generate_series(50, 59) g"
        ))
        .await;
        assert!(fx.apply_slot_exists(i).await);
    }

    let manager = fx.manager(fx.config());
    for pipe in &fx.pipes {
        let status = manager.status(&pipe.id).unwrap();
        assert_eq!(status.state, LifecycleState::Pending);
        assert_eq!(status.etl_pipeline_id.as_str(), pipe.etl_id);
        manager.start(&pipe.id).unwrap();
    }
    for i in 0..3 {
        fx.wait_converged(i, CONVERGE_DEADLINE).await;
    }
    let after = fx.copy_histories().await;
    assert_eq!(after, copies, "no pipeline re-ran its initial copy");
    assert!(manager.shutdown().await.is_clean());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it07_kill_during_replication_then_recover() {
    let fx = Fixture::new(1, 20).await;
    let config_path = fx.write_config_file();
    let t = fx.pipes[0].table.clone();

    let mut worker = WorkerProcess::spawn(&config_path, "all");
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    fx.exec(&format!(
        "INSERT INTO {t} SELECT g, 'before-kill-' || g, g FROM generate_series(100, 149) g"
    ))
    .await;
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    let lsn_before = fx.wait_flush_lsn(0, CONVERGE_DEADLINE).await;
    fx.wait_initial_sync_done(0, CONVERGE_DEADLINE).await;
    let copies_before = fx.copy_history(0).await;

    let writer = {
        let pool = fx.source_pool().clone();
        let t = t.clone();
        tokio::spawn(async move {
            for id in 1000..1200_i64 {
                let sql = format!("INSERT INTO {t} VALUES ({id}, 'during-kill-{id}', {id})");
                sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&pool).await.unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    worker.kill().await;
    writer.await.unwrap();
    fx.exec(&format!("UPDATE {t} SET val = 'after-kill' WHERE id < 10")).await;
    assert!(fx.apply_slot_exists(0).await, "slot must survive the crash");

    let mut restarted = WorkerProcess::spawn(&config_path, "all");
    fx.wait_converged(0, Duration::from_secs(150)).await;
    assert_eq!(fx.copy_history(0).await, copies_before, "recovery must resume, not re-snapshot");
    let lsn_after = fx.wait_flush_lsn(0, CONVERGE_DEADLINE).await;
    assert!(lsn_after >= lsn_before, "checkpoint went backwards: {lsn_before} -> {lsn_after}");

    restarted.signal("TERM");
    let status = restarted.wait_exit(Duration::from_secs(40)).await;
    assert!(status.success(), "restarted worker exit: {status:?}\n{}", restarted.stdout());
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it08_failing_pipeline_is_isolated_and_reported() {
    let fx = Fixture::new(3, 10).await;
    let mut config = fx.config();
    config.pipelines[1].publication = format!("{}_missing", fx.pipes[1].publication);
    config.pipelines[2].state_store.password = Some(SecretRef::env("RO_IT_WRONG_PASSWORD"));
    let manager = fx.manager(config);
    for pipe in &fx.pipes {
        manager.start(&pipe.id).unwrap();
    }

    let missing =
        manager.wait_for(&fx.pipes[1].id, START_DEADLINE, |s| s.state.is_terminal()).await.unwrap();
    assert_eq!(missing.state, LifecycleState::Failed);
    let error = missing.last_error.unwrap();
    assert_eq!(error.kind, FailureKind::StartupFailed);
    println!("missing publication error: {}", error.message);
    assert!(error.message.contains("does not exist"), "{}", error.message);

    let bad_auth =
        manager.wait_for(&fx.pipes[2].id, START_DEADLINE, |s| s.state.is_terminal()).await.unwrap();
    assert_eq!(bad_auth.state, LifecycleState::Failed);
    let error = bad_auth.last_error.unwrap();
    assert_eq!(error.kind, FailureKind::StartupFailed);
    println!("bad credentials error: {}", error.message);
    assert!(!error.message.contains(support::WRONG_PASSWORD), "secret leaked: {}", error.message);
    for value in support::secret_values() {
        assert!(!error.message.contains(&value), "secret leaked: {}", error.message);
    }

    let t = &fx.pipes[0].table;
    fx.exec(&format!(
        "INSERT INTO {t} SELECT g, 'healthy-' || g, g FROM generate_series(100, 109) g"
    ))
    .await;
    fx.wait_converged(0, CONVERGE_DEADLINE).await;
    assert_eq!(manager.status(&fx.pipes[0].id).unwrap().state, LifecycleState::Running);
    let report = manager.shutdown().await;
    assert!(report.is_clean(), "{report:?}");
    fx.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker compose stack"]
async fn it09_sigterm_graceful_shutdown() {
    let fx = Fixture::new(3, 10).await;
    let config_path = fx.write_config_file();
    let mut worker = WorkerProcess::spawn(&config_path, "all");
    for i in 0..3 {
        fx.wait_converged(i, CONVERGE_DEADLINE).await;
    }
    worker.signal("TERM");
    let started = std::time::Instant::now();
    let status = worker.wait_exit(Duration::from_secs(40)).await;
    let stdout = worker.stdout();
    let stderr = worker.stderr();
    assert!(status.success(), "exit {status:?}\n{stdout}\n{stderr}");
    assert!(started.elapsed() < Duration::from_secs(27), "exceeded the shutdown policy bound");
    assert!(stdout.contains("shutdown report: clean=true"), "{stdout}");
    for pipe in &fx.pipes {
        assert!(
            stdout.contains(&format!("{} run=", pipe.id)) && stdout.contains("final_state=Stopped"),
            "{stdout}"
        );
    }
    assert_eq!(stderr.matches("stop requested; draining ETL pipeline").count(), 3, "{stderr}");
    assert!(stderr.contains("worker shutdown completed cleanly"));
    for value in support::secret_values() {
        assert!(
            !stdout.contains(&value) && !stderr.contains(&value),
            "credential in worker output"
        );
    }
    fx.cleanup().await;
}
