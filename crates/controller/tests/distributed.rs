//! Controller tests with in-process workers (C02..C20, M2 regressions).
//! C01 (schema upgrade) needs PostgreSQL and lives in api_pg.rs.

mod fleet;

use std::{sync::Arc, time::Duration};

use fleet::{Harness, Process};
use ro_common::LifecycleState;
use ro_controller::{
    ControlPlane, PlaneOptions,
    assess::{Condition, ObservedState},
    service::{RecoverRequest, ServiceError},
};
use ro_protocol::{ApplyOutcome, Intent, WorkerApi};
use ro_replication::fake::{Behavior, OnShutdown};
use ro_store::{Catalog, DesiredState, Dispatch, StoreError};

fn recover(expected: &str, replacement: &str) -> RecoverRequest {
    RecoverRequest {
        expected_incarnation: expected.into(),
        replacement_incarnation: replacement.into(),
        previous_process_terminated: true,
        reason: "host rebooted; old process verified gone".into(),
        acknowledge_uncertainty: false,
    }
}

/// Kills the process behind `worker` and starts a new incarnation there.
async fn replace_process(h: &Harness, worker: &str) -> String {
    let old = h.remote(worker).replace(Process::start(worker, 2));
    let manager = old.lock().unwrap().manager.clone();
    manager.shutdown().await;
    h.incarnation(worker)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c02_concurrent_assignment_to_different_workers() {
    let h = Harness::new(&["worker-a", "worker-b"], 2);
    let id = h.create("orders").await;
    let (a, b) = tokio::join!(h.ctl.assign(&id, "worker-a"), h.ctl.assign(&id, "worker-b"));
    assert!(a.is_ok() != b.is_ok(), "{a:?} {b:?}");
    let (won, lost) = if a.is_ok() { (a, b) } else { (b, a) };
    assert!(matches!(lost, Err(ServiceError::Store(StoreError::AssignRejected(_)))), "{lost:?}");
    let assignment = h.view(&id).await.assignment.unwrap();
    assert_eq!(assignment.worker_id, won.unwrap().worker_id);
}

#[tokio::test]
async fn c03_binding_replay_is_idempotent_and_reassignment_rejected() {
    let h = Harness::new(&["worker-a", "worker-b"], 2);
    let id = h.create("orders").await;
    let first = h.ctl.assign(&id, "worker-a").await.unwrap();
    let replay = h.ctl.assign(&id, "worker-a").await.unwrap();
    assert!(first.changed && !replay.changed);
    assert_eq!(first.assignment_id, replay.assignment_id);
    let moved = h.ctl.assign(&id, "worker-b").await;
    assert!(matches!(moved, Err(ServiceError::Store(StoreError::AssignRejected(_)))));
    assert!(matches!(h.ctl.assign(&id, "worker-z").await, Err(ServiceError::UnknownWorker(_))));
    // Binding requires the pipeline to be stopped.
    let other = h.create("events").await;
    h.desire(&other, DesiredState::Running).await;
    assert!(h.ctl.assign(&other, "worker-a").await.is_err());
    assert_eq!(h.view(&id).await.assignment.unwrap().worker_id, "worker-a");
}

#[tokio::test]
async fn c04_unassigned_running_pipeline_waits_without_remote_start() {
    let mut h = Harness::new(&["worker-a"], 2);
    // No worker may resolve the source profile: nothing can be placed.
    h.roster[0].sources = Some(Vec::new());
    h.restart_controller();
    let id = h.create("orders").await;
    h.desire(&id, DesiredState::Running).await;
    for _ in 0..3 {
        h.step().await;
    }
    let view = h.view(&id).await;
    assert_eq!(view.condition, Condition::WaitingForAssignment);
    assert_eq!(view.reason, "incompatible_profiles");
    assert_eq!(view.observed_state, ObservedState::Pending);
    assert!(view.assignment.is_none());
    assert_eq!(h.remote("worker-a").applies(), 0);
    assert_eq!(h.started("worker-a"), 0);
}

#[tokio::test]
async fn c05_intent_committed_before_a_crash_is_dispatched_after_restart() {
    let mut h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    // The controller dies before any pass; a new one only has the catalog.
    h.restart_controller();
    let view = h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(view.condition, Condition::Converged);
    assert_eq!(h.started("worker-a"), 1);
}

#[tokio::test]
async fn c06_dispatch_persisted_then_crash_before_or_after_delivery() {
    let mut h = Harness::new(&["worker-a"], 2);
    // Before delivery: the dispatch row exists, the RPC never left.
    let id = h.bound("orders", "worker-a").await;
    let generation = h.desire(&id, DesiredState::Running).await;
    h.poll("worker-a").await;
    let record = h.store.get(&id).await.unwrap();
    let assignment = record.assignment.unwrap().assignment_id;
    let incarnation = h.incarnation("worker-a");
    let command_id = ro_protocol::IntentCommand::command_id_for(
        &assignment,
        &incarnation,
        generation,
        Intent::Running,
    );
    let dispatch = Dispatch {
        worker_id: "worker-a".into(),
        incarnation,
        generation,
        intent: DesiredState::Running,
        command_id: command_id.clone(),
        dispatched_at: chrono::Utc::now(),
    };
    // M4: a start is recorded only with the binding's execution unit reserved.
    assert!(!h.store.record_dispatch(&id, &assignment, &dispatch).await.unwrap());
    let admission = ro_store::Admission {
        pipeline_id: id.clone(),
        assignment_id: assignment.clone(),
        worker_id: "worker-a".into(),
        incarnation: dispatch.incarnation.clone(),
        generation,
        reported_limit: 2,
        config_revision: "test".into(),
    };
    assert_eq!(h.store.admit(&admission).await.unwrap(), ro_store::AdmitOutcome::Reserved);
    assert!(h.store.record_dispatch(&id, &assignment, &dispatch).await.unwrap());
    h.restart_controller();
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started("worker-a"), 1);
    assert_eq!(h.view(&id).await.dispatch.unwrap().command_id, command_id);

    // After delivery: the worker admitted the run but the reply was lost.
    let other = h.bound("events", "worker-a").await;
    h.desire(&other, DesiredState::Running).await;
    h.remote("worker-a").set_drop_replies(true);
    h.poll("worker-a").await;
    h.pass("worker-a").await;
    h.pass("worker-a").await; // no newer observation: not resent
    let sent = h.remote("worker-a").applies();
    h.restart_controller();
    for _ in 0..3 {
        h.step().await;
    }
    h.remote("worker-a").set_drop_replies(false);
    let view = h.converge(&other, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started("worker-a"), 2, "one run per pipeline");
    assert!(h.remote("worker-a").applies() >= sent);
    assert_eq!(view.watermark.unwrap().generation, view.generation);
}

#[tokio::test]
async fn c07_lost_stop_reply_does_not_claim_stopped() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    let fake = h.process("worker-a").lock().unwrap().fake.clone();
    fake.set_behavior(&id, Behavior { on_shutdown: OnShutdown::Ignore, ..Behavior::default() });
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let run = h.next_run("worker-a").await;

    h.desire(&id, DesiredState::Stopped).await;
    h.remote("worker-a").set_drop_replies(true);
    for _ in 0..3 {
        h.step().await;
    }
    run.wait_shutdown_requested().await;
    let view = h.view(&id).await;
    assert_eq!(view.observed_state, ObservedState::Stopping);
    assert_ne!(view.condition, Condition::Converged);

    run.set_on_shutdown(OnShutdown::Cooperate);
    h.remote("worker-a").set_drop_replies(false);
    let view = h.converge(&id, |v| v.observed_state == ObservedState::Stopped).await;
    assert_eq!(view.condition, Condition::Converged);
}

#[tokio::test]
async fn c08_empty_inventory_with_a_start_in_flight_needs_the_stop_barrier() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.remote("worker-a").set_hold(true);
    h.poll("worker-a").await;
    h.pass("worker-a").await;
    assert_eq!(h.remote("worker-a").held().len(), 1, "start is delayed in the network");

    let stop_generation = h.desire(&id, DesiredState::Stopped).await;
    h.remote("worker-a").set_hold(false);
    h.poll("worker-a").await;
    // The worker has never heard of the pipeline, yet the controller must not
    // treat that as stopped: it sends the barrier first.
    assert_ne!(h.view(&id).await.condition, Condition::Converged);
    h.pass("worker-a").await;
    h.poll("worker-a").await;
    let view = h.view(&id).await;
    let mark = view.watermark.as_ref().expect("barrier recorded");
    assert_eq!((mark.generation, mark.intent.as_str()), (stop_generation, "stopped"));

    let late = h.remote("worker-a").release_held();
    assert_eq!(late[0].outcome, ApplyOutcome::StaleGeneration);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.started("worker-a"), 0);
    let view = h.converge(&id, |v| v.condition == Condition::Converged).await;
    assert_eq!(view.observed_state, ObservedState::Stopped);
}

#[tokio::test]
async fn c09_superseded_messages_cannot_override_current_state() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let early = h.remote("worker-a").agent_inventory();

    // A held command for an older generation arrives after a newer one failed.
    let old_generation = h.view(&id).await.generation;
    h.desire(&id, DesiredState::Stopped).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Stopped).await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    h.next_run("worker-a").await;
    let run = h.next_run("worker-a").await;
    run.fail("destination rejected a batch");
    let view = h.converge(&id, |v| v.failure.is_some()).await;
    let blocked = view.failure.unwrap();
    assert!(blocked.blocking);

    let record = h.store.get(&id).await.unwrap();
    let stale = ro_protocol::IntentCommand {
        assignment_generation: 1,
        pipeline_id: id.clone(),
        assignment_id: record.assignment.unwrap().assignment_id,
        worker_id: "worker-a".into(),
        incarnation: h.incarnation("worker-a"),
        generation: old_generation,
        intent: Intent::Running,
        command_id: "late".into(),
        definition: record.definition.clone(),
    };
    let result = h.remote("worker-a").apply(stale).await.unwrap();
    assert_eq!(result.outcome, ApplyOutcome::StaleGeneration);

    // A delayed, older inventory is ignored.
    h.remote("worker-a").replay_inventory(Some(early));
    h.poll("worker-a").await;
    h.remote("worker-a").replay_inventory(None);
    let view = h.view(&id).await;
    assert_eq!(view.observed_state, ObservedState::Failed);
    assert_eq!(view.failure.unwrap().generation, blocked.generation);
    assert_eq!(h.started("worker-a"), 2);
}

#[tokio::test]
async fn c10_failed_poll_is_stale_at_once_and_replaces_nothing() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let applies = h.remote("worker-a").applies();

    h.remote("worker-a").set_down(true);
    h.poll("worker-a").await;
    let worker = h.ctl.worker("worker-a").await.unwrap();
    assert_eq!(worker.status, "suspect");
    let view = h.view(&id).await;
    assert_eq!(view.observed_state, ObservedState::Unknown);
    assert_eq!(view.condition, Condition::Unknown);
    assert!(!view.observation_fresh);
    assert_eq!(view.last_known_state, Some(ObservedState::Running));
    h.pass("worker-a").await;
    assert_eq!(h.remote("worker-a").applies(), applies);
    assert_eq!(h.worker_state("worker-a", &id), Some(LifecycleState::Running));
    assert_eq!(h.started("worker-a"), 1);

    for _ in 0..3 {
        h.poll("worker-a").await;
    }
    assert_eq!(h.ctl.worker("worker-a").await.unwrap().status, "unreachable");
    assert_eq!(h.view(&id).await.assignment.unwrap().worker_id, "worker-a");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c11_a_hanging_worker_does_not_slow_the_others() {
    let h = Harness::new(&["worker-a", "worker-b"], 2);
    let a = h.bound("orders", "worker-a").await;
    let b = h.bound("events", "worker-b").await;
    h.remote("worker-a").set_hang(true);
    let plane =
        ControlPlane::start(Arc::clone(&h.ctl), PlaneOptions { listen: None, reconcile: true })
            .await
            .unwrap();
    h.desire(&a, DesiredState::Running).await;
    let started = tokio::time::Instant::now();
    h.desire(&b, DesiredState::Running).await;
    h.wait_worker_state("worker-b", &b, LifecycleState::Running).await;
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    h.desire(&b, DesiredState::Stopped).await;
    h.wait_worker_state("worker-b", &b, LifecycleState::Stopped).await;
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(h.view(&a).await.observed_state, ObservedState::Unknown);
    assert!(plane.stop().await);
}

#[tokio::test]
async fn c12_store_failure_before_dispatch_commit_sends_nothing() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.poll("worker-a").await;
    h.store.fail_writes(true);
    for _ in 0..3 {
        h.pass("worker-a").await;
    }
    assert_eq!(h.remote("worker-a").applies(), 0);
    h.store.fail_reads(true);
    let slot = h.ctl.fleet.get("worker-a").unwrap();
    assert!(ro_controller::reconciler::pass(&h.ctl, slot, &h.cancel).await.is_err());
    assert_eq!(h.remote("worker-a").applies(), 0);
    h.store.fail_reads(false);
    h.store.fail_writes(false);
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started("worker-a"), 1);
}

#[tokio::test]
async fn c13_unrecorded_terminal_failure_suppresses_restart() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let run = h.next_run("worker-a").await;
    h.store.fail_writes(true);
    run.fail("destination rejected a batch");
    h.wait_worker_state("worker-a", &id, LifecycleState::Failed).await;
    for _ in 0..5 {
        h.step().await;
    }
    assert!(h.store.failure_write_attempts() >= 1);
    assert_eq!(h.started("worker-a"), 1, "no retry storm while the marker is not durable");
    h.store.fail_writes(false);
    let view = h.converge(&id, |v| v.failure.is_some()).await;
    assert!(view.failure.unwrap().blocking);
    assert_eq!(view.condition, Condition::Blocked);
    for _ in 0..3 {
        h.step().await;
    }
    assert_eq!(h.started("worker-a"), 1);
}

#[tokio::test]
async fn c14_controller_restart_reuses_live_runs() {
    let mut h = Harness::new(&["worker-a", "worker-b"], 2);
    let a = h.bound("orders", "worker-a").await;
    let b = h.bound("events", "worker-b").await;
    h.desire(&a, DesiredState::Running).await;
    h.desire(&b, DesiredState::Running).await;
    let before_a = h.converge(&a, |v| v.observed_state == ObservedState::Running).await;
    let before_b = h.converge(&b, |v| v.observed_state == ObservedState::Running).await;
    h.restart_controller();
    for _ in 0..3 {
        h.step().await;
    }
    let after_a = h.view(&a).await;
    let after_b = h.view(&b).await;
    assert_eq!(after_a.run.unwrap().run_id, before_a.run.unwrap().run_id);
    assert_eq!(after_b.run.unwrap().run_id, before_b.run.unwrap().run_id);
    assert_eq!(
        after_a.assignment.unwrap().assignment_id,
        before_a.assignment.unwrap().assignment_id
    );
    assert_eq!((h.started("worker-a"), h.started("worker-b")), (1, 1));
}

#[tokio::test]
async fn c15_unexpected_incarnation_requires_recovery() {
    let h = Harness::new(&["worker-a", "worker-b"], 2);
    let id = h.bound("orders", "worker-a").await;
    let other = h.bound("events", "worker-b").await;
    h.desire(&id, DesiredState::Running).await;
    h.desire(&other, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let old = h.incarnation("worker-a");
    let new = replace_process(&h, "worker-a").await;
    for _ in 0..3 {
        h.step().await;
    }
    let worker = h.ctl.worker("worker-a").await.unwrap();
    assert_eq!(worker.status, "recovery_required");
    assert_eq!(worker.authorized_incarnation.as_deref(), Some(old.as_str()));
    assert_eq!(worker.observed_incarnation.as_deref(), Some(new.as_str()));
    let view = h.view(&id).await;
    assert_eq!(view.reason, "worker_recovery_required");
    assert_eq!(view.condition, Condition::Blocked);
    assert_eq!(h.started("worker-a"), 0, "no start without authorization");
    assert_eq!(h.view(&other).await.observed_state, ObservedState::Running);
}

#[tokio::test]
async fn c16_invalid_recovery_is_rejected_without_change() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let old = h.incarnation("worker-a");
    let new = replace_process(&h, "worker-a").await;
    h.step().await;

    let unattested = RecoverRequest { previous_process_terminated: false, ..recover(&old, &new) };
    let no_reason = RecoverRequest { reason: " ".into(), ..recover(&old, &new) };
    let wrong_target = recover(&old, "some-other-incarnation");
    for request in [unattested, no_reason, wrong_target] {
        let result = h.ctl.recover("worker-a", request).await;
        assert!(matches!(result, Err(ServiceError::RecoveryPrecondition(_))), "{result:?}");
    }
    let stale =
        RecoverRequest { acknowledge_uncertainty: true, ..recover("an-older-incarnation", &new) };
    let stale = h.ctl.recover("worker-a", stale).await;
    assert!(
        matches!(stale, Err(ServiceError::Store(StoreError::RecoveryRejected(_)))),
        "{stale:?}"
    );
    let workers = h.store.workers().await.unwrap();
    assert_eq!(workers[0].authorized_incarnation, old);
    assert!(workers[0].previous_incarnation.is_none());
    assert_eq!(h.started("worker-a"), 0);
}

#[tokio::test]
async fn c17_valid_recovery_is_applied_once_and_old_messages_are_rejected() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    let before = h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let old = h.incarnation("worker-a");
    let record = h.store.get(&id).await.unwrap();
    let new = replace_process(&h, "worker-a").await;
    h.step().await;

    let request = recover(&old, &new);
    let first = h.ctl.recover("worker-a", request.clone()).await.unwrap();
    assert!(first.changed);
    assert_eq!(first.previous_state, "clean");
    let replay = h.ctl.recover("worker-a", request).await.unwrap();
    assert!(!replay.changed);

    let view = h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(view.generation, before.generation, "intent preserved");
    assert_eq!(view.assignment.unwrap().assignment_id, before.assignment.unwrap().assignment_id);
    assert!(view.run.unwrap().run_id.starts_with(&new));
    assert_eq!(h.started("worker-a"), 1);

    let old_command = ro_protocol::IntentCommand {
        assignment_generation: 1,
        pipeline_id: id.clone(),
        assignment_id: record.assignment.unwrap().assignment_id,
        worker_id: "worker-a".into(),
        incarnation: old,
        generation: record.generation + 5,
        intent: Intent::Stopped,
        command_id: "from-the-old-process".into(),
        definition: record.definition,
    };
    let result = h.remote("worker-a").apply(old_command).await.unwrap();
    assert_eq!(result.outcome, ApplyOutcome::WrongTarget);
    assert_eq!(h.worker_state("worker-a", &id), Some(LifecycleState::Running));
}

#[tokio::test]
async fn c18_failed_generation_stays_blocked_across_replacement() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    h.next_run("worker-a").await.fail("destination rejected a batch");
    let failed = h.converge(&id, |v| v.failure.is_some()).await;
    let old = h.incarnation("worker-a");
    let new = replace_process(&h, "worker-a").await;
    h.step().await;
    h.ctl.recover("worker-a", recover(&old, &new)).await.unwrap();
    for _ in 0..3 {
        h.step().await;
    }
    let view = h.view(&id).await;
    assert_eq!(view.condition, Condition::Blocked);
    assert_eq!(view.failure.unwrap().generation, failed.generation);
    assert_eq!(h.started("worker-a"), 0, "a replacement does not clear the block");

    h.ctl.retry(&id, failed.generation).await.unwrap();
    let view = h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert!(view.failure.is_none() || !view.failure.unwrap().blocking);
    assert_eq!(h.started("worker-a"), 1);
}

#[tokio::test]
async fn c19_endpoint_answering_as_another_worker_gets_no_commands() {
    let mut h = Harness::new(&["worker-a"], 2);
    // worker-b's roster entry points at worker-a's process.
    h.remotes.insert("worker-b".into(), h.remote("worker-a").clone());
    h.roster.push(ro_controller::RosterEntry {
        id: "worker-b".into(),
        endpoint: "http://worker-a.test:50052".into(),
        max_executions: 100,
        sources: None,
        destinations: None,
        states: None,
    });
    h.restart_controller();
    let id = h.bound("orders", "worker-b").await;
    h.desire(&id, DesiredState::Running).await;
    for _ in 0..3 {
        h.poll("worker-b").await;
        h.pass("worker-b").await;
    }
    let worker = h.ctl.worker("worker-b").await.unwrap();
    assert_eq!(worker.status, "identity_conflict");
    assert!(worker.condition.unwrap().contains("worker-a"));
    assert_eq!(h.view(&id).await.reason, "worker_identity_conflict");
    assert_eq!(h.remote("worker-a").applies(), 0);
    assert!(h.store.workers().await.unwrap().iter().all(|w| w.id != "worker-b"));
}

#[tokio::test]
async fn c20_intent_changes_during_a_worker_outage_are_durable_but_unconverged() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    h.remote("worker-a").set_down(true);
    let intent = h.ctl.set_desired(&id, DesiredState::Stopped).await.unwrap();
    assert!(intent.changed);
    for _ in 0..3 {
        h.step().await;
    }
    let view = h.view(&id).await;
    assert_eq!(view.desired_state, DesiredState::Stopped);
    assert_eq!(view.generation, intent.generation);
    assert_eq!(view.observed_state, ObservedState::Unknown);
    assert_ne!(view.condition, Condition::Converged);
    assert_eq!(h.worker_state("worker-a", &id), Some(LifecycleState::Running), "still replicating");

    h.remote("worker-a").set_down(false);
    let view = h.converge(&id, |v| v.condition == Condition::Converged).await;
    assert_eq!(view.observed_state, ObservedState::Stopped);
}

#[tokio::test]
async fn m2_rapid_alternation_converges_without_overlap() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    for i in 0..6 {
        let desired = if i % 2 == 0 { DesiredState::Running } else { DesiredState::Stopped };
        h.desire(&id, desired).await;
        h.step().await;
    }
    h.desire(&id, DesiredState::Running).await;
    let view = h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(view.condition, Condition::Converged);
    let fake = h.process("worker-a").lock().unwrap().fake.clone();
    assert_eq!(fake.max_active_for(&id), 1);
}

#[tokio::test]
async fn m2_capacity_wait_then_admission_and_stops_are_not_starved() {
    let h = Harness::new(&["worker-a"], 1);
    let a = h.bound("orders", "worker-a").await;
    let b = h.bound("events", "worker-a").await;
    h.desire(&a, DesiredState::Running).await;
    h.converge(&a, |v| v.observed_state == ObservedState::Running).await;
    h.desire(&b, DesiredState::Running).await;
    let view = h.converge(&b, |v| v.condition == Condition::WaitingForCapacity).await;
    assert_ne!(view.observed_state, ObservedState::Running);
    h.desire(&a, DesiredState::Stopped).await;
    h.converge(&a, |v| v.observed_state == ObservedState::Stopped).await;
    h.converge(&b, |v| v.observed_state == ObservedState::Running).await;
    let fake = h.process("worker-a").lock().unwrap().fake.clone();
    assert_eq!(fake.max_active(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m2_concurrent_retries_accept_one_generation() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    h.next_run("worker-a").await.fail("boom");
    let failed = h.converge(&id, |v| v.failure.is_some()).await;
    let (x, y) =
        tokio::join!(h.ctl.retry(&id, failed.generation), h.ctl.retry(&id, failed.generation));
    assert_eq!([x.is_ok(), y.is_ok()].iter().filter(|ok| **ok).count(), 1, "{x:?} {y:?}");
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started("worker-a"), 2);
}

#[tokio::test]
async fn plane_stop_leaves_workers_running() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    let plane =
        ControlPlane::start(Arc::clone(&h.ctl), PlaneOptions { listen: None, reconcile: true })
            .await
            .unwrap();
    h.desire(&id, DesiredState::Running).await;
    h.wait_worker_state("worker-a", &id, LifecycleState::Running).await;
    assert!(plane.stop().await);
    assert!(matches!(
        h.ctl.set_desired(&id, DesiredState::Stopped).await,
        Err(ServiceError::ShuttingDown)
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.worker_state("worker-a", &id), Some(LifecycleState::Running));
}
