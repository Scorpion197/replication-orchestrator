//! M6 multi-replica tests with in-process workers: several controllers over
//! one shared store (U01..U12, C19, E06, E08). PostgreSQL concurrency tests
//! are in ro-store's pg_m6.rs; real processes in e2e_m6.rs.

mod fleet;

use std::{sync::Arc, time::Duration};

use fleet::{Ctl, Harness, Process, WAIT};
use ro_controller::{
    ControlPlane, PlaneOptions,
    assess::{Condition, ObservedState},
    fleet::Verification,
    outbox::{Fault, point},
    reconciler,
    service::RecoverRequest,
};
use ro_protocol::{ApplyOutcome, Intent, IntentCommand, wire};
use ro_store::{
    Catalog, CommandKind, CommandState, DesiredState, NewCommand, ObservationOutcome,
    ObservationReport, StoreError,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const A: &str = "worker-a";

async fn poll(ctl: &Ctl, worker: &str) {
    let slot = ctl.fleet.get(worker).unwrap();
    ro_controller::fleet::poll(slot, &ctl.store, &ctl.settings).await;
}

async fn pass(ctl: &Ctl, worker: &str) {
    let slot = ctl.fleet.get(worker).unwrap();
    reconciler::pass(ctl, slot, &CancellationToken::new()).await.unwrap();
}

async fn start_command(h: &Harness, id: &ro_common::PipelineId) -> ro_store::CommandRecord {
    let commands = h.store.commands(Some(id), false, 100).await.unwrap();
    commands
        .into_iter()
        .find(|c| c.kind == CommandKind::Apply && c.intent == Some(DesiredState::Running))
        .expect("a start command")
}

#[test]
fn u01_command_identity_and_payload_are_canonical() {
    let id = |g, i: &str, intent| IntentCommand::command_id_for("asg-1", i, g, intent);
    assert_eq!(id(3, "inc-1", Intent::Running), id(3, "inc-1", Intent::Running));
    assert_ne!(id(3, "inc-1", Intent::Running), id(4, "inc-1", Intent::Running));
    assert_ne!(id(3, "inc-1", Intent::Running), id(3, "inc-2", Intent::Running));
    assert_ne!(id(3, "inc-1", Intent::Running), id(3, "inc-1", Intent::Stopped));

    let h_req = fleet::request("orders");
    let profiles = ro_controller::Profiles::new(fleet::profiles_config(), Default::default());
    let definition = profiles.define(h_req).unwrap();
    let command = IntentCommand {
        pipeline_id: definition.id.clone(),
        assignment_id: "asg-1".into(),
        assignment_generation: 1,
        worker_id: A.into(),
        incarnation: "inc-1".into(),
        generation: 3,
        intent: Intent::Running,
        command_id: id(3, "inc-1", Intent::Running),
        definition,
    };
    // Two replicas building the same command produce the same bytes.
    assert_eq!(wire::encode_command(&command), wire::encode_command(&command.clone()));
    assert_eq!(wire::decode_command(&wire::encode_command(&command)).unwrap(), command);
}

#[tokio::test]
async fn u02_conflicting_payload_is_rejected_and_the_original_kept() {
    let h = Harness::new(&[A], 2);
    let id = h.bound("orders", A).await;
    let new = |payload: &[u8]| NewCommand {
        command_id: "asg/inc/2/running".into(),
        kind: CommandKind::Apply,
        pipeline_id: id.clone(),
        assignment_id: "asg".into(),
        assignment_generation: 1,
        worker_id: A.into(),
        incarnation: "inc".into(),
        generation: 2,
        intent: Some(DesiredState::Running),
        handover_id: None,
        payload: payload.to_vec(),
    };
    let first = h.store.prepare_command(&new(b"one")).await.unwrap();
    assert_eq!(h.store.prepare_command(&new(b"one")).await.unwrap(), first, "same payload");
    let err = h.store.prepare_command(&new(b"two")).await.unwrap_err();
    assert!(matches!(err, StoreError::CommandConflict(_)), "{err:?}");
    let kept = h.store.commands(Some(&id), false, 10).await.unwrap();
    assert_eq!(kept[0].payload.as_deref(), Some(&b"one"[..]));
}

#[tokio::test]
async fn u03_two_replicas_delivering_one_start_admit_one_run() {
    let h = Harness::new(&[A], 2);
    let b = h.peer(None);
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    poll(&b, A).await; // B's view predates the start
    h.poll(A).await;
    h.pass(A).await;
    h.wait_worker_state(A, &id, ro_common::LifecycleState::Running).await;
    // B acts on its older view: its newer poll lets it replay the same command.
    poll(&b, A).await;
    pass(&b, A).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started(A), 1, "one run despite two senders");
    let command = start_command(&h, &id).await;
    let events = h.store.command_events(&command.command_id).await.unwrap();
    assert!(events.iter().any(|e| e.event == "claimed" && e.controller == h.ctl.incarnation));
    assert!(command.may_have_escaped);
}

#[tokio::test]
async fn u04_duplicate_start_after_terminal_failure_does_not_restart() {
    let h = Harness::new(&[A], 2);
    let b = h.peer(None);
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    h.next_run(A).await.fail("destination rejected a batch");
    h.converge(&id, |v| v.failure.is_some()).await;
    for _ in 0..3 {
        poll(&b, A).await;
        pass(&b, A).await;
        h.step().await;
    }
    assert_eq!(h.started(A), 1, "no replica restarts a blocked generation");
    assert_eq!(h.view(&id).await.condition, Condition::Blocked);
}

#[tokio::test]
async fn u05_late_start_from_one_replica_after_anothers_stop_barrier() {
    let h = Harness::new(&[A], 2);
    let paths = h.isolated_paths();
    let a = h.peer(Some(&paths));
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    paths[A].set_hold(true);
    poll(&a, A).await;
    pass(&a, A).await;
    assert_eq!(paths[A].held().len(), 1, "A's start is delayed in the network");

    let stop = h.desire(&id, DesiredState::Stopped).await;
    // B (the harness controller) sends the stop barrier.
    h.poll(A).await;
    h.pass(A).await;
    h.poll(A).await;
    let mark = h.view(&id).await.watermark.expect("barrier recorded");
    assert_eq!(mark.generation, stop);

    let late = paths[A].release_held();
    assert_eq!(late[0].outcome, ApplyOutcome::StaleGeneration);
    assert_eq!(h.started(A), 0, "no task for the late start");
    let start = start_command(&h, &id).await;
    h.store.supersede_stale_commands().await.unwrap();
    let start = h
        .store
        .commands(Some(&id), false, 10)
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.command_id == start.command_id)
        .unwrap();
    assert_eq!(start.state, CommandState::Superseded, "escaped, so superseded and not unsent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e06_paused_dispatcher_cannot_start_after_a_newer_stop() {
    let h = Harness::new(&[A], 2);
    let a = h.peer(None);
    let gate = Arc::new(Notify::new());
    a.faults.set(point::BEFORE_SEND, Some(Fault::Gate(Arc::clone(&gate))));
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    poll(&a, A).await;
    let paused = {
        let a = Arc::clone(&a);
        tokio::spawn(async move { pass(&a, A).await })
    };
    // A has claimed the start and is paused before sending it.
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let claimed = h.store.commands(Some(&id), true, 10).await.unwrap();
        if claimed.iter().any(|c| c.state == CommandState::Claimed) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "A never claimed");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let stop = h.desire(&id, DesiredState::Stopped).await;
    h.poll(A).await;
    h.pass(A).await;
    h.poll(A).await;
    assert_eq!(h.view(&id).await.watermark.unwrap().generation, stop);

    a.faults.set(point::BEFORE_SEND, None);
    gate.notify_one();
    paused.await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.started(A), 0, "the resumed old start was rejected by the barrier");
    let view = h.converge(&id, |v| v.condition == Condition::Converged).await;
    assert_eq!(view.observed_state, ObservedState::Stopped);
    let record = h.store.get(&id).await.unwrap();
    assert!(record.execution_reservation.is_none(), "unit released only after the barrier");
}

#[tokio::test]
async fn c19_lost_reply_after_admission_yields_one_run() {
    let h = Harness::new(&[A], 2);
    let paths = h.isolated_paths();
    let a = h.peer(Some(&paths));
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    paths[A].set_drop_replies(true);
    poll(&a, A).await;
    pass(&a, A).await;
    drop(a); // A crashes with the outcome unknown.
    let command = start_command(&h, &id).await;
    assert_eq!(command.state, CommandState::AwaitingObservation);
    assert!(command.last_outcome.unwrap().starts_with("unknown"));
    let view = h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(view.condition, Condition::Converged);
    assert_eq!(h.started(A), 1, "observed and kept, not started again");
}

fn recover(expected: &str, replacement: &str) -> RecoverRequest {
    RecoverRequest {
        expected_incarnation: expected.into(),
        replacement_incarnation: replacement.into(),
        previous_process_terminated: true,
        reason: "old process verified gone".into(),
        acknowledge_uncertainty: true,
    }
}

#[tokio::test]
async fn u10_c23_unexpected_incarnation_blocks_every_replica_until_recovery() {
    let h = Harness::new(&[A], 2);
    let b = h.peer(None);
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let authorized = h.incarnation(A);
    let old_inventory = h.remote(A).agent_inventory();

    let old = h.remote(A).replace(Process::start(A, 2));
    let replacement = h.incarnation(A);
    h.poll(A).await;
    let worker = h.store.workers().await.unwrap().remove(0);
    assert_eq!(worker.blocked_incarnation.as_deref(), Some(replacement.as_str()));

    // The old process answers again: the blocker is sticky for every replica.
    let newer = h.remote(A).put_back(old);
    poll(&b, A).await;
    h.poll(A).await;
    for ctl in [&h.ctl, &b] {
        let st = ctl.fleet.get(A).unwrap().state();
        assert!(matches!(st.verification, Verification::RecoveryRequired { .. }), "{st:?}");
    }
    let applies = h.remote(A).applies();
    h.desire(&id, DesiredState::Stopped).await;
    pass(&b, A).await;
    h.pass(A).await;
    assert_eq!(h.remote(A).applies(), applies, "no command while blocked");
    // Snapshots of other incarnations are not comparable and not accepted.
    let report = ObservationReport {
        worker_id: A.into(),
        incarnation: authorized.clone(),
        sequence: old_inventory.sequence + 1_000,
        sampled_ago: Duration::ZERO,
        controller: "test".into(),
        info: Vec::new(),
        inventory: wire::encode_inventory(&old_inventory),
    };
    let outcome = h.store.publish_observation(&report).await.unwrap();
    assert_eq!(outcome, ObservationOutcome::NotAuthorized);

    // Only an operator recovery clears it.
    let old = h.remote(A).put_back(newer);
    let manager = old.lock().unwrap().manager.clone();
    manager.shutdown().await;
    h.poll(A).await;
    h.ctl.recover(A, recover(&authorized, &replacement)).await.unwrap();
    h.poll(A).await;
    poll(&b, A).await;
    assert_eq!(b.fleet.get(A).unwrap().state().verification, Verification::Verified);
    assert!(h.store.workers().await.unwrap()[0].blocked_incarnation.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn u12_shutdown_sends_nothing_keeps_intent_and_releases_claims() {
    let h = Harness::new(&[A], 2);
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    let ctl = Arc::clone(&h.ctl);
    let plane =
        ControlPlane::start(Arc::clone(&ctl), PlaneOptions { listen: None, reconcile: true })
            .await
            .unwrap();
    h.wait_worker_state(A, &id, ro_common::LifecycleState::Running).await;

    // A second start is claimed and abandoned, like a send in flight.
    ctl.faults.set(point::AFTER_CLAIM, Some(Fault::Drop));
    let other = h.bound("events", A).await;
    h.desire(&other, DesiredState::Running).await;
    let deadline = tokio::time::Instant::now() + WAIT;
    while !h.store.commands(Some(&other), true, 10).await.unwrap().iter().any(|c| {
        c.state == CommandState::Claimed && c.claimed_by.as_deref() == Some(&ctl.incarnation)
    }) {
        assert!(tokio::time::Instant::now() < deadline, "no claim");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let generation = h.store.get(&id).await.unwrap().generation;
    let applies = h.remote(A).applies();
    assert!(plane.stop().await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.remote(A).applies(), applies, "no stop broadcast");
    let record = h.store.get(&id).await.unwrap();
    assert_eq!((record.desired, record.generation), (DesiredState::Running, generation));
    assert_eq!(h.worker_state(A, &id), Some(ro_common::LifecycleState::Running));
    let claim = h.store.commands(Some(&other), true, 10).await.unwrap().remove(0);
    assert!(claim.claim_expires_at.unwrap() <= chrono::Utc::now(), "claim released");
    let replicas = h.store.controllers(10).await.unwrap();
    assert!(replicas.iter().any(|r| r.incarnation == ctl.incarnation && r.stopped_at.is_some()));
}

#[tokio::test]
async fn e08_replica_cut_off_from_a_worker_reports_shared_observations_and_sends_nothing() {
    let h = Harness::new(&[A], 2);
    let paths = h.isolated_paths();
    let a = h.peer(Some(&paths));
    let id = h.bound("orders", A).await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;

    paths[A].set_down(true);
    for _ in 0..3 {
        poll(&a, A).await;
    }
    a.shared.replace(h.store.observations().await.unwrap());
    let view = a.get(&id).await.unwrap();
    assert!(view.observation_fresh, "{view:#?}");
    assert_eq!(view.observed_state, ObservedState::Running);
    assert_eq!(view.observed_via.as_deref(), Some(h.ctl.incarnation.as_str()));
    h.desire(&id, DesiredState::Stopped).await;
    pass(&a, A).await;
    assert_eq!(paths[A].applies(), 0, "a shared observation never authorizes a send");
    let view = h.converge(&id, |v| v.observed_state == ObservedState::Stopped).await;
    assert_eq!(view.condition, Condition::Converged);
}
