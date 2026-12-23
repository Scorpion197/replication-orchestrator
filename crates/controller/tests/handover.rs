//! M5 handover workflow with in-process workers over the fake runtime.
//! Store transitions run against the in-memory catalog; the PostgreSQL
//! transactions are covered in ro-store's pg tests.

mod fleet;

use std::time::Duration;

use fleet::{Harness, Process, WAIT};
use ro_common::{LifecycleState, PipelineId};
use ro_controller::{
    assess::ObservedState,
    handover::{EvidenceBody, EvidenceCheck, EvidenceChecks, HandoverBody, HandoverView},
    service::{RecoverRequest, ServiceError},
};
use ro_protocol::{ApplyOutcome, Intent, IntentCommand};
use ro_replication::fake::{Behavior, OnShutdown};
use ro_store::{
    Advance, Assignment, AssignmentOrigin, Catalog, DesiredState, FailureMarker, HandoverMode,
    HandoverPhase, HandoverRejection, PipelineRecord, StoreError, TargetReservation,
};

const A: &str = "worker-a";
const B: &str = "worker-b";
const C: &str = "worker-c";

async fn record(h: &Harness, id: &PipelineId) -> PipelineRecord {
    h.store.get(id).await.unwrap()
}

async fn current(h: &Harness, id: &PipelineId) -> Assignment {
    record(h, id).await.assignment.unwrap()
}

async fn body(h: &Harness, id: &PipelineId, target: Option<&str>, request: &str) -> HandoverBody {
    let a = current(h, id).await;
    HandoverBody {
        mode: HandoverMode::Planned,
        target_worker_id: target.map(Into::into),
        expected_assignment_id: a.assignment_id,
        expected_assignment_generation: a.generation,
        request_id: request.into(),
        reason: "test move".into(),
    }
}

/// A pipeline bound to `worker` and running there.
async fn running_on(h: &Harness, name: &str, worker: &str) -> PipelineId {
    let id = h.bound(name, worker).await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    id
}

async fn request(h: &Harness, id: &PipelineId, target: Option<&str>, key: &str) -> HandoverView {
    let (created, view) = h.ctl.request_handover(id, body(h, id, target, key).await).await.unwrap();
    assert!(created);
    view
}

async fn handover(h: &Harness, hid: &str) -> HandoverView {
    h.ctl.get_handover(hid).await.unwrap()
}

/// Steps the whole system until the handover satisfies `pred`.
async fn until(h: &Harness, hid: &str, pred: impl Fn(&HandoverView) -> bool) -> HandoverView {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        h.step().await;
        let view = handover(h, hid).await;
        if pred(&view) {
            return view;
        }
        assert!(tokio::time::Instant::now() < deadline, "handover stuck: {view:#?}");
    }
}

/// Only polls and coordinator passes: no ordinary reconciliation.
async fn coordinate_until(h: &Harness, hid: &str, phase: HandoverPhase) -> HandoverView {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        for w in h.remotes.keys() {
            h.poll(w).await;
        }
        h.handover().await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let view = handover(h, hid).await;
        if view.phase == phase {
            return view;
        }
        assert!(tokio::time::Instant::now() < deadline, "never reached {phase}: {view:#?}");
    }
}

fn blocker(view: &HandoverView) -> Option<&str> {
    view.blocker.as_ref().map(|b| b.code.as_str())
}

fn evidence(incarnation: &str) -> EvidenceBody {
    let ok = |d: &str| EvidenceCheck { verified: true, detail: d.into() };
    EvidenceBody {
        expected_origin_incarnation: incarnation.into(),
        process_identity: "pid 4242".into(),
        process_terminated: true,
        restart_prevented: true,
        procedure: "docs/manual-testing-m5.md#crash-recovery".into(),
        checks: EvidenceChecks {
            source_sessions: ok("no active slot for the pipeline"),
            destination_writes: ok("no running query on the destination database"),
            state_store_writes: ok("no session of the old process"),
        },
        operator: "tester".into(),
        reason: "worker host lost".into(),
    }
}

fn recover(expected: &str, replacement: &str) -> RecoverRequest {
    RecoverRequest {
        expected_incarnation: expected.into(),
        replacement_incarnation: replacement.into(),
        previous_process_terminated: true,
        reason: "verified gone".into(),
        acknowledge_uncertainty: true,
    }
}

fn source_units(records: &[PipelineRecord]) -> usize {
    records.iter().filter(|r| r.source_reservation.is_some()).count()
}

fn rejected(err: ServiceError) -> HandoverRejection {
    match err {
        ServiceError::Store(StoreError::HandoverRejected(r)) => r,
        other => panic!("expected a handover rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn m5_planned_relocation_moves_a_running_pipeline_break_before_make() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let before = record(&h, &id).await;
    let origin = before.assignment.clone().unwrap();
    let view = request(&h, &id, Some(B), "move-1").await;
    assert_eq!(view.phase, HandoverPhase::WaitingForTarget);

    let done = until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;

    let after = record(&h, &id).await;
    let new = after.assignment.clone().unwrap();
    assert_eq!(new.worker_id, B);
    assert_eq!(new.generation, 2);
    assert_eq!(new.origin, AssignmentOrigin::Handover);
    assert_ne!(new.assignment_id, origin.assignment_id);
    assert_eq!(after.definition, before.definition, "ETL identity unchanged");
    assert_eq!(after.generation, before.generation, "intent generation is independent");
    assert_eq!(after.execution_reservation.as_ref().unwrap().worker_id, B);
    assert_eq!(source_units(&h.store.list().await.unwrap()), 1);
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Stopped));
    assert_eq!(h.worker_state(B, &id), Some(LifecycleState::Running));
    assert_eq!(h.started(A), 1);
    assert_eq!(h.started(B), 1);
    // The origin keeps a tombstone for the retired assignment.
    let inventory = h.remote(A).agent_inventory();
    let tomb = inventory.retirement(&origin.assignment_id).unwrap();
    assert_eq!(tomb.handover_id, done.handover_id);
    assert_eq!(done.evidence.as_ref().unwrap()["class"], "retirement");
    let history = h.store.assignment_history(&id).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].assignment_id, origin.assignment_id);
    let events = h.ctl.get_handover(&done.handover_id).await.unwrap().events.unwrap();
    let phases: Vec<_> = events.iter().map(|e| e.phase).collect();
    assert_eq!(
        phases,
        [
            HandoverPhase::WaitingForTarget,
            HandoverPhase::TargetReserved,
            HandoverPhase::RetiringOrigin,
            HandoverPhase::OriginSafe,
            HandoverPhase::CutoverCommitted,
            HandoverPhase::Completed,
        ]
    );
}

#[tokio::test]
async fn m5_c02_concurrent_requests_create_one_active_workflow() {
    let h = Harness::new(&[A, B, C], 4);
    let id = running_on(&h, "orders", A).await;
    let (one, two) = (body(&h, &id, Some(B), "r-b").await, body(&h, &id, Some(C), "r-c").await);
    let (x, y) = tokio::join!(h.ctl.request_handover(&id, one), h.ctl.request_handover(&id, two));
    let results = [x, y];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    let err = results.into_iter().find_map(Result::err).unwrap();
    assert!(matches!(rejected(err), HandoverRejection::ActiveHandover { .. }));
    assert_eq!(h.ctl.list_handovers(true, 10).await.unwrap().len(), 1);
}

#[tokio::test]
async fn m5_c03_replayed_request_returns_the_same_workflow() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let first = request(&h, &id, Some(B), "same").await;
    let (created, again) =
        h.ctl.request_handover(&id, body(&h, &id, Some(B), "same").await).await.unwrap();
    assert!(!created);
    assert_eq!(again.handover_id, first.handover_id);
    // Same key, different payload.
    let mut other = body(&h, &id, None, "same").await;
    other.reason = "something else".into();
    let err = h.ctl.request_handover(&id, other).await.unwrap_err();
    assert!(matches!(rejected(err), HandoverRejection::RequestConflict { .. }));
    // A stale expected assignment is refused.
    let mut stale = body(&h, &id, Some(B), "stale").await;
    stale.expected_assignment_generation = 7;
    h.ctl.cancel_handover(&first.handover_id).await.unwrap();
    let err = h.ctl.request_handover(&id, stale).await.unwrap_err();
    assert!(matches!(rejected(err), HandoverRejection::Stale { .. }));
}

#[tokio::test]
async fn m5_c04_full_target_waits_while_the_origin_keeps_running() {
    let h = Harness::new(&[A, B], 1);
    let id = running_on(&h, "orders", A).await;
    let other = running_on(&h, "other", B).await;
    let view = request(&h, &id, Some(B), "move").await;
    for _ in 0..5 {
        h.step().await;
    }
    let view = handover(&h, &view.handover_id).await;
    assert_eq!(view.phase, HandoverPhase::WaitingForTarget);
    assert_eq!(blocker(&view), Some("WaitingForTargetCapacity"));
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Running));
    assert_eq!(h.remote(A).retires(), 0, "nothing retired without a target");
    // Capacity appears: the workflow continues.
    h.desire(&other, DesiredState::Stopped).await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(h.worker_state(B, &id), Some(LifecycleState::Running));
}

#[tokio::test]
async fn m5_c04_incompatible_target_is_refused_or_reported() {
    let mut h = Harness::new(&[A, B], 4);
    h.roster[1].sources = Some(vec!["another-source".into()]);
    h.restart_controller();
    let id = running_on(&h, "orders", A).await;
    let err = h.ctl.request_handover(&id, body(&h, &id, Some(B), "x").await).await.unwrap_err();
    assert!(matches!(err, ServiceError::Incompatible(_)), "{err:?}");
    let view = request(&h, &id, None, "auto").await;
    let view = until(&h, &view.handover_id, |v| v.blocker.is_some()).await;
    assert_eq!(blocker(&view), Some("IncompatibleTargetProfiles"));
    assert_eq!(view.phase, HandoverPhase::WaitingForTarget);
    assert_eq!(current(&h, &id).await.worker_id, A);
}

#[tokio::test]
async fn m5_c05_parallel_holds_only_take_free_units() {
    let h = Harness::new(&[A, B], 1);
    let p1 = h.bound("p1", A).await;
    let p2 = h.bound("p2", A).await;
    for w in h.remotes.keys() {
        h.poll(w).await;
    }
    let one = request(&h, &p1, Some(B), "h1").await;
    let two = request(&h, &p2, Some(B), "h2").await;
    let inc = h.incarnation(B);
    let hold = |hid: &str| TargetReservation {
        handover_id: hid.into(),
        revision: 1,
        worker_id: B.into(),
        incarnation: inc.clone(),
        reported_limit: 1,
    };
    let (first, second) = (hold(&one.handover_id), hold(&two.handover_id));
    let (x, y) = tokio::join!(h.store.reserve_target(&first), h.store.reserve_target(&second));
    let results = [x, y];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    let err = results.into_iter().find_map(Result::err).unwrap();
    assert!(matches!(
        err,
        StoreError::HandoverRejected(HandoverRejection::Allocation(
            ro_store::AllocationRejection::NoWorkerCapacity { .. }
        ))
    ));
    // The hold counts like an execution: no new placement on B.
    let worker = h.ctl.worker(B).await.unwrap();
    assert_eq!(worker.budget.reserved_executions, 1);
    assert_eq!(worker.target_holds.len(), 1);
}

#[tokio::test]
async fn m5_c06_cancel_before_retirement_releases_the_hold_once() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let reservation = record(&h, &id).await.execution_reservation;
    let view = request(&h, &id, Some(B), "move").await;
    h.remote(A).set_down(true);
    let view = until(&h, &view.handover_id, |v| {
        v.phase == HandoverPhase::TargetReserved && v.blocker.is_some()
    })
    .await;
    assert_eq!(blocker(&view), Some("OriginUnreachable"));
    assert!(view.cancellable);
    let cancelled = h.ctl.cancel_handover(&view.handover_id).await.unwrap();
    assert_eq!(cancelled.phase, HandoverPhase::Cancelled);
    assert!(!cancelled.target.unwrap().capacity_held);
    let replay = h.ctl.cancel_handover(&view.handover_id).await.unwrap();
    assert_eq!(replay.phase, HandoverPhase::Cancelled);
    let after = record(&h, &id).await;
    assert_eq!(after.assignment.unwrap().worker_id, A);
    assert_eq!(after.execution_reservation, reservation);
    assert!(after.handover.is_none());
    assert_eq!(h.ctl.worker(B).await.unwrap().budget.reserved_executions, 0);
    assert_eq!(h.remote(A).retires(), 0);
    h.remote(A).set_down(false);
    h.step().await;
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Running));
}

#[tokio::test]
async fn m5_c07_cancel_is_refused_once_retirement_may_have_escaped() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_hold_retires(true);
    let view = request(&h, &id, Some(B), "move").await;
    let view = until(&h, &view.handover_id, |v| v.phase == HandoverPhase::RetiringOrigin).await;
    assert!(!view.cancellable);
    let err = h.ctl.cancel_handover(&view.handover_id).await.unwrap_err();
    assert!(matches!(rejected(err), HandoverRejection::Phase { .. }));
    // The command is still in the network: nothing stopped, nothing started.
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Running));
    assert_eq!(h.started(B), 0);
    assert!(record(&h, &id).await.dispatch_frozen_by.is_some());
    h.remote(A).set_hold_retires(false);
    h.remote(A).release_held_retires();
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(h.started(B), 1);
}

#[tokio::test]
async fn m5_c08_controller_restart_recovers_the_same_hold() {
    let mut h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_down(true);
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::TargetReserved).await;
    h.restart_controller();
    h.step().await;
    let list = h.ctl.list_handovers(true, 10).await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].handover_id, view.handover_id);
    assert_eq!(h.ctl.worker(B).await.unwrap().budget.reserved_executions, 1, "one hold");
    h.remote(A).set_down(false);
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
}

#[tokio::test]
async fn m5_c10_lost_retirement_reply_is_resolved_by_observation() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_drop_replies(true);
    let view = request(&h, &id, Some(B), "move").await;
    let view = until(&h, &view.handover_id, |v| v.phase == HandoverPhase::RetiringOrigin).await;
    h.remote(A).set_drop_replies(false);
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert!(h.remote(A).retires() >= 1);
    assert_eq!(h.started(A), 1, "one origin run, shut down once");
    assert_eq!(h.started(B), 1);
}

#[tokio::test]
async fn m5_w05_late_start_for_the_retired_assignment_is_rejected() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let old = record(&h, &id).await;
    let a = old.assignment.clone().unwrap();
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    let late = IntentCommand {
        pipeline_id: id.clone(),
        assignment_id: a.assignment_id.clone(),
        assignment_generation: a.generation,
        worker_id: A.into(),
        incarnation: h.incarnation(A),
        generation: old.generation + 10,
        intent: Intent::Running,
        command_id: "late".into(),
        definition: old.definition.clone(),
    };
    assert_eq!(h.remote(A).deliver(late).outcome, ApplyOutcome::AssignmentRetired);
    assert_eq!(h.started(A), 1);
}

#[tokio::test]
async fn m5_c11_bad_recovery_evidence_is_refused() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let origin_inc = h.incarnation(A);
    // Recovery is refused while the origin still answers.
    let mut b = body(&h, &id, Some(B), "rec").await;
    b.mode = HandoverMode::Recovery;
    let err = h.ctl.request_handover(&id, b.clone()).await.unwrap_err();
    assert!(matches!(err, ServiceError::HandoverPrecondition(_)), "{err:?}");

    h.remote(A).set_down(true);
    for _ in 0..4 {
        h.step().await;
    }
    let (_, view) = h.ctl.request_handover(&id, b).await.unwrap();
    let view = until(&h, &view.handover_id, |v| v.phase == HandoverPhase::AwaitingEvidence).await;
    assert!(record(&h, &id).await.dispatch_frozen_by.is_some());
    let hid = view.handover_id.clone();
    let wrong = h.ctl.submit_evidence(&hid, evidence("other-incarnation")).await;
    assert!(matches!(wrong, Err(ServiceError::HandoverPrecondition(_))));
    // Process termination alone is not enough (C12).
    let mut partial = evidence(&origin_inc);
    partial.checks.destination_writes.verified = false;
    let err = h.ctl.submit_evidence(&hid, partial).await.unwrap_err();
    assert!(err.to_string().contains("destination_writes"), "{err}");
    let mut alive = evidence(&origin_inc);
    alive.restart_prevented = false;
    assert!(h.ctl.submit_evidence(&hid, alive).await.is_err());
    // The origin answering again also refuses evidence.
    h.remote(A).set_down(false);
    h.step().await;
    assert!(h.ctl.submit_evidence(&hid, evidence(&origin_inc)).await.is_err());
    assert_eq!(handover(&h, &hid).await.phase, HandoverPhase::AwaitingEvidence);
    assert_eq!(h.started(B), 0);
    // While frozen, the reachable origin is not restarted by ordinary reconciliation.
    assert_eq!(h.started(A), 1);
}

#[tokio::test]
async fn m5_c13_missed_heartbeats_alone_never_move_a_pipeline() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_down(true);
    for _ in 0..10 {
        h.step().await;
    }
    assert_eq!(current(&h, &id).await.worker_id, A);
    assert!(h.ctl.list_handovers(false, 10).await.unwrap().is_empty());
    assert_eq!(h.started(B), 0);
    // A planned request needs a live origin.
    let err = h.ctl.request_handover(&id, body(&h, &id, Some(B), "x").await).await.unwrap_err();
    assert!(matches!(err, ServiceError::HandoverPrecondition(_)));
}

#[tokio::test]
async fn m5_e09_assisted_recovery_with_complete_evidence() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let origin_inc = h.incarnation(A);
    // The origin process dies: stop its run, then cut the network.
    h.remote(A).set_down(true);
    for _ in 0..4 {
        h.step().await;
    }
    let mut b = body(&h, &id, Some(B), "rec").await;
    b.mode = HandoverMode::Recovery;
    let (_, view) = h.ctl.request_handover(&id, b).await.unwrap();
    let view = until(&h, &view.handover_id, |v| v.phase == HandoverPhase::AwaitingEvidence).await;
    let accepted = h.ctl.submit_evidence(&view.handover_id, evidence(&origin_inc)).await.unwrap();
    assert_eq!(accepted.phase, HandoverPhase::OriginSafe);
    assert_eq!(accepted.evidence.unwrap()["class"], "operator_recovery");
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(current(&h, &id).await.worker_id, B);
    assert_eq!(h.worker_state(B, &id), Some(LifecycleState::Running));
}

#[tokio::test]
async fn m5_c14_accounting_moves_atomically_with_one_source_unit() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_hold_retires(true);
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::RetiringOrigin).await;
    // Origin unit retained, target hold held, one source unit.
    assert_eq!(h.ctl.worker(A).await.unwrap().budget.reserved_executions, 1);
    assert_eq!(h.ctl.worker(B).await.unwrap().budget.reserved_executions, 1);
    assert_eq!(source_units(&h.store.list().await.unwrap()), 1);
    h.remote(A).set_hold_retires(false);
    h.remote(A).release_held_retires();
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(h.ctl.worker(A).await.unwrap().budget.reserved_executions, 0);
    let b = h.ctl.worker(B).await.unwrap();
    assert_eq!(b.budget.reserved_executions, 1);
    assert!(b.target_holds.is_empty(), "hold converted, not doubled");
    assert_eq!(source_units(&h.store.list().await.unwrap()), 1);
    assert_eq!(record(&h, &id).await.execution_reservation.unwrap().origin, "handover");
}

#[tokio::test]
async fn m5_c15_c26_store_failures_never_send_or_cut_over_from_stale_state() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let view = request(&h, &id, Some(B), "move").await;
    for w in h.remotes.keys() {
        h.poll(w).await;
    }
    h.handover().await; // target reserved
    h.store.fail_writes(true);
    for _ in 0..3 {
        for w in h.remotes.keys() {
            h.poll(w).await;
        }
        h.handover().await;
    }
    assert_eq!(h.remote(A).retires(), 0, "no retirement without its durable dispatch record");
    assert_eq!(handover(&h, &view.handover_id).await.phase, HandoverPhase::TargetReserved);
    h.store.fail_writes(false);
    coordinate_until(&h, &view.handover_id, HandoverPhase::OriginSafe).await;
    h.store.fail_writes(true);
    for _ in 0..3 {
        h.handover().await;
    }
    assert_eq!(current(&h, &id).await.worker_id, A, "no partial cutover");
    h.store.fail_reads(true);
    assert!(h.ctl.handover_pass().await.is_err());
    h.store.fail_reads(false);
    h.store.fail_writes(false);
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
}

#[tokio::test]
async fn m5_c16_restart_after_cutover_resumes_on_the_new_assignment() {
    let mut h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let view = request(&h, &id, Some(B), "move").await;
    coordinate_until(&h, &view.handover_id, HandoverPhase::CutoverCommitted).await;
    assert_eq!(h.started(B), 0, "cutover does not start anything by itself");
    h.restart_controller();
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(current(&h, &id).await.worker_id, B);
    assert_eq!(h.started(A), 1);
    assert_eq!(h.started(B), 1);
}

#[tokio::test]
async fn m5_c17_old_outcomes_cannot_touch_the_new_assignment() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let old = current(&h, &id).await;
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    let r = record(&h, &id).await;
    let marker = FailureMarker {
        generation: r.generation,
        run: "old-run".into(),
        kind: "Runtime".into(),
        message: "late failure from the origin".into(),
        cleanup_confirmed: true,
        at: chrono::Utc::now(),
    };
    assert!(!h.store.record_failure(&id, &old.assignment_id, &marker).await.unwrap());
    h.desire(&id, DesiredState::Stopped).await;
    let g = record(&h, &id).await.generation;
    assert!(!h.store.release_execution(&id, &old.assignment_id, g).await.unwrap());
    let r = record(&h, &id).await;
    assert!(!r.is_blocked());
    assert!(r.execution_reservation.is_some());
}

#[tokio::test]
async fn m5_c19_target_failure_blocks_without_reviving_the_origin() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.process(B)
        .lock()
        .unwrap()
        .fake
        .set_behavior(&id, Behavior { auto_ready: false, on_shutdown: OnShutdown::Cooperate });
    let view = request(&h, &id, Some(B), "move").await;
    coordinate_until(&h, &view.handover_id, HandoverPhase::CutoverCommitted).await;
    h.step().await;
    h.next_run(B).await.fail_startup("boom");
    let view = until(&h, &view.handover_id, |v| v.blocker.is_some()).await;
    assert_eq!(blocker(&view), Some("TargetTerminalFailure"));
    let r = record(&h, &id).await;
    assert!(r.is_blocked());
    assert_eq!(r.assignment.unwrap().worker_id, B);
    for _ in 0..3 {
        h.step().await;
    }
    assert_eq!(h.started(A), 1, "the retired origin is never restarted");
}

#[tokio::test]
async fn m5_c20_stop_during_retirement_applies_only_to_the_new_assignment() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_hold_retires(true);
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::RetiringOrigin).await;
    h.desire(&id, DesiredState::Stopped).await;
    h.step().await;
    h.remote(A).set_hold_retires(false);
    h.remote(A).release_held_retires();
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    let r = record(&h, &id).await;
    assert_eq!(r.assignment.as_ref().unwrap().worker_id, B);
    assert!(r.execution_reservation.is_none(), "stopped cutover releases the hold");
    assert_eq!(h.started(B), 0);
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started(B), 1);
    assert_eq!(h.started(A), 1);
}

#[tokio::test]
async fn m5_e04_stopped_pipeline_moves_without_any_execution() {
    let h = Harness::new(&[A, B], 4);
    let id = h.bound("orders", A).await;
    h.step().await;
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    let r = record(&h, &id).await;
    assert_eq!(r.assignment.unwrap().worker_id, B);
    assert!(r.source_reservation.is_some());
    assert!(r.execution_reservation.is_none());
    assert_eq!(h.started(A) + h.started(B), 0);
}

#[tokio::test]
async fn m5_e12_round_trip_a_b_a_uses_fresh_assignments() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let a1 = current(&h, &id).await;
    let one = request(&h, &id, Some(B), "to-b").await;
    until(&h, &one.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    let b2 = current(&h, &id).await;
    let two = request(&h, &id, Some(A), "to-a").await;
    until(&h, &two.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    let a3 = current(&h, &id).await;
    assert_eq!((a3.worker_id.as_str(), a3.generation), (A, 3));
    assert_ne!(a3.assignment_id, a1.assignment_id);
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Running));
    assert_eq!(h.worker_state(B, &id), Some(LifecycleState::Stopped));
    assert_eq!((h.started(A), h.started(B)), (2, 1));
    // A late command for A1 cannot touch A3.
    let r = record(&h, &id).await;
    let late = IntentCommand {
        pipeline_id: id.clone(),
        assignment_id: a1.assignment_id.clone(),
        assignment_generation: 1,
        worker_id: A.into(),
        incarnation: h.incarnation(A),
        generation: r.generation + 1,
        intent: Intent::Stopped,
        command_id: "late-a1".into(),
        definition: r.definition.clone(),
    };
    assert_eq!(h.remote(A).deliver(late).outcome, ApplyOutcome::AssignmentRetired);
    h.step().await;
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Running));
    let history = h.store.assignment_history(&id).await.unwrap();
    let ids: Vec<_> = history.iter().map(|x| x.assignment_id.clone()).collect();
    assert_eq!(ids, [a1.assignment_id, b2.assignment_id]);
}

#[tokio::test]
async fn m5_c22_changed_target_incarnation_withholds_cutover_until_recovery() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    h.remote(A).set_hold_retires(true);
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::RetiringOrigin).await;
    let old_b = h.incarnation(B);
    h.remote(B).replace(Process::start(B, 4));
    let new_b = h.incarnation(B);
    h.remote(A).set_hold_retires(false);
    h.remote(A).release_held_retires();
    let view = until(&h, &view.handover_id, |v| {
        v.blocker.as_ref().is_some_and(|b| b.code == "TargetRecoveryRequired")
    })
    .await;
    assert_eq!(view.phase, HandoverPhase::OriginSafe);
    assert_eq!(current(&h, &id).await.worker_id, A);
    assert_eq!(h.started(B), 0);
    h.ctl.recover(B, recover(&old_b, &new_b)).await.unwrap();
    let done = until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(done.target.unwrap().incarnation.as_deref(), Some(new_b.as_str()));
    assert_eq!(h.started(B), 1);
}

#[tokio::test]
async fn m5_c23_origin_recovery_gives_a_frozen_assignment_no_authority() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let old_a = h.incarnation(A);
    h.remote(A).set_hold_retires(true);
    let view = request(&h, &id, Some(B), "move").await;
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::RetiringOrigin).await;
    // The origin process is replaced before it saw the retirement.
    h.remote(A).set_hold_retires(false);
    h.remote(A).replace(Process::start(A, 4));
    let new_a = h.incarnation(A);
    h.step().await;
    let recovered = h.ctl.recover(A, recover(&old_a, &new_a)).await.unwrap();
    assert!(recovered.notes.iter().any(|n| n.contains("frozen by handover")), "{recovered:?}");
    let view = until(&h, &view.handover_id, |v| {
        v.blocker.as_ref().is_some_and(|b| b.code == "OriginRetirementUnconfirmed")
    })
    .await;
    for _ in 0..3 {
        h.step().await;
    }
    assert_eq!(h.started(A), 0, "the new origin process starts nothing for the frozen assignment");
    let accepted = h.ctl.submit_evidence(&view.handover_id, evidence(&old_a)).await.unwrap();
    assert_eq!(accepted.phase, HandoverPhase::OriginSafe);
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(h.started(B), 1);
}

#[tokio::test]
async fn m5_c25_drain_moves_every_binding_with_bounded_holds() {
    let h = Harness::new(&[A, B, C], 4);
    let p1 = running_on(&h, "p1", A).await;
    let p2 = running_on(&h, "p2", A).await;
    let p3 = h.bound("p3", A).await;
    let drain = h.ctl.drain(A, Default::default()).await.unwrap();
    assert!(drain.maintenance && !drain.drained);
    assert_eq!(drain.bindings.len(), 3);
    assert!(drain.bindings.iter().all(|b| b.handover_id.is_some()));
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        h.step().await;
        if h.ctl.drain_view(A).await.unwrap().drained {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "drain stuck");
    }
    for id in [&p1, &p2, &p3] {
        assert_ne!(current(&h, id).await.worker_id, A);
    }
    assert_eq!(h.ctl.list_handovers(true, 10).await.unwrap().len(), 0);
    // No new placement on a draining worker.
    let p4 = h.create("p4").await;
    h.desire(&p4, DesiredState::Running).await;
    h.converge(&p4, |v| v.observed_state == ObservedState::Running).await;
    assert_ne!(current(&h, &p4).await.worker_id, A);
    let undrained = h.ctl.undrain(A).await.unwrap();
    assert!(!undrained.maintenance && undrained.changed);
}

#[tokio::test]
async fn m5_c27_a_blocked_workflow_leaves_other_pipelines_responsive() {
    let h = Harness::new(&[A, B], 1);
    let id = running_on(&h, "orders", A).await;
    let busy = running_on(&h, "busy", B).await;
    let view = request(&h, &id, Some(B), "move").await;
    for _ in 0..3 {
        h.step().await;
    }
    assert_eq!(blocker(&handover(&h, &view.handover_id).await), Some("WaitingForTargetCapacity"));
    // Ordinary stop and start still work, on both workers.
    h.desire(&busy, DesiredState::Stopped).await;
    h.converge(&busy, |v| v.observed_state == ObservedState::Stopped).await;
    assert_eq!(h.worker_state(A, &id), Some(LifecycleState::Running));
    // The freed unit lets the blocked workflow finish.
    until(&h, &view.handover_id, |v| v.phase == HandoverPhase::Completed).await;
    assert_eq!(h.worker_state(B, &id), Some(LifecycleState::Running));
}

#[tokio::test]
async fn m5_handover_store_rejects_out_of_order_transitions() {
    let h = Harness::new(&[A, B], 4);
    let id = running_on(&h, "orders", A).await;
    let view = request(&h, &id, Some(B), "move").await;
    let hid = view.handover_id.as_str();
    for step in [
        Advance::Complete,
        Advance::AcceptEvidence { evidence: serde_json::json!({}) },
        Advance::BeginRetirement { command_id: "x".into() },
    ] {
        assert!(h.store.advance_handover(hid, None, &step).await.is_err(), "{step:?}");
    }
    assert!(
        h.store.advance_handover(hid, Some(99), &Advance::Cancel).await.is_err(),
        "stale revision"
    );
    assert_eq!(handover(&h, hid).await.phase, HandoverPhase::WaitingForTarget);
}
