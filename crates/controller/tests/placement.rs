//! M4 placement and admission with in-process workers (C05..C23).
//! Store-level races (C01..C04) and migrations (C24, C25) are in ro-store's pg tests.

mod fleet;

use fleet::{Harness, Process, request};
use ro_common::{LifecycleState, PipelineId};
use ro_controller::{
    assess::{Condition, ObservedState},
    service::RecoverRequest,
};
use ro_replication::fake::OnShutdown;
use ro_store::{AssignmentOrigin, Catalog, DesiredState, PipelineRecord};

async fn record(h: &Harness, id: &PipelineId) -> PipelineRecord {
    h.store.get(id).await.unwrap()
}

/// Creates a pipeline with the given slot demand and asks it to run.
async fn running(h: &Harness, id: &str, demand: u32) -> PipelineId {
    let mut r = request(id);
    r.slot_demand = Some(demand);
    let (_, view) = h.ctl.create(r).await.unwrap();
    h.desire(&view.id, DesiredState::Running).await;
    view.id
}

async fn poll_all(h: &Harness) {
    for w in h.remotes.keys() {
        h.poll(w).await;
    }
}

fn bound_to(r: &PipelineRecord) -> Option<&str> {
    r.assignment.as_ref().map(|a| a.worker_id.as_str())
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

#[tokio::test]
async fn m4_placement_spreads_by_projected_utilization() {
    let mut h = Harness::new(&["worker-a", "worker-b", "worker-c"], 4);
    h.roster[0].max_executions = 1;
    h.roster[1].max_executions = 2;
    h.restart_controller();
    poll_all(&h).await;
    let ids = [running(&h, "p0", 1).await, running(&h, "p1", 1).await, running(&h, "p2", 1).await];
    assert_eq!(h.schedule().await, 3);
    let mut chosen = Vec::new();
    for id in &ids {
        let r = record(&h, id).await;
        assert_eq!(r.assignment.as_ref().unwrap().origin, AssignmentOrigin::Automatic);
        assert!(r.source_reservation.is_some() && r.execution_reservation.is_some());
        assert_eq!(r.placement.as_ref().unwrap()["policy"], ro_scheduler::POLICY);
        chosen.push(bound_to(&r).unwrap().to_owned());
    }
    // a: 1/1, b: 1/2, c: 1/4 first; ties by id. p0 -> c (1/4), p1 -> b (1/2) or c (2/4): b wins
    // the tie by id; p2 -> c (2/4) beats a (1/1) and b (2/2).
    assert_eq!(chosen, ["worker-c", "worker-b", "worker-c"]);
    for id in &ids {
        h.converge(id, |v| v.observed_state == ObservedState::Running).await;
    }
    assert_eq!(h.started("worker-a"), 0);
}

#[tokio::test]
async fn m4_c05_stop_before_the_placement_commit_places_nothing() {
    let h = Harness::new(&["worker-a"], 2);
    poll_all(&h).await;
    let id = running(&h, "orders", 1).await;
    let stale = record(&h, &id).await.generation;
    h.desire(&id, DesiredState::Stopped).await;
    assert_eq!(h.schedule().await, 0);
    let placement = ro_store::Placement {
        pipeline_id: id.clone(),
        expected_generation: stale,
        worker_id: "worker-a".into(),
        assignment_id: "late".into(),
        incarnation: h.incarnation("worker-a"),
        reported_limit: 2,
        config_revision: "test".into(),
        decision: serde_json::json!({}),
    };
    let outcome = h.store.place(&placement).await.unwrap();
    assert!(matches!(
        outcome,
        ro_store::PlaceOutcome::Rejected(ro_store::AllocationRejection::Stale { .. })
    ));
    let r = record(&h, &id).await;
    assert!(r.assignment.is_none() && r.execution_reservation.is_none());
    assert_eq!(h.remote("worker-a").applies(), 0);
}

#[tokio::test]
async fn m4_c06_stop_after_placement_before_send_releases_without_dispatch() {
    let h = Harness::new(&["worker-a"], 2);
    poll_all(&h).await;
    let id = running(&h, "orders", 1).await;
    assert_eq!(h.schedule().await, 1);
    h.desire(&id, DesiredState::Stopped).await;
    h.step().await;
    let r = record(&h, &id).await;
    assert_eq!(h.remote("worker-a").applies(), 0, "no stale start");
    assert!(r.execution_reservation.is_none(), "no command left: unit released");
    assert!(r.assignment.is_some() && r.source_reservation.is_some(), "binding and quota kept");
}

#[tokio::test]
async fn m4_c07_stop_during_an_ambiguous_start_keeps_the_unit_until_the_barrier() {
    let h = Harness::new(&["worker-a"], 2);
    poll_all(&h).await;
    let id = running(&h, "orders", 1).await;
    h.schedule().await;
    h.remote("worker-a").set_hold(true);
    h.pass("worker-a").await; // the start is recorded and in flight
    h.desire(&id, DesiredState::Stopped).await;
    for _ in 0..3 {
        h.step().await;
    }
    let r = record(&h, &id).await;
    assert!(r.execution_reservation.is_some(), "a start may still arrive");
    assert_eq!(h.view(&id).await.reason, "stop_barrier_pending");
    h.remote("worker-a").set_hold(false);
    h.remote("worker-a").release_held();
    h.converge(&id, |v| v.condition == Condition::Converged).await;
    h.step().await;
    assert!(record(&h, &id).await.execution_reservation.is_none());
}

#[tokio::test]
async fn m4_c08_stale_release_cannot_remove_a_newer_admission() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let stopped = h.desire(&id, DesiredState::Stopped).await;
    h.converge(&id, |v| v.condition == Condition::Converged).await;
    h.step().await;
    assert!(record(&h, &id).await.execution_reservation.is_none());
    let aid = record(&h, &id).await.assignment.unwrap().assignment_id;
    assert!(!h.store.release_execution(&id, &aid, stopped).await.unwrap(), "already released");
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert!(!h.store.release_execution(&id, &aid, stopped).await.unwrap());
    assert!(record(&h, &id).await.execution_reservation.is_some());
    assert_eq!(h.started("worker-a"), 2);
}

#[tokio::test]
async fn m4_c09_restart_waits_on_its_bound_worker_and_is_never_relocated() {
    let mut h = Harness::new(&["worker-a", "worker-b"], 2);
    h.roster[0].max_executions = 1;
    h.restart_controller();
    let first = h.bound("first", "worker-a").await;
    let second = h.bound("second", "worker-a").await;
    h.desire(&first, DesiredState::Running).await;
    h.converge(&first, |v| v.observed_state == ObservedState::Running).await;
    h.desire(&first, DesiredState::Stopped).await;
    h.converge(&first, |v| v.condition == Condition::Converged).await;
    h.desire(&second, DesiredState::Running).await;
    h.converge(&second, |v| v.observed_state == ObservedState::Running).await;
    h.desire(&first, DesiredState::Running).await;
    for _ in 0..3 {
        h.step().await;
    }
    let view = h.view(&first).await;
    assert_eq!(view.condition, Condition::WaitingForCapacity);
    assert_eq!(view.reason, "waiting_for_capacity");
    assert_eq!(view.assignment.unwrap().worker_id, "worker-a");
    assert_eq!(h.started("worker-b"), 0, "no relocation to a free worker");
    // The freed unit admits the waiting pipeline.
    h.desire(&second, DesiredState::Stopped).await;
    h.converge(&first, |v| v.observed_state == ObservedState::Running).await;
}

#[tokio::test]
async fn m4_c10_clean_terminal_failure_releases_the_unit_and_keeps_the_block() {
    let h = Harness::new(&["worker-a"], 2);
    poll_all(&h).await;
    let id = running(&h, "orders", 1).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    h.next_run("worker-a").await.fail("destination rejected a batch");
    h.converge(&id, |v| v.failure.as_ref().is_some_and(|f| f.blocking)).await;
    h.step().await;
    let r = record(&h, &id).await;
    assert!(r.is_blocked());
    assert!(r.execution_reservation.is_none(), "released after clean cleanup");
    assert!(r.source_reservation.is_some() && r.assignment.is_some());
    // Retry re-admits on the same worker; the source quota was never released.
    h.ctl.retry(&id, r.generation).await.unwrap();
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert!(record(&h, &id).await.execution_reservation.is_some());
}

#[tokio::test]
async fn m4_c11_capacity_wait_keeps_one_binding_and_one_unit() {
    let mut h = Harness::new(&["worker-a"], 4);
    h.roster[0].max_executions = 1;
    h.restart_controller();
    let busy = h.bound("busy", "worker-a").await;
    let waiting = h.bound("waiting", "worker-a").await;
    h.desire(&busy, DesiredState::Running).await;
    h.converge(&busy, |v| v.observed_state == ObservedState::Running).await;
    h.desire(&waiting, DesiredState::Running).await;
    for _ in 0..5 {
        h.step().await;
    }
    let r = record(&h, &waiting).await;
    assert!(r.execution_reservation.is_none() && r.dispatch.is_none());
    let queue = h.ctl.queue(10).await.unwrap();
    assert_eq!(queue.entries[0].id, waiting);
    assert_eq!(queue.entries[0].reason, "waiting_for_capacity");
    h.desire(&busy, DesiredState::Stopped).await;
    h.converge(&waiting, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started("worker-a"), 2);
}

#[tokio::test]
async fn m4_c12_store_failure_during_placement_leaves_nothing_partial() {
    let h = Harness::new(&["worker-a"], 2);
    poll_all(&h).await;
    let id = running(&h, "orders", 1).await;
    h.store.fail_writes(true);
    let mut cursor = 0;
    assert!(ro_controller::scheduling::pass(&h.ctl, &mut cursor).await.is_err());
    let r = record(&h, &id).await;
    assert!(r.assignment.is_none() && r.source_reservation.is_none());
    assert!(r.execution_reservation.is_none());
    h.store.fail_writes(false);
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.started("worker-a"), 1);
}

#[tokio::test]
async fn m4_c13_restart_after_placement_reuses_the_reservation() {
    let mut h = Harness::new(&["worker-a", "worker-b"], 2);
    poll_all(&h).await;
    let id = running(&h, "orders", 1).await;
    h.schedule().await;
    let placed = record(&h, &id).await;
    h.restart_controller();
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let after = record(&h, &id).await;
    assert_eq!(after.assignment, placed.assignment);
    assert_eq!(
        after.execution_reservation.unwrap().reserved_at,
        placed.execution_reservation.unwrap().reserved_at
    );
    assert_eq!(h.started("worker-a") + h.started("worker-b"), 1);
}

#[tokio::test]
async fn m4_c14_silence_after_dispatch_releases_nothing() {
    let mut h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.remote("worker-a").set_drop_replies(true);
    h.poll("worker-a").await;
    h.pass("worker-a").await;
    h.remote("worker-a").set_down(true);
    h.desire(&id, DesiredState::Stopped).await;
    h.restart_controller();
    for _ in 0..4 {
        h.step().await;
    }
    assert!(record(&h, &id).await.execution_reservation.is_some(), "silence is not absence");
    assert_eq!(h.view(&id).await.observed_state, ObservedState::Unknown);
    h.remote("worker-a").set_drop_replies(false);
    h.remote("worker-a").set_down(false);
    h.converge(&id, |v| v.condition == Condition::Converged).await;
    h.step().await;
    assert!(record(&h, &id).await.execution_reservation.is_none());
    assert!(h.started("worker-a") <= 1);
}

#[tokio::test]
async fn m4_c15_store_outage_blocks_admission_and_dispatch() {
    let h = Harness::new(&["worker-a"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.poll("worker-a").await;
    h.store.fail_writes(true);
    for _ in 0..3 {
        h.pass("worker-a").await;
    }
    assert!(record(&h, &id).await.execution_reservation.is_none());
    assert_eq!(h.remote("worker-a").applies(), 0);
    h.store.fail_writes(false);
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
}

#[tokio::test]
async fn m4_c16_a_replaced_target_after_selection_gets_nothing() {
    let h = Harness::new(&["worker-a", "worker-b"], 2);
    h.poll("worker-a").await;
    let id = running(&h, "orders", 1).await;
    // worker-b is not observed: only worker-a is a candidate.
    h.schedule().await;
    assert_eq!(bound_to(&record(&h, &id).await), Some("worker-a"));
    // The process is replaced before the start is sent.
    let old = h.remote("worker-a").replace(Process::start("worker-a", 2));
    let manager = old.lock().unwrap().manager.clone();
    manager.shutdown().await;
    for _ in 0..3 {
        h.step().await;
    }
    let view = h.view(&id).await;
    assert_eq!(view.reason, "worker_recovery_required");
    assert_eq!(view.assignment.unwrap().worker_id, "worker-a", "no takeover");
    assert_eq!(h.started("worker-a") + h.started("worker-b"), 0);
}

#[tokio::test]
async fn m4_c17_partitioned_worker_keeps_its_units_while_others_schedule() {
    let h = Harness::new(&["worker-a", "worker-b"], 1);
    poll_all(&h).await;
    let first = running(&h, "first", 1).await;
    h.converge(&first, |v| v.observed_state == ObservedState::Running).await;
    let on = bound_to(&record(&h, &first).await).unwrap().to_owned();
    let other = if on == "worker-a" { "worker-b" } else { "worker-a" };
    h.remote(&on).set_down(true);
    for _ in 0..4 {
        h.step().await;
    }
    let second = running(&h, "second", 1).await;
    h.converge(&second, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(bound_to(&record(&h, &second).await), Some(other));
    let kept = record(&h, &first).await;
    assert_eq!(kept.execution_reservation.unwrap().worker_id, on);
    assert_eq!(h.worker_state(&on, &first), Some(LifecycleState::Running), "still replicating");
}

#[tokio::test]
async fn m4_c18_new_incarnation_is_excluded_until_recovered_without_double_counting() {
    let h = Harness::new(&["worker-a", "worker-b"], 2);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let old = h.incarnation("worker-a");
    let replaced = h.remote("worker-a").replace(Process::start("worker-a", 2));
    let manager = replaced.lock().unwrap().manager.clone();
    manager.shutdown().await;
    let new = h.incarnation("worker-a");
    h.step().await;
    let worker = h.ctl.worker("worker-a").await.unwrap();
    assert_eq!(worker.budget.placement_blocker, Some("recovery_required"));
    let other = running(&h, "other", 1).await;
    h.converge(&other, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(bound_to(&record(&h, &other).await), Some("worker-b"));
    h.ctl.recover("worker-a", recover(&old, &new)).await.unwrap();
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    let r = record(&h, &id).await;
    assert_eq!(r.execution_reservation.unwrap().incarnation, new);
    assert_eq!(h.ctl.worker("worker-a").await.unwrap().budget.reserved_executions, 1);
}

#[tokio::test]
async fn m4_c19_lowered_worker_limit_blocks_new_work_but_not_stops() {
    let mut h = Harness::new(&["worker-a"], 4);
    poll_all(&h).await;
    let a = running(&h, "a", 1).await;
    let b = running(&h, "b", 1).await;
    h.converge(&a, |v| v.observed_state == ObservedState::Running).await;
    h.converge(&b, |v| v.observed_state == ObservedState::Running).await;
    h.roster[0].max_executions = 1;
    h.restart_controller();
    h.step().await;
    let worker = h.ctl.worker("worker-a").await.unwrap();
    assert!(worker.budget.over_budget);
    assert_eq!((worker.budget.reserved_executions, worker.budget.effective_limit), (2, 1));
    let c = running(&h, "c", 1).await;
    for _ in 0..3 {
        h.step().await;
    }
    assert_eq!(h.view(&c).await.reason, "waiting_for_capacity");
    assert_eq!(h.worker_state("worker-a", &a), Some(LifecycleState::Running), "no eviction");
    h.desire(&b, DesiredState::Stopped).await;
    h.converge(&b, |v| v.condition == Condition::Converged).await;
    h.step().await;
    assert!(!h.ctl.worker("worker-a").await.unwrap().budget.over_budget);
}

#[tokio::test]
async fn m4_c20_lowered_source_budget_keeps_quota_and_blocks_new_allocations() {
    let mut h = Harness::new(&["worker-a"], 4);
    poll_all(&h).await;
    let a = running(&h, "a", 2).await;
    let b = running(&h, "b", 2).await;
    h.converge(&a, |v| v.observed_state == ObservedState::Running).await;
    h.converge(&b, |v| v.observed_state == ObservedState::Running).await;
    h.source_budget = 3;
    h.restart_controller();
    let budgets = h.ctl.source_budgets().await.unwrap();
    assert!(budgets[0].over_budget);
    assert_eq!(budgets[0].reserved_slot_units, 4);
    let c = running(&h, "c", 1).await;
    for _ in 0..3 {
        h.step().await;
    }
    let view = h.view(&c).await;
    assert_eq!(view.reason, "source_budget_exceeded");
    assert_eq!(view.condition, Condition::WaitingForSourceBudget);
    // Existing bindings re-admit on their own quota.
    h.desire(&a, DesiredState::Stopped).await;
    h.converge(&a, |v| v.condition == Condition::Converged).await;
    h.desire(&a, DesiredState::Running).await;
    h.converge(&a, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(h.ctl.source_budgets().await.unwrap()[0].reserved_slot_units, 4);
}

#[tokio::test]
async fn m4_c21_raised_budget_admits_waiting_work_without_a_new_start() {
    let mut h = Harness::new(&["worker-a"], 4);
    h.source_budget = 2;
    h.restart_controller();
    poll_all(&h).await;
    let a = running(&h, "a", 2).await;
    let b = running(&h, "b", 2).await;
    h.converge(&a, |v| v.observed_state == ObservedState::Running).await;
    for _ in 0..2 {
        h.step().await;
    }
    let view = h.view(&b).await;
    assert_eq!(view.scheduling.condition, "waiting_for_source_budget");
    assert_eq!(
        (view.scheduling.required_slot_units, view.scheduling.available_slot_units),
        (Some(2), Some(0))
    );
    let generation = view.generation;
    h.source_budget = 4;
    h.restart_controller();
    let view = h.converge(&b, |v| v.observed_state == ObservedState::Running).await;
    assert_eq!(view.generation, generation, "no new intent was needed");
}

#[tokio::test]
async fn m4_c22_a_blocked_prefix_does_not_starve_later_work() {
    let mut h = Harness::new(&["worker-a"], 8);
    h.source_budget = 3;
    h.scheduler.scan_limit = 2;
    h.restart_controller();
    // One stopped binding holds one unit: 2 left; demands of 3 never fit now.
    let holder = h.bound("holder", "worker-a").await;
    poll_all(&h).await;
    let mut big = Vec::new();
    for i in 0..4 {
        big.push(running(&h, &format!("big{i}"), 3).await);
    }
    let small = running(&h, "small", 1).await;
    let mut passes = 0;
    while record(&h, &small).await.assignment.is_none() {
        h.schedule().await;
        passes += 1;
        assert!(passes <= 3, "the cursor must reach the feasible entry");
    }
    for id in &big {
        assert!(record(&h, id).await.assignment.is_none());
    }
    assert!(record(&h, &holder).await.source_reservation.is_some());
}

#[tokio::test]
async fn m4_c23_repeated_intent_and_restart_keep_queue_order_and_reservations() {
    let mut h = Harness::new(&["worker-a"], 4);
    h.source_budget = 1;
    h.restart_controller();
    poll_all(&h).await;
    let a = running(&h, "a", 1).await;
    let b = running(&h, "b", 1).await;
    let c = running(&h, "c", 1).await;
    h.schedule().await;
    let before = h.ctl.queue(10).await.unwrap();
    h.desire(&b, DesiredState::Running).await; // equivalent: no new position
    h.restart_controller();
    h.schedule().await;
    let after = h.ctl.queue(10).await.unwrap();
    let ids = |q: &ro_controller::service::QueueView| {
        q.entries.iter().map(|e| (e.id.clone(), e.queue_position)).collect::<Vec<_>>()
    };
    assert_eq!(ids(&before), ids(&after));
    assert_eq!(ids(&after).iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(), [b, c]);
    let placed = record(&h, &a).await;
    assert_eq!(placed.assignment.as_ref().unwrap().worker_id, "worker-a");
    assert!(placed.execution_reservation.is_some());
}

#[tokio::test]
async fn m4_untracked_execution_blocks_new_admissions_on_that_worker() {
    let h = Harness::new(&["worker-a"], 4);
    let id = h.bound("orders", "worker-a").await;
    h.desire(&id, DesiredState::Running).await;
    h.converge(&id, |v| v.observed_state == ObservedState::Running).await;
    // Lose the reservation behind the controller's back: the live run is now untracked.
    h.next_run("worker-a").await.set_on_shutdown(OnShutdown::Ignore);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await; // let the run see it
    let generation = h.desire(&id, DesiredState::Stopped).await;
    let aid = record(&h, &id).await.assignment.unwrap().assignment_id;
    assert!(h.store.release_execution(&id, &aid, generation).await.unwrap());
    h.poll("worker-a").await;
    let worker = h.ctl.worker("worker-a").await.unwrap();
    assert!(worker.budget.inconsistent.as_deref().is_some_and(|m| m.contains("orders")));
    assert_eq!(worker.budget.placement_blocker, Some("resource_accounting_inconsistent"));
    let other = running(&h, "other", 1).await;
    for _ in 0..3 {
        h.step().await;
    }
    assert_eq!(h.view(&other).await.reason, "no_eligible_worker");
}

#[tokio::test]
async fn m4_manual_binding_needs_quota_and_compatible_profiles() {
    let mut h = Harness::new(&["worker-a", "worker-b"], 2);
    h.source_budget = 1;
    h.roster[1].sources = Some(Vec::new());
    h.restart_controller();
    let first = h.create("first").await;
    let err = h.ctl.assign(&first, "worker-b").await.unwrap_err();
    assert!(err.to_string().contains("source:source-local"), "{err}");
    h.ctl.assign(&first, "worker-a").await.unwrap();
    let second = h.create("second").await;
    let err = h.ctl.assign(&second, "worker-a").await.unwrap_err();
    assert!(err.to_string().contains("slot units reserved"), "{err}");
    assert!(record(&h, &second).await.assignment.is_none());
}
