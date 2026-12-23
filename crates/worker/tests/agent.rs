//! Managed-mode agent tests with the fake runtime (W01, W03..W15), and the
//! M5 retirement tests (m5_w01..m5_w14). W02 (protocol version and malformed
//! commands) is in the protocol crate.

use std::time::Duration;

use ro_common::{
    DestinationProfile, LifecycleState, PipelineDefinition, PipelineId, PostgresEndpoint,
    ProfilesConfig, RuntimeOptions, SecretRef, ShutdownPolicy, WorkerSettings, profiles::scopes,
};
use ro_protocol::{
    ApplyOutcome, Intent, IntentCommand, RetireCommand, RetireOutcome, Retirement, RetirementState,
    WorkerApi,
};
use ro_replication::fake::{Behavior, FakeRun, FakeRuns, FakeRuntime, OnShutdown};
use ro_worker::{Agent, AgentSettings, PipelineManager};

const WAIT: Duration = Duration::from_secs(5);
const WORKER: &str = "worker-a";

fn profiles() -> ProfilesConfig {
    let pg = |port, db: &str| PostgresEndpoint {
        host: "localhost".into(),
        port,
        database: db.into(),
        user: "u".into(),
        password: Some(SecretRef::env("PW")),
    };
    let mut config = ProfilesConfig::default();
    config.source.insert("source-local".into(), pg(5440, "source_db"));
    config.state.insert("etl-state-local".into(), pg(5441, "etl_state"));
    config.destination.insert(
        "clickhouse-local".into(),
        DestinationProfile::Clickhouse {
            url: "http://localhost:8124".into(),
            user: "u".into(),
            password: Some(SecretRef::env("PW")),
            engine: Default::default(),
        },
    );
    config
}

fn definition(id: &str) -> PipelineDefinition {
    let mut d = PipelineDefinition {
        id: PipelineId::new(id).unwrap(),
        etl_pipeline_id: ro_common::EtlPipelineId::new(format!("ro_{}", id.replace('-', "_")))
            .unwrap(),
        publication: format!("{id}_pub"),
        source_profile: "source-local".into(),
        source_scope: String::new(),
        state_profile: "etl-state-local".into(),
        state_scope: String::new(),
        destination_profile: "clickhouse-local".into(),
        destination_scope: String::new(),
        destination_namespace: format!("demo_{}", id.replace('-', "_")),
        options: RuntimeOptions { shutdown_drain_timeout_ms: Some(100), ..Default::default() },
    };
    let (source, state, destination) = scopes(&profiles().build(&d).unwrap());
    d.source_scope = source;
    d.state_scope = state;
    d.destination_scope = destination;
    d
}

struct H {
    agent: Agent<FakeRuntime>,
    manager: PipelineManager<FakeRuntime>,
    fake: FakeRuntime,
    runs: FakeRuns,
}

fn harness(max_active: usize, max_pipelines: usize) -> H {
    let (fake, runs) = FakeRuntime::new();
    let settings = WorkerSettings {
        max_active_executions: max_active,
        shutdown: ShutdownPolicy { stop_grace_period_ms: 2_000, abort_timeout_ms: 500 },
    };
    let manager = PipelineManager::new(fake.clone(), settings, Vec::new()).unwrap();
    let agent = Agent::new(
        manager.clone(),
        profiles(),
        AgentSettings { worker_id: WORKER.into(), max_pipelines, max_retired_assignments: 8 },
        ro_worker::new_incarnation(),
    );
    H { agent, manager, fake, runs }
}

impl H {
    fn cmd(&self, id: &str, generation: u64, intent: Intent) -> IntentCommand {
        let assignment = format!("{id}@{WORKER}");
        IntentCommand {
            pipeline_id: PipelineId::new(id).unwrap(),
            command_id: IntentCommand::command_id_for(
                &assignment,
                self.agent.incarnation(),
                generation,
                intent,
            ),
            assignment_id: assignment,
            worker_id: WORKER.into(),
            incarnation: self.agent.incarnation().into(),
            generation,
            intent,
            definition: definition(id),
            assignment_generation: 1,
        }
    }

    fn cmd_for(
        &self,
        id: &str,
        assignment: &str,
        agen: u64,
        generation: u64,
        intent: Intent,
    ) -> IntentCommand {
        let mut c = self.cmd(id, generation, intent);
        c.assignment_id = assignment.into();
        c.assignment_generation = agen;
        c.command_id =
            IntentCommand::command_id_for(assignment, self.agent.incarnation(), generation, intent);
        c
    }

    fn retire_cmd(&self, id: &str, assignment: &str, agen: u64, handover: &str) -> RetireCommand {
        RetireCommand {
            pipeline_id: PipelineId::new(id).unwrap(),
            assignment_id: assignment.into(),
            assignment_generation: agen,
            worker_id: WORKER.into(),
            incarnation: self.agent.incarnation().into(),
            handover_id: handover.into(),
            command_id: RetireCommand::command_id_for(
                handover,
                assignment,
                self.agent.incarnation(),
            ),
            definition: definition(id),
        }
    }

    fn retirement(&self, assignment: &str) -> Option<Retirement> {
        self.agent.snapshot().unwrap().retirement(assignment).cloned()
    }

    /// Waits until the retirement leaves `Retiring`.
    async fn settled(&self, assignment: &str) -> Retirement {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let r = self.retirement(assignment).expect("tombstone");
            if r.state != RetirementState::Retiring {
                return r;
            }
            assert!(tokio::time::Instant::now() < deadline, "retirement never settled: {r:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn apply(&self, id: &str, generation: u64, intent: Intent) -> ApplyOutcome {
        self.agent.apply_command(self.cmd(id, generation, intent)).outcome
    }

    async fn wait_state(&self, id: &str, state: LifecycleState) {
        let id = PipelineId::new(id).unwrap();
        self.manager.wait_for(&id, WAIT, |s| s.state == state).await.unwrap();
    }

    async fn next_run(&mut self) -> FakeRun {
        tokio::time::timeout(WAIT, self.runs.next()).await.expect("no run started")
    }

    fn watermark(&self, id: &str) -> ro_protocol::Watermark {
        let inventory = self.agent.snapshot().unwrap();
        inventory.get(&PipelineId::new(id).unwrap()).expect("tracked").watermark
    }
}

#[tokio::test]
async fn w01_wrong_worker_or_incarnation_is_rejected_before_the_runtime() {
    let h = harness(2, 16);
    let mut other_worker = h.cmd("orders", 2, Intent::Running);
    other_worker.worker_id = "worker-b".into();
    let mut old_process = h.cmd("orders", 2, Intent::Running);
    old_process.incarnation = "an-older-incarnation".into();
    for command in [other_worker, old_process] {
        let result = h.agent.apply_command(command);
        assert_eq!(result.outcome, ApplyOutcome::WrongTarget);
        assert!(result.execution.is_none());
    }
    assert_eq!(h.fake.started(), 0);
    assert!(h.manager.list().is_empty(), "nothing may be registered");
    assert!(h.agent.snapshot().unwrap().executions.is_empty());
}

#[tokio::test]
async fn w03_conflicting_definition_or_payload_leaves_the_execution_alone() {
    let h = harness(2, 16);
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::Accepted);
    h.wait_state("orders", LifecycleState::Running).await;

    let mut moved = h.cmd("orders", 3, Intent::Running);
    moved.definition.publication = "other_pub".into();
    let mut rebound = h.cmd("orders", 3, Intent::Running);
    rebound.assignment_id = "orders@elsewhere".into();
    for command in [moved, rebound] {
        assert_eq!(h.agent.apply_command(command).outcome, ApplyOutcome::Conflict);
    }
    // Same generation, different action.
    assert_eq!(h.apply("orders", 2, Intent::Stopped), ApplyOutcome::Conflict);
    // A definition whose recorded scope this worker's profiles do not match.
    let mut foreign = h.cmd("events", 2, Intent::Running);
    foreign.definition.source_scope = "elsewhere:5432".into();
    let result = h.agent.apply_command(foreign);
    assert_eq!(result.outcome, ApplyOutcome::Invalid);
    assert!(result.message.contains("now resolves to"), "{}", result.message);

    let status = h.manager.status(&PipelineId::new("orders").unwrap()).unwrap();
    assert_eq!(status.state, LifecycleState::Running);
    assert!(!status.run.unwrap().stop_requested);
    assert_eq!(h.fake.started(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn w04_concurrent_identical_starts_admit_once() {
    let h = harness(2, 16);
    let command = h.cmd("orders", 2, Intent::Running);
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let agent = h.agent.clone();
        let command = command.clone();
        tasks.push(tokio::spawn(async move { agent.apply(command).await.unwrap() }));
    }
    let mut outcomes = Vec::new();
    for task in tasks {
        outcomes.push(task.await.unwrap());
    }
    let accepted = outcomes.iter().filter(|r| r.outcome == ApplyOutcome::Accepted).count();
    assert_eq!(accepted, 1, "{outcomes:?}");
    assert!(
        outcomes
            .iter()
            .all(|r| matches!(r.outcome, ApplyOutcome::Accepted | ApplyOutcome::AlreadyApplied))
    );
    let runs: Vec<_> =
        outcomes.iter().map(|r| r.execution.as_ref().unwrap().watermark.admitted_run).collect();
    assert!(runs.windows(2).all(|w| w[0] == w[1]), "{runs:?}");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.fake.started(), 1);
}

#[tokio::test]
async fn w05_replayed_start_after_a_lost_reply_returns_the_same_run() {
    let mut h = harness(2, 16);
    let first = h.agent.apply_command(h.cmd("orders", 2, Intent::Running));
    // The reply is lost; the controller replays the identical command.
    let run = h.next_run().await;
    let replay = h.agent.apply_command(h.cmd("orders", 2, Intent::Running));
    assert_eq!(replay.outcome, ApplyOutcome::AlreadyApplied);
    let admitted =
        |r: &ro_protocol::ApplyResult| r.execution.as_ref().unwrap().watermark.admitted_run;
    assert_eq!(admitted(&first), Some(run.run_id));
    assert_eq!(admitted(&replay), Some(run.run_id));
    assert_eq!(h.fake.started(), 1);
}

#[tokio::test]
async fn w06_replay_after_terminal_failure_does_not_restart() {
    let mut h = harness(2, 16);
    h.fake.set_default(Behavior { auto_ready: false, ..Behavior::default() });
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::Accepted);
    let run = h.next_run().await;
    run.fail_startup("source unreachable");
    h.wait_state("orders", LifecycleState::Failed).await;
    for _ in 0..3 {
        assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::AlreadyApplied);
    }
    assert_eq!(h.fake.started(), 1);
    // Only a newer generation (an explicit retry) starts again.
    assert_eq!(h.apply("orders", 3, Intent::Running), ApplyOutcome::Accepted);
    h.next_run().await;
    assert_eq!(h.fake.started(), 2);
}

#[tokio::test]
async fn w07_capacity_rejection_is_retried_at_the_same_generation() {
    let h = harness(1, 16);
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::Accepted);
    assert_eq!(h.apply("events", 2, Intent::Running), ApplyOutcome::CapacityUnavailable);
    assert_eq!(h.apply("events", 2, Intent::Running), ApplyOutcome::CapacityUnavailable);
    let mark = h.watermark("events");
    assert_eq!((mark.generation, mark.admitted_run), (2, None));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.fake.started(), 1);

    assert_eq!(h.apply("orders", 3, Intent::Stopped), ApplyOutcome::Accepted);
    h.wait_state("orders", LifecycleState::Stopped).await;
    assert_eq!(h.apply("events", 2, Intent::Running), ApplyOutcome::Accepted);
    assert_eq!(h.apply("events", 2, Intent::Running), ApplyOutcome::AlreadyApplied);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.fake.started(), 2);
}

#[tokio::test]
async fn w08_stop_barrier_rejects_a_delayed_older_start() {
    let h = harness(2, 16);
    // The stop for generation 3 overtakes the start for generation 2.
    assert_eq!(h.apply("orders", 3, Intent::Stopped), ApplyOutcome::Accepted);
    let mark = h.watermark("orders");
    assert_eq!((mark.generation, mark.intent), (3, Intent::Stopped));
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::StaleGeneration);
    assert_eq!(h.apply("orders", 3, Intent::Stopped), ApplyOutcome::AlreadyApplied);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.fake.started(), 0);
}

#[tokio::test]
async fn w09_older_stop_cannot_cancel_a_newer_running_intent() {
    let mut h = harness(2, 16);
    assert_eq!(h.apply("orders", 3, Intent::Running), ApplyOutcome::Accepted);
    let run = h.next_run().await;
    h.wait_state("orders", LifecycleState::Running).await;
    assert_eq!(h.apply("orders", 2, Intent::Stopped), ApplyOutcome::StaleGeneration);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!run.shutdown_requested());
    assert_eq!(
        h.manager.status(&PipelineId::new("orders").unwrap()).unwrap().state,
        LifecycleState::Running
    );
}

#[tokio::test]
async fn w10_newer_running_waits_for_confirmed_cleanup() {
    let mut h = harness(2, 16);
    let id = PipelineId::new("orders").unwrap();
    h.fake.set_behavior(&id, Behavior { auto_ready: false, on_shutdown: OnShutdown::Ignore });
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::Accepted);
    let run = h.next_run().await;
    assert_eq!(h.manager.status(&id).unwrap().state, LifecycleState::Starting);

    assert_eq!(h.apply("orders", 3, Intent::Stopped), ApplyOutcome::Accepted);
    run.wait_shutdown_requested().await;
    assert_eq!(h.manager.status(&id).unwrap().state, LifecycleState::Stopping);
    assert_eq!(h.apply("orders", 4, Intent::Running), ApplyOutcome::WaitingForStop);
    assert_eq!(h.apply("orders", 4, Intent::Running), ApplyOutcome::WaitingForStop);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.fake.started(), 1);

    h.fake.set_behavior(&id, Behavior::default());
    run.set_on_shutdown(OnShutdown::Cooperate);
    h.wait_state("orders", LifecycleState::Stopped).await;
    assert_eq!(h.apply("orders", 4, Intent::Running), ApplyOutcome::Accepted);
    h.next_run().await;
    assert_eq!(h.fake.started(), 2);
    assert_eq!(h.fake.max_active_for(&id), 1, "runs of one pipeline never overlap");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn w11_concurrent_starts_never_exceed_capacity() {
    let h = harness(2, 16);
    let mut tasks = Vec::new();
    for i in 0..10 {
        let agent = h.agent.clone();
        let command = h.cmd(&format!("p{i}"), 2, Intent::Running);
        tasks.push(tokio::spawn(async move { agent.apply(command).await.unwrap().outcome }));
    }
    let mut accepted = 0;
    for task in tasks {
        match task.await.unwrap() {
            ApplyOutcome::Accepted => accepted += 1,
            ApplyOutcome::CapacityUnavailable => {}
            other => panic!("unexpected {other}"),
        }
    }
    assert_eq!(accepted, 2);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(h.fake.max_active() <= 2);
    assert_eq!(h.agent.info().active_executions, 2);
}

#[tokio::test]
async fn w12_draining_refuses_starts_but_still_stops() {
    let mut h = harness(2, 16);
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::Accepted);
    let run = h.next_run().await;
    h.agent.begin_drain();
    assert!(h.agent.info().draining);
    assert_eq!(h.apply("events", 2, Intent::Running), ApplyOutcome::Draining);
    assert_eq!(h.apply("orders", 3, Intent::Stopped), ApplyOutcome::Accepted);
    run.wait_shutdown_requested().await;
    h.wait_state("orders", LifecycleState::Stopped).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.fake.started(), 1);
    let report = h.manager.shutdown().await;
    assert!(report.is_clean());
}

#[tokio::test]
async fn w13_terminal_outcome_is_retained_while_nobody_is_listening() {
    let mut h = harness(2, 16);
    assert_eq!(h.apply("orders", 2, Intent::Running), ApplyOutcome::Accepted);
    let run = h.next_run().await;
    h.wait_state("orders", LifecycleState::Running).await;
    // No RPC happens while the run fails ("disconnected").
    run.fail("destination rejected a batch");
    h.wait_state("orders", LifecycleState::Failed).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    for _ in 0..3 {
        let inventory = h.agent.snapshot().unwrap();
        let execution = inventory.get(&PipelineId::new("orders").unwrap()).unwrap();
        let status = execution.status.as_ref().unwrap();
        assert_eq!(status.state, LifecycleState::Failed);
        assert_eq!(status.run.as_ref().unwrap().generation, Some(2));
        assert!(status.last_error.as_ref().unwrap().message.contains("rejected a batch"));
        assert_eq!(execution.watermark.admitted_run, Some(run.run_id));
    }
}

#[tokio::test]
async fn w14_inventory_is_complete_and_bounded() {
    let h = harness(4, 2);
    assert_eq!(h.apply("a", 2, Intent::Stopped), ApplyOutcome::Accepted);
    assert_eq!(h.apply("b", 2, Intent::Running), ApplyOutcome::Accepted);
    // A third pipeline is refused rather than silently dropped from inventories.
    assert_eq!(h.apply("c", 2, Intent::Running), ApplyOutcome::Invalid);
    let first = h.agent.snapshot().unwrap();
    let second = h.agent.snapshot().unwrap();
    assert_eq!(first.executions.len(), 2);
    assert!(second.sequence > first.sequence);
    assert_eq!(
        (first.worker_id.as_str(), first.incarnation.as_str()),
        (WORKER, h.agent.incarnation())
    );
}

#[tokio::test]
async fn w15_a_new_incarnation_rejects_commands_for_the_old_one() {
    let old = harness(2, 16);
    let stale = old.cmd("orders", 2, Intent::Running);
    assert_eq!(old.agent.apply_command(stale.clone()).outcome, ApplyOutcome::Accepted);
    // The process restarts: new manager, new incarnation, empty watermarks.
    let new = harness(2, 16);
    assert_ne!(new.agent.incarnation(), old.agent.incarnation());
    assert_eq!(new.agent.apply_command(stale).outcome, ApplyOutcome::WrongTarget);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(new.fake.started(), 0);
    assert!(new.agent.snapshot().unwrap().executions.is_empty());
}

// ---- M5: assignment retirement -------------------------------------------

const A1: &str = "orders@worker-a/a1";
const A3: &str = "orders@worker-a/a3";

async fn running_under(h: &mut H, assignment: &str, agen: u64, generation: u64) -> FakeRun {
    let c = h.cmd_for("orders", assignment, agen, generation, Intent::Running);
    assert_eq!(h.agent.apply_command(c).outcome, ApplyOutcome::Accepted);
    let run = h.next_run().await;
    h.wait_state("orders", LifecycleState::Running).await;
    run
}

#[tokio::test]
async fn m5_w01_retiring_a_running_assignment_stops_it_once_and_verifies() {
    let mut h = harness(2, 16);
    let run = running_under(&mut h, A1, 1, 2).await;
    let result = h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    assert_eq!(result.outcome, RetireOutcome::Recognized);
    assert_eq!(result.retirement.as_ref().unwrap().state, RetirementState::Retiring);
    assert!(run.shutdown_requested());
    let r = h.settled(A1).await;
    assert_eq!(r.state, RetirementState::Retired, "{r:?}");
    assert_eq!(r.last_run, Some(run.run_id));
    assert!(r.cleanup_confirmed && r.unresolved_effects.is_none());
    assert_eq!(h.fake.probes(), 1);
    assert_eq!(h.fake.started(), 1);
}

#[tokio::test]
async fn m5_w02_retiring_a_starting_run_leaves_no_orphan() {
    let mut h = harness(2, 16);
    h.fake.set_default(Behavior { auto_ready: false, ..Default::default() });
    let c = h.cmd_for("orders", A1, 1, 2, Intent::Running);
    assert_eq!(h.agent.apply_command(c).outcome, ApplyOutcome::Accepted);
    let run = h.next_run().await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    assert!(run.shutdown_requested());
    run.ready();
    assert_eq!(h.settled(A1).await.state, RetirementState::Retired);
    assert_eq!(h.fake.active(), 0);
    let late = h.cmd_for("orders", A1, 1, 3, Intent::Running);
    assert_eq!(h.agent.apply_command(late).outcome, ApplyOutcome::AssignmentRetired);
}

#[tokio::test]
async fn m5_w03_retiring_an_absent_assignment_installs_a_tombstone() {
    let h = harness(2, 16);
    let result = h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    let r = result.retirement.unwrap();
    assert_eq!(r.state, RetirementState::Retired);
    assert_eq!(r.last_run, None);
    let delayed = h.cmd_for("orders", A1, 1, 2, Intent::Running);
    assert_eq!(h.agent.apply_command(delayed).outcome, ApplyOutcome::AssignmentRetired);
    assert_eq!(h.fake.started(), 0);
    assert_eq!(h.fake.probes(), 0, "nothing ran, nothing to probe");
}

#[tokio::test]
async fn m5_w04_w12_duplicate_retirement_returns_the_same_record() {
    let mut h = harness(2, 16);
    let run = running_under(&mut h, A1, 1, 2).await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    let first = h.settled(A1).await;
    // The reply was lost: the replay and a later poll show the same result.
    let replay = h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    assert_eq!(replay.outcome, RetireOutcome::Recognized);
    assert_eq!(replay.retirement.unwrap(), first);
    assert_eq!(h.retirement(A1).unwrap(), first);
    assert_eq!(h.fake.probes(), 1);
    assert!(run.shutdown_requested());
    assert_eq!(h.agent.snapshot().unwrap().retirements.len(), 1);
}

#[tokio::test]
async fn m5_w05_late_starts_with_any_intent_generation_are_refused() {
    let mut h = harness(2, 16);
    running_under(&mut h, A1, 1, 4).await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    h.settled(A1).await;
    for generation in [3, 4, 5, 99] {
        let late = h.cmd_for("orders", A1, 1, generation, Intent::Running);
        assert_eq!(h.agent.apply_command(late).outcome, ApplyOutcome::AssignmentRetired);
    }
    assert_eq!(h.fake.started(), 1);
}

#[tokio::test]
async fn m5_w06_a_start_admitted_before_the_barrier_is_covered() {
    let mut h = harness(2, 16);
    h.fake.set_default(Behavior { auto_ready: false, ..Default::default() });
    let c = h.cmd_for("orders", A1, 1, 2, Intent::Running);
    h.agent.apply_command(c);
    let run = h.next_run().await;
    let r = h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1")).retirement.unwrap();
    assert_eq!(r.last_run, Some(run.run_id));
    assert!(run.shutdown_requested());
    assert_eq!(h.settled(A1).await.state, RetirementState::Retired);
}

#[tokio::test]
async fn m5_w07_failed_cleanup_never_retires_and_keeps_the_barrier() {
    let mut h = harness(2, 16);
    let run = running_under(&mut h, A1, 1, 2).await;
    run.set_on_shutdown(OnShutdown::Ignore);
    tokio::time::sleep(Duration::from_millis(20)).await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    let r = h.settled(A1).await;
    assert_eq!(r.state, RetirementState::Blocked);
    assert!(!r.cleanup_confirmed, "{r:?}");
    let replay = h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    assert_eq!(replay.retirement.unwrap().state, RetirementState::Blocked);
    let late = h.cmd_for("orders", A1, 1, 3, Intent::Running);
    assert_eq!(h.agent.apply_command(late).outcome, ApplyOutcome::AssignmentRetired);
    assert_eq!(h.fake.probes(), 0, "an unconfirmed cleanup is never probed into success");
}

#[tokio::test]
async fn m5_w08_unresolved_external_effects_block_retirement() {
    let mut h = harness(2, 16);
    let run = running_under(&mut h, A1, 1, 2).await;
    run.leave_unresolved("insert in flight");
    tokio::time::sleep(Duration::from_millis(20)).await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    let r = h.settled(A1).await;
    assert_eq!(r.state, RetirementState::Blocked);
    assert_eq!(r.unresolved_effects.as_deref(), Some("insert in flight"));
    // A replay cannot turn unresolved effects into success.
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    assert_eq!(h.settled(A1).await.state, RetirementState::Blocked);
    assert_eq!(h.fake.probes(), 0);

    // Tasks joined cleanly, but the probe still sees an outstanding query.
    let mut h = harness(2, 16);
    running_under(&mut h, A1, 1, 2).await;
    let id = PipelineId::new("orders").unwrap();
    h.fake.set_outstanding(&id, Some("1 ClickHouse query still running"));
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    let r = h.settled(A1).await;
    assert_eq!(r.state, RetirementState::Blocked);
    assert!(r.detail.contains("still running"), "{r:?}");
    // Once it resolves, a replay re-verifies; the barrier was never lifted.
    h.fake.set_outstanding(&id, None);
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    assert_eq!(h.settled(A1).await.state, RetirementState::Retired);
}

#[tokio::test]
async fn m5_w09_a_delayed_retirement_of_an_older_assignment_spares_the_current_one() {
    let mut h = harness(2, 16);
    running_under(&mut h, A1, 1, 2).await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    h.settled(A1).await;
    let run = running_under(&mut h, A3, 3, 2).await;
    // A retirement for generation 2 that never reached this worker arrives late.
    let late = h.agent.retire_command(h.retire_cmd("orders", "orders@worker-a/a2", 2, "h2"));
    assert_eq!(late.retirement.unwrap().state, RetirementState::Retired);
    assert!(!run.shutdown_requested());
    let status = h.manager.status(&PipelineId::new("orders").unwrap()).unwrap();
    assert_eq!(status.state, LifecycleState::Running);
}

#[tokio::test]
async fn m5_w10_wrong_target_or_conflicting_retirements_change_nothing() {
    let mut h = harness(2, 16);
    let run = running_under(&mut h, A1, 1, 2).await;
    let mut other = h.retire_cmd("orders", A1, 1, "h1");
    other.worker_id = "worker-b".into();
    let mut old = h.retire_cmd("orders", A1, 1, "h1");
    old.incarnation = "older".into();
    let mut payload = h.retire_cmd("orders", A1, 1, "h1");
    payload.definition.publication = "other_pub".into();
    for c in [other, old] {
        assert_eq!(h.agent.retire_command(c).outcome, RetireOutcome::WrongTarget);
    }
    assert_eq!(h.agent.retire_command(payload).outcome, RetireOutcome::Conflict);
    assert!(!run.shutdown_requested());
    assert!(h.agent.snapshot().unwrap().retirements.is_empty());

    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    let second = h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h2"));
    assert_eq!(second.outcome, RetireOutcome::Conflict);
    assert_eq!(h.settled(A1).await.handover_id, "h1");
}

#[tokio::test]
async fn m5_w11_a_newer_assignment_may_return_to_the_same_worker() {
    let mut h = harness(2, 16);
    running_under(&mut h, A1, 1, 2).await;
    h.agent.retire_command(h.retire_cmd("orders", A1, 1, "h1"));
    h.settled(A1).await;
    // A2 lived on another worker; A3 brings the pipeline back here.
    let run = running_under(&mut h, A3, 3, 2).await;
    assert!(!run.shutdown_requested());
    let inventory = h.agent.snapshot().unwrap();
    assert_eq!(inventory.get(&PipelineId::new("orders").unwrap()).unwrap().assignment_id, A3);
    assert!(inventory.retirement(A1).is_some(), "the old tombstone stays");
    assert_eq!(h.fake.max_active_for(&PipelineId::new("orders").unwrap()), 1);
    // An older assignment can never come back.
    let stale = h.cmd_for("orders", "orders@worker-a/a0", 0, 9, Intent::Running);
    assert_eq!(h.agent.apply_command(stale).outcome, ApplyOutcome::AssignmentRetired);
}

#[tokio::test]
async fn m5_w11_a_newer_assignment_cannot_replace_a_live_one() {
    let mut h = harness(2, 16);
    let run = running_under(&mut h, A1, 1, 2).await;
    let c = h.cmd_for("orders", A3, 3, 2, Intent::Running);
    assert_eq!(h.agent.apply_command(c).outcome, ApplyOutcome::Conflict);
    assert!(!run.shutdown_requested());
}

#[tokio::test]
async fn m5_w13_a_new_process_rejects_retirements_for_the_old_one() {
    let h = harness(2, 16);
    let mut old = h.retire_cmd("orders", A1, 1, "h1");
    old.incarnation = "the-previous-process".into();
    assert_eq!(h.agent.retire_command(old).outcome, RetireOutcome::WrongTarget);
    assert!(h.agent.snapshot().unwrap().retirements.is_empty());
}

#[tokio::test]
async fn m5_w14_full_tombstone_history_refuses_instead_of_evicting() {
    let h = harness(2, 16);
    for n in 0..8 {
        let r = h.agent.retire_command(h.retire_cmd("orders", &format!("a{n}"), n + 1, "h"));
        assert_eq!(r.outcome, RetireOutcome::Recognized);
    }
    let full = h.agent.retire_command(h.retire_cmd("orders", "a8", 9, "h"));
    assert_eq!(full.outcome, RetireOutcome::HistoryFull);
    assert_eq!(h.agent.snapshot().unwrap().retirements.len(), 8);
    let first = h.cmd_for("orders", "a0", 1, 2, Intent::Running);
    assert_eq!(h.agent.apply_command(first).outcome, ApplyOutcome::AssignmentRetired);
}
