//! Managed-mode agent tests with the fake runtime (W01, W03..W15).
//! W02 (protocol version and malformed commands) is in the protocol crate.

use std::time::Duration;

use ro_common::{
    DestinationProfile, LifecycleState, PipelineDefinition, PipelineId, PostgresEndpoint,
    ProfilesConfig, RuntimeOptions, SecretRef, ShutdownPolicy, WorkerSettings, profiles::scopes,
};
use ro_protocol::{ApplyOutcome, Intent, IntentCommand, WorkerApi};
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
        AgentSettings { worker_id: WORKER.into(), max_pipelines },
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
