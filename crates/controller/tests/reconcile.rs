//! Controller tests with the fake runtime and in-memory store (UT-01..UT-18).
//! Reconciliation passes are driven explicitly, so interleavings are deterministic.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use ro_common::{
    LifecycleState, PipelineId, PipelineSpec, PipelineStatus, PostgresEndpoint, RunId,
    RuntimeOptions, SecretRef, ShutdownPolicy, WorkerSettings,
};
use ro_controller::{
    ControlPlane, Controller, ControllerSettings, CreatePipeline, LocalRuntime, PlaneOptions,
    Profiles, Runtime, RuntimeError,
    assess::{Condition, ObservedState},
    config::{DestinationProfile, ProfilesConfig},
    reconciler,
    service::ServiceError,
};
use ro_replication::fake::{Behavior, FakeRun, FakeRuns, FakeRuntime, OnShutdown};
use ro_store::{
    Catalog, DesiredState, IdentityConflict, RetryRejection, StoreError, mem::MemStore,
};
use ro_worker::{PipelineManager, StopOutcome, WorkerStatus};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

const WAIT: Duration = Duration::from_secs(5);

/// Runtime wrapper that can make observations fail (UT-14).
#[derive(Debug, Clone)]
struct Flaky {
    inner: LocalRuntime<FakeRuntime>,
    broken: Arc<AtomicBool>,
}

impl Flaky {
    fn check(&self) -> Result<(), RuntimeError> {
        if self.broken.load(Ordering::SeqCst) {
            Err(RuntimeError::Unavailable("injected".into()))
        } else {
            Ok(())
        }
    }
}

impl Runtime for Flaky {
    fn register(&self, spec: PipelineSpec) -> Result<(), RuntimeError> {
        self.inner.register(spec)
    }
    fn observe(&self, id: &PipelineId) -> Result<Option<PipelineStatus>, RuntimeError> {
        self.check()?;
        self.inner.observe(id)
    }
    fn capacity(&self) -> Result<WorkerStatus, RuntimeError> {
        self.check()?;
        self.inner.capacity()
    }
    fn start(&self, id: &PipelineId, generation: u64) -> Result<RunId, RuntimeError> {
        self.inner.start(id, generation)
    }
    fn stop(&self, id: &PipelineId) -> Result<StopOutcome, RuntimeError> {
        self.inner.stop(id)
    }
    fn adopt(&self, id: &PipelineId, run_id: RunId, generation: u64) -> Result<bool, RuntimeError> {
        self.inner.adopt(id, run_id, generation)
    }
    fn changes(&self) -> watch::Receiver<u64> {
        self.inner.changes()
    }
    fn run_label(&self, run_id: RunId) -> String {
        self.inner.run_label(run_id)
    }
}

type Ctl = Controller<MemStore, Flaky>;

struct Harness {
    store: MemStore,
    fake: FakeRuntime,
    runs: FakeRuns,
    manager: PipelineManager<FakeRuntime>,
    runtime: Flaky,
    profiles: Arc<Profiles>,
    ctl: Arc<Ctl>,
    settings: ControllerSettings,
    cancel: CancellationToken,
}

fn profiles(worker: &WorkerSettings) -> Profiles {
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
    let defaults = RuntimeOptions { shutdown_drain_timeout_ms: Some(100), ..Default::default() };
    Profiles::new(config, defaults, worker.clone())
}

impl Harness {
    fn new(max_active: usize) -> Self {
        let worker = WorkerSettings {
            max_active_executions: max_active,
            shutdown: ShutdownPolicy { stop_grace_period_ms: 2_000, abort_timeout_ms: 500 },
        };
        let (fake, runs) = FakeRuntime::new();
        let manager = PipelineManager::new(fake.clone(), worker.clone(), Vec::new()).unwrap();
        let runtime = Flaky {
            inner: LocalRuntime::new(manager.clone(), "test"),
            broken: Arc::new(AtomicBool::new(false)),
        };
        let store = MemStore::new();
        let profiles = Arc::new(profiles(&worker));
        let ctl = Arc::new(Controller::new(store.clone(), runtime.clone(), Arc::clone(&profiles)));
        let settings = ControllerSettings {
            reconcile_interval_ms: 100,
            backoff_initial_ms: 20,
            backoff_max_ms: 100,
            ..ControllerSettings::default()
        };
        Self {
            store,
            fake,
            runs,
            manager,
            runtime,
            profiles,
            ctl,
            settings,
            cancel: CancellationToken::new(),
        }
    }

    /// A fresh control-plane instance over the same store and runtime.
    fn new_controller(&self) -> Arc<Ctl> {
        Arc::new(Controller::new(
            self.store.clone(),
            self.runtime.clone(),
            Arc::clone(&self.profiles),
        ))
    }

    async fn pass(&self) {
        reconciler::pass(&self.ctl, &self.settings, &self.cancel).await.unwrap();
    }

    async fn create(&self, id: &str) -> PipelineId {
        let (created, view) = self.ctl.create(request(id)).await.unwrap();
        assert!(created);
        view.id
    }

    async fn desire(&self, id: &PipelineId, desired: DesiredState) -> u64 {
        self.ctl.set_desired(id, desired).await.unwrap().generation
    }

    async fn wait_state(&self, id: &PipelineId, state: LifecycleState) -> PipelineStatus {
        let deadline = tokio::time::Instant::now() + WAIT;
        // The reconciler registers pipelines lazily.
        while self.manager.status(id).is_err() {
            assert!(tokio::time::Instant::now() < deadline, "{id} never registered");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.manager.wait_for(id, WAIT, |s| s.state == state).await.unwrap()
    }

    /// Runs of `id` started from now on ignore stop requests until released.
    fn ignore_stops(&self, id: &PipelineId) {
        self.fake
            .set_behavior(id, Behavior { on_shutdown: OnShutdown::Ignore, ..Behavior::default() });
    }

    async fn next_run(&mut self) -> FakeRun {
        tokio::time::timeout(WAIT, self.runs.next()).await.expect("no run started")
    }

    async fn view(&self, id: &PipelineId) -> ro_controller::service::PipelineView {
        self.ctl.get(id).await.unwrap()
    }
}

fn request(id: &str) -> CreatePipeline {
    CreatePipeline {
        id: id.into(),
        etl_identity: format!("ro_{id}"),
        source_profile: "source-local".into(),
        publication: format!("{id}_pub"),
        destination_profile: "clickhouse-local".into(),
        destination_namespace: format!("demo_{id}"),
        state_profile: "etl-state-local".into(),
        options: None,
    }
}

#[tokio::test]
async fn ut01_create_validates_and_starts_nothing() {
    let h = Harness::new(2);
    let (created, view) = h.ctl.create(request("orders")).await.unwrap();
    assert!(created);
    assert_eq!((view.desired_state, view.generation), (DesiredState::Stopped, 1));
    assert_eq!(view.condition, Condition::Converged);

    // Identical replay returns the existing pipeline; a different one is rejected.
    let (created, _) = h.ctl.create(request("orders")).await.unwrap();
    assert!(!created);
    let mut other = request("orders");
    other.publication = "other_pub".into();
    assert!(matches!(
        h.ctl.create(other).await,
        Err(ServiceError::Store(StoreError::Conflict(IdentityConflict::Id)))
    ));
    let mut same_slot = request("orders2");
    same_slot.etl_identity = "ro_orders".into();
    assert!(matches!(
        h.ctl.create(same_slot).await,
        Err(ServiceError::Store(StoreError::Conflict(IdentityConflict::SlotNamespace)))
    ));

    let mut bad = request("x");
    bad.etl_identity = "users-01".into();
    bad.state_profile = "missing".into();
    let Err(ServiceError::Invalid(issues)) = h.ctl.create(bad).await else { panic!() };
    assert_eq!(issues.len(), 2);
    assert!(!format!("{issues:?}").contains("PW"), "{issues:?}");

    h.pass().await;
    assert_eq!(h.fake.started(), 0);
    let json = serde_json::to_string(&h.view(&view.id).await).unwrap();
    assert!(!json.contains("PW") && !json.contains("localhost"), "{json}");
}

#[tokio::test]
async fn ut02_ut03_running_intent_starts_exactly_once() {
    let mut h = Harness::new(2);
    h.fake.set_default(Behavior { auto_ready: false, ..Behavior::default() });
    let id = h.create("orders").await;
    let generation = h.desire(&id, DesiredState::Running).await;
    assert_eq!(generation, 2);
    h.pass().await;
    let run = h.next_run().await;
    for _ in 0..5 {
        h.pass().await;
    }
    let view = h.view(&id).await;
    assert_eq!(
        (view.observed_state, view.condition),
        (ObservedState::Starting, Condition::Pending)
    );
    run.ready();
    h.wait_state(&id, LifecycleState::Running).await;
    for _ in 0..5 {
        h.pass().await;
    }
    assert_eq!(h.fake.started(), 1);
    let view = h.view(&id).await;
    assert_eq!(
        (view.observed_state, view.condition),
        (ObservedState::Running, Condition::Converged)
    );
    assert_eq!(view.run.unwrap().generation, Some(2));
}

#[tokio::test]
async fn ut04_stopped_intent_requests_graceful_stop_without_premature_claim() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.ignore_stops(&id);
    h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;

    h.desire(&id, DesiredState::Stopped).await;
    h.pass().await;
    assert!(run.shutdown_requested());
    let view = h.view(&id).await;
    assert_eq!(
        (view.observed_state, view.condition),
        (ObservedState::Stopping, Condition::Pending)
    );

    run.set_on_shutdown(OnShutdown::Cooperate);
    h.wait_state(&id, LifecycleState::Stopped).await;
    let view = h.view(&id).await;
    assert_eq!(
        (view.observed_state, view.condition),
        (ObservedState::Stopped, Condition::Converged)
    );
}

#[tokio::test]
async fn ut05_stop_committed_while_start_underway_wins() {
    let mut h = Harness::new(2);
    h.fake.set_default(Behavior { auto_ready: false, ..Behavior::default() });
    let id = h.create("orders").await;
    h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    assert_eq!(h.manager.status(&id).unwrap().state, LifecycleState::Starting);

    h.desire(&id, DesiredState::Stopped).await;
    h.pass().await;
    run.wait_shutdown_requested().await;
    h.wait_state(&id, LifecycleState::Stopped).await;
    for _ in 0..3 {
        h.pass().await;
    }
    assert_eq!((h.fake.started(), h.fake.active()), (1, 0));
}

#[tokio::test]
async fn ut06_start_waits_for_previous_run_to_stop() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.ignore_stops(&id);
    h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;
    h.fake.set_behavior(&id, Behavior::default());
    h.desire(&id, DesiredState::Stopped).await;
    h.pass().await;
    h.desire(&id, DesiredState::Running).await;
    for _ in 0..3 {
        h.pass().await;
    }
    assert_eq!(h.fake.started(), 1);
    assert_eq!(h.view(&id).await.reason, "previous_run_stopping");

    run.set_on_shutdown(OnShutdown::Cooperate);
    h.wait_state(&id, LifecycleState::Stopped).await;
    h.pass().await;
    h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;
    assert_eq!(h.fake.max_active_for(&id), 1);
}

#[tokio::test]
async fn ut07_rapid_alternation_converges_without_overlap() {
    for final_state in [DesiredState::Running, DesiredState::Stopped] {
        let h = Harness::new(2);
        let id = h.create("orders").await;
        let mut last = 1;
        for i in 0..40u32 {
            let desired = if i % 2 == 0 { DesiredState::Running } else { DesiredState::Stopped };
            let generation = h.desire(&id, desired).await;
            assert!(generation > last, "generation must increase");
            last = generation;
            if i % 3 == 0 {
                h.pass().await;
            }
            if i % 5 == 0 {
                tokio::task::yield_now().await;
            }
        }
        h.desire(&id, final_state).await;
        let target = match final_state {
            DesiredState::Running => LifecycleState::Running,
            DesiredState::Stopped => LifecycleState::Stopped,
        };
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            h.pass().await;
            let view = h.view(&id).await;
            if view.condition == Condition::Converged
                && h.manager.status(&id).is_ok_and(|s| s.state == target)
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "did not converge: {view:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(h.fake.max_active_for(&id), 1);
        assert_eq!(h.fake.active(), usize::from(final_state == DesiredState::Running));
    }
}

#[tokio::test]
async fn ut08_stale_outcomes_do_not_touch_newer_generation() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.ignore_stops(&id);
    let g_run = h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let old = h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;
    h.fake.set_behavior(&id, Behavior::default());
    h.desire(&id, DesiredState::Stopped).await;
    h.pass().await;
    let g_new = h.desire(&id, DesiredState::Running).await;

    // The superseded run fails while stopping: not a terminal failure of g_new.
    old.fail("late failure of the superseded run");
    h.wait_state(&id, LifecycleState::Failed).await;
    h.pass().await;
    assert!(h.store.snapshot(&id).unwrap().failure.is_none());
    let new = h.next_run().await;
    assert_ne!(new.run_id, old.run_id);
    let status = h.wait_state(&id, LifecycleState::Running).await;
    assert_eq!(status.run.unwrap().generation, Some(g_new));

    // A stale failure write for the old generation is rejected.
    let marker = ro_store::FailureMarker {
        generation: g_run,
        run: "test-1".into(),
        kind: "ExecutionError".into(),
        message: "stale".into(),
        cleanup_confirmed: true,
        at: chrono::Utc::now(),
    };
    assert!(!h.store.record_failure(&id, &marker).await.unwrap());
    assert!(h.store.snapshot(&id).unwrap().failure.is_none());
}

#[tokio::test]
async fn ut09_waiting_pipeline_starts_when_capacity_is_released() {
    let mut h = Harness::new(1);
    let a = h.create("a").await;
    let b = h.create("b").await;
    h.desire(&a, DesiredState::Running).await;
    h.desire(&b, DesiredState::Running).await;
    h.pass().await;
    let first = h.next_run().await;
    assert_eq!(first.pipeline_id, a, "oldest intent is admitted first");
    h.wait_state(&a, LifecycleState::Running).await;
    h.pass().await;
    let view = h.view(&b).await;
    assert_eq!(
        (view.condition, view.reason),
        (Condition::WaitingForCapacity, "worker_capacity_exhausted")
    );

    h.desire(&a, DesiredState::Stopped).await;
    h.pass().await;
    h.wait_state(&a, LifecycleState::Stopped).await;
    h.pass().await;
    assert_eq!(h.next_run().await.pipeline_id, b);
    h.wait_state(&b, LifecycleState::Running).await;
    assert_eq!(h.fake.max_active(), 1);
}

#[tokio::test]
async fn ut10_stop_is_not_starved_by_capacity_wait() {
    let mut h = Harness::new(1);
    let a = h.create("a").await;
    let b = h.create("b").await;
    h.desire(&a, DesiredState::Running).await;
    h.pass().await;
    h.next_run().await;
    h.wait_state(&a, LifecycleState::Running).await;
    h.desire(&b, DesiredState::Running).await;
    h.pass().await;
    // b is waiting; its intent is withdrawn and a is stopped in the same pass.
    h.desire(&b, DesiredState::Stopped).await;
    h.desire(&a, DesiredState::Stopped).await;
    h.pass().await;
    h.wait_state(&a, LifecycleState::Stopped).await;
    for _ in 0..3 {
        h.pass().await;
    }
    assert_eq!(h.fake.max_active_for(&b), 0, "withdrawn waiting intent must not start");
    assert_eq!(h.view(&b).await.condition, Condition::Converged);
    assert!(h.runs.try_next().is_none());
}

async fn fail_current_run(h: &mut Harness, id: &PipelineId) -> u64 {
    let generation = h.desire(id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    h.wait_state(id, LifecycleState::Running).await;
    run.fail("destination rejected credentials");
    h.wait_state(id, LifecycleState::Failed).await;
    generation
}

#[tokio::test]
async fn ut11_terminal_failure_blocks_generation_without_retry_storm() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    let generation = fail_current_run(&mut h, &id).await;
    for _ in 0..5 {
        h.pass().await;
    }
    assert_eq!(h.fake.started(), 1);
    let record = h.store.snapshot(&id).unwrap();
    assert!(record.is_blocked());
    assert_eq!(record.failure.unwrap().generation, generation);
    let view = h.view(&id).await;
    assert_eq!((view.condition, view.reason), (Condition::Blocked, "terminal_failure"));
    assert_eq!(view.desired_state, DesiredState::Running);
}

#[tokio::test]
async fn ut12_concurrent_and_replayed_retries_accept_one_generation() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    let generation = fail_current_run(&mut h, &id).await;
    h.pass().await;

    let attempts: Vec<_> = (0..10)
        .map(|_| {
            let ctl = Arc::clone(&h.ctl);
            let id = id.clone();
            tokio::spawn(async move { ctl.retry(&id, generation).await })
        })
        .collect();
    let mut accepted = Vec::new();
    for attempt in attempts {
        match attempt.await.unwrap() {
            Ok(view) => accepted.push(view.generation),
            Err(ServiceError::Store(StoreError::RetryRejected(
                RetryRejection::StaleGeneration { .. },
            ))) => {}
            Err(other) => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(accepted, [generation + 1]);
    h.pass().await;
    h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;
    assert!(h.ctl.retry(&id, generation).await.is_err(), "replayed retry must be rejected");
    h.pass().await;
    assert_eq!(h.fake.started(), 2);
}

#[tokio::test]
async fn ut13_unconfirmed_cleanup_prevents_restart() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;
    run.panic();
    h.wait_state(&id, LifecycleState::Failed).await;
    h.pass().await;
    let generation = h.store.snapshot(&id).unwrap().generation;
    assert!(matches!(h.ctl.retry(&id, generation).await, Err(ServiceError::RetryPrecondition(_))));

    // Even new intent cannot start while the old task may still be alive.
    h.desire(&id, DesiredState::Stopped).await;
    h.desire(&id, DesiredState::Running).await;
    for _ in 0..3 {
        h.pass().await;
    }
    assert_eq!(h.fake.started(), 1);
    let view = h.view(&id).await;
    assert_eq!((view.condition, view.reason), (Condition::Blocked, "cleanup_unconfirmed"));
}

#[tokio::test]
async fn ut14_unavailable_observation_is_unknown_and_starts_nothing() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.desire(&id, DesiredState::Running).await;
    h.runtime.broken.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        h.pass().await;
    }
    assert_eq!(h.fake.started(), 0);
    let view = h.view(&id).await;
    assert_eq!((view.observed_state, view.condition), (ObservedState::Unknown, Condition::Unknown));
    h.runtime.broken.store(false, Ordering::SeqCst);
    h.pass().await;
    h.next_run().await;
}

#[tokio::test]
async fn ut15_store_read_failure_takes_no_action_and_keeps_execution() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;

    // Intent changes, but the reconciler cannot read it: nothing is done.
    h.desire(&id, DesiredState::Stopped).await;
    h.store.fail_reads(true);
    for _ in 0..3 {
        assert!(reconciler::pass(&h.ctl, &h.settings, &h.cancel).await.is_err());
    }
    assert!(!run.shutdown_requested());
    assert_eq!(h.manager.status(&id).unwrap().state, LifecycleState::Running);
    assert!(h.settings.backoff(3) > h.settings.backoff(1));

    h.store.fail_reads(false);
    h.pass().await;
    run.wait_shutdown_requested().await;
}

#[tokio::test]
async fn ut16_failure_marker_write_failure_keeps_block() {
    let mut h = Harness::new(2);
    let id = h.create("orders").await;
    h.store.fail_writes(false);
    let generation = h.desire(&id, DesiredState::Running).await;
    h.pass().await;
    let run = h.next_run().await;
    h.wait_state(&id, LifecycleState::Running).await;
    h.store.fail_writes(true);
    run.fail("boom");
    h.wait_state(&id, LifecycleState::Failed).await;
    for _ in 0..4 {
        h.pass().await;
    }
    assert!(h.store.failure_write_attempts() >= 4);
    assert_eq!(h.fake.started(), 1);
    let view = h.view(&id).await;
    assert_eq!(
        (view.condition, view.reason),
        (Condition::Blocked, "terminal_failure_not_recorded")
    );

    h.store.fail_writes(false);
    h.pass().await;
    assert_eq!(h.store.snapshot(&id).unwrap().failure.unwrap().generation, generation);
    h.pass().await;
    assert_eq!(h.fake.started(), 1);
}

#[tokio::test]
async fn ut17_component_restart_adopts_live_runs() {
    let mut h = Harness::new(2);
    let a = h.create("a").await;
    let b = h.create("b").await;
    h.desire(&a, DesiredState::Running).await;
    h.desire(&b, DesiredState::Running).await;
    let options = PlaneOptions { listen: None, reconcile: true };
    let plane = ControlPlane::start(Arc::clone(&h.ctl), h.settings.clone(), options).await.unwrap();
    let run_a = h.wait_state(&a, LifecycleState::Running).await.run.unwrap().run_id;
    h.wait_state(&b, LifecycleState::Running).await;
    plane.stop().await;

    // While the components are down, executions continue and new intent is committed.
    assert_eq!(h.fake.active(), 2);
    h.store.set_desired(&b, DesiredState::Stopped).await.unwrap();

    let plane = ControlPlane::start(h.new_controller(), h.settings.clone(), options).await.unwrap();
    h.wait_state(&b, LifecycleState::Stopped).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = h.manager.status(&a).unwrap();
    assert_eq!((status.state, status.run.unwrap().run_id), (LifecycleState::Running, run_a));
    assert_eq!(h.fake.started(), 2);
    assert_eq!(h.fake.max_active_for(&a), 1);
    plane.stop().await;
    let _ = h.runs.try_next();
}

#[tokio::test]
async fn ut18_shutdown_preserves_intent_and_rejects_new_actions() {
    let h = Harness::new(2);
    let a = h.create("a").await;
    h.desire(&a, DesiredState::Running).await;
    let options = PlaneOptions { listen: None, reconcile: true };
    let plane = ControlPlane::start(Arc::clone(&h.ctl), h.settings.clone(), options).await.unwrap();
    h.wait_state(&a, LifecycleState::Running).await;
    let ctl = Arc::clone(plane.controller());
    assert!(plane.stop().await);
    assert!(matches!(
        ctl.set_desired(&a, DesiredState::Stopped).await,
        Err(ServiceError::ShuttingDown)
    ));
    let report = h.manager.shutdown().await;
    assert!(report.is_clean(), "{report:?}");
    let record = h.store.snapshot(&a).unwrap();
    assert_eq!((record.desired, record.generation), (DesiredState::Running, 2));
}

#[tokio::test]
async fn committed_intent_is_found_without_notification() {
    let h = Harness::new(2);
    let a = h.create("a").await;
    // API only: the commit succeeds but no reconciler exists to be notified.
    let options = PlaneOptions { listen: None, reconcile: false };
    let plane = ControlPlane::start(Arc::clone(&h.ctl), h.settings.clone(), options).await.unwrap();
    h.desire(&a, DesiredState::Running).await;
    plane.stop().await;
    assert_eq!(h.fake.started(), 0);

    let options = PlaneOptions { listen: None, reconcile: true };
    let plane = ControlPlane::start(h.new_controller(), h.settings.clone(), options).await.unwrap();
    h.wait_state(&a, LifecycleState::Running).await;
    plane.stop().await;
}
