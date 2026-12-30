//! In-process workers for controller tests: real agents over the fake runtime,
//! reached through a transport that can fail, lose replies or hold commands.

#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use ro_common::{
    DestinationProfile, LifecycleState, PipelineId, PostgresEndpoint, ProfilesConfig,
    RuntimeOptions, SecretRef, ShutdownPolicy, WorkerSettings,
};
use ro_controller::{
    ControllerSettings, CreatePipeline, Fleet, Profiles, RosterEntry,
    config::{SchedulerSettings, SourceCluster},
    scheduling::PlacementConfig,
    service::{Controller, PipelineView},
};
use ro_protocol::{
    ApplyResult, CallError, IntentCommand, Inventory, RetireCommand, RetireResult, WorkerApi,
    WorkerInfo,
};
use ro_replication::fake::{FakeRun, FakeRuns, FakeRuntime};
use ro_store::{Budgets, DesiredState, mem::MemStore};
use ro_worker::{Agent, AgentSettings, PipelineManager};
use tokio_util::sync::CancellationToken;

pub const WAIT: Duration = Duration::from_secs(5);

pub fn profiles_config() -> ProfilesConfig {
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

pub fn request(id: &str) -> CreatePipeline {
    CreatePipeline {
        id: id.into(),
        etl_identity: format!("ro_{id}"),
        source_profile: "source-local".into(),
        publication: format!("{id}_pub"),
        destination_profile: "clickhouse-local".into(),
        destination_namespace: format!("demo_{id}"),
        state_profile: "etl-state-local".into(),
        options: None,
        slot_demand: Some(1),
        tables: None,
        source_cluster_id: None,
    }
}

/// One worker process: a manager, its fake runtime and its agent.
#[derive(Debug)]
pub struct Process {
    pub agent: Agent<FakeRuntime>,
    pub manager: PipelineManager<FakeRuntime>,
    pub fake: FakeRuntime,
    pub runs: FakeRuns,
}

impl Process {
    pub fn start(worker_id: &str, max_active: usize) -> Self {
        let (fake, runs) = FakeRuntime::new();
        let settings = WorkerSettings {
            max_active_executions: max_active,
            shutdown: ShutdownPolicy { stop_grace_period_ms: 2_000, abort_timeout_ms: 500 },
        };
        let manager = PipelineManager::new(fake.clone(), settings, Vec::new()).unwrap();
        let agent = Agent::new(
            manager.clone(),
            profiles_config(),
            AgentSettings {
                worker_id: worker_id.into(),
                max_pipelines: 64,
                max_retired_assignments: 64,
            },
            ro_worker::new_incarnation(),
        );
        Self { agent, manager, fake, runs }
    }

    pub fn incarnation(&self) -> String {
        self.agent.incarnation().to_owned()
    }

    pub async fn next_run(&mut self) -> FakeRun {
        tokio::time::timeout(WAIT, self.runs.next()).await.expect("no run started")
    }

    pub fn state(&self, id: &PipelineId) -> Option<LifecycleState> {
        self.manager.status(id).ok().map(|s| s.state)
    }

    pub async fn wait_state(&self, id: &PipelineId, state: LifecycleState) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while self.manager.status(id).is_err() {
            assert!(tokio::time::Instant::now() < deadline, "{id} never registered");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.manager.wait_for(id, WAIT, |s| s.state == state).await.unwrap();
    }
}

#[derive(Debug, Default)]
struct Faults {
    down: AtomicBool,
    hang: AtomicBool,
    drop_replies: AtomicBool,
    hold: AtomicBool,
    held: Mutex<Vec<IntentCommand>>,
    replay_inventory: Mutex<Option<Inventory>>,
    applies: AtomicUsize,
    inventories: AtomicUsize,
    delivered: AtomicUsize,
    retires: AtomicUsize,
    hold_retires: AtomicBool,
    held_retires: Mutex<Vec<RetireCommand>>,
}

/// The network path to one worker endpoint.
#[derive(Debug, Clone)]
pub struct Remote {
    process: Arc<Mutex<Arc<Mutex<Process>>>>,
    faults: Arc<Faults>,
}

impl Remote {
    pub fn new(process: Process) -> Self {
        Self {
            process: Arc::new(Mutex::new(Arc::new(Mutex::new(process)))),
            faults: Arc::default(),
        }
    }

    /// Another network path to the same endpoint, with its own faults: lets
    /// one controller be cut off from a worker that others still reach.
    pub fn another_path(&self) -> Self {
        Self { process: Arc::clone(&self.process), faults: Arc::default() }
    }

    fn agent(&self) -> Agent<FakeRuntime> {
        let process = Arc::clone(&self.process.lock().unwrap());
        process.lock().unwrap().agent.clone()
    }

    pub fn process(&self) -> Arc<Mutex<Process>> {
        Arc::clone(&self.process.lock().unwrap())
    }

    /// The endpoint is now answered by a different process.
    pub fn replace(&self, process: Process) -> Arc<Mutex<Process>> {
        std::mem::replace(&mut *self.process.lock().unwrap(), Arc::new(Mutex::new(process)))
    }

    /// Puts an earlier process back behind the endpoint.
    pub fn put_back(&self, process: Arc<Mutex<Process>>) -> Arc<Mutex<Process>> {
        std::mem::replace(&mut *self.process.lock().unwrap(), process)
    }

    pub fn set_down(&self, down: bool) {
        self.faults.down.store(down, Ordering::SeqCst);
    }

    pub fn set_hang(&self, hang: bool) {
        self.faults.hang.store(hang, Ordering::SeqCst);
    }

    pub fn set_drop_replies(&self, drop: bool) {
        self.faults.drop_replies.store(drop, Ordering::SeqCst);
    }

    /// Commands sent from now on are delayed in the network until released.
    pub fn set_hold(&self, hold: bool) {
        self.faults.hold.store(hold, Ordering::SeqCst);
    }

    pub fn release_held(&self) -> Vec<ApplyResult> {
        let held = std::mem::take(&mut *self.faults.held.lock().unwrap());
        held.into_iter().map(|c| self.agent().apply_command(c)).collect()
    }

    pub fn held(&self) -> Vec<IntentCommand> {
        self.faults.held.lock().unwrap().clone()
    }

    /// Answers the next inventory requests with an old copy.
    pub fn replay_inventory(&self, inventory: Option<Inventory>) {
        *self.faults.replay_inventory.lock().unwrap() = inventory;
    }

    pub fn agent_inventory(&self) -> Inventory {
        self.agent().snapshot().unwrap()
    }

    /// Apply calls attempted on this endpoint.
    pub fn applies(&self) -> usize {
        self.faults.applies.load(Ordering::SeqCst)
    }

    /// Retire calls attempted on this endpoint.
    /// Inventory calls attempted, including failed ones.
    pub fn inventories(&self) -> usize {
        self.faults.inventories.load(Ordering::SeqCst)
    }

    pub fn retires(&self) -> usize {
        self.faults.retires.load(Ordering::SeqCst)
    }

    /// Retire commands sent from now on are delayed until released.
    pub fn set_hold_retires(&self, hold: bool) {
        self.faults.hold_retires.store(hold, Ordering::SeqCst);
    }

    pub fn release_held_retires(&self) -> Vec<RetireResult> {
        let held = std::mem::take(&mut *self.faults.held_retires.lock().unwrap());
        held.into_iter().map(|c| self.agent().retire_command(c)).collect()
    }

    pub fn held_retires(&self) -> Vec<RetireCommand> {
        self.faults.held_retires.lock().unwrap().clone()
    }

    /// Delivers a command directly, bypassing faults (a late network copy).
    pub fn deliver(&self, command: IntentCommand) -> ApplyResult {
        self.agent().apply_command(command)
    }

    async fn gate(&self) -> Result<(), CallError> {
        if self.faults.hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.faults.down.load(Ordering::SeqCst) {
            return Err(CallError::Unavailable("connection refused".into()));
        }
        Ok(())
    }
}

impl WorkerApi for Remote {
    async fn retire(&self, command: RetireCommand) -> Result<RetireResult, CallError> {
        self.faults.retires.fetch_add(1, Ordering::SeqCst);
        self.gate().await?;
        if self.faults.hold_retires.load(Ordering::SeqCst) {
            self.faults.held_retires.lock().unwrap().push(command);
            return Err(CallError::Unavailable("deadline exceeded".into()));
        }
        let result = self.agent().retire_command(command);
        if self.faults.drop_replies.load(Ordering::SeqCst) {
            return Err(CallError::Unavailable("reply lost".into()));
        }
        Ok(result)
    }

    async fn describe(&self) -> Result<WorkerInfo, CallError> {
        self.gate().await?;
        Ok(self.agent().info())
    }

    async fn inventory(&self) -> Result<Inventory, CallError> {
        self.faults.inventories.fetch_add(1, Ordering::SeqCst);
        self.gate().await?;
        if let Some(old) = self.faults.replay_inventory.lock().unwrap().clone() {
            return Ok(old);
        }
        self.agent().snapshot()
    }

    async fn apply(&self, command: IntentCommand) -> Result<ApplyResult, CallError> {
        self.faults.applies.fetch_add(1, Ordering::SeqCst);
        self.gate().await?;
        if self.faults.hold.load(Ordering::SeqCst) {
            self.faults.held.lock().unwrap().push(command);
            return Err(CallError::Unavailable("deadline exceeded".into()));
        }
        let result = self.agent().apply_command(command);
        self.faults.delivered.fetch_add(1, Ordering::SeqCst);
        if self.faults.drop_replies.load(Ordering::SeqCst) {
            return Err(CallError::Unavailable("reply lost".into()));
        }
        Ok(result)
    }
}

pub type Ctl = Controller<MemStore, Remote>;

pub fn settings() -> ControllerSettings {
    ControllerSettings {
        reconcile_interval_ms: 50,
        backoff_initial_ms: 20,
        backoff_max_ms: 100,
        poll_interval_ms: 50,
        rpc_timeout_ms: 300,
        poll_backoff_initial_ms: 20,
        poll_backoff_max_ms: 100,
        ..ControllerSettings::default()
    }
}

pub fn roster(ids: &[&str]) -> Vec<RosterEntry> {
    ids.iter()
        .map(|id| RosterEntry {
            id: (*id).into(),
            endpoint: format!("http://{id}.test:50051"),
            max_executions: 100,
            sources: None,
            destinations: None,
            states: None,
        })
        .collect()
}

pub struct Harness {
    pub store: MemStore,
    pub remotes: BTreeMap<String, Remote>,
    pub roster: Vec<RosterEntry>,
    pub ctl: Arc<Ctl>,
    pub cancel: CancellationToken,
    /// Budget of `pg-east`; applied by `restart_controller`.
    pub source_budget: u32,
    pub scheduler: SchedulerSettings,
    cursor: Mutex<usize>,
}

impl Harness {
    /// Workers with the given ids, each allowing `max_active` executions.
    pub fn new(workers: &[&str], max_active: usize) -> Self {
        let remotes: BTreeMap<String, Remote> = workers
            .iter()
            .map(|id| ((*id).to_owned(), Remote::new(Process::start(id, max_active))))
            .collect();
        let roster = roster(workers);
        let store = MemStore::new();
        let ctl = controller(&store, &roster, &remotes);
        store.set_budgets(&ctl.placement.budgets);
        Self {
            store,
            remotes,
            roster,
            ctl,
            cancel: CancellationToken::new(),
            source_budget: 1_000,
            scheduler: SchedulerSettings::default(),
            cursor: Mutex::new(0),
        }
    }

    /// A new controller instance over the same store and workers, with the
    /// current roster, budget and scheduler settings (synchronized, as at startup).
    pub fn restart_controller(&mut self) {
        let mut placement = placement(&self.roster, self.source_budget);
        placement.scheduler = self.scheduler.clone();
        self.ctl = build(self.store.clone(), &self.roster, &self.remotes, placement);
        self.store.set_budgets(&self.ctl.placement.budgets);
    }

    /// Another controller replica over the same store, reaching the workers
    /// through `remotes` (the shared paths when `None`).
    pub fn peer(&self, remotes: Option<&BTreeMap<String, Remote>>) -> Arc<Ctl> {
        let mut placement = placement(&self.roster, self.source_budget);
        placement.scheduler = self.scheduler.clone();
        build(self.store.clone(), &self.roster, remotes.unwrap_or(&self.remotes), placement)
    }

    /// Separate network paths to every worker, for one replica.
    pub fn isolated_paths(&self) -> BTreeMap<String, Remote> {
        self.remotes.iter().map(|(id, r)| (id.clone(), r.another_path())).collect()
    }

    /// One scheduling pass over unbound running intents.
    pub async fn schedule(&self) -> usize {
        let mut cursor = *self.cursor.lock().unwrap();
        let placed = ro_controller::scheduling::pass(&self.ctl, &mut cursor).await.unwrap();
        *self.cursor.lock().unwrap() = cursor;
        placed
    }

    pub fn remote(&self, worker: &str) -> &Remote {
        &self.remotes[worker]
    }

    pub fn process(&self, worker: &str) -> Arc<Mutex<Process>> {
        self.remotes[worker].process()
    }

    pub fn started(&self, worker: &str) -> usize {
        self.process(worker).lock().unwrap().fake.started()
    }

    pub fn incarnation(&self, worker: &str) -> String {
        self.process(worker).lock().unwrap().incarnation()
    }

    pub fn worker_state(&self, worker: &str, id: &PipelineId) -> Option<LifecycleState> {
        self.process(worker).lock().unwrap().state(id)
    }

    pub async fn next_run(&self, worker: &str) -> FakeRun {
        let process = self.process(worker);
        let mut runs = std::mem::replace(&mut process.lock().unwrap().runs, FakeRuntime::new().1);
        let run = tokio::time::timeout(WAIT, runs.next()).await.expect("no run started");
        process.lock().unwrap().runs = runs;
        run
    }

    pub async fn wait_worker_state(&self, worker: &str, id: &PipelineId, state: LifecycleState) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if self.worker_state(worker, id) == Some(state) {
                return;
            }
            assert!(tokio::time::Instant::now() < deadline, "{id} never reached {state:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub async fn poll(&self, worker: &str) {
        let slot = self.ctl.fleet.get(worker).unwrap();
        ro_controller::fleet::poll(slot, &self.ctl.store, &self.ctl.settings).await;
    }

    /// One handover coordinator pass.
    pub async fn handover(&self) {
        self.ctl.handover_pass().await.unwrap();
    }

    pub async fn pass(&self, worker: &str) {
        let slot = self.ctl.fleet.get(worker).unwrap();
        ro_controller::reconciler::pass(&self.ctl, slot, &self.cancel).await.unwrap();
    }

    /// Observe, act, let the worker settle, observe again: on every worker.
    pub async fn step(&self) {
        for worker in self.remotes.keys() {
            self.poll(worker).await;
        }
        self.schedule().await;
        self.ctl.handover_pass().await.unwrap();
        for worker in self.remotes.keys() {
            self.pass(worker).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        for worker in self.remotes.keys() {
            self.poll(worker).await;
        }
    }

    pub async fn converge(
        &self,
        id: &PipelineId,
        pred: impl Fn(&PipelineView) -> bool,
    ) -> PipelineView {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            self.step().await;
            let view = self.view(id).await;
            if pred(&view) {
                return view;
            }
            assert!(tokio::time::Instant::now() < deadline, "did not converge: {view:#?}");
        }
    }

    pub async fn create(&self, id: &str) -> PipelineId {
        let (created, view) = self.ctl.create(request(id)).await.unwrap();
        assert!(created);
        view.id
    }

    /// Creates a pipeline bound to `worker`.
    pub async fn bound(&self, id: &str, worker: &str) -> PipelineId {
        let id = self.create(id).await;
        self.ctl.assign(&id, worker).await.unwrap();
        id
    }

    pub async fn desire(&self, id: &PipelineId, desired: DesiredState) -> u64 {
        self.ctl.set_desired(id, desired).await.unwrap().generation
    }

    pub async fn view(&self, id: &PipelineId) -> PipelineView {
        self.ctl.get(id).await.unwrap()
    }
}

fn controller(
    store: &MemStore,
    roster: &[RosterEntry],
    remotes: &BTreeMap<String, Remote>,
) -> Arc<Ctl> {
    controller_with(store.clone(), roster, remotes)
}

/// A controller over any catalog, reaching the given in-process workers.
pub fn controller_with<S: ro_store::Catalog>(
    store: S,
    roster: &[RosterEntry],
    remotes: &BTreeMap<String, Remote>,
) -> Arc<Controller<S, Remote>> {
    build(store, roster, remotes, placement(roster, 1_000))
}

pub fn build<S: ro_store::Catalog>(
    store: S,
    roster: &[RosterEntry],
    remotes: &BTreeMap<String, Remote>,
    placement: PlacementConfig,
) -> Arc<Controller<S, Remote>> {
    let settings = settings();
    let fleet = Fleet::new(roster, &settings, |entry| {
        // A roster entry may point at another worker's endpoint (identity tests).
        let target = entry.endpoint.trim_start_matches("http://").split('.').next().unwrap();
        remotes[target].clone()
    });
    let defaults = RuntimeOptions { shutdown_drain_timeout_ms: Some(100), ..Default::default() };
    Arc::new(
        Controller::new(
            store,
            fleet,
            Arc::new(Profiles::new(profiles_config(), defaults)),
            settings,
        )
        .with_placement(placement),
    )
}

/// One cluster, `pg-east`, holding `source-local`.
pub fn placement(roster: &[RosterEntry], budget: u32) -> PlacementConfig {
    let clusters = BTreeMap::from([(
        "pg-east".to_owned(),
        SourceCluster { managed_slot_budget: budget, profiles: vec!["source-local".into()] },
    )]);
    let budgets = Budgets {
        revision: "test".into(),
        sources: clusters.iter().map(|(id, c)| (id.clone(), c.managed_slot_budget)).collect(),
        workers: roster.iter().map(|w| (w.id.clone(), w.max_executions)).collect(),
    };
    PlacementConfig {
        clusters,
        roster: roster.iter().map(|w| (w.id.clone(), w.clone())).collect(),
        budgets,
        scheduler: SchedulerSettings::default(),
    }
}
