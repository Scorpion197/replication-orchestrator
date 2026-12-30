use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
};

use ro_common::{PipelineId, PipelineSpec, RunId};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{ErrorKind, Phase, ReplicationError, ReplicationRuntime, RunContext};

const QUIESCENT: &str = "fake runtime: nothing outstanding";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnShutdown {
    #[default]
    Cooperate,
    Ignore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Behavior {
    pub auto_ready: bool,
    pub on_shutdown: OnShutdown,
}

impl Default for Behavior {
    fn default() -> Self {
        Self { auto_ready: true, on_shutdown: OnShutdown::Cooperate }
    }
}

#[derive(Debug)]
enum Command {
    Ready,
    FailStartup(String),
    Fail(String),
    Complete,
    Panic,
    SetOnShutdown(OnShutdown),
    Unresolved(String),
}

#[derive(Debug, Default)]
struct Counters {
    active: AtomicUsize,
    max_active: AtomicUsize,
    started: AtomicUsize,
    per_pipeline: Mutex<HashMap<PipelineId, (usize, usize)>>,
}

/// One effect boundary of a fake run: it starts when the run's task begins
/// and ends when the task is gone (returned, failed, panicked or aborted).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Effect {
    /// Global order across every runtime sharing the witness.
    pub seq: u64,
    pub process: String,
    pub pipeline_id: PipelineId,
    pub run_id: RunId,
    pub started: bool,
}

/// An exact, test-only record of effect boundaries across processes, so an
/// observer can detect overlap that periodic polling would miss.
#[derive(Debug, Clone, Default)]
pub struct Witness(Arc<Mutex<Vec<Effect>>>);

impl Witness {
    fn record(&self, process: &str, pipeline_id: &PipelineId, run_id: &RunId, started: bool) {
        let mut log = lock(&self.0);
        let seq = log.len() as u64;
        log.push(Effect {
            seq,
            process: process.to_owned(),
            pipeline_id: pipeline_id.clone(),
            run_id: *run_id,
            started,
        });
    }

    pub fn effects(&self) -> Vec<Effect> {
        lock(&self.0).clone()
    }
}

#[derive(Debug)]
struct Shared {
    runs: mpsc::UnboundedSender<FakeRun>,
    witness: Mutex<Option<(Witness, String)>>,
    default: Mutex<Behavior>,
    overrides: Mutex<HashMap<PipelineId, Behavior>>,
    quiescence: Mutex<HashMap<PipelineId, String>>,
    probes: AtomicUsize,
    counters: Counters,
}

#[derive(Debug, Clone)]
pub struct FakeRuntime {
    shared: Arc<Shared>,
}

#[derive(Debug)]
pub struct FakeRuns(mpsc::UnboundedReceiver<FakeRun>);

impl FakeRuns {
    pub async fn next(&mut self) -> FakeRun {
        self.0.recv().await.expect("fake runtime dropped")
    }

    pub fn try_next(&mut self) -> Option<FakeRun> {
        self.0.try_recv().ok()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FakeRuntime {
    pub fn new() -> (Self, FakeRuns) {
        let (tx, rx) = mpsc::unbounded_channel();
        let shared = Shared {
            runs: tx,
            witness: Mutex::new(None),
            default: Mutex::new(Behavior::default()),
            overrides: Mutex::new(HashMap::new()),
            quiescence: Mutex::new(HashMap::new()),
            probes: AtomicUsize::new(0),
            counters: Counters::default(),
        };
        (Self { shared: Arc::new(shared) }, FakeRuns(rx))
    }

    /// Records this runtime's effect boundaries under `process`.
    pub fn set_witness(&self, witness: Witness, process: &str) {
        *lock(&self.shared.witness) = Some((witness, process.to_owned()));
    }

    pub fn set_default(&self, behavior: Behavior) {
        *lock(&self.shared.default) = behavior;
    }

    pub fn set_behavior(&self, id: &PipelineId, behavior: Behavior) {
        lock(&self.shared.overrides).insert(id.clone(), behavior);
    }

    /// Makes `verify_quiescence` fail for this pipeline until cleared.
    pub fn set_outstanding(&self, id: &PipelineId, reason: Option<&str>) {
        let mut map = lock(&self.shared.quiescence);
        match reason {
            Some(r) => map.insert(id.clone(), r.to_owned()),
            None => map.remove(id),
        };
    }

    pub fn probes(&self) -> usize {
        self.shared.probes.load(Ordering::SeqCst)
    }

    pub fn active(&self) -> usize {
        self.shared.counters.active.load(Ordering::SeqCst)
    }

    pub fn max_active(&self) -> usize {
        self.shared.counters.max_active.load(Ordering::SeqCst)
    }

    pub fn started(&self) -> usize {
        self.shared.counters.started.load(Ordering::SeqCst)
    }

    pub fn max_active_for(&self, id: &PipelineId) -> usize {
        lock(&self.shared.counters.per_pipeline).get(id).map_or(0, |(_, max)| *max)
    }

    fn behavior_for(&self, id: &PipelineId) -> Behavior {
        lock(&self.shared.overrides).get(id).copied().unwrap_or_else(|| *lock(&self.shared.default))
    }
}

struct ActiveGuard {
    shared: Arc<Shared>,
    id: PipelineId,
    run_id: RunId,
}

impl ActiveGuard {
    fn enter(shared: Arc<Shared>, id: PipelineId, run_id: RunId) -> Self {
        if let Some((w, process)) = lock(&shared.witness).as_ref() {
            w.record(process, &id, &run_id, true);
        }
        let c = &shared.counters;
        c.started.fetch_add(1, Ordering::SeqCst);
        let now = c.active.fetch_add(1, Ordering::SeqCst) + 1;
        c.max_active.fetch_max(now, Ordering::SeqCst);
        {
            let mut per = lock(&c.per_pipeline);
            let entry = per.entry(id.clone()).or_default();
            entry.0 += 1;
            entry.1 = entry.1.max(entry.0);
        }
        Self { shared, id, run_id }
    }
}

// Also runs on abort, so counters reflect real task lifetimes.

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let c = &self.shared.counters;
        c.active.fetch_sub(1, Ordering::SeqCst);
        if let Some(entry) = lock(&c.per_pipeline).get_mut(&self.id) {
            entry.0 -= 1;
        }
        if let Some((w, process)) = lock(&self.shared.witness).as_ref() {
            w.record(process, &self.id, &self.run_id, false);
        }
    }
}

impl ReplicationRuntime for FakeRuntime {
    fn run(
        &self,
        spec: Arc<PipelineSpec>,
        ctx: RunContext,
    ) -> impl Future<Output = Result<(), ReplicationError>> + Send + 'static {
        let shared = Arc::clone(&self.shared);
        let behavior = self.behavior_for(&spec.id);
        async move {
            let _guard = ActiveGuard::enter(Arc::clone(&shared), spec.id.clone(), ctx.run_id);
            let (tx, mut commands) = mpsc::unbounded_channel();
            let run = FakeRun {
                pipeline_id: spec.id.clone(),
                run_id: ctx.run_id,
                shutdown: ctx.shutdown.clone(),
                commands: tx,
            };
            let _ = shared.runs.send(run);

            let mut ready = Some(ctx.ready);
            if behavior.auto_ready
                && let Some(signal) = ready.take()
            {
                signal.notify();
            }
            let mut on_shutdown = behavior.on_shutdown;
            loop {
                let honour = on_shutdown == OnShutdown::Cooperate;
                tokio::select! {
                    biased;
                    () = ctx.shutdown.cancelled(), if honour => return Ok(()),
                    command = commands.recv() => match command {
                        Some(Command::Ready) => {
                            if let Some(signal) = ready.take() {
                                signal.notify();
                            }
                        }
                        Some(Command::FailStartup(message)) => {
                            return Err(ReplicationError::new(Phase::Startup, ErrorKind::Source, message));
                        }
                        Some(Command::Fail(message)) => {
                            let phase = if ctx.shutdown.is_cancelled() { Phase::Shutdown } else { Phase::Execution };
                            return Err(ReplicationError::new(phase, ErrorKind::Engine, message));
                        }
                        Some(Command::Complete) => return Ok(()),
                        Some(Command::Panic) => panic!("injected fake execution panic"),
                        Some(Command::SetOnShutdown(next)) => on_shutdown = next,
                        Some(Command::Unresolved(reason)) => ctx.effects.unresolved(reason),
                        None => {
                            if honour {
                                ctx.shutdown.cancelled().await;
                                return Ok(());
                            }
                            std::future::pending::<()>().await;
                        }
                    },
                }
            }
        }
    }

    fn verify_quiescence(
        &self,
        spec: Arc<PipelineSpec>,
    ) -> impl Future<Output = Result<String, String>> + Send + 'static {
        let shared = Arc::clone(&self.shared);
        async move {
            shared.probes.fetch_add(1, Ordering::SeqCst);
            match lock(&shared.quiescence).get(&spec.id) {
                Some(reason) => Err(reason.clone()),
                None => Ok(QUIESCENT.to_owned()),
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct FakeRun {
    pub pipeline_id: PipelineId,
    pub run_id: RunId,
    shutdown: CancellationToken,
    commands: mpsc::UnboundedSender<Command>,
}

impl FakeRun {
    fn send(&self, command: Command) {
        let _ = self.commands.send(command);
    }

    pub fn ready(&self) {
        self.send(Command::Ready);
    }

    pub fn fail_startup(&self, message: &str) {
        self.send(Command::FailStartup(message.to_owned()));
    }

    pub fn fail(&self, message: &str) {
        self.send(Command::Fail(message.to_owned()));
    }

    pub fn complete(&self) {
        self.send(Command::Complete);
    }

    pub fn panic(&self) {
        self.send(Command::Panic);
    }

    pub fn set_on_shutdown(&self, on_shutdown: OnShutdown) {
        self.send(Command::SetOnShutdown(on_shutdown));
    }

    /// Marks this run's external effects unresolved when it ends.
    pub fn leave_unresolved(&self, reason: &str) {
        self.send(Command::Unresolved(reason.to_owned()));
    }

    pub fn shutdown_requested(&self) -> bool {
        self.shutdown.is_cancelled()
    }

    pub async fn wait_shutdown_requested(&self) {
        self.shutdown.cancelled().await;
    }
}
