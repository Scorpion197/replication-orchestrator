//! M6 end-to-end tests: three `ro-controller run` replicas behind
//! `ro-controller proxy`, real `ro-worker serve` processes, Supabase ETL into
//! ClickHouse. Crashes are real process kills at injected seams (RO_FAULT).
//!
//! Run: docker compose up -d --wait
//!      cargo test -p ro-controller --test e2e_m6 -- --ignored --test-threads=1

mod support;

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use ro_common::PipelineId;
use ro_store::{Catalog, CommandKind, CommandRecord, CommandState, DesiredState, PgStore};
use serde_json::{Value, json};
use support::{
    Client, Fixture, Pipe, RosterSpec, StoreProxy, WorkerProcess, config_toml, env, free_port,
    run_id, secret_env, wait_until, worker_toml,
};

const CONVERGE: Duration = Duration::from_secs(90);
const A: &str = "worker-a";
const B: &str = "worker-b";

/// One controller replica: its own config file, store path and listener.
struct Replica {
    name: String,
    listen: SocketAddr,
    config: PathBuf,
    store: StoreProxy,
    child: Option<tokio::process::Child>,
    stderr: PathBuf,
    client: Client,
}

impl Replica {
    async fn new(fx: &Fixture, name: &str, roster: &[RosterSpec]) -> Self {
        let listen = free_port();
        let store = StoreProxy::start(SocketAddr::from(([127, 0, 0, 1], env().orch_port))).await;
        let text = config_toml(&fx.orch.name, listen, store.port, roster, fx.budgets).replacen(
            "[controller]\n",
            "[controller]\nclaim_ttl_ms = 5000\nheartbeat_interval_ms = 500\noutbox_interval_ms = 1000\n",
            1,
        );
        let config = fx.path(name);
        std::fs::write(&config, text).unwrap();
        Self {
            name: name.to_owned(),
            listen,
            config,
            store,
            child: None,
            stderr: PathBuf::new(),
            client: Client::new(format!("http://{listen}")),
        }
    }

    /// Starts the process; `fault` is an `RO_FAULT` value.
    async fn spawn(&mut self, fault: Option<&str>, wait_ready: bool) {
        static RUN: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = RUN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.stderr = self.config.with_extension(format!("run{n}.err"));
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_ro-controller"));
        command
            .args(["run", "--config"])
            .arg(&self.config)
            .args(["--replica-id", &self.name])
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&self.stderr).unwrap())
            .kill_on_drop(true);
        if let Some(fault) = fault {
            command.env("RO_FAULT", fault);
        }
        for (name, value) in secret_env(true) {
            command.env(name, value);
        }
        self.child = Some(command.spawn().expect("cannot spawn ro-controller"));
        if wait_ready {
            assert!(
                self.client.wait_ready(Duration::from_secs(30)).await,
                "{} not ready\n{}",
                self.name,
                self.log()
            );
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    async fn incarnation(&self) -> String {
        self.client.get("/readyz").await.1["incarnation"].as_str().unwrap().to_owned()
    }

    fn signal(&self, name: &str) {
        let pid = self.child.as_ref().and_then(|c| c.id()).expect("not running");
        let ok = std::process::Command::new("kill")
            .arg(format!("-{name}"))
            .arg(pid.to_string())
            .status()
            .unwrap()
            .success();
        assert!(ok);
    }

    async fn wait_exit(&mut self, deadline: Duration) -> ExitStatus {
        let child = self.child.as_mut().expect("not running");
        let status = tokio::time::timeout(deadline, child.wait())
            .await
            .unwrap_or_else(|_| panic!("{} did not exit\n{}", self.name, self.log()))
            .unwrap();
        self.child = None;
        status
    }

    async fn kill(&mut self) {
        self.signal("KILL");
        assert!(!self.wait_exit(Duration::from_secs(10)).await.success());
    }

    async fn stop(&mut self) {
        self.signal("TERM");
        let status = self.wait_exit(Duration::from_secs(30)).await;
        assert!(status.success(), "{}", self.log());
    }
}

struct Ha {
    replicas: Vec<Replica>,
    workers: BTreeMap<String, WorkerProcess>,
    proxy: tokio::process::Child,
    /// Through the proxy: any ready replica.
    api: Client,
    store: PgStore,
}

impl Ha {
    /// Two workers and three replicas, the first started with `fault`.
    async fn start(fx: &Fixture, fault: Option<&str>, started: usize) -> Self {
        let mut roster = Vec::new();
        let mut workers = BTreeMap::new();
        for id in [A, B] {
            let listen = free_port();
            let path = fx.path(id);
            std::fs::write(&path, worker_toml(id, listen, 4, false)).unwrap();
            workers.insert(id.to_owned(), WorkerProcess::spawn(&path, id, listen, true).await);
            roster.push((id.to_owned(), format!("http://{listen}"), 4));
        }
        let mut replicas = Vec::new();
        for (i, name) in ["ctl-0", "ctl-1", "ctl-2"].into_iter().enumerate() {
            let mut r = Replica::new(fx, name, &roster).await;
            if i < started {
                r.spawn(if i == 0 { fault } else { None }, true).await;
            }
            replicas.push(r);
        }
        let listen = free_port();
        let backends: Vec<String> = replicas.iter().map(|r| r.listen.to_string()).collect();
        let proxy = tokio::process::Command::new(env!("CARGO_BIN_EXE_ro-controller"))
            .args(["proxy", "--listen", &listen.to_string(), "--backends", &backends.join(",")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let api = Client::new(format!("http://{listen}"));
        let store = fx.orch.store(env().orch_port).await;
        let ha = Self { replicas, workers, proxy, api, store };
        if started > 0 {
            assert!(ha.api.wait_ready(Duration::from_secs(20)).await, "proxy has no backend");
        }
        ha
    }

    fn r(&mut self, i: usize) -> &mut Replica {
        &mut self.replicas[i]
    }

    async fn commands(&self, pipe: &Pipe) -> Vec<CommandRecord> {
        let id = PipelineId::new(&pipe.id).unwrap();
        self.store.commands(Some(&id), false, 100).await.unwrap()
    }

    async fn start_command(&self, pipe: &Pipe) -> CommandRecord {
        let commands = self.commands(pipe).await;
        let mut starts: Vec<CommandRecord> = commands
            .into_iter()
            .filter(|c| c.kind == CommandKind::Apply && c.intent == Some(DesiredState::Running))
            .collect();
        starts.sort_by_key(|c| c.generation);
        starts.pop().expect("a start command")
    }

    async fn shutdown(mut self) {
        for r in &mut self.replicas {
            if r.child.is_some() {
                r.stop().await;
            }
        }
        let _ = self.proxy.kill().await;
        for w in self.workers.values_mut() {
            w.signal("TERM");
            assert!(w.wait_exit(Duration::from_secs(60)).await.success());
        }
        self.store.close().await;
    }
}

async fn running(c: &Client, pipe: &Pipe) -> Value {
    c.wait_for(pipe, CONVERGE, "running", |v| {
        v["observed_state"] == "running" && v["condition"] == "converged"
    })
    .await
}

async fn reachable(c: &Client) {
    for w in [A, B] {
        c.wait_worker(w, CONVERGE, |v| v["status"] == "reachable").await;
    }
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e01_e02_replicas_share_state_and_deliver_one_run() {
    let fx = Fixture::new(2, 40).await;
    let ha = Ha::start(&fx, None, 3).await;
    let [r0, r1, r2] = [0, 1, 2].map(|i| ha.replicas[i].client.clone());
    reachable(&ha.api).await;
    // Created through one replica, started through another.
    r0.define(&fx.pipes[0], "etl-state-it", A).await;
    r1.define(&fx.pipes[1], "etl-state-it", B).await;
    assert_eq!(r1.start(&fx.pipes[0]).await.0, 202);
    assert_eq!(r2.start(&fx.pipes[1]).await.0, 202);
    let first = running(&r2, &fx.pipes[0]).await;
    running(&r0, &fx.pipes[1]).await;
    for i in 0..2 {
        fx.wait_initial_sync_done(i, CONVERGE).await;
        fx.insert(i, 100, 120, "e01").await;
        fx.wait_converged(i, CONVERGE).await;
    }
    // Every replica reports the same committed state and the same run.
    for c in [&r0, &r1, &r2] {
        let view = c.wait_running(&fx.pipes[0]).await;
        assert_eq!(
            (view["generation"].clone(), run_id(&view)),
            (first["generation"].clone(), run_id(&first))
        );
    }
    let command = ha.start_command(&fx.pipes[0]).await;
    assert!(command.may_have_escaped && command.attempt >= 1);
    let (_, controllers) = r0.get("/v1/controllers").await;
    assert_eq!(controllers["controllers"].as_array().unwrap().len(), 3, "{controllers}");
    ha.shutdown().await;
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e03_replica_killed_after_commit_and_claim_is_recovered_by_another() {
    let fx = Fixture::new(1, 20).await;
    // ctl-0 claims and then hangs before sending, until it is killed.
    let mut ha = Ha::start(&fx, Some("before_send=pause:120000"), 1).await;
    let r0 = ha.replicas[0].client.clone();
    reachable(&r0).await;
    let pipe = &fx.pipes[0];
    r0.define(pipe, "etl-state-it", A).await;
    assert_eq!(r0.start(pipe).await.0, 202);
    let incarnation = ha.r(0).incarnation().await;
    let claimed = wait_until(Duration::from_secs(20), || async {
        ha.commands(pipe).await.iter().any(|c| {
            c.state == CommandState::Claimed && c.claimed_by.as_deref() == Some(&incarnation)
        })
    })
    .await;
    assert!(claimed, "ctl-0 never claimed the start");
    ha.r(0).kill().await;
    ha.r(1).spawn(None, true).await;
    ha.r(2).spawn(None, true).await;
    let view = running(&ha.api, pipe).await;
    let start = ha.start_command(pipe).await;
    assert_eq!(start.attempt, 2, "ctl-0's claim expired and another replica reclaimed it");
    assert_ne!(start.claimed_by.as_deref(), Some(incarnation.as_str()));
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.wait_converged(0, CONVERGE).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(run_id(&ha.api.pipeline(pipe).await), run_id(&view), "one run");
    ha.shutdown().await;
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e04_crash_at_the_claim_seam_sends_nothing_and_is_recovered() {
    let fx = Fixture::new(1, 20).await;
    let mut ha = Ha::start(&fx, Some("after_claim=abort"), 1).await;
    let r0 = ha.replicas[0].client.clone();
    reachable(&r0).await;
    let pipe = &fx.pipes[0];
    r0.define(pipe, "etl-state-it", A).await;
    let incarnation = ha.r(0).incarnation().await;
    assert_eq!(r0.start(pipe).await.0, 202);
    let status = ha.r(0).wait_exit(Duration::from_secs(20)).await;
    assert!(!status.success(), "ctl-0 aborted at the seam");
    let start = ha.start_command(pipe).await;
    assert_eq!(
        (start.state, start.attempt, start.claimed_by.as_deref()),
        (CommandState::Claimed, 1, Some(incarnation.as_str()))
    );
    assert!(start.may_have_escaped, "escape is assumed from the claim on");
    ha.r(1).spawn(None, true).await;
    running(&ha.r(1).client.clone(), pipe).await;
    let start = ha.start_command(pipe).await;
    assert_eq!(start.attempt, 2);
    let events = ha.store.command_events(&start.command_id).await.unwrap();
    let kinds: Vec<&str> = events.iter().map(|e| e.event.as_str()).collect();
    assert_eq!(kinds, ["claimed", "claimed", "result"], "{events:?}");
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.wait_converged(0, CONVERGE).await;
    ha.shutdown().await;
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e05_crash_after_the_worker_received_the_command_yields_one_run() {
    let fx = Fixture::new(1, 20).await;
    let mut ha = Ha::start(&fx, Some("after_send=abort"), 1).await;
    let r0 = ha.replicas[0].client.clone();
    reachable(&r0).await;
    let pipe = &fx.pipes[0];
    r0.define(pipe, "etl-state-it", A).await;
    assert_eq!(r0.start(pipe).await.0, 202);
    assert!(!ha.r(0).wait_exit(Duration::from_secs(20)).await.success());
    let start = ha.start_command(pipe).await;
    assert_eq!((start.attempt, start.last_outcome.as_deref()), (1, None), "outcome never stored");
    ha.r(1).spawn(None, true).await;
    let r1 = ha.r(1).client.clone();
    let view = running(&r1, pipe).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.insert(0, 100, 110, "e05").await;
    fx.wait_converged(0, CONVERGE).await;
    assert_eq!(run_id(&r1.pipeline(pipe).await), run_id(&view), "the admitted run is kept");
    let start = ha.start_command(pipe).await;
    assert!(start.attempt <= 2, "at most one replay of the same command: {start:?}");
    ha.shutdown().await;
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e07_e12_store_isolation_refuses_mutations_and_replication_continues() {
    let fx = Fixture::new(2, 20).await;
    let mut ha = Ha::start(&fx, None, 3).await;
    reachable(&ha.api).await;
    let (p0, p1) = (&fx.pipes[0], &fx.pipes[1]);
    ha.api.define(p0, "etl-state-it", A).await;
    ha.api.define(p1, "etl-state-it", B).await;
    assert_eq!(ha.api.start(p0).await.0, 202);
    let before = running(&ha.api, p0).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;

    // E07: ctl-0 loses the store; the others keep serving and acting.
    ha.r(0).store.disable();
    let r0 = ha.r(0).client.clone();
    assert!(
        wait_until(Duration::from_secs(10), || async { r0.get("/readyz").await.0 == 503 }).await
    );
    assert_eq!(r0.start(p1).await.0, 503, "no acknowledgment without the store");
    tokio::time::sleep(Duration::from_secs(2)).await; // the proxy drops ctl-0
    assert_eq!(ha.api.start(p1).await.0, 202);
    running(&ha.api, p1).await;
    ha.r(0).store.enable();
    assert!(r0.wait_ready(Duration::from_secs(20)).await);

    // E12: the shared store is down for every replica.
    for r in &ha.replicas {
        r.store.disable();
    }
    for r in &ha.replicas {
        assert!(
            wait_until(Duration::from_secs(10), || async {
                r.client.get("/readyz").await.0 == 503
            })
            .await
        );
        assert_eq!(r.client.stop(p0).await.0, 503);
    }
    fx.insert(0, 200, 230, "e12").await;
    fx.wait_converged(0, CONVERGE).await;
    for r in &ha.replicas {
        r.store.enable();
    }
    assert!(ha.api.wait_ready(Duration::from_secs(20)).await);
    let view = running(&ha.api, p0).await;
    assert_eq!(run_id(&view), run_id(&before), "replication never stopped");
    assert_eq!(view["desired_state"], "running", "no unacknowledged stop committed");
    ha.shutdown().await;
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e09_replicas_crash_during_retirement_and_after_cutover() {
    let fx = Fixture::new(1, 40).await;
    let mut ha = Ha::start(&fx, None, 3).await;
    reachable(&ha.api).await;
    let pipe = &fx.pipes[0];
    ha.api.define(pipe, "etl-state-it", A).await;
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let before = running(&ha.api, pipe).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    fx.wait_converged(0, CONVERGE).await;
    let a = &before["assignment"];
    let body = json!({
        "mode": "planned",
        "target_worker_id": B,
        "expected_assignment_id": a["assignment_id"],
        "expected_assignment_generation": a["assignment_generation"],
        "request_id": "e09",
        "reason": "e09 move under controller crashes",
    });
    let (status, h) = ha.api.post(&format!("/v1/pipelines/{}/handover", pipe.id), Some(body)).await;
    assert_eq!(status, 202, "{h}");
    let id = h["handover_id"].as_str().unwrap().to_owned();
    let phase = |ha: &Ha| {
        let api = ha.api.clone();
        let id = id.clone();
        async move {
            api.get(&format!("/v1/handovers/{id}")).await.1["phase"]
                .as_str()
                .unwrap_or("")
                .to_owned()
        }
    };
    let mut seen = Vec::new();
    let mut killed = 0;
    let deadline = tokio::time::Instant::now() + CONVERGE;
    loop {
        let p = phase(&ha).await;
        if seen.last() != Some(&p) {
            seen.push(p.clone());
        }
        let window = match killed {
            0 => matches!(p.as_str(), "retiring_origin" | "origin_safe" | "cutover_committed"),
            1 => matches!(p.as_str(), "cutover_committed" | "completed"),
            _ => false,
        };
        if window {
            eprintln!("e09: killing ctl-{killed} in phase {p}");
            ha.r(killed).kill().await;
            killed += 1;
            tokio::time::sleep(Duration::from_secs(1)).await; // the proxy notices
        }
        if p == "completed" && killed == 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "phases seen: {seen:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("e09: phases {seen:?}");
    let view = running(&ha.api, pipe).await;
    assert_eq!(view["assignment"]["worker_id"], B);
    assert_eq!(view["assignment"]["assignment_generation"], 2);
    fx.insert(0, 500, 520, "e09").await;
    fx.wait_converged(0, CONVERGE).await;
    let history = ha.api.get(&format!("/v1/pipelines/{}/assignments", pipe.id)).await.1;
    assert_eq!(history["history"].as_array().unwrap().len(), 1, "one cutover");
    let origin = ha.api.get(&format!("/v1/workers/{A}")).await.1;
    assert!(
        !origin.to_string().contains(&format!("\"{}\"", run_id(&before))),
        "the origin run did not come back: {origin}"
    );
    ha.shutdown().await;
    fx.cleanup().await;
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e11_all_replicas_stop_replication_continues_one_restart_recovers() {
    let fx = Fixture::new(1, 20).await;
    let mut ha = Ha::start(&fx, None, 3).await;
    reachable(&ha.api).await;
    let pipe = &fx.pipes[0];
    ha.api.define(pipe, "etl-state-it", A).await;
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let before = running(&ha.api, pipe).await;
    fx.wait_initial_sync_done(0, CONVERGE).await;
    for i in 0..3 {
        ha.r(i).stop().await;
    }
    fx.insert(0, 300, 340, "e11").await;
    fx.wait_converged(0, CONVERGE).await;
    ha.r(2).spawn(None, true).await;
    let r2 = ha.r(2).client.clone();
    let view = running(&r2, pipe).await;
    assert_eq!(run_id(&view), run_id(&before), "the run survived every controller stopping");
    assert_eq!(r2.stop(pipe).await.0, 202);
    r2.wait_for(pipe, CONVERGE, "stopped", |v| {
        v["observed_state"] == "stopped" && v["condition"] == "converged"
    })
    .await;
    ha.shutdown().await;
    fx.cleanup().await;
}

/// POST with retries on transport errors, always with the same key.
async fn keyed_post(base: &str, path: &str, key: &str) -> (u16, bool) {
    let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    for _ in 0..20 {
        let sent = http.post(format!("{base}{path}")).header("Idempotency-Key", key).send().await;
        match sent {
            Ok(r) if r.status().as_u16() != 503 => {
                return (r.status().as_u16(), r.headers().contains_key("idempotent-replayed"));
            }
            _ => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    panic!("{path} never answered");
}

#[tokio::test]
#[ignore = "requires docker compose stack"]
async fn e14_graceful_shutdown_of_one_replica_under_load() {
    let fx = Fixture::new(1, 20).await;
    let mut ha = Ha::start(&fx, None, 3).await;
    reachable(&ha.api).await;
    let pipe = &fx.pipes[0];
    ha.api.define(pipe, "etl-state-it", A).await;
    assert_eq!(ha.api.start(pipe).await.0, 202);
    let before = running(&ha.api, pipe).await;
    let incarnation = ha.r(0).incarnation().await;
    let base = ha.api.base.clone();
    let path = format!("/v1/pipelines/{}/start", pipe.id);
    let load = tokio::spawn(async move {
        let mut results = Vec::new();
        for i in 0..40 {
            results.push(keyed_post(&base, &path, &format!("e14-{i}")).await);
            // The same key again: always the stored answer.
            results.push(keyed_post(&base, &path, &format!("e14-{i}")).await);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        results
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    ha.r(0).stop().await;
    let results = load.await.unwrap();
    for pair in results.chunks(2) {
        assert_eq!(pair[0].0, 200, "start is a no-op while running: {pair:?}");
        assert_eq!(pair[1], (200, true), "{pair:?}");
    }
    let view = ha.api.pipeline(pipe).await;
    assert_eq!(view["generation"], before["generation"], "no duplicate intent");
    assert_eq!(run_id(&view), run_id(&before), "no interruption from a departing replica");
    let (_, controllers) = ha.api.get("/v1/controllers").await;
    let departed = controllers["controllers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["incarnation"] == incarnation.as_str())
        .cloned()
        .unwrap();
    assert!(!departed["stopped_at"].is_null(), "{departed}");
    ha.shutdown().await;
    fx.cleanup().await;
}

/// Median and maximum of `samples`, in milliseconds.
fn summary(samples: &mut [u128]) -> String {
    samples.sort_unstable();
    format!(
        "n={} median={}ms max={}ms",
        samples.len(),
        samples[samples.len() / 2],
        samples[samples.len() - 1]
    )
}

/// Kills the replica that accepted a start, then measures: the gap until the
/// proxy accepts a new mutation, the time until the committed start runs, and
/// the arrival of source markers of a healthy pipeline in the destination.
#[tokio::test]
#[ignore = "requires docker compose stack; measurement, prints results"]
async fn m01_measure_controller_failover() {
    const SAMPLES: usize = 5;
    let fx = Fixture::new(SAMPLES + 1, 10).await;
    let mut ha = Ha::start(&fx, None, 3).await;
    reachable(&ha.api).await;
    let healthy = &fx.pipes[0];
    ha.api.define(healthy, "etl-state-it", A).await;
    assert_eq!(ha.api.start(healthy).await.0, 202);
    let healthy_run = run_id(&running(&ha.api, healthy).await);
    fx.wait_initial_sync_done(0, CONVERGE).await;
    for (i, pipe) in fx.pipes.iter().enumerate().skip(1) {
        ha.api.define(pipe, "etl-state-it", if i % 2 == 0 { A } else { B }).await;
    }
    let (mut api_gap, mut converge, mut marker) = (Vec::new(), Vec::new(), Vec::new());
    for sample in 1..=SAMPLES {
        let pipe = &fx.pipes[sample];
        let victim = sample % 3;
        let accepting = ha.r(victim).client.clone();
        let tag = format!("m01-{sample}");
        let from = 1_000 * sample as i64;
        fx.insert(0, from, from + 9, &tag).await;
        let inserted = tokio::time::Instant::now();
        assert_eq!(accepting.start(pipe).await.0, 202);
        let killed = tokio::time::Instant::now();
        ha.r(victim).kill().await;
        let http = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
        let url = format!("{}/v1/pipelines/{}/start", ha.api.base, healthy.id);
        let status = loop {
            let sent = http
                .post(&url)
                .header("Idempotency-Key", format!("m01-probe-{sample}"))
                .send()
                .await;
            match sent.map(|r| r.status().as_u16()) {
                Ok(code) if code != 503 => break code,
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        };
        assert!(status < 300, "probe mutation answered {status}");
        api_gap.push(killed.elapsed().as_millis());
        running(&ha.api, pipe).await;
        converge.push(killed.elapsed().as_millis());
        let arrived = wait_until(CONVERGE, || async {
            fx.dest_rows(0)
                .await
                .is_ok_and(|rows| rows.iter().filter(|r| r.contains(&tag)).count() == 10)
        })
        .await;
        assert!(arrived, "markers {tag} never arrived");
        marker.push(inserted.elapsed().as_millis());
        ha.r(victim).spawn(None, true).await;
    }
    assert_eq!(run_id(&ha.api.pipeline(healthy).await), healthy_run, "healthy run never restarted");
    eprintln!("m01 api gap after kill (proxy, next keyed mutation): {}", summary(&mut api_gap));
    eprintln!("m01 kill to committed start running: {}", summary(&mut converge));
    eprintln!("m01 healthy pipeline marker arrival: {}", summary(&mut marker));
    ha.shutdown().await;
    fx.cleanup().await;
}
