//! Several `ro-controller run` replicas behind `ro-controller proxy`, real
//! `ro-worker serve` processes (M6 harness, shared by the M7 suites).

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use ro_common::PipelineId;
use ro_store::{Catalog, CommandKind, CommandRecord, DesiredState, PgStore};
use serde_json::Value;

use super::{
    Client, Fixture, Pipe, RosterSpec, StoreProxy, WorkerProcess, config_toml, env, free_port,
    secret_env, worker_toml,
};

pub const CONVERGE: Duration = Duration::from_secs(90);
pub const A: &str = "worker-a";
pub const B: &str = "worker-b";
pub const C: &str = "worker-c";

/// Topology and process environment of an `Ha` cluster.
#[derive(Debug, Clone)]
pub struct HaOptions {
    /// `(id, max executions)`.
    pub workers: Vec<(&'static str, usize)>,
    pub replicas: usize,
    /// Replicas started at once.
    pub started: usize,
    /// `RO_FAULT` of the first replica.
    pub fault: Option<String>,
    /// Extra environment of every process (for example `RO_METRICS=off`).
    pub env: Vec<(String, String)>,
    /// Serve `/metrics` on every worker and replica.
    pub metrics: bool,
}

impl Default for HaOptions {
    fn default() -> Self {
        Self {
            workers: vec![(A, 4), (B, 4)],
            replicas: 3,
            started: 3,
            fault: None,
            env: Vec::new(),
            metrics: false,
        }
    }
}

/// One controller replica: its own config file, store path and listener.
pub struct Replica {
    pub name: String,
    pub listen: SocketAddr,
    pub config: PathBuf,
    pub store: StoreProxy,
    pub child: Option<tokio::process::Child>,
    pub stderr: PathBuf,
    pub client: Client,
    pub env: Vec<(String, String)>,
}

impl Replica {
    pub async fn new(fx: &Fixture, name: &str, roster: &[RosterSpec]) -> Self {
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
            env: Vec::new(),
        }
    }

    /// Starts the process; `fault` is an `RO_FAULT` value.
    pub async fn spawn(&mut self, fault: Option<&str>, wait_ready: bool) {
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
        command.envs(self.env.iter().cloned());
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

    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().and_then(tokio::process::Child::id)
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    pub async fn incarnation(&self) -> String {
        self.client.get("/readyz").await.1["incarnation"].as_str().unwrap().to_owned()
    }

    pub fn signal(&self, name: &str) {
        let pid = self.child.as_ref().and_then(|c| c.id()).expect("not running");
        let ok = std::process::Command::new("kill")
            .arg(format!("-{name}"))
            .arg(pid.to_string())
            .status()
            .unwrap()
            .success();
        assert!(ok);
    }

    pub async fn wait_exit(&mut self, deadline: Duration) -> ExitStatus {
        let child = self.child.as_mut().expect("not running");
        let status = tokio::time::timeout(deadline, child.wait())
            .await
            .unwrap_or_else(|_| panic!("{} did not exit\n{}", self.name, self.log()))
            .unwrap();
        self.child = None;
        status
    }

    pub async fn kill(&mut self) {
        self.signal("KILL");
        assert!(!self.wait_exit(Duration::from_secs(10)).await.success());
    }

    pub async fn stop(&mut self) {
        self.signal("TERM");
        let status = self.wait_exit(Duration::from_secs(30)).await;
        assert!(status.success(), "{}", self.log());
    }
}

pub struct Ha {
    pub replicas: Vec<Replica>,
    pub workers: BTreeMap<String, WorkerProcess>,
    pub proxy: tokio::process::Child,
    /// Through the proxy: any ready replica.
    pub api: Client,
    pub store: PgStore,
    /// `/metrics` addresses, when enabled: workers first, then replicas.
    pub metrics: Vec<SocketAddr>,
}

impl Ha {
    /// Two workers and three replicas, the first started with `fault`.
    pub async fn start(fx: &Fixture, fault: Option<&str>, started: usize) -> Self {
        let options =
            HaOptions { fault: fault.map(str::to_owned), started, ..HaOptions::default() };
        Self::with(fx, &options).await
    }

    pub async fn with(fx: &Fixture, o: &HaOptions) -> Self {
        let mut roster = Vec::new();
        let mut workers = BTreeMap::new();
        let mut metrics = Vec::new();
        for (id, max) in &o.workers {
            let listen = free_port();
            let path = fx.path(id);
            let mut text = worker_toml(id, listen, *max, fx.pipes.iter().any(|p| p.west));
            if o.metrics {
                let m = free_port();
                metrics.push(m);
                text =
                    text.replacen("[agent]\n", &format!("[agent]\nmetrics_listen = \"{m}\"\n"), 1);
            }
            std::fs::write(&path, text).unwrap();
            let w = WorkerProcess::spawn_with(&path, id, listen, true, &o.env).await;
            workers.insert((*id).to_owned(), w);
            roster.push(((*id).to_owned(), format!("http://{listen}"), *max));
        }
        let mut replicas = Vec::new();
        for i in 0..o.replicas {
            let mut r = Replica::new(fx, &format!("ctl-{i}"), &roster).await;
            r.env = o.env.clone();
            if o.metrics {
                let m = free_port();
                metrics.push(m);
                let text = std::fs::read_to_string(&r.config).unwrap().replacen(
                    "[controller]\n",
                    &format!("[controller]\nmetrics_listen = \"{m}\"\n"),
                    1,
                );
                std::fs::write(&r.config, text).unwrap();
            }
            if i < o.started {
                r.spawn(if i == 0 { o.fault.as_deref() } else { None }, true).await;
            }
            replicas.push(r);
        }
        let listen = free_port();
        let backends: Vec<String> = replicas.iter().map(|r| r.listen.to_string()).collect();
        let proxy = spawn_proxy(listen, &backends);
        let api = Client::new(format!("http://{listen}"));
        let store = fx.orch.store(env().orch_port).await;
        let ha = Self { replicas, workers, proxy, api, store, metrics };
        if o.started > 0 {
            assert!(ha.api.wait_ready(Duration::from_secs(20)).await, "proxy has no backend");
        }
        ha
    }

    /// A new process for worker `id` on its old config and address: a new
    /// incarnation. Returns it.
    pub async fn respawn_worker(&mut self, fx: &Fixture, id: &str) -> String {
        let listen = self.workers[id].listen;
        let w = WorkerProcess::spawn(&fx.path(id), id, listen, true).await;
        let incarnation = w.incarnation.clone();
        self.workers.insert(id.to_owned(), w);
        incarnation
    }

    /// Restarts the management proxy on the same address.
    pub fn restart_proxy(&mut self) {
        let listen: SocketAddr = self.api.base.trim_start_matches("http://").parse().unwrap();
        let backends: Vec<String> = self.replicas.iter().map(|r| r.listen.to_string()).collect();
        self.proxy = spawn_proxy(listen, &backends);
    }

    pub fn r(&mut self, i: usize) -> &mut Replica {
        &mut self.replicas[i]
    }

    pub async fn commands(&self, pipe: &Pipe) -> Vec<CommandRecord> {
        let id = PipelineId::new(&pipe.id).unwrap();
        self.store.commands(Some(&id), false, 100).await.unwrap()
    }

    pub async fn start_command(&self, pipe: &Pipe) -> CommandRecord {
        let commands = self.commands(pipe).await;
        let mut starts: Vec<CommandRecord> = commands
            .into_iter()
            .filter(|c| c.kind == CommandKind::Apply && c.intent == Some(DesiredState::Running))
            .collect();
        starts.sort_by_key(|c| c.generation);
        starts.pop().expect("a start command")
    }

    pub async fn shutdown(mut self) {
        for r in &mut self.replicas {
            if r.child.is_some() {
                r.stop().await;
            }
        }
        let _ = self.proxy.kill().await;
        let _ = self.proxy.wait().await;
        for w in self.workers.values_mut() {
            w.signal("TERM");
            assert!(w.wait_exit(Duration::from_secs(60)).await.success());
        }
        self.store.close().await;
    }
}

pub async fn running(c: &Client, pipe: &Pipe) -> Value {
    c.wait_for(pipe, CONVERGE, "running", |v| {
        v["observed_state"] == "running" && v["condition"] == "converged"
    })
    .await
}

pub async fn reachable(c: &Client) {
    for w in [A, B] {
        c.wait_worker(w, CONVERGE, |v| v["status"] == "reachable").await;
    }
}

/// Every worker of `ha` is reachable through `c`.
pub async fn all_reachable(c: &Client, ha: &Ha) {
    for w in ha.workers.keys() {
        c.wait_worker(w, CONVERGE, |v| v["status"] == "reachable").await;
    }
}

fn spawn_proxy(listen: SocketAddr, backends: &[String]) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_ro-controller"))
        .args(["proxy", "--listen", &listen.to_string(), "--backends", &backends.join(",")])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}
