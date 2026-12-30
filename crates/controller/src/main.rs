use std::{
    collections::BTreeSet, net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc,
    time::Duration,
};

use ro_common::{EnvSecrets, SecretRef, SecretResolver};
use ro_controller::{
    AppConfig, ControlPlane, Controller, Fleet, PlaneOptions, Profiles, scheduling::PlacementConfig,
};
use ro_protocol::GrpcWorker;
use ro_replication::etl_runtime::prepare_source;
use ro_store::{ConfigOutcome, PgStore, StoreError};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

const USAGE: &str = "\
usage:
  ro-controller run --config <file> [--replica-id <id>] [--listen <addr>] [--metrics-listen <addr>] [--adopt-config]
  ro-controller migrate --config <file>
  ro-controller validate --config <file>
  ro-controller prepare-source --config <file> --admin-user <role> --admin-password-env <VAR>
  ro-controller proxy --listen <addr> --backends <addr,addr,...>
  ro-controller collect --config <file>      read-only diagnostic collector ([collector])";

#[derive(Debug, Default)]
struct Args {
    command: String,
    config: Option<PathBuf>,
    admin_user: Option<String>,
    admin_password_env: Option<String>,
    replica_id: Option<String>,
    listen: Option<SocketAddr>,
    metrics_listen: Option<SocketAddr>,
    adopt_config: bool,
    backends: Vec<SocketAddr>,
}

fn parse_args() -> Result<Args, String> {
    let mut raw = std::env::args().skip(1);
    let mut args = Args { command: raw.next().ok_or("missing command")?, ..Args::default() };
    while let Some(flag) = raw.next() {
        let mut value = || raw.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--config" => args.config = Some(PathBuf::from(value()?)),
            "--admin-user" => args.admin_user = Some(value()?),
            "--admin-password-env" => args.admin_password_env = Some(value()?),
            "--replica-id" => args.replica_id = Some(value()?),
            "--listen" => {
                args.listen = Some(value()?.parse().map_err(|e| format!("--listen: {e}"))?);
            }
            "--metrics-listen" => {
                args.metrics_listen =
                    Some(value()?.parse().map_err(|e| format!("--metrics-listen: {e}"))?);
            }
            "--adopt-config" => args.adopt_config = true,
            "--backends" => {
                args.backends = value()?
                    .split(',')
                    .map(|b| b.trim().parse().map_err(|e| format!("--backends {b:?}: {e}")))
                    .collect::<Result<_, _>>()?;
            }
            "-h" | "--help" => return Err(String::new()),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(args)
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(args) => args,
        Err(message) => {
            if !message.is_empty() {
                eprintln!("error: {message}");
            }
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    init_logging();
    if args.command == "run" || args.command == "collect" {
        ro_telemetry::install();
    }
    if args.command == "proxy" {
        return run_proxy(&args);
    }
    let Some(path) = args.config.clone() else {
        eprintln!("error: --config is required\n{USAGE}");
        return ExitCode::from(2);
    };
    let config = match AppConfig::load(&path) {
        Ok(mut config) => {
            if let Some(id) = &args.replica_id {
                config.controller.replica_id = Some(id.clone());
            }
            if let Some(listen) = args.listen {
                config.controller.listen = listen;
            }
            if let Some(listen) = args.metrics_listen {
                config.controller.metrics_listen = Some(listen);
            }
            if let Err(err) = config.validate() {
                eprintln!("{err}");
                return ExitCode::from(2);
            }
            config
        }
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(2);
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("error: cannot start Tokio runtime: {err}");
            return ExitCode::from(2);
        }
    };
    match args.command.as_str() {
        "validate" => {
            println!("configuration valid");
            report_missing_secrets(&config)
        }
        "prepare-source" => runtime.block_on(run_prepare_source(&args, &config)),
        "migrate" => runtime.block_on(async {
            match connect_store(&config).await {
                Ok(store) => {
                    println!("orchestration store migrated ({})", config.store.describe());
                    store.close().await;
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("error: {err}");
                    ExitCode::from(2)
                }
            }
        }),
        "run" => runtime.block_on(run(config, args.adopt_config)),
        "collect" => runtime.block_on(run_collector(config)),
        other => {
            eprintln!("error: unknown command {other:?}\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

async fn run_collector(config: AppConfig) -> ExitCode {
    let issues = ro_controller::collector::validate(&config);
    if !issues.is_empty() {
        for issue in issues {
            eprintln!("error: {issue}");
        }
        return ExitCode::from(2);
    }
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        let signal = termination_signal().await;
        info!(signal, "collector stopping");
        stop.cancel();
    });
    match ro_controller::collector::run(&config, &EnvSecrets, cancel).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(2)
        }
    }
}

fn report_missing_secrets(config: &AppConfig) -> ExitCode {
    let missing: BTreeSet<String> = config
        .secret_refs()
        .into_iter()
        .filter_map(|(path, r)| EnvSecrets.resolve(r).err().map(|e| format!("{path}: {e}")))
        .collect();
    for line in &missing {
        eprintln!("error: {line}");
    }
    if missing.is_empty() { ExitCode::SUCCESS } else { ExitCode::from(2) }
}

async fn run_prepare_source(args: &Args, config: &AppConfig) -> ExitCode {
    let (Some(admin_user), Some(password_env)) = (&args.admin_user, &args.admin_password_env)
    else {
        eprintln!("error: prepare-source needs --admin-user and --admin-password-env\n{USAGE}");
        return ExitCode::from(2);
    };
    let password = match EnvSecrets.resolve(&SecretRef::env(password_env.clone())) {
        Ok(secret) => secret,
        Err(err) => {
            eprintln!("error: admin password: {err}");
            return ExitCode::from(2);
        }
    };
    for (name, source) in &config.profiles.source {
        let mut admin = source.clone();
        admin.user = admin_user.clone();
        if let Err(err) = prepare_source(&admin, Some(&password), &source.user).await {
            error!(profile = %name, source = %admin.describe(), error = %err, "source preparation failed");
            return ExitCode::from(2);
        }
        println!("prepared source profile {name} ({}) for role {}", source.describe(), source.user);
    }
    ExitCode::SUCCESS
}

async fn connect_store(config: &AppConfig) -> Result<PgStore, String> {
    let password = match &config.store.password {
        Some(r) => Some(EnvSecrets.resolve(r).map_err(|e| format!("store password: {e}"))?),
        None => None,
    };
    let store = PgStore::connect_lazy(&config.store, password.as_ref());
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(config.controller.startup_timeout_ms);
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match store.migrate().await {
            Ok(()) => return Ok(store),
            Err(StoreError::Unavailable(reason)) if tokio::time::Instant::now() < deadline => {
                let delay = config.controller.backoff(attempt);
                warn!(store = %config.store.describe(), %reason, retry_in_ms = delay.as_millis() as u64,
                    "orchestration store not reachable yet");
                tokio::time::sleep(delay).await;
            }
            Err(err) => return Err(format!("orchestration store migrations failed: {err}")),
        }
    }
}

fn run_proxy(args: &Args) -> ExitCode {
    let (Some(listen), false) = (args.listen, args.backends.is_empty()) else {
        eprintln!("error: proxy needs --listen and --backends\n{USAGE}");
        return ExitCode::from(2);
    };
    let Ok(runtime) = tokio::runtime::Builder::new_multi_thread().enable_all().build() else {
        eprintln!("error: cannot start Tokio runtime");
        return ExitCode::from(2);
    };
    runtime.block_on(async {
        let listener = match tokio::net::TcpListener::bind(listen).await {
            Ok(l) => l,
            Err(err) => {
                eprintln!("error: cannot listen on {listen}: {err}");
                return ExitCode::from(2);
            }
        };
        info!(%listen, backends = ?args.backends, "proxy listening");
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        tokio::spawn(async move {
            termination_signal().await;
            stop.cancel();
        });
        match ro_controller::proxy::serve(listener, args.backends.clone(), cancel).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                error!(error = %err, "proxy stopped");
                ExitCode::from(1)
            }
        }
    })
}

/// Adopts (or checks) the shared configuration, retrying until the startup
/// deadline while the store is unreachable.
async fn adopt<S: ro_store::Catalog, W: ro_protocol::WorkerApi>(
    controller: &Controller<S, W>,
    replace: bool,
    startup_timeout: Duration,
) -> Result<ConfigOutcome, StoreError> {
    let deadline = tokio::time::Instant::now() + startup_timeout;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match controller.adopt_config(replace).await {
            Err(StoreError::Unavailable(reason)) if tokio::time::Instant::now() < deadline => {
                let delay = controller.settings.backoff(attempt);
                warn!(%reason, "configuration not adopted yet; retrying");
                tokio::time::sleep(delay).await;
            }
            other => return other,
        }
    }
}

async fn run(config: AppConfig, adopt_config: bool) -> ExitCode {
    let missing = report_missing_secrets(&config);
    if missing != ExitCode::SUCCESS {
        return missing;
    }
    let store = tokio::select! {
        store = connect_store(&config) => match store {
            Ok(store) => store,
            Err(err) => {
                error!(error = %err, "startup failed");
                return ExitCode::from(2);
            }
        },
        signal = termination_signal() => {
            info!(signal, "terminated during startup");
            return ExitCode::from(130);
        }
    };
    info!(store = %config.store.describe(), "orchestration store migrated");
    if let Some(addr) = config.controller.metrics_listen {
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                let render = ro_telemetry::server::global_render(|| {});
                tokio::spawn(ro_telemetry::server::serve(
                    listener,
                    render,
                    CancellationToken::new(),
                ));
                info!(metrics_listen = %addr, "metrics endpoint serving");
            }
            // Diagnostics are optional: the replica serves without them.
            Err(err) => warn!(metrics_listen = %addr, error = %err, "metrics endpoint not started"),
        }
    }

    let mut fleet_error = None;
    let fleet = Fleet::new(&config.workers, &config.controller, |entry| {
        GrpcWorker::new(&entry.endpoint, config.controller.rpc_timeout()).unwrap_or_else(|err| {
            fleet_error = Some(err);
            GrpcWorker::new("http://127.0.0.1:1", config.controller.rpc_timeout()).expect("valid")
        })
    });
    if let Some(err) = fleet_error {
        error!(error = %err, "invalid worker roster");
        return ExitCode::from(2);
    }
    if config.workers.is_empty() {
        warn!("the worker roster is empty; pipelines cannot be assigned or executed");
    }
    if config.source_clusters.is_empty() {
        warn!("no source clusters are configured; new pipelines cannot be declared or placed");
    }
    let controller = Arc::new(
        Controller::new(
            store.clone(),
            fleet,
            Arc::new(Profiles::from_config(&config)),
            config.controller.clone(),
        )
        .with_placement(PlacementConfig::from_config(&config)),
    );
    let startup = Duration::from_millis(config.controller.startup_timeout_ms);
    match adopt(&controller, adopt_config, startup).await {
        Ok(ConfigOutcome::Mismatch { .. }) => {
            warn!("running without mutation authority until the configuration matches");
        }
        Ok(_) => {}
        Err(err) => {
            error!(error = %err, "configuration could not be checked");
            return ExitCode::from(2);
        }
    }
    info!(replica_id = %controller.replica_id, incarnation = %controller.incarnation,
        config_revision = %controller.placement.budgets.revision, "controller replica identity");
    let plane = match ControlPlane::start(
        controller,
        PlaneOptions { listen: Some(config.controller.listen), reconcile: true },
    )
    .await
    {
        Ok(plane) => plane,
        Err(err) => {
            error!(listen = %config.controller.listen, error = %err, "cannot start management API");
            return ExitCode::from(2);
        }
    };
    let roster: Vec<&str> = config.workers.iter().map(|w| w.id.as_str()).collect();
    info!(?roster, "controller started");

    let trigger = termination_signal().await;
    info!(trigger, "shutdown requested; workers and their executions are left running");
    let stopped = plane.stop().await;
    store.close().await;
    if stopped {
        info!("controller stopped");
        ExitCode::SUCCESS
    } else {
        error!("controller stopped WITHOUT all components finishing");
        ExitCode::from(1)
    }
}

fn init_logging() {
    use tracing_subscriber::{EnvFilter, fmt};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json = std::env::var("RO_LOG_FORMAT").is_ok_and(|v| v.eq_ignore_ascii_case("json"));
    let builder = fmt().with_env_filter(filter).with_writer(std::io::stderr).with_target(true);
    let result = if json { builder.json().try_init() } else { builder.try_init() };
    if let Err(err) = result {
        eprintln!("logging already initialised: {err}");
    }
}

#[cfg(unix)]
async fn termination_signal() -> &'static str {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut term), Ok(mut int)) =
        (signal(SignalKind::terminate()), signal(SignalKind::interrupt()))
    else {
        error!("cannot install signal handlers");
        return std::future::pending().await;
    };
    tokio::select! {
        _ = term.recv() => "SIGTERM",
        _ = int.recv() => "SIGINT",
    }
}

#[cfg(not(unix))]
async fn termination_signal() -> &'static str {
    let _ = tokio::signal::ctrl_c().await;
    "ctrl-c"
}
