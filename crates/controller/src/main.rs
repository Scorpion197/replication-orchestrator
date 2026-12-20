use std::{collections::BTreeSet, path::PathBuf, process::ExitCode, sync::Arc, time::Duration};

use ro_common::{EnvSecrets, SecretRef, SecretResolver};
use ro_controller::{
    AppConfig, ControlPlane, Controller, Fleet, PlaneOptions, Profiles, scheduling::PlacementConfig,
};
use ro_protocol::GrpcWorker;
use ro_replication::etl_runtime::prepare_source;
use ro_store::{PgStore, StoreError};
use tracing::{error, info, warn};

const USAGE: &str = "\
usage:
  ro-controller run --config <file>
  ro-controller validate --config <file>
  ro-controller prepare-source --config <file> --admin-user <role> --admin-password-env <VAR>";

#[derive(Debug, Default)]
struct Args {
    command: String,
    config: Option<PathBuf>,
    admin_user: Option<String>,
    admin_password_env: Option<String>,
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
    let Some(path) = args.config.clone() else {
        eprintln!("error: --config is required\n{USAGE}");
        return ExitCode::from(2);
    };
    let config = match AppConfig::load(&path) {
        Ok(config) => config,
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
        "run" => runtime.block_on(run(config)),
        other => {
            eprintln!("error: unknown command {other:?}\n{USAGE}");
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

async fn run(config: AppConfig) -> ExitCode {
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
