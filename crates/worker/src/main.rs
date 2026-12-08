use std::{collections::BTreeSet, path::PathBuf, process::ExitCode, sync::Arc};

use ro_common::{Config, EnvSecrets, PipelineId, SecretRef, SecretResolver};
use ro_replication::etl_runtime::{EtlRuntime, prepare_source};
use ro_worker::{
    PipelineManager, ShutdownReport,
    console::{self, ConsoleExit},
    logging,
};
use tokio::io::BufReader;
use tracing::{error, info, warn};

const USAGE: &str = "\
usage:
  ro-worker run --config <file> [--start all|<id>[,<id>...]] [--no-console]
  ro-worker validate --config <file>
  ro-worker prepare-source --config <file> --admin-user <role> --admin-password-env <VAR>";

#[derive(Debug, Default)]
struct Args {
    command: String,
    config: Option<PathBuf>,
    start: Option<String>,
    console: bool,
    admin_user: Option<String>,
    admin_password_env: Option<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut raw = std::env::args().skip(1);
    let mut args =
        Args { command: raw.next().ok_or("missing command")?, console: true, ..Args::default() };
    while let Some(flag) = raw.next() {
        let mut value = || raw.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--config" => args.config = Some(PathBuf::from(value()?)),
            "--start" => args.start = Some(value()?),
            "--no-console" => args.console = false,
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
    logging::init();

    let Some(path) = args.config.clone() else {
        eprintln!("error: --config is required\n{USAGE}");
        return ExitCode::from(2);
    };
    let config = match Config::load(&path) {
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
            println!("configuration valid: {} pipeline(s)", config.pipelines.len());
            report_missing_secrets(&config)
        }
        "prepare-source" => runtime.block_on(run_prepare_source(&args, &config)),
        "run" => runtime.block_on(run_worker(&args, config)),
        other => {
            eprintln!("error: unknown command {other:?}\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn report_missing_secrets(config: &Config) -> ExitCode {
    let resolver = EnvSecrets;
    let mut missing = BTreeSet::new();
    for spec in &config.pipelines {
        let ro_common::DestinationConfig::Clickhouse(ch) = &spec.destination;
        for reference in
            [&spec.source.password, &spec.state_store.password, &ch.password].into_iter().flatten()
        {
            if let Err(err) = resolver.resolve(reference) {
                missing.insert(format!("pipeline {}: {err}", spec.id));
            }
        }
    }
    if missing.is_empty() {
        ExitCode::SUCCESS
    } else {
        for line in missing {
            eprintln!("error: {line}");
        }
        ExitCode::from(2)
    }
}

async fn run_prepare_source(args: &Args, config: &Config) -> ExitCode {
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
    let mut done = BTreeSet::new();
    for spec in &config.pipelines {
        if !done.insert(spec.source.database_key()) {
            continue;
        }
        let mut admin = spec.source.clone();
        admin.user = admin_user.clone();
        info!(source = %admin.describe(), replication_role = %spec.source.user, "preparing source");
        if let Err(err) = prepare_source(&admin, Some(&password), &spec.source.user).await {
            error!(source = %admin.describe(), error = %err, "source preparation failed");
            return ExitCode::from(2);
        }
        println!("prepared {} for role {}", spec.source.describe(), spec.source.user);
    }
    ExitCode::SUCCESS
}

#[cfg(unix)]
async fn termination_signal() -> &'static str {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut term), Ok(mut int)) =
        (signal(SignalKind::terminate()), signal(SignalKind::interrupt()))
    else {
        error!("cannot install signal handlers; only console shutdown is available");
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

async fn run_worker(args: &Args, config: Config) -> ExitCode {
    let missing = report_missing_secrets(&config);
    if missing != ExitCode::SUCCESS {
        return missing;
    }
    let ids: Vec<PipelineId> = config.pipelines.iter().map(|p| p.id.clone()).collect();
    let runtime = EtlRuntime::new(Arc::new(EnvSecrets));
    let manager = match PipelineManager::new(runtime, config.worker, config.pipelines) {
        Ok(manager) => manager,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(2);
        }
    };
    info!(pipelines = ids.len(), "worker started");

    if let Some(selection) = &args.start {
        let selected: Vec<PipelineId> = if selection == "all" {
            ids.clone()
        } else {
            let mut selected = Vec::new();
            for raw in selection.split(',') {
                match PipelineId::new(raw.trim()) {
                    Ok(id) => selected.push(id),
                    Err(err) => {
                        eprintln!("error: --start: {err}");
                        return ExitCode::from(2);
                    }
                }
            }
            selected
        };
        for id in selected {
            if let Err(err) = manager.start(&id) {
                warn!(pipeline_id = %id, error = %err, "initial start rejected");
            }
        }
    }

    let console_manager = manager.clone();
    let use_console = args.console;
    let console = async move {
        if !use_console {
            return std::future::pending().await;
        }
        let stdin = BufReader::new(tokio::io::stdin());
        match console::run(console_manager, stdin, tokio::io::stdout()).await {
            ConsoleExit::Shutdown => "console",
            ConsoleExit::InputClosed => std::future::pending().await,
        }
    };

    let trigger = tokio::select! {
        source = termination_signal() => source,
        source = console => source,
    };
    info!(trigger, "shutdown requested; stopping all pipelines");

    let report = tokio::select! {
        report = manager.shutdown() => report,
        second = termination_signal() => {
            error!(signal = second, "second termination signal; exiting without clean shutdown");
            return ExitCode::from(130);
        }
    };
    print_report(&report);
    if report.is_clean() {
        info!("worker shutdown completed cleanly");
        ExitCode::SUCCESS
    } else {
        error!("worker shutdown completed WITHOUT a clean result");
        ExitCode::from(1)
    }
}

fn print_report(report: &ShutdownReport) {
    println!("shutdown report: clean={}", report.is_clean());
    for outcome in &report.outcomes {
        let error = outcome
            .error
            .as_ref()
            .map_or_else(String::new, |e| format!(" error=[{}: {}]", e.kind, e.message));
        println!(
            "  {} run={} final_state={} cleanup={:?}{error}",
            outcome.id, outcome.run_id, outcome.final_state, outcome.cleanup
        );
    }
    if report.unconfirmed_tasks > 0 {
        println!("  unconfirmed aborted tasks: {}", report.unconfirmed_tasks);
    }
    if report.timed_out {
        println!("  supervisors still running at the shutdown deadline");
    }
}
