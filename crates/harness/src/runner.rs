//! Declarative scenario runner. Each scenario names the test that exercises
//! it; the runner executes it with a watchdog, always runs the restoration
//! steps, keeps the log and writes one evidence record per scenario.

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::evidence::{Record, ResultKind, Status, append_jsonl};

#[derive(Debug, Clone, Deserialize)]
pub struct Suite {
    #[serde(rename = "scenario")]
    pub scenarios: Vec<Scenario>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub id: String,
    pub title: String,
    /// convergence, safe_blocking or dependency_unavailable.
    pub classification: String,
    pub expected: String,
    #[serde(default = "default_kind")]
    pub result_kind: ResultKind,
    #[serde(default)]
    pub topology: String,
    pub fault: String,
    /// Cargo tests that must all pass: `[package, test target, exact name, ignored]`.
    #[serde(default)]
    pub tests: Vec<TestRef>,
    /// Instead of `tests`: an explicit command (used by the runner's own tests).
    #[serde(default)]
    pub command: Vec<String>,
    /// Shell steps run after the scenario, pass or fail.
    #[serde(default)]
    pub restore: Vec<String>,
    #[serde(default = "default_timeout")]
    pub timeout_s: u64,
    /// Set when the pinned components cannot support the scenario.
    #[serde(default)]
    pub unsupported: Option<String>,
    #[serde(default)]
    pub limitations: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TestRef {
    pub package: String,
    /// Integration test target; empty for the library's unit tests.
    #[serde(default)]
    pub target: String,
    pub name: String,
    #[serde(default)]
    pub ignored: bool,
}

fn default_kind() -> ResultKind {
    ResultKind::FakeRuntime
}

fn default_timeout() -> u64 {
    900
}

impl TestRef {
    fn argv(&self) -> Vec<String> {
        let mut v =
            vec!["cargo".into(), "test".into(), "-q".into(), "-p".into(), self.package.clone()];
        if self.target.is_empty() {
            v.push("--lib".into());
        } else {
            v.extend(["--test".into(), self.target.clone()]);
        }
        v.extend(["--".into(), "--exact".into(), self.name.clone(), "--nocapture".into()]);
        v.extend(["--test-threads".into(), "1".into()]);
        if self.ignored {
            v.push("--include-ignored".into());
        }
        v
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StepResult {
    pub argv: Vec<String>,
    pub exit: Option<i32>,
    pub timed_out: bool,
    pub seconds: f64,
}

async fn step(
    argv: &[String],
    env: &[(String, String)],
    log: &Path,
    timeout: Duration,
    dir: &Path,
) -> StepResult {
    let started = Instant::now();
    let file = std::fs::OpenOptions::new().create(true).append(true).open(log);
    let mut child = match file.and_then(|f| {
        let err = f.try_clone()?;
        Command::new(&argv[0])
            .args(&argv[1..])
            .envs(env.iter().cloned())
            .current_dir(dir)
            .stdout(Stdio::from(f))
            .stderr(Stdio::from(err))
            .kill_on_drop(true)
            .spawn()
    }) {
        Ok(child) => child,
        Err(_) => {
            return StepResult { argv: argv.to_vec(), exit: None, timed_out: false, seconds: 0.0 };
        }
    };
    let (exit, timed_out) = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => (status.code(), false),
        Ok(Err(_)) => (None, false),
        Err(_) => {
            let _ = child.kill().await;
            (None, true)
        }
    };
    StepResult { argv: argv.to_vec(), exit, timed_out, seconds: started.elapsed().as_secs_f64() }
}

/// Runs one scenario and returns its evidence record.
pub async fn run_scenario(
    s: &Scenario,
    out: &Path,
    repo: &Path,
    extra_env: &[(String, String)],
) -> Record {
    // Absolute: cargo runs tests from the package directory.
    let out = &std::path::absolute(out).unwrap_or_else(|_| out.to_path_buf());
    let dir = out.join(&s.id);
    let _ = std::fs::create_dir_all(&dir);
    let log = dir.join("run.log");
    let _ = std::fs::write(&log, b"");
    let _ = std::fs::remove_file(dir.join(format!("{}.json", s.id)));
    let mut record = Record::new(&s.id, s.result_kind, &s.topology);
    record.injected_fault = s.fault.clone();
    record.expected_outcome = format!("{} ({})", s.expected, s.classification);
    record.limitations = s.limitations.clone();
    if let Some(reason) = &s.unsupported {
        record.actual_outcome = format!("not run: {reason}");
        record.final_status = Status::Unsupported;
        return record;
    }
    let run_id = format!("{}-{}", s.id, std::process::id());
    let mut env: Vec<(String, String)> = vec![
        ("RO_EVIDENCE_DIR".into(), dir.display().to_string()),
        ("RO_RUN_ID".into(), run_id.clone()),
    ];
    env.extend(extra_env.iter().cloned());
    record.run_id = run_id;
    let commands: Vec<Vec<String>> = if s.command.is_empty() {
        s.tests.iter().map(TestRef::argv).collect()
    } else {
        vec![s.command.clone()]
    };
    let budget = Duration::from_secs(s.timeout_s);
    let started = Instant::now();
    let mut steps = Vec::new();
    for argv in &commands {
        let left = budget.saturating_sub(started.elapsed());
        let r = step(argv, &env, &log, left.max(Duration::from_secs(1)), repo).await;
        let failed = r.exit != Some(0);
        steps.push(r);
        if failed {
            break;
        }
    }
    // Restoration runs whatever happened above.
    let mut restore = Vec::new();
    for cmd in &s.restore {
        let argv = vec!["sh".to_owned(), "-c".to_owned(), cmd.clone()];
        restore.push(step(&argv, &env, &log, Duration::from_secs(120), repo).await);
    }
    let text = std::fs::read_to_string(&log).unwrap_or_default();
    let passed = steps.len() == commands.len() && steps.iter().all(|r| r.exit == Some(0));
    let timed_out = steps.iter().any(|r| r.timed_out);
    let restored = restore.iter().all(|r| r.exit == Some(0));
    // A record written by the test itself carries richer evidence.
    let own = dir.join(format!("{}.json", s.id));
    if let Some(mut written) =
        std::fs::read(&own).ok().and_then(|b| serde_json::from_slice::<Record>(&b).ok())
    {
        if !passed && written.final_status == Status::Pass {
            written.final_status = Status::Fail;
        }
        record = written;
    } else {
        record.final_status = if passed {
            Status::Pass
        } else if !timed_out && text.contains("INCONCLUSIVE:") {
            Status::Inconclusive
        } else {
            Status::Fail
        };
        record.actual_outcome = if passed {
            format!("all {} test(s) passed with their assertions", commands.len())
        } else if timed_out {
            "watchdog timeout: outcome unresolved, not a success".into()
        } else {
            let tail: Vec<&str> = text
                .lines()
                .rev()
                .filter(|l| l.contains("panicked") || l.contains("INCONCLUSIVE:"))
                .take(2)
                .collect();
            format!("failed: {}", tail.join(" | "))
        };
    }
    if !restored {
        record
            .limitations
            .push("a restoration step failed: check the environment before the next run".into());
        if record.final_status == Status::Pass {
            record.final_status = Status::Inconclusive;
        }
    }
    record.request_counts = serde_json::json!({ "steps": steps, "restore": restore });
    record.artifact_paths.push(log.display().to_string());
    record
}

/// Runs a suite, writing `evidence.jsonl` and `summary.md` under `out`.
pub async fn run_suite(suite: &Suite, only: &[String], out: &Path, repo: &Path) -> Vec<Record> {
    let _ = std::fs::create_dir_all(out);
    let mut records = Vec::new();
    for s in &suite.scenarios {
        if !only.is_empty() && !only.iter().any(|o| o == &s.id) {
            continue;
        }
        eprintln!("== {} {}", s.id, s.title);
        let r = run_scenario(s, out, repo, &[]).await;
        eprintln!("   {}: {}", r.final_status.as_str(), r.actual_outcome);
        let _ = append_jsonl(&out.join("evidence.jsonl"), &r);
        records.push(r);
    }
    let _ = std::fs::write(out.join("summary.md"), summary(suite, &records));
    records
}

pub fn summary(suite: &Suite, records: &[Record]) -> String {
    let mut s = String::from(
        "| ID | Scenario | Class | Status | Outcome |\n| --- | --- | --- | --- | --- |\n",
    );
    for r in records {
        let sc = suite.scenarios.iter().find(|x| x.id == r.scenario_id);
        let (title, class) = sc.map_or(("", ""), |x| (x.title.as_str(), x.classification.as_str()));
        let outcome = r.actual_outcome.replace('|', "/");
        s.push_str(&format!(
            "| {} | {title} | {class} | {} | {outcome} |\n",
            r.scenario_id,
            r.final_status.as_str()
        ));
    }
    s
}

/// Result of one seed of the adversarial runner.
#[derive(Debug, Clone, Serialize)]
pub struct SeedResult {
    pub seed: u64,
    pub passed: bool,
    pub trace: PathBuf,
    pub replay: String,
}

/// Runs `command` once per seed with `RO_SEED`/`RO_ACTIONS` and `RO_TRACE`
/// set; a failure keeps the trace and a replay command.
pub async fn run_seeds(
    command: &[String],
    seeds: &[u64],
    actions: u32,
    out: &Path,
    repo: &Path,
) -> Vec<SeedResult> {
    let out = &std::path::absolute(out).unwrap_or_else(|_| out.to_path_buf());
    let _ = std::fs::create_dir_all(out);
    let mut results = Vec::new();
    for seed in seeds {
        let trace = out.join(format!("seed-{seed}.trace.jsonl"));
        let log = out.join(format!("seed-{seed}.log"));
        let env = vec![
            ("RO_SEED".into(), seed.to_string()),
            ("RO_ACTIONS".into(), actions.to_string()),
            ("RO_TRACE".into(), trace.display().to_string()),
        ];
        let r = step(command, &env, &log, Duration::from_secs(600), repo).await;
        let replay = format!(
            "RO_SEED={seed} RO_ACTIONS={actions} RO_TRACE={} {}",
            trace.display(),
            command.join(" ")
        );
        let result = SeedResult { seed: *seed, passed: r.exit == Some(0), trace, replay };
        let _ = append_jsonl(&out.join("seeds.jsonl"), &result);
        results.push(result);
    }
    results
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scenario(command: &str, restore: &str) -> Scenario {
        Scenario {
            id: "X01".into(),
            title: "runner self-test".into(),
            classification: "convergence".into(),
            expected: "restored".into(),
            result_kind: ResultKind::FakeRuntime,
            topology: "none".into(),
            fault: "a failing step".into(),
            tests: Vec::new(),
            command: vec!["sh".into(), "-c".into(), command.into()],
            restore: vec![restore.into()],
            timeout_s: 30,
            unsupported: None,
            limitations: Vec::new(),
        }
    }

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ro-harness-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[tokio::test]
    async fn t25_restoration_runs_and_artifacts_stay_when_a_scenario_fails() {
        let out = tmp("t25");
        let marker = out.join("restored");
        let s = scenario("echo injecting; exit 3", &format!("touch {}", marker.display()));
        let r = run_scenario(&s, &out, Path::new("."), &[]).await;
        assert_eq!(r.final_status, Status::Fail);
        assert!(marker.exists(), "restore step must run after a failure");
        let log = std::fs::read_to_string(out.join("X01/run.log")).unwrap();
        assert!(log.contains("injecting"));

        let s = scenario("echo 'INCONCLUSIVE: reply arrived before the drop'; exit 1", "true");
        let r = run_scenario(&s, &out, Path::new("."), &[]).await;
        assert_eq!(r.final_status, Status::Inconclusive);

        let s = scenario("sleep 5", "exit 1");
        let mut s = s;
        s.timeout_s = 1;
        let r = run_scenario(&s, &out, Path::new("."), &[]).await;
        assert_eq!(r.final_status, Status::Fail);
        assert!(r.actual_outcome.contains("watchdog"));
        assert!(r.limitations.iter().any(|l| l.contains("restoration")));
        let _ = std::fs::remove_dir_all(&out);
    }

    #[tokio::test]
    async fn t27_failing_seed_keeps_trace_and_replay_command() {
        let out = tmp("t27");
        let cmd: Vec<String> = vec![
            "sh".into(),
            "-c".into(),
            "echo \"{\\\"seed\\\":$RO_SEED,\\\"action\\\":\\\"pause\\\"}\" > \"$RO_TRACE\"; [ \"$RO_SEED\" != 2 ]".into(),
        ];
        let results = run_seeds(&cmd, &[1, 2, 3], 20, &out, Path::new(".")).await;
        let failed: Vec<u64> = results.iter().filter(|r| !r.passed).map(|r| r.seed).collect();
        assert_eq!(failed, [2]);
        let bad = &results[1];
        assert!(bad.replay.starts_with("RO_SEED=2 RO_ACTIONS=20"));
        assert!(std::fs::read_to_string(&bad.trace).unwrap().contains("\"seed\":2"));
        assert_eq!(std::fs::read_to_string(out.join("seeds.jsonl")).unwrap().lines().count(), 3);
        let _ = std::fs::remove_dir_all(&out);
    }
}

#[cfg(test)]
mod suite_files {
    use super::Suite;

    #[test]
    fn repository_suites_parse_and_cover_every_id() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for (file, prefix, count) in
            [("chaos/scenarios.toml", "F", 30), ("benchmarks/scenarios.toml", "B", 11)]
        {
            let text = std::fs::read_to_string(root.join(file)).unwrap();
            let suite: Suite = toml::from_str(&text).unwrap();
            let ids: Vec<String> = suite.scenarios.iter().map(|s| s.id.clone()).collect();
            let want: Vec<String> = (1..=count).map(|n| format!("{prefix}{n:02}")).collect();
            assert_eq!(ids, want, "{file}");
            assert!(suite.scenarios.iter().all(|s| !s.tests.is_empty() || s.unsupported.is_some()));
        }
    }
}
