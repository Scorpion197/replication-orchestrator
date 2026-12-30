//! Machine-readable evidence records (M7 §11.2) and the run manifest.

use std::{
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Pass,
    Fail,
    /// The fault did not land at its seam, or the outcome could not be judged.
    Inconclusive,
    /// The pinned component cannot provide it; the record says why.
    Unsupported,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
            Self::Inconclusive => "INCONCLUSIVE",
            Self::Unsupported => "UNSUPPORTED",
        }
    }
}

/// Never mixed: synthetic catalog records are not ETL runtimes or slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultKind {
    /// Real replication through the pinned ETL engine and ClickHouse.
    RealEtl,
    /// Control plane only: catalog rows and fake or no runtimes.
    SyntheticCatalog,
    /// In-process agents over the fake runtime.
    FakeRuntime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvariantResult {
    pub id: String,
    pub status: Status,
    pub detail: String,
}

/// One scenario run. Field names follow M7 §11.2.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub scenario_id: String,
    pub run_id: String,
    pub seed: Option<u64>,
    pub git_revision: String,
    pub result_kind: ResultKind,
    pub topology: String,
    pub preconditions: Vec<String>,
    pub injected_fault: String,
    /// Times (ms on the harness clock from scenario start) when the fault was
    /// injected, proven to have landed and restored.
    pub observed_fault_window: Option<FaultWindow>,
    pub expected_outcome: String,
    pub actual_outcome: String,
    pub invariant_results: Vec<InvariantResult>,
    pub request_counts: serde_json::Value,
    pub timing_observations: serde_json::Value,
    pub logical_verification: Option<serde_json::Value>,
    pub artifact_paths: Vec<String>,
    pub limitations: Vec<String>,
    pub final_status: Status,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FaultWindow {
    pub injected_ms: f64,
    /// When the harness saw evidence that the fault took effect. `None` means
    /// it never landed, which makes the run inconclusive.
    pub landed_ms: Option<f64>,
    pub restored_ms: Option<f64>,
}

impl Record {
    pub fn new(scenario_id: &str, result_kind: ResultKind, topology: &str) -> Self {
        Self {
            scenario_id: scenario_id.to_owned(),
            run_id: std::env::var("RO_RUN_ID").unwrap_or_else(|_| format!("{scenario_id}-local")),
            seed: None,
            git_revision: git_revision(Path::new(".")),
            result_kind,
            topology: topology.to_owned(),
            preconditions: Vec::new(),
            injected_fault: "none".into(),
            observed_fault_window: None,
            expected_outcome: String::new(),
            actual_outcome: String::new(),
            invariant_results: Vec::new(),
            request_counts: serde_json::Value::Null,
            timing_observations: serde_json::Value::Null,
            logical_verification: None,
            artifact_paths: Vec::new(),
            limitations: Vec::new(),
            final_status: Status::Inconclusive,
        }
    }

    pub fn invariant(&mut self, id: &str, ok: bool, detail: impl Into<String>) {
        let status = if ok { Status::Pass } else { Status::Fail };
        self.invariant_results.push(InvariantResult {
            id: id.into(),
            status,
            detail: detail.into(),
        });
    }

    /// Derives the final status: any failed invariant fails the run; a fault
    /// that never landed is inconclusive; otherwise the declared outcome holds.
    pub fn conclude(&mut self, outcome_ok: bool) -> Status {
        let landed = self.observed_fault_window.as_ref().is_none_or(|w| w.landed_ms.is_some());
        let invariants_ok = self.invariant_results.iter().all(|i| i.status != Status::Fail);
        self.final_status = if !invariants_ok || (landed && !outcome_ok) {
            Status::Fail
        } else if !landed {
            Status::Inconclusive
        } else {
            Status::Pass
        };
        self.final_status
    }

    /// Writes the record to `$RO_EVIDENCE_DIR/<scenario>.json` (or `target/evidence/`).
    pub fn write(&self) -> std::io::Result<PathBuf> {
        self.write_in(&evidence_dir())
    }

    pub fn write_in(&self, dir: &Path) -> std::io::Result<PathBuf> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(format!("{}.json", self.scenario_id));
        std::fs::write(&path, serde_json::to_vec_pretty(self).map_err(std::io::Error::other)?)?;
        Ok(path)
    }
}

pub fn evidence_dir() -> PathBuf {
    std::env::var_os("RO_EVIDENCE_DIR")
        .map_or_else(|| PathBuf::from("target/evidence"), PathBuf::from)
}

/// Appends one JSON line.
pub fn append_jsonl(path: &Path, value: &impl Serialize) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    let mut line = serde_json::to_vec(value).map_err(std::io::Error::other)?;
    line.push(b'\n');
    file.write_all(&line)
}

/// What a run is reproducible from (M7 §9.1).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub git_revision: String,
    pub working_tree_dirty: bool,
    pub rustc: String,
    pub cargo_lock_sha256: String,
    pub etl_revision: String,
    pub containers: Vec<String>,
    pub os: String,
    pub cpus: String,
    pub memory_bytes: String,
    pub started_at_unix: u64,
}

fn run(cmd: &str, args: &[&str], dir: &Path) -> String {
    Command::new(cmd)
        .args(args)
        .current_dir(dir)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_else(|| "unknown".into())
}

pub fn git_revision(dir: &Path) -> String {
    run("git", &["rev-parse", "--short=12", "HEAD"], dir)
}

impl Manifest {
    pub fn collect(repo: &Path) -> Self {
        let lock = std::fs::read_to_string(repo.join("Cargo.lock")).unwrap_or_default();
        let etl = lock
            .lines()
            .find(|l| l.starts_with("source = \"git+https://github.com/supabase/etl"))
            .and_then(|l| l.rsplit('#').next())
            .map_or_else(|| "unknown".into(), |r| r.trim_end_matches('"').to_owned());
        let (cpus, memory) = if cfg!(target_os = "macos") {
            (run("sysctl", &["-n", "hw.ncpu"], repo), run("sysctl", &["-n", "hw.memsize"], repo))
        } else {
            (run("nproc", &[], repo), run("sh", &["-c", "grep MemTotal /proc/meminfo"], repo))
        };
        let containers = run("docker", &["compose", "images", "--format", "json"], repo);
        let containers = serde_json::from_str::<Vec<serde_json::Value>>(&containers)
            .map(|v| {
                v.iter()
                    .map(|c| {
                        format!("{}={}:{}", c["ContainerName"], c["Repository"], c["Tag"])
                            .replace('"', "")
                    })
                    .collect()
            })
            .unwrap_or_default();
        Self {
            git_revision: git_revision(repo),
            working_tree_dirty: !run("git", &["status", "--porcelain"], repo).is_empty(),
            rustc: run("rustc", &["--version"], repo),
            cargo_lock_sha256: run("shasum", &["-a", "256", "Cargo.lock"], repo)
                .split_whitespace()
                .next()
                .unwrap_or("unknown")
                .to_owned(),
            etl_revision: etl,
            containers,
            os: run("uname", &["-srm"], repo),
            cpus,
            memory_bytes: memory,
            started_at_unix: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        }
    }
}
