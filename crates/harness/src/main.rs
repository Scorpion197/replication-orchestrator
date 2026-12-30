//! `ro-harness`: runs declarative benchmark and chaos suites and the seeded
//! adversarial runner. Evidence goes under `target/evidence/<suite>-<time>/`.
//!
//!   ro-harness run <suite.toml> [--only ID,ID] [--out DIR]
//!   ro-harness seeded [--seeds 1-10] [--actions 50] [--out DIR]
//!   ro-harness manifest

use std::{path::PathBuf, process::ExitCode};

use ro_harness::{
    evidence::{Manifest, Status},
    runner,
};

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}

fn stamp() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn seeds(spec: &str) -> Vec<u64> {
    match spec.split_once('-') {
        Some((a, b)) => (a.parse().unwrap_or(1)..=b.parse().unwrap_or(10)).collect(),
        None => spec.split(',').filter_map(|s| s.parse().ok()).collect(),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let repo = PathBuf::from(".");
    match args.first().map(String::as_str) {
        Some("manifest") => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Manifest::collect(&repo)).unwrap_or_default()
            );
            ExitCode::SUCCESS
        }
        Some("run") => {
            let Some(path) = args.get(1) else {
                eprintln!("usage: ro-harness run <suite.toml> [--only ID,ID] [--out DIR]");
                return ExitCode::from(2);
            };
            let suite: runner::Suite = match std::fs::read_to_string(path)
                .map_err(|e| e.to_string())
                .and_then(|t| toml::from_str(&t).map_err(|e| e.to_string()))
            {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: {path}: {e}");
                    return ExitCode::from(2);
                }
            };
            let name = PathBuf::from(path)
                .file_stem()
                .map_or("suite".into(), |s| s.to_string_lossy().into_owned());
            let out = arg(&args, "--out").map_or_else(
                || PathBuf::from(format!("target/evidence/{name}-{}", stamp())),
                PathBuf::from,
            );
            let only: Vec<String> = arg(&args, "--only")
                .map(|o| o.split(',').map(str::to_owned).collect())
                .unwrap_or_default();
            let _ = std::fs::create_dir_all(&out);
            let manifest = serde_json::to_vec_pretty(&Manifest::collect(&repo)).unwrap_or_default();
            let _ = std::fs::write(out.join("manifest.json"), manifest);
            let records = runner::run_suite(&suite, &only, &out, &repo).await;
            let count = |s: Status| records.iter().filter(|r| r.final_status == s).count();
            println!(
                "{} scenarios: {} PASS, {} FAIL, {} INCONCLUSIVE, {} UNSUPPORTED. Evidence: {}",
                records.len(),
                count(Status::Pass),
                count(Status::Fail),
                count(Status::Inconclusive),
                count(Status::Unsupported),
                out.display()
            );
            if count(Status::Fail) > 0 { ExitCode::FAILURE } else { ExitCode::SUCCESS }
        }
        Some("seeded") => {
            let seeds = seeds(&arg(&args, "--seeds").unwrap_or_else(|| "1-10".into()));
            let actions: u32 = arg(&args, "--actions").and_then(|a| a.parse().ok()).unwrap_or(50);
            let out = arg(&args, "--out").map_or_else(
                || PathBuf::from(format!("target/evidence/seeded-{}", stamp())),
                PathBuf::from,
            );
            let command: Vec<String> = [
                "cargo",
                "test",
                "-q",
                "-p",
                "ro-controller",
                "--test",
                "seeded_m7",
                "--",
                "--exact",
                "seeded_adversarial_run",
                "--nocapture",
            ]
            .map(str::to_owned)
            .to_vec();
            let results = runner::run_seeds(&command, &seeds, actions, &out, &repo).await;
            for r in &results {
                if r.passed {
                    println!("seed {}: PASS", r.seed);
                } else {
                    println!(
                        "seed {}: FAIL  trace {}\n  replay: {}",
                        r.seed,
                        r.trace.display(),
                        r.replay
                    );
                }
            }
            if results.iter().all(|r| r.passed) { ExitCode::SUCCESS } else { ExitCode::FAILURE }
        }
        _ => {
            eprintln!("usage: ro-harness run <suite.toml> | seeded | manifest");
            ExitCode::from(2)
        }
    }
}
