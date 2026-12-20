//! Synthetic decision-time measurement of the pure policy. Not ETL throughput
//! and not end-to-end scheduling latency.
//!
//! Run: cargo run --release -p ro-scheduler --example bench

use std::{collections::BTreeSet, time::Instant};

use ro_scheduler::{Decision, Request, SourceSnapshot, WorkerSnapshot, plan};

/// Deterministic xorshift: the same inputs on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self, bound: u32) -> u32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        u32::try_from(self.0 % u64::from(bound)).unwrap_or(0)
    }
}

const CLUSTERS: u32 = 8;

fn inputs(
    pipelines: usize,
    workers: usize,
) -> (Vec<Request>, Vec<WorkerSnapshot>, Vec<SourceSnapshot>) {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let sources = (0..CLUSTERS)
        .map(|c| SourceSnapshot {
            cluster_id: format!("pg-{c}"),
            budget: u32::try_from(pipelines).unwrap_or(u32::MAX) / 2,
            reserved: 0,
            blocked: None,
        })
        .collect();
    let workers = (0..workers)
        .map(|w| {
            // Each worker resolves 6 of the 8 source profiles.
            let skip = rng.next(CLUSTERS);
            WorkerSnapshot {
                id: format!("worker-{w:03}"),
                blocker: (rng.next(20) == 0).then_some(ro_scheduler::WorkerBlocker::Stale),
                effective_limit: 4 + rng.next(13),
                reserved: 0,
                sources: (0..CLUSTERS)
                    .filter(|c| *c != skip && *c != (skip + 1) % CLUSTERS)
                    .map(|c| format!("src-{c}"))
                    .collect(),
                destinations: BTreeSet::from(["ch".to_owned()]),
                states: BTreeSet::from(["state".to_owned()]),
            }
        })
        .collect();
    let requests = (0..pipelines)
        .map(|p| {
            let c = rng.next(CLUSTERS);
            Request {
                pipeline_id: format!("p{p:05}"),
                source_profile: format!("src-{c}"),
                destination_profile: "ch".into(),
                state_profile: "state".into(),
                source_cluster_id: Some(format!("pg-{c}")),
                slot_demand: 1 + rng.next(5),
            }
        })
        .collect();
    (requests, workers, sources)
}

fn main() {
    println!("pipelines workers  placed  no_fit  total_us  per_decision_us");
    for pipelines in [100, 1_000] {
        for workers in [10, 100] {
            let (queue, w, s) = inputs(pipelines, workers);
            let mut best = u128::MAX;
            let mut result = (0, 0);
            for _ in 0..20 {
                let (mut w, mut s) = (w.clone(), s.clone());
                let started = Instant::now();
                let decisions = plan(&queue, &mut w, &mut s);
                best = best.min(started.elapsed().as_micros());
                let placed = decisions.iter().filter(|d| matches!(d, Decision::Place(_))).count();
                result = (placed, decisions.len() - placed);
            }
            println!(
                "{pipelines:>9} {workers:>7} {:>7} {:>7} {best:>9} {:>16.2}",
                result.0,
                result.1,
                best as f64 / pipelines as f64
            );
        }
    }
}
