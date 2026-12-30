//! A test observer over committed catalog snapshots and an exact history of
//! runtime effect boundaries (I01–I07). Snapshots are periodic and can miss
//! brief catalog states; the effect history is complete, so overlap checks
//! use it rather than polling.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::evidence::{InvariantResult, Status};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineSnap {
    pub id: String,
    /// `(assignment id, worker)` of the current assignment.
    pub assignment: Option<(String, String)>,
    pub generation: u64,
    /// The generation a terminal failure was recorded for, if any.
    pub failure_generation: Option<u64>,
    pub source_reserved: bool,
    /// Worker holding its execution reservation.
    pub execution_on: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub label: String,
    pub pipelines: Vec<PipelineSnap>,
    pub worker_limits: BTreeMap<String, u64>,
    /// Execution reservations plus target holds per worker.
    pub worker_used: BTreeMap<String, u64>,
    pub source_budget: BTreeMap<String, u64>,
    pub source_used: BTreeMap<String, u64>,
}

/// One effect boundary: `process` is the worker id the runtime belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectEvent {
    pub seq: u64,
    pub process: String,
    pub pipeline: String,
    pub run: String,
    pub started: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Violation {
    pub invariant: &'static str,
    pub at: String,
    pub detail: String,
}

#[derive(Debug, Default)]
pub struct Observer {
    violations: Vec<Violation>,
    /// Assignments that were current once and later replaced.
    replaced: BTreeMap<String, BTreeSet<String>>,
    current: BTreeMap<String, String>,
    /// Workers each pipeline has ever been assigned to.
    assigned_to: BTreeMap<String, BTreeSet<String>>,
    last: BTreeMap<String, PipelineSnap>,
    snapshots: usize,
}

impl Observer {
    pub fn new() -> Self {
        Self::default()
    }

    fn fail(&mut self, invariant: &'static str, at: &str, detail: String) {
        self.violations.push(Violation { invariant, at: at.to_owned(), detail });
    }

    /// Checks one committed snapshot against the previous ones.
    pub fn snapshot(&mut self, s: &Snapshot) {
        self.snapshots += 1;
        for p in &s.pipelines {
            if let Some((asg, worker)) = &p.assignment {
                self.assigned_to.entry(p.id.clone()).or_default().insert(worker.clone());
                if self.replaced.get(&p.id).is_some_and(|r| r.contains(asg)) {
                    self.fail(
                        "I01",
                        &s.label,
                        format!("{}: replaced assignment {asg} is current again", p.id),
                    );
                }
                if let Some(prev) = self.current.insert(p.id.clone(), asg.clone())
                    && &prev != asg
                {
                    self.replaced.entry(p.id.clone()).or_default().insert(prev);
                }
            }
            if let Some(prev) = self.last.get(&p.id).cloned() {
                if p.generation < prev.generation {
                    self.fail(
                        "I07",
                        &s.label,
                        format!(
                            "{}: generation went back {} -> {}",
                            p.id, prev.generation, p.generation
                        ),
                    );
                }
                if let Some(f) = prev.failure_generation
                    && f == prev.generation
                    && p.generation == prev.generation
                    && p.failure_generation != Some(f)
                {
                    self.fail(
                        "I07",
                        &s.label,
                        format!(
                            "{}: terminal failure of generation {f} erased without a new intent",
                            p.id
                        ),
                    );
                }
            }
            self.last.insert(p.id.clone(), p.clone());
        }
        for (worker, used) in &s.worker_used {
            let limit = s.worker_limits.get(worker).copied().unwrap_or(0);
            if *used > limit {
                self.fail(
                    "I05",
                    &s.label,
                    format!("worker {worker}: {used} units used of {limit}"),
                );
            }
        }
        for (source, used) in &s.source_used {
            let budget = s.source_budget.get(source).copied().unwrap_or(0);
            if *used > budget {
                self.fail(
                    "I05",
                    &s.label,
                    format!("source {source}: {used} units reserved of {budget}"),
                );
            }
        }
    }

    /// Checks the complete effect history once, after the run: exact
    /// overlap (I04) and authority (I02).
    pub fn effects(&mut self, history: &[EffectEvent]) {
        let mut open: BTreeMap<&str, Vec<(&str, &str)>> = BTreeMap::new();
        for e in history {
            let runs = open.entry(&e.pipeline).or_default();
            if !e.started {
                runs.retain(|(_, r)| *r != e.run);
                continue;
            }
            let at = format!("effect #{}", e.seq);
            if let Some((process, run)) = runs.first() {
                let detail = format!(
                    "{}: run {} on {} started while run {run} on {process} was still active",
                    e.pipeline, e.run, e.process
                );
                self.fail("I04", &at, detail);
            }
            if !self.assigned_to.get(&e.pipeline).is_some_and(|w| w.contains(&e.process)) {
                self.fail(
                    "I02",
                    &at,
                    format!(
                        "{}: run {} on {} never authorized there",
                        e.pipeline, e.run, e.process
                    ),
                );
            }
            runs.push((&e.process, &e.run));
        }
    }

    /// At a quiescent checkpoint: every run still active in `history` keeps
    /// its source and execution reservations in `snapshot` (I06).
    pub fn coverage(&mut self, history: &[EffectEvent], snapshot: &Snapshot) {
        let mut open: BTreeMap<(&str, &str), &str> = BTreeMap::new();
        for e in history {
            if e.started {
                open.insert((&e.pipeline, &e.run), &e.process);
            } else {
                open.remove(&(e.pipeline.as_str(), e.run.as_str()));
            }
        }
        for ((pipeline, run), process) in open {
            let p = snapshot.pipelines.iter().find(|p| p.id == pipeline);
            let covered =
                p.is_some_and(|p| p.source_reserved && p.execution_on.as_deref() == Some(process));
            if !covered {
                let detail = format!(
                    "{pipeline}: run {run} active on {process} without its source and execution reservations"
                );
                self.fail("I06", &snapshot.label, detail);
            }
        }
    }

    pub fn violations(&self) -> &[Violation] {
        &self.violations
    }

    /// One result per invariant this observer checks.
    pub fn results(&self) -> Vec<InvariantResult> {
        let checked = [
            ("I01", "assignments never return after replacement"),
            ("I02", "runs start only where the pipeline was assigned"),
            ("I04", "no overlapping runs of one pipeline (exact effect history)"),
            ("I05", "reservations and holds fit worker and source budgets"),
            ("I06", "active runs keep their reservations"),
            ("I07", "generations and terminal blockers are not erased"),
        ];
        checked
            .iter()
            .map(|(id, what)| {
                let found: Vec<&Violation> =
                    self.violations.iter().filter(|v| v.invariant == *id).collect();
                let (status, detail) = if found.is_empty() {
                    (Status::Pass, format!("{what}: {} snapshots", self.snapshots))
                } else {
                    let first = found[0];
                    (
                        Status::Fail,
                        format!(
                            "{} violation(s); first at {}: {}",
                            found.len(),
                            first.at,
                            first.detail
                        ),
                    )
                };
                InvariantResult { id: (*id).into(), status, detail }
            })
            .collect()
    }
}
