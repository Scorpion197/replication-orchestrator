//! Logical destination verification. Compares every expected key and value,
//! including deletions, with what the destination's logical view returns.
//!
//! Physical replay can leave several identical rows for one key: that is
//! storage amplification, counted separately, not a divergence. Copies that
//! disagree are a divergence.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::workload::Row;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub expected_keys: u64,
    pub observed_rows: u64,
    /// Expected keys absent from the destination.
    pub missing: Vec<i64>,
    /// Destination keys that should not exist (never inserted or deleted).
    pub unexpected: Vec<i64>,
    /// Keys present with an older or different value.
    pub stale: Vec<i64>,
    /// Keys with copies that disagree with each other.
    pub conflicting: Vec<i64>,
    /// Extra identical copies (physical duplicates), not a divergence.
    pub physical_duplicates: u64,
    /// Keys whose expected value is unknown (unresolved ambiguous commits).
    pub unknown: Vec<i64>,
}

impl Report {
    pub fn converged(&self) -> bool {
        self.missing.is_empty()
            && self.unexpected.is_empty()
            && self.stale.is_empty()
            && self.conflicting.is_empty()
            && self.unknown.is_empty()
    }

    /// A short line for logs and evidence.
    pub fn summary(&self) -> String {
        format!(
            "expected {} keys, observed {} rows: missing {}, unexpected {}, stale {}, conflicting {}, unknown {}, physical duplicates {}",
            self.expected_keys,
            self.observed_rows,
            self.missing.len(),
            self.unexpected.len(),
            self.stale.len(),
            self.conflicting.len(),
            self.unknown.len(),
            self.physical_duplicates
        )
    }
}

/// `observed` is every row the destination returns for the logical view, in
/// any order. `unknown` lists keys an unresolved commit may have touched.
pub fn verify(expected: &BTreeMap<i64, Row>, observed: &[(i64, Row)], unknown: &[i64]) -> Report {
    let mut by_key: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
    for (id, row) in observed {
        by_key.entry(*id).or_default().push(row);
    }
    let mut report = Report {
        expected_keys: expected.len() as u64,
        observed_rows: observed.len() as u64,
        ..Report::default()
    };
    for (id, copies) in &by_key {
        if unknown.contains(id) {
            continue;
        }
        let first = copies[0];
        if copies.iter().any(|c| *c != first) {
            report.conflicting.push(*id);
            continue;
        }
        report.physical_duplicates += copies.len() as u64 - 1;
        match expected.get(id) {
            None => report.unexpected.push(*id),
            Some(want) if want != first => report.stale.push(*id),
            Some(_) => {}
        }
    }
    for id in expected.keys() {
        if !by_key.contains_key(id) && !unknown.contains(id) {
            report.missing.push(*id);
        }
    }
    report.unknown = unknown.to_vec();
    report
}

/// Parses `id\tval\tn` lines (ClickHouse TabSeparated output).
pub fn parse_rows(lines: &[String]) -> Result<Vec<(i64, Row)>, String> {
    lines
        .iter()
        .map(|line| {
            let mut parts = line.splitn(3, '\t');
            let id = parts.next().and_then(|v| v.parse().ok());
            let val = parts.next();
            let n = parts.next().and_then(|v| v.parse().ok());
            match (id, val, n) {
                (Some(id), Some(val), Some(n)) => Ok((id, Row { val: val.to_owned(), n })),
                _ => Err(format!("unparseable destination row: {line:?}")),
            }
        })
        .collect()
}
