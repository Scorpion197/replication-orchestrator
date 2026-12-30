//! A deterministic source workload over one table `(id bigint, val text, n bigint)`
//! and the logical result it must leave behind.
//!
//! The model applies a transaction only once its commit is known: either the
//! commit returned, or an ambiguous commit was resolved by reading the
//! transaction's id back from the source (`txlog`). The txlog table is not in
//! the publication.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::rng::Rng;

/// Marker rows use keys from here up, in the replicated table itself.
pub const MARKER_BASE: i64 = 1_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub val: String,
    pub n: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    Insert { id: i64, row: Row },
    Update { id: i64, row: Row },
    Delete { id: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tx {
    /// Unique within the run; written to the txlog in the same transaction.
    pub tx_id: String,
    pub ops: Vec<Op>,
}

/// Operation mix (relative weights) and transaction size.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Mix {
    pub insert: u32,
    pub update: u32,
    pub delete: u32,
    pub max_ops_per_tx: u32,
}

impl Default for Mix {
    fn default() -> Self {
        Self { insert: 5, update: 4, delete: 1, max_ops_per_tx: 4 }
    }
}

/// How a commit attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Commit {
    Committed,
    RolledBack,
    /// The commit reply was lost: resolve by read-back before using it.
    Ambiguous,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Counts {
    pub committed: u64,
    pub rolled_back: u64,
    pub ambiguous: u64,
    pub ambiguous_committed: u64,
    pub ambiguous_unresolved: u64,
}

/// Generator plus the expected logical table.
#[derive(Debug, Clone)]
pub struct Workload {
    run: String,
    rng: Rng,
    mix: Mix,
    next_key: i64,
    next_tx: u64,
    next_marker: i64,
    expected: BTreeMap<i64, Row>,
    /// Live non-marker keys, for uniform picks.
    live: Vec<i64>,
    pub counts: Counts,
}

impl Workload {
    /// Starts from the fixture's seed rows `1..=seed_rows` with
    /// `val = '{prefix}' || id` and `n = id`.
    pub fn new(run: &str, seed: u64, mix: Mix, prefix: &str, seed_rows: i64) -> Self {
        let expected: BTreeMap<i64, Row> =
            (1..=seed_rows).map(|id| (id, Row { val: format!("{prefix}{id}"), n: id })).collect();
        Self {
            run: run.to_owned(),
            rng: Rng::new(seed),
            mix,
            next_key: seed_rows + 1,
            next_tx: 0,
            next_marker: 0,
            live: expected.keys().copied().collect(),
            expected,
            counts: Counts::default(),
        }
    }

    pub fn expected(&self) -> &BTreeMap<i64, Row> {
        &self.expected
    }

    /// The next transaction. It changes nothing until `settle`.
    pub fn next_tx(&mut self) -> Tx {
        let tx_n = self.next_tx;
        self.next_tx += 1;
        let size = 1 + self.rng.below(u64::from(self.mix.max_ops_per_tx.max(1)));
        // Keys touched in this transaction, to keep each op meaningful.
        let mut touched: BTreeMap<i64, Option<Row>> = BTreeMap::new();
        let mut fresh = self.next_key;
        let mut ops = Vec::new();
        for k in 0..size {
            let weights = [self.mix.insert, self.mix.update, self.mix.delete];
            let kind = if self.live.is_empty() { 0 } else { self.rng.weighted(&weights) };
            let val = format!("{}-t{tx_n}-{k}", self.run);
            match kind {
                0 => {
                    let row = Row { val, n: fresh };
                    touched.insert(fresh, Some(row.clone()));
                    ops.push(Op::Insert { id: fresh, row });
                    fresh += 1;
                }
                _ => {
                    let id = self.live[self.rng.below(self.live.len() as u64) as usize];
                    let current = touched
                        .get(&id)
                        .cloned()
                        .unwrap_or_else(|| self.expected.get(&id).cloned());
                    let Some(current) = current else { continue };
                    if kind == 1 {
                        let row = Row { val, n: current.n + 1 };
                        touched.insert(id, Some(row.clone()));
                        ops.push(Op::Update { id, row });
                    } else {
                        touched.insert(id, None);
                        ops.push(Op::Delete { id });
                    }
                }
            }
        }
        Tx { tx_id: format!("{}-{tx_n}", self.run), ops }
    }

    /// A marker transaction: one insert in the marker key range.
    pub fn marker(&mut self) -> (i64, Tx) {
        let id = MARKER_BASE + self.next_marker;
        self.next_marker += 1;
        let tx_n = self.next_tx;
        self.next_tx += 1;
        let row = Row { val: format!("{}-marker-{id}", self.run), n: id };
        (id, Tx { tx_id: format!("{}-{tx_n}", self.run), ops: vec![Op::Insert { id, row }] })
    }

    /// Applies the outcome of `tx`. For an ambiguous commit pass the read-back
    /// result (`Some(found)`), or `None` when it could not be read: the keys
    /// it touched are then unknown and reported, not assumed.
    pub fn settle(&mut self, tx: &Tx, commit: Commit, read_back: Option<bool>) -> Option<bool> {
        let applied = match commit {
            Commit::Committed => {
                self.counts.committed += 1;
                Some(true)
            }
            Commit::RolledBack => {
                self.counts.rolled_back += 1;
                Some(false)
            }
            Commit::Ambiguous => {
                self.counts.ambiguous += 1;
                match read_back {
                    Some(true) => self.counts.ambiguous_committed += 1,
                    Some(false) => {}
                    None => self.counts.ambiguous_unresolved += 1,
                }
                read_back
            }
        };
        if applied == Some(true) {
            for op in &tx.ops {
                self.apply(op);
            }
        }
        applied
    }

    fn apply(&mut self, op: &Op) {
        match op {
            Op::Insert { id, row } => {
                if *id < MARKER_BASE {
                    self.next_key = self.next_key.max(id + 1);
                    self.live.push(*id);
                }
                self.expected.insert(*id, row.clone());
            }
            Op::Update { id, row } => {
                self.expected.insert(*id, row.clone());
            }
            Op::Delete { id } => {
                self.expected.remove(id);
                if let Some(pos) = self.live.iter().position(|k| k == id) {
                    self.live.swap_remove(pos);
                }
            }
        }
    }
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// SQL statements of `tx`, to run inside one source transaction. The last
/// statement records the transaction id in `txlog`.
pub fn statements(tx: &Tx, table: &str, txlog: &str) -> Vec<String> {
    let mut out: Vec<String> = tx
        .ops
        .iter()
        .map(|op| match op {
            Op::Insert { id, row } => {
                format!(
                    "INSERT INTO {table} (id, val, n) VALUES ({id}, {}, {})",
                    quote(&row.val),
                    row.n
                )
            }
            Op::Update { id, row } => {
                format!(
                    "UPDATE {table} SET val = {}, n = {} WHERE id = {id}",
                    quote(&row.val),
                    row.n
                )
            }
            Op::Delete { id } => format!("DELETE FROM {table} WHERE id = {id}"),
        })
        .collect();
    out.push(format!("INSERT INTO {txlog} (tx_id) VALUES ({})", quote(&tx.tx_id)));
    out
}

/// The read-back query for an ambiguous commit: returns one row if committed.
pub fn read_back_sql(tx: &Tx, txlog: &str) -> String {
    format!("SELECT 1 FROM {txlog} WHERE tx_id = {}", quote(&tx.tx_id))
}
