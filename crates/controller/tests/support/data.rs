//! M7 data-plane I/O for the scenario suites: the seeded workload against a
//! fixture table, marker probes in ClickHouse, slot distances, process
//! resource samples and evidence locations.

use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

use ro_harness::{
    timing::{MarkerSample, observe_marker},
    verify::{Report, parse_rows, verify},
    workload::{Commit, Mix, Tx, Workload, read_back_sql, statements},
};
use serde::Serialize;
use sqlx::{AssertSqlSafe, Executor};

use super::Fixture;

/// Where scenario tests write evidence: `$RO_EVIDENCE_DIR`, else
/// `target/evidence/adhoc` in the workspace.
pub fn evidence_dir() -> PathBuf {
    std::env::var_os("RO_EVIDENCE_DIR").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/evidence/adhoc"),
        PathBuf::from,
    )
}

/// A bounded duration from the environment, in seconds.
pub fn secs(name: &str, default: u64) -> Duration {
    Duration::from_secs(std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default))
}

pub fn num(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

impl Fixture {
    fn txlog(&self, i: usize) -> String {
        format!("{}_txlog", self.pipes[i].table)
    }

    /// A workload over pipeline `i`'s seed rows, plus its txlog table (not
    /// in the publication).
    pub async fn workload(&self, i: usize, seed: u64, seed_rows: i64) -> Workload {
        let sql = format!("CREATE TABLE IF NOT EXISTS {} (tx_id text PRIMARY KEY)", self.txlog(i));
        sqlx::raw_sql(AssertSqlSafe(sql)).execute(self.pool(i)).await.unwrap();
        let run = format!("w{}", self.suffix);
        Workload::new(&run, seed, Mix::default(), &format!("p{i}-seed-"), seed_rows)
    }

    /// Runs `tx` in one source transaction.
    pub async fn commit(&self, i: usize, tx: &Tx) -> Commit {
        let Ok(mut conn) = self.pool(i).acquire().await else { return Commit::RolledBack };
        if conn.execute("BEGIN").await.is_err() {
            return Commit::RolledBack;
        }
        for sql in statements(tx, &self.pipes[i].table, &self.txlog(i)) {
            if conn.execute(AssertSqlSafe(sql)).await.is_err() {
                let _ = conn.execute("ROLLBACK").await;
                return Commit::RolledBack;
            }
        }
        // An error on COMMIT leaves the outcome unknown.
        match conn.execute("COMMIT").await {
            Ok(_) => Commit::Committed,
            Err(_) => Commit::Ambiguous,
        }
    }

    pub async fn read_back(&self, i: usize, tx: &Tx) -> Option<bool> {
        let sql = read_back_sql(tx, &self.txlog(i));
        sqlx::query_scalar::<_, i32>(AssertSqlSafe(sql))
            .fetch_optional(self.pool(i))
            .await
            .ok()
            .map(|r| r.is_some())
    }

    /// Commits `tx` and settles the model, resolving ambiguity by read-back.
    pub async fn apply(&self, i: usize, w: &mut Workload, tx: &Tx) -> Option<bool> {
        let commit = self.commit(i, tx).await;
        let read_back =
            if commit == Commit::Ambiguous { self.read_back(i, tx).await } else { None };
        w.settle(tx, commit, read_back)
    }

    /// Full logical verification of pipeline `i` against the model.
    pub async fn verify(&self, i: usize, w: &Workload) -> Result<Report, String> {
        let rows = self.dest_rows(i).await.map_err(|e| e.to_string())?;
        let rows = parse_rows(&rows)?;
        Ok(verify(w.expected(), &rows, &[]))
    }

    /// Waits until the destination matches the model, or `deadline`.
    /// Returns the last report and the time it took.
    pub async fn converge(
        &self,
        i: usize,
        w: &Workload,
        deadline: Duration,
    ) -> (Report, Option<Duration>) {
        let start = Instant::now();
        let mut last = Report::default();
        while start.elapsed() < deadline {
            if let Ok(r) = self.verify(i, w).await {
                if r.converged() {
                    return (r, Some(start.elapsed()));
                }
                last = r;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        (last, None)
    }

    /// A `'static` probe for one marker key in pipeline `i`'s destination.
    pub fn marker_probe(&self, i: usize) -> MarkerProbe {
        let p = &self.pipes[i];
        MarkerProbe {
            ch: self.ch.clone(),
            table: format!("{}.public_{}__current", p.ch_db, p.table),
        }
    }

    /// Bytes of WAL the server retains behind pipeline `i`'s apply slot,
    /// computed by that server. `None` when there is no such slot.
    pub async fn restart_distance(&self, i: usize) -> Option<i64> {
        let name = format!("supabase_etl_apply_{}", self.pipes[i].etl_id);
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint \
             FROM pg_replication_slots WHERE slot_name = $1",
        )
        .bind(name)
        .fetch_optional(self.pool(i))
        .await
        .ok()
        .flatten()
        .flatten()
    }
}

#[derive(Clone)]
pub struct MarkerProbe {
    ch: clickhouse::Client,
    table: String,
}

impl MarkerProbe {
    /// Bounded: an unreachable destination is a probe error, never a hang.
    pub async fn visible(&self, id: i64) -> Result<bool, String> {
        let sql = format!("SELECT count() FROM {} WHERE id = {id}", self.table);
        let query = self.ch.query(&sql).fetch_one::<u64>();
        match tokio::time::timeout(Duration::from_secs(2), query).await {
            Ok(r) => r.map(|n| n > 0).map_err(|e| e.to_string()),
            Err(_) => Err("probe timed out".into()),
        }
    }

    /// Spawns observation of one committed marker.
    pub fn observe(
        &self,
        id: i64,
        committed: tokio::time::Instant,
        deadline: Duration,
    ) -> tokio::task::JoinHandle<MarkerSample> {
        let probe = self.clone();
        tokio::spawn(async move {
            observe_marker(id, committed, Duration::from_millis(100), deadline, || {
                let p = probe.clone();
                async move { p.visible(id).await }
            })
            .await
        })
    }
}

/// What one bounded source write phase did.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Drive {
    pub offered_rate: f64,
    pub seconds: f64,
    pub scheduled: u64,
    /// Not written: the writer was more than one second behind schedule.
    pub dropped: u64,
    pub committed: u64,
    pub rolled_back: u64,
    pub ambiguous: u64,
    pub achieved_rate: f64,
    pub scheduling_delay_ms: Vec<f64>,
    pub markers: Vec<MarkerSample>,
}

/// Writes seeded transactions to pipeline `i` at `rate` per second for
/// `duration` (open loop, one writer) and a marker every `marker_every`.
/// A zero `marker_deadline` writes no markers (destination outages).
pub async fn drive(
    fx: &Fixture,
    i: usize,
    w: &mut Workload,
    rate: f64,
    duration: Duration,
    marker_every: Duration,
    marker_deadline: Duration,
) -> Drive {
    let mut d = Drive { offered_rate: rate, seconds: duration.as_secs_f64(), ..Drive::default() };
    let probe = fx.marker_probe(i);
    let start = tokio::time::Instant::now();
    let period = Duration::from_secs_f64(1.0 / rate.max(0.001));
    let mut next_marker = start;
    let mut pending = Vec::new();
    let mut n = 0u64;
    loop {
        let scheduled = start + period.mul_f64(n as f64);
        if scheduled.duration_since(start) >= duration {
            break;
        }
        n += 1;
        tokio::time::sleep_until(scheduled).await;
        d.scheduled += 1;
        let late = tokio::time::Instant::now().duration_since(scheduled);
        if late > Duration::from_secs(1) {
            d.dropped += 1;
            continue;
        }
        d.scheduling_delay_ms.push(late.as_secs_f64() * 1e3);
        let tx = w.next_tx();
        match fx.commit(i, &tx).await {
            Commit::Committed => {
                d.committed += 1;
                w.settle(&tx, Commit::Committed, None);
            }
            Commit::RolledBack => {
                d.rolled_back += 1;
                w.settle(&tx, Commit::RolledBack, None);
            }
            Commit::Ambiguous => {
                d.ambiguous += 1;
                let rb = fx.read_back(i, &tx).await;
                w.settle(&tx, Commit::Ambiguous, rb);
            }
        }
        if !marker_deadline.is_zero() && tokio::time::Instant::now() >= next_marker {
            next_marker += marker_every;
            let (id, tx) = w.marker();
            if fx.apply(i, w, &tx).await == Some(true) {
                pending.push(probe.observe(id, tokio::time::Instant::now(), marker_deadline));
            }
        }
    }
    d.achieved_rate = d.committed as f64 / start.elapsed().as_secs_f64();
    for p in pending {
        if let Ok(sample) = p.await {
            d.markers.push(sample);
        }
    }
    d
}

/// Upper visibility bounds of the markers that were seen, ms.
pub fn visible_ms(markers: &[MarkerSample]) -> Vec<f64> {
    markers.iter().filter_map(|m| m.first_hit_ms).collect()
}

/// CPU seconds and resident memory of a process, from `ps`.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Resources {
    pub cpu_s: f64,
    pub rss_kb: u64,
}

pub fn resources(pid: Option<u32>) -> Option<Resources> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=,time=", "-p", &pid?.to_string()])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let mut parts = text.split_whitespace();
    let rss_kb = parts.next()?.parse().ok()?;
    // [[dd-]hh:]mm:ss[.ss]
    let time = parts.next()?;
    let (days, rest) =
        time.split_once('-').map_or((0.0, time), |(d, r)| (d.parse().unwrap_or(0.0), r));
    let cpu_s = rest.split(':').fold(0.0, |acc, p| acc * 60.0 + p.parse::<f64>().unwrap_or(0.0))
        + days * 86_400.0;
    Some(Resources { cpu_s, rss_kb })
}
