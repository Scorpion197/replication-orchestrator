//! Measurement on one harness monotonic clock: marker visibility bounds and
//! an open-loop request scheduler.

use std::{future::Future, time::Duration};

use serde::{Deserialize, Serialize};
use tokio::{task::JoinSet, time::Instant};

/// One marker visibility sample, all times relative to the source commit
/// acknowledgment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarkerSample {
    pub marker: i64,
    /// Last probe that did not see it (lower bound), if any.
    pub last_miss_ms: Option<f64>,
    /// First probe that saw it (upper bound).
    pub first_hit_ms: Option<f64>,
    pub probes: u32,
    pub probe_errors: u32,
    pub interval_ms: f64,
    /// Deadline passed without a hit: kept as an unresolved sample.
    pub timed_out: bool,
}

impl MarkerSample {
    /// `(lower, upper)` bounds of visibility. The lower bound is unknown
    /// (`None`) when the first probe already saw the marker.
    pub fn bounds(&self) -> (Option<f64>, Option<f64>) {
        (self.last_miss_ms, self.first_hit_ms)
    }
}

/// Polls `probe` (true = visible) from `committed` until it sees the marker
/// or `deadline` passes. A probe error is neither a hit nor a miss.
pub async fn observe_marker<F, Fut>(
    marker: i64,
    committed: Instant,
    interval: Duration,
    deadline: Duration,
    mut probe: F,
) -> MarkerSample
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, String>>,
{
    let mut sample = MarkerSample {
        marker,
        last_miss_ms: None,
        first_hit_ms: None,
        probes: 0,
        probe_errors: 0,
        interval_ms: interval.as_secs_f64() * 1e3,
        timed_out: false,
    };
    let ms = |at: Instant| at.duration_since(committed).as_secs_f64() * 1e3;
    loop {
        // The probe's issue time bounds a miss; its completion bounds a hit.
        let issued = Instant::now();
        let result = probe().await;
        let done = Instant::now();
        sample.probes += 1;
        match result {
            Ok(true) => {
                sample.first_hit_ms = Some(ms(done));
                return sample;
            }
            Ok(false) => sample.last_miss_ms = Some(ms(issued)),
            Err(_) => sample.probe_errors += 1,
        }
        if done.duration_since(committed) >= deadline {
            sample.timed_out = true;
            return sample;
        }
        tokio::time::sleep(interval).await;
    }
}

/// How one scheduled request ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Ok,
    /// A proven rejection, for example 409.
    Rejected,
    Failed,
    TimedOut,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OpenLoopReport {
    pub offered_rate: f64,
    pub duration_s: f64,
    pub scheduled: u64,
    pub issued: u64,
    /// Not issued: the in-flight bound was full at the scheduled time.
    pub dropped: u64,
    pub ok: u64,
    pub rejected: u64,
    pub failed: u64,
    pub timed_out: u64,
    pub achieved_rate: f64,
    /// Actual issue minus scheduled time, ms.
    pub scheduling_delay_ms: Vec<f64>,
    /// Completion minus scheduled time, ms (includes queueing: no coordinated omission).
    pub latency_ms: Vec<f64>,
    /// Completion minus actual issue, ms.
    pub service_ms: Vec<f64>,
}

/// Issues `op(i)` at a constant rate whatever earlier requests do. Requests
/// that would exceed `max_in_flight` are counted as dropped.
pub async fn open_loop<F, Fut>(
    rate: f64,
    duration: Duration,
    max_in_flight: usize,
    mut op: F,
) -> OpenLoopReport
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Outcome> + Send + 'static,
{
    let mut report = OpenLoopReport {
        offered_rate: rate,
        duration_s: duration.as_secs_f64(),
        ..Default::default()
    };
    let start = Instant::now();
    let period = Duration::from_secs_f64(1.0 / rate.max(1e-6));
    let mut set: JoinSet<(Outcome, f64, f64, f64)> = JoinSet::new();
    let mut i = 0u64;
    loop {
        let scheduled = start + period.mul_f64(i as f64);
        if scheduled.duration_since(start) >= duration {
            break;
        }
        tokio::time::sleep_until(scheduled).await;
        while let Some(done) = set.try_join_next() {
            record(&mut report, done);
        }
        report.scheduled += 1;
        if set.len() >= max_in_flight {
            report.dropped += 1;
        } else {
            let issued = Instant::now();
            report.issued += 1;
            let fut = op(i);
            set.spawn(async move {
                let outcome = fut.await;
                let done = Instant::now();
                let ms = |d: Duration| d.as_secs_f64() * 1e3;
                (outcome, ms(issued - scheduled), ms(done - scheduled), ms(done - issued))
            });
        }
        i += 1;
    }
    while let Some(done) = set.join_next().await {
        record(&mut report, done);
    }
    let elapsed = start.elapsed().as_secs_f64();
    report.achieved_rate = (report.ok + report.rejected) as f64 / elapsed.max(1e-9);
    report
}

fn record(
    report: &mut OpenLoopReport,
    done: Result<(Outcome, f64, f64, f64), tokio::task::JoinError>,
) {
    let Ok((outcome, delay, latency, service)) = done else {
        report.failed += 1;
        return;
    };
    match outcome {
        Outcome::Ok => report.ok += 1,
        Outcome::Rejected => report.rejected += 1,
        Outcome::Failed => report.failed += 1,
        Outcome::TimedOut => report.timed_out += 1,
    }
    report.scheduling_delay_ms.push(delay);
    report.latency_ms.push(latency);
    report.service_ms.push(service);
}
