//! Summaries that only report percentiles the sample count supports.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Summary {
    pub count: usize,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub mean: Option<f64>,
    /// Needs at least 5 samples.
    pub p50: Option<f64>,
    /// Needs at least 20 samples.
    pub p95: Option<f64>,
    /// Needs at least 100 samples.
    pub p99: Option<f64>,
    /// Every value, when there are fewer than 20.
    pub values: Option<Vec<f64>>,
}

/// Nearest-rank percentile of sorted values.
fn rank(sorted: &[f64], p: f64) -> f64 {
    let idx = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[idx.clamp(1, sorted.len()) - 1]
}

impl Summary {
    pub fn of(samples: &[f64]) -> Self {
        let mut sorted: Vec<f64> = samples.iter().copied().filter(|v| v.is_finite()).collect();
        sorted.sort_by(f64::total_cmp);
        let n = sorted.len();
        if n == 0 {
            return Self::default();
        }
        Self {
            count: n,
            min: sorted.first().copied(),
            max: sorted.last().copied(),
            mean: Some(sorted.iter().sum::<f64>() / n as f64),
            p50: (n >= 5).then(|| rank(&sorted, 50.0)),
            p95: (n >= 20).then(|| rank(&sorted, 95.0)),
            p99: (n >= 100).then(|| rank(&sorted, 99.0)),
            values: (n < 20).then(|| sorted.clone()),
        }
    }

    /// `p50 / p95 / p99 (n)` with `-` for unsupported ranks.
    pub fn short(&self, unit: &str) -> String {
        if self.count == 0 {
            return "no samples".into();
        }
        let f = |v: Option<f64>| v.map_or("-".to_owned(), |v| format!("{v:.1}"));
        if self.count < 5 {
            let values: Vec<String> =
                self.values.iter().flatten().map(|v| format!("{v:.1}")).collect();
            return format!("values {} {unit} (n={})", values.join(", "), self.count);
        }
        format!(
            "p50 {} / p95 {} / p99 {} {unit} (n={})",
            f(self.p50),
            f(self.p95),
            f(self.p99),
            self.count
        )
    }
}

/// Mean and relative spread over repetitions.
pub fn variation(values: &[f64]) -> Option<(f64, f64)> {
    if values.len() < 2 {
        return None;
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let var = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (values.len() - 1) as f64;
    Some((mean, if mean == 0.0 { 0.0 } else { var.sqrt() / mean }))
}
