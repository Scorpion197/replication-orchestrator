use std::{collections::HashSet, time::Duration};

use super::*;

#[test]
fn t01_catalog_names_types_and_units_follow_the_schema() {
    let mut seen = HashSet::new();
    for m in CATALOG {
        assert!(seen.insert(m.name), "{} declared twice", m.name);
        assert!(m.name.starts_with("ro_"), "{}", m.name);
        assert!(!m.help.is_empty(), "{} has no help", m.name);
        match m.kind {
            Kind::Counter => assert!(m.name.ends_with("_total"), "{}", m.name),
            Kind::Gauge | Kind::Histogram => assert!(!m.name.ends_with("_total"), "{}", m.name),
        }
        if m.unit == "seconds" {
            assert!(m.name.ends_with("_seconds"), "{}", m.name);
        }
        if m.unit == "bytes" {
            assert!(m.name.contains("_bytes"), "{}", m.name);
        }
        if m.name.ends_with("_seconds") {
            assert_eq!(m.unit, "seconds", "{}", m.name);
        }
        for l in m.labels {
            assert!(ALLOWED_LABELS.contains(l), "{}: label {l} not allowed", m.name);
            assert!(!FORBIDDEN_LABELS.contains(l), "{}: label {l} forbidden", m.name);
        }
    }
}

/// Series of `name` in an exposition (one per label set, histogram parts
/// counted once).
fn series(text: &str, name: &str) -> HashSet<String> {
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split_whitespace().next())
        .filter(|s| s.starts_with(name))
        .map(|s| {
            let base = s.split('{').next().unwrap_or(s);
            let base = base.trim_end_matches("_bucket").trim_end_matches("_count");
            let base = base.trim_end_matches("_sum");
            let labels = s
                .split_once('{')
                .map(|(_, l)| {
                    l.trim_end_matches('}')
                        .split(',')
                        .filter(|p| !p.starts_with("le="))
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .unwrap_or_default();
            format!("{base}{{{labels}}}")
        })
        .collect()
}

#[test]
fn t02_t10_bounded_series_and_aggregatable_histograms() {
    let telemetry = install().expect("metrics enabled in tests");
    // Many distinct commands, pipelines and errors: the labels stay fixed.
    for i in 0..1_000 {
        let error = format!("connection to 10.0.0.{i} refused for pipeline p-{i} (password=s{i})");
        let class = error_class(&error);
        inc(DISPATCH_ATTEMPTS_TOTAL, &[("command_kind", "apply"), ("result", class)]);
        observe(
            DISPATCH_DURATION_SECONDS,
            &[("command_kind", "apply")],
            Duration::from_millis(i % 50),
        );
        http_request("POST", "/v1/pipelines/{id}/start", 202, Duration::from_millis(3));
    }
    let text = telemetry.render();
    assert_eq!(series(&text, DISPATCH_ATTEMPTS_TOTAL).len(), 1, "{text}");
    assert_eq!(series(&text, DISPATCH_DURATION_SECONDS).len(), 1);
    assert_eq!(series(&text, HTTP_REQUESTS_TOTAL).len(), 1);
    for forbidden in ["p-1", "10.0.0", "password", "s42"] {
        assert!(!text.contains(forbidden), "{forbidden} leaked into metrics");
    }
    // A classic histogram: cumulative buckets ending in +Inf, then sum and count.
    let buckets: Vec<f64> = text
        .lines()
        .filter(|l| l.starts_with("ro_dispatch_duration_seconds_bucket"))
        .map(|l| l.rsplit(' ').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(buckets.len(), DURATION_BUCKETS.len() + 1, "{text}");
    assert!(buckets.windows(2).all(|w| w[0] <= w[1]), "buckets are cumulative");
    assert_eq!(*buckets.last().unwrap(), 1_000.0);
    assert!(text.contains("ro_dispatch_duration_seconds_count{command_kind=\"apply\"} 1000"));
    assert!(text.contains("# TYPE ro_dispatch_attempts_total counter"));
    assert!(text.contains("process_resident_memory_bytes"), "process metrics exported");
}

#[test]
fn t12_error_text_maps_to_fixed_classes() {
    let classes = ["timeout", "unavailable", "permission", "unsupported", "other"];
    for text in [
        "operation timed out; outcome unknown",
        "error connecting to postgres://user:secret@db/x",
        "permission denied for table workers",
        "function pg_control_system() does not exist",
        "password authentication failed for user \"bob\" with password hunter2",
    ] {
        let class = error_class(text);
        assert!(classes.contains(&class));
        assert!(!class.contains("secret") && !class.contains("hunter2"));
    }
}

#[test]
fn status_and_method_labels_are_bounded() {
    assert_eq!(status_class(202), "2xx");
    assert_eq!(status_class(428), "4xx");
    assert_eq!(status_class(503), "5xx");
    assert_eq!(method_label("PATCH"), "other");
    assert!(lookup(CONTROLLER_READY).is_some());
}
