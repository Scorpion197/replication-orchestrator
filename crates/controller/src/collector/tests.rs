use super::*;
use ro_store::diag::SlotRow;

const STALE: Duration = Duration::from_secs(15);

fn catalog() -> CatalogSnapshot {
    let mut c = CatalogSnapshot::default();
    c.pipelines.insert(("running".into(), "admitted".into()), 2);
    c.pipelines.insert(("stopped".into(), "stopped".into()), 1);
    c.pending.insert("command_ready".into(), (0, None));
    c.pending.insert("admission_queue".into(), (3, Some(42.5)));
    c.workers.insert("worker-a".into(), (2, 1, 1));
    c.sources.insert("pg-east".into(), (6, 4));
    c.observations.insert("fresh".into(), 2);
    c.observed_running =
        vec![("pg-east".into(), "ro_orders".into()), ("pg-east".into(), "ro_users".into())];
    c
}

fn slot(name: &str, active: bool, restart: Option<i64>, flush: Option<i64>) -> SlotRow {
    SlotRow {
        slot_name: name.into(),
        active,
        wal_status: Some("reserved".into()),
        restart_distance: restart,
        flush_distance: flush,
    }
}

fn source(slots: Vec<SlotRow>, id: &str) -> SourceSnapshot {
    SourceSnapshot {
        system_identifier: Some(id.into()),
        in_recovery: false,
        wal_position: Some(1_000_000),
        slots,
    }
}

fn groups(now: Instant) -> BTreeMap<String, GroupState> {
    let mut g = BTreeMap::new();
    let mut c = GroupState::default();
    c.record(Ok(Data::Catalog(catalog())), Duration::from_millis(5), now);
    g.insert("catalog".to_owned(), c);
    let mut s = GroupState::default();
    let slots = vec![
        slot("supabase_etl_apply_ro_orders", true, Some(4_096), Some(1_024)),
        slot("supabase_etl_table_sync_ro_orders_16384", false, None, None),
    ];
    s.record(Ok(Data::Source(source(slots, "7400"))), Duration::from_millis(3), now);
    g.insert("source:pg-east".to_owned(), s);
    g
}

fn value(text: &str, series: &str) -> Option<f64> {
    text.lines().find(|l| l.starts_with(series)).and_then(|l| l.rsplit(' ').next()?.parse().ok())
}

#[test]
fn t03_t15_shared_gauges_are_exported_once_with_holds_separate() {
    let now = Instant::now();
    let text = render(&groups(now), now, STALE);
    assert_eq!(value(&text, "ro_collector_up{group=\"catalog\"}"), Some(1.0));
    assert_eq!(
        value(&text, "ro_catalog_worker_execution_reserved_units{worker=\"worker-a\"}"),
        Some(1.0)
    );
    assert_eq!(value(&text, "ro_catalog_worker_target_hold_units{worker=\"worker-a\"}"), Some(1.0));
    assert_eq!(value(&text, "ro_catalog_worker_capacity_units{worker=\"worker-a\"}"), Some(2.0));
    assert_eq!(value(&text, "ro_catalog_source_reserved_units{source=\"pg-east\"}"), Some(4.0));
    assert_eq!(text.matches("# TYPE ro_catalog_pipelines gauge").count(), 1);
    assert_eq!(text.lines().filter(|l| l.starts_with("ro_catalog_source_quota_units")).count(), 1);
}

#[test]
fn t04_failed_or_stale_collection_exports_no_values() {
    let now = Instant::now();
    let mut g = groups(now);
    let state = g.get_mut("catalog").unwrap();
    state.record(Err(DiagError::new("timeout", "query timed out")), Duration::from_secs(2), now);
    let text = render(&g, now, STALE);
    assert_eq!(value(&text, "ro_collector_up{group=\"catalog\"}"), Some(0.0));
    assert!(text.contains("ro_collector_errors_total{group=\"catalog\",class=\"timeout\"} 1"));
    assert!(text.contains("ro_collector_last_success_timestamp_seconds{group=\"catalog\"}"));
    assert!(!text.contains("ro_catalog_pipelines"), "no last-good values after a failure");
    assert!(!text.contains("ro_catalog_pending_work"));
    // Expected slots need the catalog: unknown without it.
    assert!(!text.contains("ro_source_expected_slots_missing"));

    // A good but old snapshot is stale.
    let g = groups(now);
    let later = now + STALE + Duration::from_secs(1);
    let text = render(&g, later, STALE);
    assert_eq!(value(&text, "ro_collector_up{group=\"catalog\"}"), Some(0.0));
    assert!(!text.contains("ro_catalog_pipelines"));
    assert!(value(&text, "ro_collector_snapshot_age_seconds{group=\"catalog\"}").unwrap() > 15.0);
}

#[test]
fn t05_empty_healthy_queue_differs_from_failed_collection() {
    let now = Instant::now();
    let text = render(&groups(now), now, STALE);
    assert_eq!(value(&text, "ro_catalog_pending_work{work_kind=\"command_ready\"}"), Some(0.0));
    assert_eq!(
        value(&text, "ro_catalog_oldest_pending_seconds{work_kind=\"command_ready\"}"),
        Some(0.0)
    );
    assert_eq!(
        value(&text, "ro_catalog_oldest_pending_seconds{work_kind=\"admission_queue\"}"),
        Some(42.5)
    );
    let mut g = groups(now);
    g.get_mut("catalog").unwrap().record(
        Err(DiagError::new("unavailable", "connection failed")),
        Duration::ZERO,
        now,
    );
    let failed = render(&g, now, STALE);
    assert!(value(&failed, "ro_catalog_pending_work{work_kind=\"command_ready\"}").is_none());
}

#[test]
fn t06_null_or_invalid_positions_are_unknown_not_zero() {
    let now = Instant::now();
    let mut g = BTreeMap::new();
    let mut s = GroupState::default();
    let slots = vec![slot("supabase_etl_apply_ro_orders", false, None, Some(-5))];
    let mut snapshot = source(slots, "7400");
    snapshot.wal_position = None;
    s.record(Ok(Data::Source(snapshot)), Duration::ZERO, now);
    g.insert("source:pg-east".to_owned(), s);
    let text = render(&g, now, STALE);
    assert!(text.contains("ro_source_slots{source=\"pg-east\",kind=\"apply\",activity=\"inactive\",health=\"reserved\"} 1"));
    assert!(!text.contains("ro_source_max_restart_distance_bytes"), "{text}");
    assert!(!text.contains("ro_source_max_flush_distance_bytes"));
    assert!(!text.contains("ro_source_wal_generation_bytes_total"));
}

#[test]
fn t07_a_changed_source_lineage_is_refused_and_clusters_stay_separate() {
    let now = Instant::now();
    let mut g = groups(now);
    let mut west = GroupState::default();
    west.record(
        Ok(Data::Source(source(
            vec![slot("supabase_etl_apply_ro_w", true, Some(10), Some(5))],
            "9900",
        ))),
        Duration::ZERO,
        now,
    );
    g.insert("source:pg-west".to_owned(), west);
    let text = render(&g, now, STALE);
    assert_eq!(
        value(&text, "ro_source_max_restart_distance_bytes{source=\"pg-east\"}"),
        Some(4_096.0)
    );
    assert_eq!(
        value(&text, "ro_source_max_restart_distance_bytes{source=\"pg-west\"}"),
        Some(10.0)
    );

    // pg-east now answers with another system identifier.
    let east = g.get_mut("source:pg-east").unwrap();
    east.record(Ok(Data::Source(source(vec![], "1234"))), Duration::ZERO, now);
    let text = render(&g, now, STALE);
    assert_eq!(value(&text, "ro_collector_up{group=\"source:pg-east\"}"), Some(0.0));
    assert!(text.contains("class=\"lineage\""));
    assert!(value(&text, "ro_source_max_restart_distance_bytes{source=\"pg-east\"}").is_none());
    // The next collection starts the new lineage.
    let east = g.get_mut("source:pg-east").unwrap();
    east.record(Ok(Data::Source(source(vec![], "1234"))), Duration::ZERO, now);
    let text = render(&g, now, STALE);
    assert_eq!(value(&text, "ro_collector_up{group=\"source:pg-east\"}"), Some(1.0));
}

#[test]
fn t08_t09_only_apply_slots_of_running_pipelines_are_expected() {
    let now = Instant::now();
    let text = render(&groups(now), now, STALE);
    // ro_users runs but has no apply slot; the removed table-sync slot of
    // ro_orders is not expected.
    assert_eq!(value(&text, "ro_source_expected_slots_missing{source=\"pg-east\"}"), Some(1.0));
    // A stopped pipeline keeps its quota: reserved 4 of 6 with one running.
    assert_eq!(value(&text, "ro_catalog_source_quota_units{source=\"pg-east\"}"), Some(6.0));
    assert!(text.contains("kind=\"table_sync\",activity=\"inactive\""));
}

#[test]
fn collector_section_is_validated() {
    let mut config = crate::config::AppConfig::from_toml_str(&sample()).unwrap();
    assert!(validate(&config).is_empty(), "{:?}", validate(&config));
    config.collector.as_mut().unwrap().timeout_ms = 10_000;
    assert!(!validate(&config).is_empty());
}

fn sample() -> String {
    r#"
[store]
host = "127.0.0.1"
database = "orchestrator"
user = "orchestrator"

[source_clusters.pg-east]
managed_slot_budget = 4
profiles = ["source-local"]

[profiles.source.source-local]
host = "127.0.0.1"
database = "source_db"
user = "replicator"

[collector]
listen = "127.0.0.1:9470"
store_user = "ro_collector"

[collector.sources.pg-east]
profile = "source-local"
user = "ro_diag"
"#
    .to_owned()
}
