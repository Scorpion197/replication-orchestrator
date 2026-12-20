use super::*;

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

fn worker(id: &str, limit: u32, reserved: u32, sources: &[&str]) -> WorkerSnapshot {
    WorkerSnapshot {
        id: id.into(),
        blocker: None,
        effective_limit: limit,
        reserved,
        sources: set(sources),
        destinations: set(&["ch"]),
        states: set(&["state"]),
    }
}

fn source(id: &str, budget: u32, reserved: u32) -> SourceSnapshot {
    SourceSnapshot { cluster_id: id.into(), budget, reserved, blocked: None }
}

fn request(id: &str, profile: &str, cluster: &str, demand: u32) -> Request {
    Request {
        pipeline_id: id.into(),
        source_profile: profile.into(),
        destination_profile: "ch".into(),
        state_profile: "state".into(),
        source_cluster_id: Some(cluster.into()),
        slot_demand: demand,
    }
}

fn east() -> Vec<SourceSnapshot> {
    vec![source("pg-east", 6, 0), source("pg-west", 6, 0)]
}

fn chosen(d: &Decision) -> &str {
    match d {
        Decision::Place(c) => &c.worker_id,
        Decision::NoFit(f) => panic!("expected a placement, got {f:?}"),
    }
}

fn no_fit(d: &Decision) -> &NoFit {
    match d {
        Decision::NoFit(f) => f,
        Decision::Place(c) => panic!("expected no fit, got {c:?}"),
    }
}

#[test]
fn s01_empty_roster_has_no_eligible_worker() {
    let d = place(&request("p", "east", "pg-east", 2), &[], &east());
    assert!(matches!(no_fit(&d), NoFit::NoEligibleWorker { rejections } if rejections.is_empty()));
}

#[test]
fn s02_ties_break_by_worker_id_whatever_the_input_order() {
    let r = request("p", "east", "pg-east", 2);
    let a = worker("worker-a", 2, 0, &["east"]);
    let b = worker("worker-b", 2, 0, &["east"]);
    assert_eq!(chosen(&place(&r, &[a.clone(), b.clone()], &east())), "worker-a");
    assert_eq!(chosen(&place(&r, &[b, a], &east())), "worker-a");
}

#[test]
fn s03_lowest_projected_utilization_wins() {
    let r = request("p", "east", "pg-east", 2);
    // a: 2/2 = 100%, b: 3/4 = 75%.
    let workers = [worker("worker-a", 2, 1, &["east"]), worker("worker-b", 4, 2, &["east"])];
    let d = place(&r, &workers, &east());
    assert_eq!(chosen(&d), "worker-b");
    let Decision::Place(choice) = d else { unreachable!() };
    assert_eq!(choice.projected, Utilization { numerator: 3, denominator: 4 });
}

#[test]
fn s04_full_or_zero_limit_workers_are_ineligible() {
    let r = request("p", "east", "pg-east", 2);
    let workers = [worker("worker-a", 2, 2, &["east"]), worker("worker-b", 0, 0, &["east"])];
    let d = place(&r, &workers, &east());
    let NoFit::WaitingForCapacity { rejections } = no_fit(&d) else { panic!("{d:?}") };
    assert_eq!(rejections["worker-b"], Rejection::NoCapacity { reserved: 0, limit: 0 });
}

#[test]
fn s05_blocked_workers_are_excluded_with_reasons() {
    let r = request("p", "east", "pg-east", 2);
    let blockers = [
        WorkerBlocker::Unreachable,
        WorkerBlocker::Stale,
        WorkerBlocker::ProtocolIncompatible,
        WorkerBlocker::Draining,
        WorkerBlocker::RecoveryRequired,
    ];
    let workers: Vec<_> = blockers
        .iter()
        .enumerate()
        .map(|(i, b)| WorkerSnapshot {
            blocker: Some(b.clone()),
            ..worker(&format!("w{i}"), 4, 0, &["east"])
        })
        .collect();
    let d = place(&r, &workers, &east());
    let NoFit::NoEligibleWorker { rejections } = no_fit(&d) else { panic!("{d:?}") };
    assert_eq!(rejections.len(), 5);
    assert_eq!(rejections["w3"], Rejection::Blocked { blocker: WorkerBlocker::Draining });
    let mut healthy = workers;
    healthy.push(worker("w9", 1, 0, &["east"]));
    assert_eq!(chosen(&place(&r, &healthy, &east())), "w9");
}

#[test]
fn s06_missing_profiles_exclude_a_worker_with_spare_capacity() {
    let r = request("p", "west", "pg-west", 2);
    let mut no_state = worker("worker-b", 4, 0, &["west"]);
    no_state.states.clear();
    let workers = [worker("worker-a", 4, 0, &["east"]), no_state];
    let d = place(&r, &workers, &east());
    let NoFit::IncompatibleProfiles { rejections } = no_fit(&d) else { panic!("{d:?}") };
    assert_eq!(
        rejections["worker-b"],
        Rejection::MissingProfiles { profiles: vec!["state:state".into()] }
    );
}

#[test]
fn s07_exact_worker_capacity_boundary() {
    let r = request("p", "east", "pg-east", 1);
    assert_eq!(chosen(&place(&r, &[worker("a", 3, 2, &["east"])], &east())), "a");
    assert!(matches!(
        no_fit(&place(&r, &[worker("a", 3, 3, &["east"])], &east())),
        NoFit::WaitingForCapacity { .. }
    ));
}

#[test]
fn s08_exact_source_quota_boundary() {
    let workers = [worker("a", 10, 0, &["east"])];
    let r = request("p", "east", "pg-east", 2);
    assert_eq!(chosen(&place(&r, &workers, &[source("pg-east", 6, 4)])), "a");
    let d = place(&r, &workers, &[source("pg-east", 6, 5)]);
    assert_eq!(
        no_fit(&d),
        &NoFit::WaitingForSourceBudget {
            source_cluster_id: "pg-east".into(),
            required: 2,
            available: 1
        }
    );
}

#[test]
fn s09_profiles_of_one_cluster_share_its_quota() {
    // Two source profiles (different databases) resolve to one cluster.
    let workers = [worker("a", 4, 0, &["east-db1"]), worker("b", 4, 0, &["east-db2"])];
    let mut sources = vec![source("pg-east", 4, 0)];
    let queue = [
        request("p1", "east-db1", "pg-east", 2),
        request("p2", "east-db2", "pg-east", 2),
        request("p3", "east-db2", "pg-east", 2),
    ];
    let mut ws = workers.to_vec();
    let decisions = plan(&queue, &mut ws, &mut sources);
    assert_eq!(chosen(&decisions[0]), "a");
    assert_eq!(chosen(&decisions[1]), "b");
    assert!(matches!(no_fit(&decisions[2]), NoFit::WaitingForSourceBudget { .. }));
    assert_eq!(sources[0].reserved, 4);
}

#[test]
fn s10_a_full_source_does_not_block_another() {
    let mut workers = vec![worker("a", 4, 0, &["east", "west"])];
    let mut sources = vec![source("pg-east", 2, 2), source("pg-west", 2, 0)];
    let queue = [request("p1", "east", "pg-east", 2), request("p2", "west", "pg-west", 2)];
    let d = plan(&queue, &mut workers, &mut sources);
    assert!(matches!(no_fit(&d[0]), NoFit::WaitingForSourceBudget { .. }));
    assert_eq!(chosen(&d[1]), "a");
}

#[test]
fn s11_the_policy_only_sees_unbound_requests() {
    // Bound pipelines never enter `place`; their admission is per-worker.
    // Charging them through `plan` would be wrong, so the coordinator filters
    // them; here: an empty queue leaves the snapshot untouched.
    let mut workers = vec![worker("a", 1, 1, &["east"]), worker("b", 4, 0, &["east"])];
    let mut sources = east();
    assert!(plan(&[], &mut workers, &mut sources).is_empty());
    assert_eq!((workers[0].reserved, workers[1].reserved), (1, 0));
}

#[test]
fn s12_invalid_declarations_are_blockers() {
    let workers = [worker("a", 4, 0, &["east"])];
    let mut r = request("p", "east", "pg-east", 2);
    r.source_cluster_id = None;
    assert!(matches!(
        no_fit(&place(&r, &workers, &east())),
        NoFit::InvalidResourceDeclaration { .. }
    ));
    let r = request("p", "east", "pg-north", 2);
    assert!(matches!(
        no_fit(&place(&r, &workers, &east())),
        NoFit::InvalidResourceDeclaration { .. }
    ));
    let r = request("p", "east", "pg-east", 0);
    assert!(matches!(
        no_fit(&place(&r, &workers, &east())),
        NoFit::InvalidResourceDeclaration { .. }
    ));
    let mut blocked = east();
    blocked[0].blocked = Some("profile mapping changed".into());
    let r = request("p", "east", "pg-east", 2);
    assert!(matches!(no_fit(&place(&r, &workers, &blocked)), NoFit::SourceBlocked { .. }));
    let over = [source("pg-east", 2, 4)];
    assert!(matches!(no_fit(&place(&r, &workers, &over)), NoFit::SourceBudgetExceeded { .. }));
}

#[test]
fn s13_observed_runs_are_not_counted_twice_and_untracked_runs_block() {
    let (count, blocker) = accounting(&set(&["p1", "p2"]), &set(&["p1"]));
    assert_eq!((count, blocker), (2, None));
    let (count, blocker) = accounting(&set(&["p1"]), &set(&["p1", "rogue"]));
    assert_eq!(count, 1);
    assert_eq!(
        blocker,
        Some(WorkerBlocker::InventoryInconsistent("untracked executions: rogue".into()))
    );
    assert_eq!(effective_limit(4, Some(2)), 2);
    assert_eq!(effective_limit(4, None), 0, "no fresh report, no capacity");
}

#[test]
fn s14_extreme_inputs_stay_exact_and_deterministic() {
    let r = request("p", "east", "pg-east", 1);
    let workers = [
        worker("a", u32::MAX, u32::MAX - 1, &["east"]),
        worker("b", u32::MAX - 1, u32::MAX - 2, &["east"]),
        worker("c", 1, 0, &["east"]),
    ];
    // a: MAX/MAX = 1, b: (MAX-1)/(MAX-1) = 1, c: 1/1 = 1 -> tie -> "a".
    assert_eq!(chosen(&place(&r, &workers, &[source("pg-east", u32::MAX, 0)])), "a");
    let big = Utilization { numerator: u32::MAX, denominator: 1 };
    let small = Utilization { numerator: 1, denominator: u32::MAX };
    assert!(small < big);
    let full = [worker("a", u32::MAX, u32::MAX, &["east"])];
    assert!(matches!(no_fit(&place(&r, &full, &east())), NoFit::WaitingForCapacity { .. }));
}
