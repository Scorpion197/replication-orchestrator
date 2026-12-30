# Failure matrix (M7, F01-F30)

Run: `scripts/chaos.sh --out target/evidence/chaos-m7` on 2026-12-28. Result: 30 PASS, 0 FAIL, 0 INCONCLUSIVE, 0 UNSUPPORTED.

- Machine: Apple M1, 8 cores, 16 GB, macOS (Darwin 27.2.0 arm64), Docker Desktop, debug build.
- Code: revision `91407ac` plus the uncommitted M7 working tree; rustc 1.100.1; ETL `35c8881`.
- Images: postgres 18.1, clickhouse-server 26.4, toxiproxy 2.12.0.
- Evidence: `target/evidence/chaos-m7/<ID>/` (record, logs), `evidence.jsonl`, `summary.md`, `manifest.json`.

## How to read it

- **PASS** means every listed test passed with its own assertions, and the fault was observed where the test can observe it. A test that cannot prove the fault landed reports INCONCLUSIVE, never PASS (T24).
- **Result kind** says what ran: `real_etl` (real worker processes and ETL against the Compose stack), `fake_runtime` (real control plane, fake replication), `synthetic_catalog` (store or catalog only). They are never added together.
- Many scenarios reuse M3-M6 tests that already inject that exact fault. New M7 tests are in `chaos_m7.rs` (F15, F21-F23, F25-F27) and `seeded_m7.rs` (F30).
- "Blocked" can be the expected safe outcome (F14, F15, F24): the check is that the blocker is explicit and nothing unsafe ran.

## Results

| ID | Scenario | Class | Result kind | Expected | Observed | Tests | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| F01 | Controller dies after intent commit, before reconciliation | convergence | synthetic_catalog | a surviving or restarted controller finds the committed intent; a duplicate request is one mutation | all 3 test(s) passed with their assertions | `distributed::c05_intent_committed_before_a_crash_is_dispatched_after_restart`, `api_pg::db08_committed_intent_is_discovered_without_notification`, `api_pg::m6_c01_c03_one_key_through_two_replicas_is_one_mutation` | **PASS** |
| F02 | Controller dies after durable claim, before send | convergence | real_etl | another replica reclaims the same command after expiry; one run | all 1 test(s) passed with their assertions | `e2e_m6::e04_crash_at_the_claim_seam_sends_nothing_and_is_recovered` | **PASS** |
| F03 | Dispatcher dies after possible send, before the receipt | convergence | real_etl | the same immutable command is replayed; no invented non-delivery | all 2 test(s) passed with their assertions | `e2e_m6::e05_crash_after_the_worker_received_the_command_yields_one_run`, `distributed::c06_dispatch_persisted_then_crash_before_or_after_delivery` | **PASS** |
| F04 | Worker processes a command but the reply is dropped | convergence | fake_runtime | one logical admission | all 2 test(s) passed with their assertions | `m6::c19_lost_reply_after_admission_yields_one_run`, `agent::w05_replayed_start_after_a_lost_reply_returns_the_same_run` | **PASS** |
| F05 | Paused dispatcher resumes after claim expiry | convergence | fake_runtime | worker ordering rejects the obsolete command | all 2 test(s) passed with their assertions | `m6::e06_paused_dispatcher_cannot_start_after_a_newer_stop`, `m6::u05_late_start_from_one_replica_after_anothers_stop_barrier` | **PASS** |
| F06 | Older worker snapshot delayed after a newer one | convergence | synthetic_catalog | stale sequence or incarnation rejected | all 2 test(s) passed with their assertions | `pg::m6_c22_c23_observations_are_ordered_and_the_recovery_blocker_is_sticky`, `distributed::c09_superseded_messages_cannot_override_current_state` | **PASS** |
| F07 | Two controllers race for the last execution or source unit | convergence | synthetic_catalog | no oversubscription | all 3 test(s) passed with their assertions | `pg::m4_c01_concurrent_placements_claim_the_last_worker_units`, `pg::m4_c02_placements_on_different_workers_share_the_last_source_quota`, `pg::m5_c05_holds_compete_for_the_last_unit_and_count_as_executions` | **PASS** |
| F08 | Concurrent Start/Stop and idempotent replays via different controllers | convergence | synthetic_catalog | newer intent wins; stale replay does not reapply | all 3 test(s) passed with their assertions | `pg::m6_c04_distinct_conditional_intents_serialize_by_generation`, `pg::m6_c01_c02_concurrent_requests_with_one_key_commit_once`, `pg::m6_c03_c05_lost_response_and_old_retry_replay_the_historical_outcome` | **PASS** |
| F09 | All controllers stopped while workers are healthy | dependency_unavailable | real_etl | replication continues; management unavailable; one restart recovers | all 1 test(s) passed with their assertions | `e2e_m6::e11_all_replicas_stop_replication_continues_one_restart_recovers` | **PASS** |
| F10 | Shared orchestration DB unavailable | dependency_unavailable | real_etl | readiness false; no unacknowledged mutation; workers independent | all 3 test(s) passed with their assertions | `e2e_m6::e07_e12_store_isolation_refuses_mutations_and_replication_continues`, `api_pg::db09_unavailable_store_never_acknowledges_or_dispatches`, `e2e::e08_orchestration_db_outage` | **PASS** |
| F11 | One controller loses store connectivity | convergence | real_etl | healthy replicas progress; the isolated one commits nothing | all 1 test(s) passed with their assertions | `e2e_m6::e07_e12_store_isolation_refuses_mutations_and_replication_continues` | **PASS** |
| F12 | Asymmetric controller-to-worker partition | safe_blocking | fake_runtime | ordered observations; unknown is not death | all 2 test(s) passed with their assertions | `m6::e08_replica_cut_off_from_a_worker_reports_shared_observations_and_sends_nothing`, `e2e::e06_e07_partition_from_one_worker` | **PASS** |
| F13 | Worker management path partitioned, data paths intact | safe_blocking | real_etl | replication continues; no start elsewhere | all 1 test(s) passed with their assertions | `e2e_m5::e07_management_partition_keeps_replicating_and_never_takes_over` | **PASS** |
| F14 | Worker crashes while streaming | safe_blocking | real_etl | explicit recovery or blocker; no automatic relocation | all 3 test(s) passed with their assertions | `e2e::e09_e10_worker_replacement_needs_explicit_recovery`, `e2e_m5::e09_e10_crash_recovery_needs_complete_evidence`, `handover::m5_c13_missed_heartbeats_alone_never_move_a_pipeline` | **PASS** |
| F15 | Worker crashes during initial sync | safe_blocking | real_etl | blocked until recovery; upstream copy recovery with the same identity | blocked as "worker_recovery_required"; recovered and converged: true; same apply slot: true | `chaos_m7::f15_worker_crash_during_initial_sync` | **PASS** |
| F16 | Controller dies during origin retirement | convergence | real_etl | workflow resumes with required evidence | all 2 test(s) passed with their assertions | `e2e_m6::e09_replicas_crash_during_retirement_and_after_cutover`, `handover::m5_c08_controller_restart_recovers_the_same_hold` | **PASS** |
| F17 | Controller dies after verified retirement, before cutover | convergence | real_etl | one cutover; origin not resurrected | all 2 test(s) passed with their assertions | `e2e_m6::e09_replicas_crash_during_retirement_and_after_cutover`, `handover::m5_c16_restart_after_cutover_resumes_on_the_new_assignment` | **PASS** |
| F18 | Controller dies after cutover, before target start | convergence | fake_runtime | current assignment recovered; no second cutover | all 2 test(s) passed with their assertions | `handover::m5_c16_restart_after_cutover_resumes_on_the_new_assignment`, `pg::m6_c24_cutover_supersedes_the_old_assignments_pending_commands` | **PASS** |
| F19 | Delayed origin start or late completion after retirement | convergence | fake_runtime | retired authority and stale results rejected | all 3 test(s) passed with their assertions | `handover::m5_c17_old_outcomes_cannot_touch_the_new_assignment`, `handover::m5_w05_late_start_for_the_retired_assignment_is_rejected`, `agent::m5_w05_late_starts_with_any_intent_generation_are_refused` | **PASS** |
| F20 | Cancellation or new intent during handover | convergence | fake_runtime | irreversible boundary kept; accounting correct | all 3 test(s) passed with their assertions | `handover::m5_c20_stop_during_retirement_applies_only_to_the_new_assignment`, `handover::m5_c06_cancel_before_retirement_releases_the_hold_once`, `handover::m5_c07_cancel_is_refused_once_retirement_may_have_escaped` | **PASS** |
| F21 | Destination path outage | dependency_unavailable | real_etl | no acknowledged progress during the outage; convergence after | flush advanced during outage: false; converged Some(551.04525ms) after restore; run kept: true | `chaos_m7::f21_destination_outage` | **PASS** |
| F22 | Source connection outage | dependency_unavailable | real_etl | same slot, no recopy, convergence | same slots true; no recopy true; converged true; run kept true | `chaos_m7::f22_source_outage` | **PASS** |
| F23 | ETL state store unavailable | dependency_unavailable | real_etl | failure or recovery surfaced; no invented checkpoint or retry | run survived and converged after Some(552.27225ms) | `chaos_m7::f23_state_store_unavailable` | **PASS** |
| F24 | Missing or incompatible recovery prerequisite | safe_blocking | real_etl | explicit blocker; no destructive slot action | all 2 test(s) passed with their assertions | `e2e_m5::e14_missing_apply_slot_blocks_resume_without_a_new_slot`, `handover::m5_c11_bad_recovery_evidence_is_refused` | **PASS** |
| F25 | Prometheus, Grafana and trace backend unavailable | dependency_unavailable | real_etl | control and data plane unaffected | ready true; converged true; intent and run unchanged true | `chaos_m7::f25_t28_telemetry_unavailable` | **PASS** |
| F26 | Read-only diagnostic query fails | dependency_unavailable | real_etl | unknown, not zero; nothing released | withheld values on failure: true; error series ["ro_collector_errors_total{group=\"catalog\",class=\"unavailable\"} 1"]; catalog unchanged true | `chaos_m7::f26_diagnostic_query_failure`, `lib::collector::tests::t04_failed_or_stale_collection_exports_no_values` | **PASS** |
| F27 | Management proxy unavailable | dependency_unavailable | real_etl | direct replicas and CDC continue | proxy down 10552 ms; direct mutation 202; CDC converged true | `chaos_m7::f27_management_proxy_unavailable` | **PASS** |
| F28 | Controller graceful shutdown under load | convergence | real_etl | others continue; no worker reinitialization | all 1 test(s) passed with their assertions | `e2e_m6::e14_graceful_shutdown_of_one_replica_under_load` | **PASS** |
| F29 | Known terminal failure during concurrent reconciliation | safe_blocking | fake_runtime | generation-correlated error kept; no unapproved retry | all 4 test(s) passed with their assertions | `m6::u04_duplicate_start_after_terminal_failure_does_not_restart`, `distributed::c13_unrecorded_terminal_failure_suppresses_restart`, `e2e::e11_terminal_failure_survives_controller_restart`, `e2e_m4::e10_terminal_failure_releases_the_unit_and_keeps_the_quota` | **PASS** |
| F30 | Repeated fault storm with bounded retry | convergence | fake_runtime | bounded retries; no starvation; invariants hold | 1 apply attempts and 39 of 900 offered polls in 3569 ms; healthy pipeline converged within Some(2) rounds each time | `seeded_m7::f30_fault_storm_is_bounded_and_does_not_starve`, `seeded_m7::seeded_adversarial_run` | **PASS** |

## Notes on specific results

- **F21.** While ClickHouse was paused, ETL's acknowledged position did not advance, and the run was not replaced. This matches the expected direction; it does not prove the same for every destination failure.
- **F22, F23.** The run survived the outage and converged after unpause, with the same slots and no initial recopy.
- **F15.** The crash during initial sync blocks as `worker_recovery_required`. After explicit recovery the same apply slot is reused.
- **F25, F26.** Telemetry and collector failures changed no intent and no run. The collector withheld its values and reported an `unavailable` error.
- **F27.** With the proxy down for about 10.6 s, a mutation sent straight to a replica got 202 and CDC kept converging.
- **F30.** 150 fault rounds on 3 replicas sent 1 apply attempt and 39 of 900 offered polls to the flapping worker. The healthy pipeline converged within 2 rounds each time.

## Limitations

- One run per scenario. A pass shows the behaviour happened here; it does not bound how often a race could go the other way.
- Real-ETL scenarios have no exact effect witness. Overlap safety there rests on the M5 protocol and the single active slot consumer; fake-runtime scenarios check it exactly.
- Single orchestration database and single proxy; their own failure is tested as an outage, not a failover.
- ETL restarts an interrupted table copy from the start; the destination table is rewritten by upstream, not by the orchestrator
- in-process transport and MemStore; the PostgreSQL claim path is covered by ro-store m6 tests
- the proxy is a single process in this deployment: a single point of failure for the user-facing endpoint
