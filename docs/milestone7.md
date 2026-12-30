# Replication Orchestrator — Milestone 7: Observability, Benchmarks and Chaos Testing

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Ready for implementation after Milestone 6 acceptance  
**Specification version:** 1.0  
**Predecessors:** [Milestone 4 — Replication-aware placement](milestone4.md) · [Milestone 5 — Safe recovery and handover](milestone5.md) · [Milestone 6 — Highly available control plane](milestone6.md)

> Demonstrate, with reproducible evidence, how the orchestrator behaves under sustained replication load, concurrent management requests, component crashes, network partitions and ambiguous outcomes. Make replication progress, resource pressure, management convergence and recovery blockers observable without making the data plane depend on the monitoring system.

## 1. Motivation

M1–M6 built a replication-aware control plane around Supabase ETL: persistent operator intent, independent workers, transactional placement, safe relocation and multiple interchangeable controller processes.

The final milestone is not about adding another distributed component to the critical path. It is about showing that the existing mechanism is correct within its stated assumptions, identifying where it stops making progress, and quantifying its operational cost.

A compelling engineering portfolio should answer questions such as:

- What happens to CDC when every controller is unavailable?
- How quickly can a surviving controller reconcile an already committed operation?
- What happens when a worker disappears but its external effects cannot be proven quiescent?
- How much WAL may accumulate while replication is stopped or lagging?
- How does the controller behave at high catalog cardinality or when placement capacity is exhausted?
- What evidence distinguishes a healthy pipeline, an unknown pipeline and a pipeline that is definitively blocked?
- What guarantees come from PostgreSQL, Supabase ETL, the destination and the orchestrator respectively?

### 1.1 Relationship to Supabase ETL

The orchestrator owns management workflows, not the replication protocol. Source PostgreSQL enforces exclusive active consumption of a logical replication slot. Supabase ETL performs initial sync, logical decoding, checkpointing and destination application according to the pinned upstream implementation.

Continue using these components rather than implementing a second replication/checkpoint authority. ETL workers must not require continuous control-plane access to replicate. The observability system must not become a prerequisite for replication either.

M5's retirement, incarnation and external-effect quiescence conditions remain mandatory. A dashboard, a green health check, an expired claim or an inactive replication slot is not authorization for a new worker to start consuming a previously used pipeline.

## 2. Scope and exit condition

### 2.1 In scope

- Prometheus-compatible metrics from controllers and workers; bounded read-only source and orchestration-state collectors.
- Structured, correlated logs; tracing for important distributed management workflows.
- Dashboards for management availability, worker execution, replication progress, slot/WAL pressure, handover and recovery.
- Actionable alert rules and troubleshooting runbooks.
- A deterministic source workload and destination logical-state verifier.
- Repeatable performance experiments with the real ETL runtime and synthetic control-plane catalog benchmarks.
- Deterministic and seeded randomized failure injection across independent controller/worker processes, databases and network paths.
- Regression and invariant validation across all earlier milestones.
- A public-repository-ready architecture explanation, benchmark report, failure matrix, quickstart and demonstration.

### 2.2 Out of scope

- Reimplementing logical decoding, snapshotting, checkpointing, or destination delivery.
- A replacement for Kubernetes, a new consensus algorithm, database HA or cross-region orchestration.
- Automatic worker takeover based on telemetry, missed heartbeats, slot inactivity or expired controller claims.
- Destructive recovery, forced backend termination, slot dropping/advancement, checkpoint resetting or automatic resnapshot.
- An exactly-once claim, a production SLA, arbitrary-version upgrade guarantees or a production security certification.
- A general-purpose observability SaaS, frontend application or public metrics endpoint.

### 2.3 Exit condition

From a documented local environment, run three controller replicas and multiple real ETL workers. Demonstrate steady replication; kill and restart controllers; inject delayed or uncertain RPC delivery; isolate a worker and exercise planned handover with the required M5 evidence. Observe source/destination outages and backlog recovery where supported.

For each required scenario, record the injected fault, observable behavior, invariant checks, logical data verification, elapsed intervals and an explicit result. Unsupported recovery must be visibly blocked, not counted as successful failover. A different engineer must be able to reproduce the experiments and understand the remaining limitations.

## 3. Architecture

```mermaid
flowchart LR
    Client[Management client] --> Proxy[Local management proxy]
    Proxy --> A[Controller A]
    Proxy --> B[Controller B]
    Proxy --> C[Controller C]
    A & B & C --> Store[(Orchestration PostgreSQL)]
    A & B & C --> W1[Worker 1 / ETL]
    A & B & C --> W2[Worker 2 / ETL]
    W1 & W2 --> Src[(Source PostgreSQL)]
    W1 & W2 --> State[(ETL durable state)]
    W1 & W2 --> Dst[(ClickHouse)]
    Src --> Collector[Read-only diagnostic collector]
    Store --> Collector
    Prom[Prometheus] -. scrape .-> A & B & C
    Prom -. scrape .-> W1 & W2
    Prom -. scrape .-> Collector
    Grafana[Grafana / alerting] --> Prom
    Harness[Workload and fault harness] --> Client
    Harness --> Src
    Harness --> Dst
```

Dotted scrape edges are diagnostic only. Optional OpenTelemetry export is asynchronous and independent of reconciliation. The harness injects faults through test-only mechanisms and should not be part of the production runtime.

### 3.1 Responsibilities

| Component | Responsibility |
| --- | --- |
| Controller | Record local request, reconciliation, transaction, claim, dispatch and observation outcomes. |
| Worker | Record local runtime, run lifecycle and available upstream ETL telemetry without changing ETL semantics. |
| Diagnostic collector | Read bounded catalog aggregates and source diagnostics; report collection freshness and health. |
| Prometheus | Scrape independent instances and evaluate metrics/alerts; not authoritative state. |
| Grafana | Present operational views; never dispatch recovery actions. |
| Trace/log exporter | Correlate individual operations across process boundaries; drop or buffer within limits on failure. |
| Benchmark harness | Generate reproducible management and source workloads; measure end-to-end outcomes. |
| Chaos harness | Inject controlled faults, gather evidence, restore infrastructure and evaluate invariants. |
| Logical verifier | Compare source and destination using the pinned destination's supported current-state semantics. |

### 3.2 Suggested workspace

```text
replication-orchestrator/
├── crates/
│   ├── common/
│   ├── replication/
│   ├── worker/
│   ├── controller/
│   ├── store/
│   ├── protocol/
│   ├── scheduler/
│   └── telemetry/           # Shared metric and tracing conventions
├── config/
├── migrations/
├── observability/
│   ├── prometheus/
│   │   ├── prometheus.yml
│   │   └── alerts.yml
│   ├── grafana/
│   │   ├── provisioning/
│   │   └── dashboards/
│   └── otel/                # If external trace export is enabled
├── tests/
│   ├── integration/
│   ├── e2e/
│   ├── chaos/
│   └── fixtures/
├── benchmarks/
│   ├── scenarios/
│   ├── runner/
│   ├── results/
│   └── README.md
├── docs/
│   ├── milestone7.md
│   ├── architecture.md
│   ├── guarantees.md
│   ├── handover-safety.md
│   ├── benchmark-report.md
│   ├── failure-matrix.md
│   └── runbooks/
└── docker-compose.yml
```

This layout is illustrative; reuse existing crates and fixtures. Prefer Rust/Tokio, existing tracing instrumentation, Prometheus and Grafana. A lightweight local fault proxy (for example Toxiproxy) is sufficient for TCP-path tests; test-only deterministic synchronization points are needed for precise transaction/RPC races. Avoid adding Kafka, a service mesh, a separate metrics authority or another mandatory database.

## 4. Operational contract

Before instrumenting anything, map each observation to its owner and semantics.

| Signal | What it can establish | What it cannot establish |
| --- | --- | --- |
| Committed catalog | Desired state, authorized assignment, durable reservation/hold, command state, persisted blockers | Whether an unreachable process or an in-flight external effect has stopped |
| Controller readiness | Ability of one replica to serve management with compatible configuration/store | Whether replication is healthy or another controller has finished a workflow |
| Accepted worker observation | Reported state for the correlated incarnation, assignment, generation and sequence | Present state forever, or independent fencing of remote writes |
| PostgreSQL slot activity | Activity of the individual slot at observation time | Absence of all old ETL work, guaranteed destination consistency or permission to hand over |
| Confirmed flush LSN | Position acknowledged to source for a logical slot under upstream semantics | Last query-visible destination state or exactly-once delivery |
| Destination test marker | Visibility of that specific logical marker | Completeness of all preceding or concurrent logical changes |
| Metrics/logs/traces | Diagnostic trends and correlated investigation | Authority, immutable proof of every event or an automatic recovery decision |

### 4.1 Distinguish observed, unknown and blocked

- **Observed:** A fresh, accepted observation is available; expose its provenance and age.
- **Unknown:** Required observation is missing, stale or unavailable. Do not turn missing data into a healthy status or zero backlog.
- **Blocked:** An authoritative workflow record identifies a recovery prerequisite that is not satisfied. Preserve this across telemetry failure or controller restart.

Use existing domain state names in the API. These are diagnostic categories, not an additional lifecycle state machine.

### 4.2 Safety remains unchanged

- Do not use any metric, alert, tracing span or logging message as an admission/fencing credential.
- No forced release of a source quota or worker reservation because a collector cannot reach a component.
- Keep source reservation, execution reservation and target handover hold distinct.
- A temporary controller claim is not an exclusive worker execution lease.
- Handover requires the exact retirement and verified resource-quiescence evidence defined in M5.
- No additional mutable checkpoint/LSN store in the monitoring service.
- Healthy admitted replication continues independently of controller and telemetry availability, subject to its own data-plane dependencies.

## 5. Instrumentation requirements

### 5.1 Management endpoints

Expose an internal `/metrics` endpoint on each controller/worker or an equivalent internal listener. Keep `/healthz` and `/readyz` semantics from M6. A metrics exporter being down must not make a controller unready when its normal M6 prerequisites are satisfied.

Scrape controllers directly rather than scraping a random controller via the management proxy. Scrape workers by their configured service targets. Do not expose metrics, test controls or administrative diagnostics publicly.

### 5.2 Metric design

Use consistent names, units and types. Counter names end in `_total`; durations use seconds; sizes use bytes. Record outcomes consistently, distinguish retries from logical commands and distinguish attempts from completed operations.

Labels must be bounded by configuration or a fixed enum:

- Suitable: route template, method, result class, operation kind, lifecycle phase, known blocker code, canonical source alias (bounded fixture), resource kind.
- Unsuitable: raw URLs, arbitrary error text, SQL, pipeline IDs on fleet-wide metrics, command IDs, UUID run/assignment IDs, trace IDs, LSN strings, boot incarnation IDs or customer IDs.

Scrape target identity provides the instance dimension. Use logs/API/traces for detailed per-pipeline investigation. Document any deliberate per-source series cap. Calculate the maximum time-series count for the configured fleet, including histogram buckets and label combinations.

### 5.3 Proposed controller metric catalog

Names below are the proposed contract. If the repository already has equivalent metrics, preserve compatible names or provide a mapping.

| Metric (prefix `ro_`) | Type | Bounded labels / meaning |
| --- | --- | --- |
| `ro_http_requests_total` | Counter | method, route, result; includes failures/timeouts handled by server |
| `ro_http_request_duration_seconds` | Histogram | route, method; server-side duration |
| `ro_intent_mutations_total` | Counter | operation, result (committed, replayed, rejected, uncertain, etc.) |
| `ro_reconcile_attempts_total` | Counter | result; local reconciliation attempts |
| `ro_reconcile_duration_seconds` | Histogram | result |
| `ro_store_transactions_total` | Counter | operation, result |
| `ro_store_transaction_duration_seconds` | Histogram | operation |
| `ro_store_retries_total` | Counter | reason (serialization, deadlock, contention, etc.) |
| `ro_dispatch_attempts_total` | Counter | command_kind, result; not unique command count |
| `ro_dispatch_duration_seconds` | Histogram | command_kind; RPC duration |
| `ro_claim_reclaims_total` | Counter | work_kind; recovery of eligible claims |
| `ro_observations_total` | Counter | result (accepted, stale, unauthorized, transport_error, etc.) |
| `ro_controller_ready` | Gauge | 1 or 0, local readiness |
| `ro_controller_db_available` | Gauge | diagnostic availability from bounded checks |

A counter increment after a database commit may be lost if the process crashes before emission; an attempt may be counted multiple times across replay. The catalog and test histories, not metric counters, establish unique committed outcomes.

### 5.4 Shared catalog metrics

Export shared state from one dedicated read-only collector per authoritative store in the reference deployment. Do not sum identical global gauges scraped from three controllers. If the collector is unavailable, the global view is unknown until it recovers. No leader-election or control-plane dependency is required to maintain this diagnostic view.

| Metric | Type | Meaning |
| --- | --- | --- |
| `ro_catalog_pipelines` | Gauge | Aggregated by desired/observed lifecycle category; categories documented |
| `ro_catalog_pending_work` | Gauge | Count by work_kind |
| `ro_catalog_oldest_pending_seconds` | Gauge | Age by work_kind, zero only for an observed empty queue |
| `ro_catalog_handover_workflows` | Gauge | Count by phase and bounded blocker |
| `ro_catalog_oldest_handover_seconds` | Gauge | Age in current phase by phase |
| `ro_catalog_worker_capacity_units` | Gauge | Result by worker pool/profile or bounded worker alias |
| `ro_catalog_worker_execution_reserved_units` | Gauge | Durable execution reservations |
| `ro_catalog_worker_target_hold_units` | Gauge | Durable target handover holds, separately reported |
| `ro_catalog_source_quota_units` | Gauge | Configured slot-budget units per canonical source |
| `ro_catalog_source_reserved_units` | Gauge | Durable logical source allocation per canonical source |
| `ro_catalog_worker_observations` | Gauge | Count by freshness category |
| `ro_catalog_terminal_blockers` | Gauge | Count by bounded reason |

Use a consistent read-only snapshot for related catalog aggregates so resource ratios do not combine contradictory snapshots. Queries should use existing indexes, bounded statements and appropriate permissions. Calculate ages using a consistent database time base; check wall-clock anomalies and never treat age as proof of effect ordering.

### 5.5 Worker and data-plane metrics

| Metric | Type | Requirement |
| --- | --- | --- |
| `ro_worker_runs` | Gauge | Actual local runtimes by lifecycle category, not catalog assignments |
| `ro_worker_run_starts_total` | Counter | Admission outcome by bounded reason |
| `ro_worker_run_exits_total` | Counter | Exit class; distinguish expected and failed |
| `ro_worker_retirement_duration_seconds` | Histogram | Local retirement duration by outcome |
| `ro_worker_command_results_total` | Counter | Command kind/result including duplicates and stale rejection |
| `ro_worker_table_sync_states` | Gauge | Supported upstream table lifecycle counts by state |
| `ro_worker_replication_events_total` | Counter | Only if the pinned ETL exposes an accurately defined event counter |
| `ro_worker_destination_apply_duration_seconds` | Histogram | Only if actual destination operations are instrumentable through supported interfaces |
| `ro_worker_replication_errors_total` | Counter | Bounded error categories observed by worker |

Audit the upstream metrics/tracing interfaces and pinned ETL version before implementing the final three groups. Prefer exposing existing upstream metrics, or clearly documented wrappers, rather than counting the same event twice. Distinguish decoded, attempted, durably acknowledged and query-visible changes. If a signal is not supported or is ambiguous, mark it unsupported in the metrics inventory; never fabricate row throughput from checkpoint advancement.

Include basic process resource telemetry (CPU, RSS, task/thread or pool saturation where available). Do not require per-row logging or a span per replicated message in normal operation.

### 5.6 Source database diagnostics

Use a bounded, read-only collector for configured source clusters. Resolve relevant slots using immutable ETL identity and the pinned naming rules; distinguish apply slots from temporary table-sync slots. Report expected-but-missing, inactive, active and invalid/unusable slots separately when supported.

Example diagnostic query for a PostgreSQL primary with the required permissions (adapt fields to the pinned PostgreSQL version):

```sql
SELECT
    slot_name,
    database,
    active,
    restart_lsn,
    confirmed_flush_lsn,
    pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)
        AS restart_distance_bytes,
    pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)
        AS flush_distance_bytes
FROM pg_replication_slots
WHERE slot_type = 'logical';
```

Filter to managed slots when collecting metrics. Preserve NULL and errors as unknown; validate positions and source identity. Inspect version-specific health columns such as WAL status/invalidation information only when available. Scope comparison to the same verified source lineage; never subtract LSNs across independent source clusters. A primary-only query must fail visibly on an unsupported endpoint rather than return a misleading zero.

| Metric | Meaning |
| --- | --- |
| `ro_source_slots` | Physical managed logical slots by category (kind/activity/health) |
| `ro_source_expected_slots_missing` | Slots required by durable lifecycle but not found; legitimate removed table-sync slots excluded |
| `ro_source_max_restart_distance_bytes` | Largest valid current-WAL-to-restart-LSN distance among managed slots |
| `ro_source_max_flush_distance_bytes` | Largest valid current-WAL-to-confirmed-flush distance |
| `ro_source_wal_generation_bytes_total` | If supported by the pinned version, cluster-wide WAL-generation counter; handle resets |
| `ro_source_disk_available_bytes` | Actual source filesystem headroom when a supported host/storage collector is configured |

An LSN distance is an approximate position difference in bytes, not elapsed replication lag, actual disk usage, or bytes of pipeline-specific data. WAL segments can be shared among slots; do not sum slot distances and report that as retained disk bytes. Compare source quota accounting and observed physical slot counts, but do not assume they are identical. A stopped pipeline can legitimately retain quota and a durable slot.

### 5.7 Freshness and failure behavior

For every shared or remote diagnostic group expose:

- Collector success/failure (and scrape `up`).
- Last successful collection timestamp and sample availability count.
- A documented collection interval, timeout and freshness threshold.
- Explicit error class or unsupported indication; sanitized details in logs.

On a failed refresh, do not export a fabricated zero. If retaining last-good values, clearly indicate their age and gate health/alert expressions on freshness. If a scrape target disappears, distinguish absent signals from zero through scrape health/absence checks. Collector errors must never modify catalog or replication state.

### 5.8 Histograms and overhead

Define bucket boundaries before benchmarking. Example HTTP/RPC durations: 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10 seconds. Use longer buckets for handover and workflow durations, and report overflow if the maximum finite bucket is frequently exceeded.

Aggregate observations, not already computed per-instance percentiles. Example expressions for classic histograms:

```promql
sum(rate(ro_http_requests_total[5m]))

histogram_quantile(
  0.95,
  sum by (le, route) (rate(ro_http_request_duration_seconds_bucket[5m]))
)

sum by (command_kind, result) (rate(ro_dispatch_attempts_total[5m]))
```

Expose sample counts alongside percentiles; do not interpret a percentile calculated from a handful of observations as a reliable tail estimate. Choose a rate window with enough scrapes and consider counter resets. No averaging of p95s across workers or repetitions.

## 6. Structured logs and distributed tracing

### 6.1 Logging contract

Use structured Rust tracing events with levels and a consistent schema. Include when applicable:

- Component, replica/worker identity, process incarnation.
- Pipeline, intent generation, assignment ID/generation, run ID and handover ID.
- Logical command ID, attempt/claim revision, observation sequence and correlated request ID.
- Operation/transition, outcome, bounded error class, timestamp and duration.
- Trace ID/span ID when sampled.

Log committed intent and workflow transitions, dispatch uncertainty, retries, stale-result rejection, accepted retirement/evidence, cutover and runtime exits at meaningful levels. Emit no passwords, tokens, DSNs, raw replicated rows or unredacted query arguments. Rate-limit recurring errors without losing the first blocker or final outcome. Logs are operational evidence, not a durable substitute for authorization records.

### 6.2 Trace boundaries

Instrument API acceptance, store transaction, reconciliation, dispatch, worker command handling and important handover phases. Carry correlation across the existing HTTP/gRPC boundary and through outbox replays. A durable asynchronous replay may use a new trace linked to the original operation rather than pretending the initial span is still running.

A trace showing a sent or timed-out RPC does not prove execution or non-execution. Preserve the stable command identity and the authoritative result separately. Use bounded sampling, asynchronous export and bounded buffering/drops. Do not hold database transactions awaiting export. If traces are disabled, management semantics remain unchanged.

## 7. Dashboards and alerting

### 7.1 Required dashboards

| View | Panels |
| --- | --- |
| Control plane | Ready replicas, API rate/errors/p95/p99, store latency/retries, work backlog + oldest age, command outcomes/reclaims, observation freshness |
| Placement and runtime | Desired vs observed lifecycle counts, worker local runs, execution reservations, target holds, free capacity, source budget use, terminal blockers |
| Replication and source health | Upstream-supported throughput/errors, initial-sync state counts, slot activity/health, max WAL distance, actual disk headroom if available, diagnostic freshness |
| Handover and recovery | Workflows by phase/blocker, oldest phase age, retirement and dispatch durations, conservative blocked cases, completed handovers |
| Benchmark/experiment | Offered vs achieved workload, marker visibility, timeouts, convergence distributions, fault windows, CPU/RSS and backlog trends |

Make unknown or stale data visually distinguishable from healthy zero. Annotate fault injection and restarts in benchmark views. Individual pipeline investigation should use the existing management API and structured logs rather than unbounded pipeline-ID labels.

### 7.2 Alert rules

These are development defaults, not production SLOs. Make thresholds configurable and document the expected action, owner, evaluation window and no-data semantics.

| Alert | Example condition | Operator action |
| --- | --- | --- |
| Controller degraded | Fewer ready replicas than expected for 30s | Check replica and store path; do not restart workers |
| Management unavailable | No ready controllers reachable for 30s | Check proxy, store and direct endpoints; distinguish control from data plane |
| Reconciliation stalled | Fresh nonempty pending queue with age above 60s for 1m | Inspect blockers, durable work and dispatcher activity |
| Worker observation stale | Required accepted observation older than configured timeout | Investigate connection/incarnation; status unknown; no forced takeover |
| Handover blocked | Blocker persists or phase exceeds configured expected window | Follow evidence-based M5 recovery runbook |
| Worker capacity pressure | Execution reservations + target holds near configured bound | Review placement, healthy capacity and workload; never release uncertain reservations |
| Source quota pressure | Source reservations near configured budget | Review requested pipelines and managed slot workload |
| WAL distance increasing | Fresh maximum restart distance exceeds environment-specific warning or growth threshold | Inspect lag and actual disk; reduce bounded test workload |
| Source disk critical | Measured disk headroom below configured limit | Stop load injection, preserve slots/checkpoints, investigate |
| Replication errors | Sustained increase in supported error counter | Inspect ETL/table state and destination availability |
| Telemetry missing | Scrape unavailable or collector snapshot stale | Restore monitoring; mark health unknown |

For a queue age alert, an intentionally blocked handover is diagnostically distinct from a possibly stuck eligible operation. Avoid alert storms by grouping and using bounded labels; include a link or reference to the relevant runbook. Do not implement alert-triggered worker restart or failover.

## 8. Service-level indicators and measurement semantics

Report three independent axes rather than one generic uptime number.

| Indicator | Definition |
| --- | --- |
| Management request availability | Timely valid responses / all attempted valid management probes, from an external client. Record failures, timeouts and expected conflicts separately. |
| Durable mutation outcome | Accepted/committed logical requests, proven rejections and unresolved outcomes; reconcile ambiguous responses via stable idempotency key and catalog. |
| Management convergence | Time from request submission (or separately observed commit) until the operation-specific authoritative condition is observed. |
| Replication visibility | Time from successful source commit acknowledgment until a marker is first query-visible in ClickHouse under documented logical semantics. |
| Replication convergence | After a bounded source workload quiesces, time until all expected logical values and deletions match. |
| Recovery duration | Time from observed fault injection/restoration until the relevant service signal, committed operation or marker returns. Specify which endpoint. |
| WAL headroom / backlog | Position distances, growth and measured filesystem headroom, with freshness. |

Operation-specific convergence targets: Start reaches the existing runtime-ready condition; Stop reaches the existing confirmed-stop condition; handover completes its durable state machine with required evidence and target status (or remains safely blocked). HTTP 202/200, slot active or worker process alive does not necessarily mean data has caught up.

### 8.1 Timing method

Use one harness monotonic clock for issue, source commit acknowledgment, observation probes and fault markers; do not subtract unrelated machine wall clocks. When measuring an event by polling, record the last unsuccessful probe and first successful probe, including polling interval and query duration. Observed visibility is bounded by the measurement method; not an exact internal apply timestamp. A marker already visible at the first probe has an unknown lower bound within the observed interval. A source transaction with an ambiguous commit response needs explicit read-back verification and a separate timing category.

Record totals, completed, failed, unresolved and timed-out samples. Do not discard censored operations from reports or equate timeout with non-execution. Report p50/p95/p99 only with sample counts sufficient to interpret them; otherwise show individual durations/ranges. Use fixed observation deadlines that do not authorize any lifecycle change.

### 8.2 Data correctness verifier

Use a deterministic source fixture with stable primary keys and versioned values. Seed initial rows before starting ETL. Use seeded insert/update/delete workloads, transactional multi-row changes and a distinct marker fixture included in the publication. Track expected logical results of successfully committed transactions, including retries/ambiguous commits verified from the source.

After quiescing writes, take a stable source view and compare **all** expected destination keys and values, including deletions, using the destination query semantics verified for the pinned ETL/ClickHouse mapping. Report missing, unexpected and stale keys, not only total row count or a final marker. Use consistent fixtures for fresh runs and bounded post-recovery convergence windows. Maintain the pipeline/upstream ID, state namespace, source/publication and destination mapping during failures of a single run.

At-least-once replay and physical duplicate rows can occur. Do not require physically unique ClickHouse rows unless the configured upstream/destination contract guarantees it. Record logical correctness independently of physical storage amplification. Absence of divergence in a test does not prove exactly-once delivery or absence of all possible lost events.

## 9. Benchmark design

### 9.1 Reproducibility

Every run must have a manifest with:

- Git revision, working-tree status, Rust toolchain, lockfile, pinned ETL revision and PostgreSQL/ClickHouse container versions.
- Hardware, OS, CPU/memory limits, storage type, configured network delays, service topology and connection-pool sizes.
- Catalog size, source/worker counts, capacity and source slot budgets, table sizes, publication and relevant ETL batching/sync settings.
- Workload seed, operation distribution, offered rate, scheduling strategy, warmup, sample duration and timeout values.
- Prometheus collection/sampling configuration and generated artifacts.
- Fault timing and eligibility evidence for fault runs.

Use separate namespaces for independent runs and ensure initial conditions are comparable. Never reset a pipeline or drop a slot during a recovery experiment to make results look successful. Cleanup after the complete fixture is evaluated is separate and must use the documented test-only lifecycle.

### 9.2 Reference workloads

Start small; increase only where the environment has adequate WAL/disk/CPU headroom. The numbers below are starting points, not required performance targets.

| ID | Scenario | Suggested parameters |
| --- | --- | --- |
| B01 | Real ETL baseline | One controller, one worker, one pipeline; initial sync of 10k–100k rows and steady CDC |
| B02 | Concurrent replication | Three controllers, two or three workers; 3–6 independent compatible pipelines subject to actual slot budgets |
| B03 | Management throughput | Open-loop read/mutation workload, rotating controller endpoints; synthetic catalog 100/1k/10k records |
| B04 | Control-plane scaling | One vs three controllers with identical data-plane workload and fixed total store pool budget (or report changed budget) |
| B05 | Saturated capacity | Contending placement intents with limited free execution/source units; release valid capacity and measure queue progress |
| B06 | Sustained CDC | Stepped source rates, e.g. 10/100/500 transactions per second if feasible, mixed inserts/updates/deletes and marker probes |
| B07 | Backlog and catch-up | Temporarily interrupt a supported data-plane path, restore it, measure WAL distance, visibility and full logical convergence |
| B08 | Planned relocation | Handover a streaming pipeline under ongoing writes with valid target capacity and retirement evidence |
| B09 | Controller crash under load | Kill a controller during committed work; measure API availability, reconciliation and independent CDC |
| B10 | All controllers unavailable | Stop all controllers for a bounded interval; verify data-plane continuity and later management recovery |
| B11 | Instrumentation overhead | Identical workload with normal telemetry vs reduced/disabled export; compare time, CPU, RSS and throughput |

Synthetic catalog records are not thousands of actual ETL runtimes or slots. Label control-plane-only results accurately. Generate real replication through the pinned ETL engine for data-plane conclusions. Optional comparison against a direct ETL runtime is useful only with equivalent configurations and comparable upstream startup behavior.

### 9.3 Methodology

1. Reset the isolated fixture between independent repetitions through supported test setup.
2. Start services and collect a known healthy baseline. Separate initial snapshot time from streaming.
3. Warm up before measuring (for example 30 seconds; longer if required for a stable baseline).
4. Use a constant offered load and a bounded queue. Independently schedule requests when measuring capacity; record scheduling delays, non-issued/dropped work, latency and actual issued/committed rates. State any closed-loop workloads separately to avoid hiding coordinated omission.
5. Increase load in stages until a predeclared safety limit, throughput plateau, unacceptable queue growth or error threshold. Do not run indefinitely at saturation.
6. Measure steady state for a defined interval (for example 120 seconds), then quiesce writes and perform the logical verifier.
7. Repeat core scenarios at least three times; retain every run and report run-to-run variation.
8. For failure runs, record fault injection/restoration and pre-/during-/post-fault windows with equivalent workload and test fixture.
9. Store raw observations, logs, resource samples and statistical summaries. Include failed and inconclusive runs.

Make hardware limitations visible. A local Docker demonstration is evidence about that configuration only, not a production-scale throughput guarantee.

### 9.4 Required report table

Populate with measured values only. Use N/A for unsupported metrics, and explicitly indicate timeouts/unresolved outcomes.

| Scenario | Topology | Offered / achieved rate | Latency / convergence | Error + timeout count | CPU/RSS | Result |
| --- | --- | --- | --- | --- | --- | --- |
| B01 | Recorded | Measured | Measured | Measured | Measured | Pass/fail/inconclusive |
| B02–B11 | Recorded per run | Measured | Measured | Measured | Measured | Pass/fail/inconclusive |

For handover include phase timing, run/assignment transition, source-slot identity, old effect-quiescence evidence, maximum measured WAL distances and destination catch-up. For controller outage include API failures even if CDC continues. Include chart(s) of throughput vs latency, work age or backlog, and time-aligned fault/recovery observations. Explain bottlenecks from evidence and list alternatives/trade-offs.

## 10. Chaos testing

### 10.1 Fault harness requirements

Implement a test-only orchestrator for fault injection against independent services. It may use Docker Compose process controls, a network fault proxy, mock transport failure at specific boundaries or deterministic synchronization hooks in test builds.

- Each scenario declares topology, preconditions, exact fault trigger, expected safety behavior, expected liveness/blocked condition, time budget, verifier and restoration procedure.
- Demonstrate the fault actually landed at the specified seam. If a process completed its RPC before an intended response-loss injection, that run is inconclusive rather than a pass.
- A process pause is different from a kill; a one-way network failure is different from a full partition. Exercise both where applicable.
- Timeout, expired claim, missing telemetry and apparent process death are not evidence of full external cleanup.
- Run in a disposable, isolated environment only. Preflight source WAL/disk, cap write volume, define watchdogs and bounded durations. Restore injected faults in cleanup even when tests fail. Do not trigger slot invalidation merely to measure failover.
- Make deterministic barriers test-only and impossible to enable accidentally in the normal deployment. Guard fault-control interfaces from untrusted access.
- Preserve the authoritative catalog and actual ETL state throughout each recovery run.

### 10.2 Required fault matrix

| ID | Injection | Required behavior / evidence |
| --- | --- | --- |
| F01 | Controller dies after intent commit, before reconciliation | Surviving replica finds committed work; duplicate client request does not create another intent/run |
| F02 | Controller dies after durable claim, before possible-escape/send | Recover eligible work with correct claim/outbox semantics |
| F03 | Dispatcher dies after possible escape or send, before persisting receipt | Retry same immutable logical command when eligible; do not invent non-delivery |
| F04 | Worker processes command but response is dropped | Reconcile duplicate/result ambiguity safely; one logical admission for that command |
| F05 | Old dispatcher is paused past claim expiry and resumes | Worker/transition ordering rejects obsolete commands; expiry alone never authorizes unsafe change |
| F06 | Older worker snapshot delayed after a newer snapshot | Reject stale generation/incarnation/sequence or observation revision |
| F07 | Two controllers race for last execution or source budget unit | Transactional accounting prevents oversubscription |
| F08 | Concurrent Start/Stop/idempotent replays via different controllers | Newer intent wins through durable ordering; stale replay does not reapply |
| F09 | All controllers stopped while workers healthy | Existing admitted replication continues; management unavailable; no new authority |
| F10 | Shared orchestration DB unavailable | Controller readiness false as appropriate; no unauthoritative mutation; existing workers independent |
| F11 | One controller loses store connectivity, others remain connected | Healthy replicas progress; disconnected replica cannot commit changes |
| F12 | Asymmetric controller-to-worker partition | Accepted observations remain ordered; unknown is not proof of death |
| F13 | Worker management path partitioned, data paths intact | Replication can continue; no unverified handover/start elsewhere |
| F14 | Worker crashes while streaming | Apply pinned M5 evidence rules; either verified recovery or explicit blocker; no automatic unsafe relocation |
| F15 | Worker crashes during initial sync | Follow upstream supported recovery; preserve durable table state and identity; no unsupported reset |
| F16 | Controller dies during origin retirement | Resume durable workflow without bypassing required evidence |
| F17 | Controller dies after verified retirement, before cutover | Complete eligible cutover once; origin cannot be resurrected |
| F18 | Controller dies after cutover, before target start/receipt | Recover current assignment; ordered target dispatch; no second cutover |
| F19 | Delayed origin Start/late completion after retirement or cutover | Reject retired authority and stale result even when controller claim is reclaimed |
| F20 | Cancellation/new intent during handover | Preserve irreversible retirement boundary and correct capacity accounting |
| F21 | Destination path outage / delayed response | Observe upstream behavior; retain uncertainty; do not infer delivery or safe cleanup from timeout |
| F22 | Source connection outage | Observe slot/WAL and supported upstream recovery; no destructive reset or silent new apply slot for prior completed identity |
| F23 | ETL state-store unavailable/ambiguous outcome | Surface upstream failure or uncertainty; no invented checkpoints or evidence |
| F24 | Missing/incompatible recovery prerequisite | Explicit blocker; simulate or use isolated read-only fixture; no destructive live slot actions |
| F25 | Prometheus/Grafana/trace backend unavailable | Data plane and control plane remain independent; missing telemetry visible after recovery |
| F26 | Read-only diagnostic query fails or times out | Unknown/stale signal; no fabricated zero; no resource release |
| F27 | Management proxy unavailable | Measure user-facing API outage separately; direct healthy controllers and ETL may continue |
| F28 | Controller graceful shutdown/restart under load | Remaining replicas continue; fresh incarnation; no worker reinitialization |
| F29 | Worker returns a known terminal failure during concurrent reconciliation | Preserved generation-correlated error; no unapproved retry/admission |
| F30 | Repeated fault storm with bounded retry/backoff | No retry storm or starvation beyond documented conditions; pending work observable; invariants preserved |

Classify each scenario as expected convergence, expected safe blocking or loss of availability under an explicit dependency failure. If upstream behavior prevents a particular recovery, demonstrate the safe blocked behavior and document the upstream dependency. If the expected invariant fails, do not relabel the scenario to pass.

### 10.3 Seeded adversarial interleavings

After deterministic tests, build a small randomized test runner with fixed seeds. Mix management intents, duplicate requests, controller process pauses/restarts, delayed observations/RPC replies and short controlled partitions. Start with e.g. 10 seeds and 20–100 bounded actions per seed; keep action/fault logs and replay the failing seed with the same barrier configuration. A seed alone may not reproduce OS scheduling; record explicit synchronization gates and observed order where relevant.

Check invariants at committed transitions and after each quiescent checkpoint. Separate liveness after restoring required dependencies from safety while partitions remain. No proof of distributed correctness follows solely from a finite random run.

## 11. Correctness oracle and evidence

### 11.1 Invariant checks

Reuse M1–M6 automated domain, protocol and database tests. Add a test observer that reads committed catalog snapshots and correlated worker execution histories. Use actual admission/retirement/effect-completion witnesses at deterministic test seams where possible. Snapshots can miss brief overlap; do not claim no overlap based on periodic polling alone.

| ID | Assertion |
| --- | --- |
| I01 | At most one current authorized assignment per pipeline; historical retired assignments never become current again. |
| I02 | No command admitted outside its authorized incarnation/assignment/intent scope and ordering. |
| I03 | A replayed/superseded logical command cannot create an unauthorized additional run. |
| I04 | Cutover occurs only after committed M5 retirement and verified external-effect evidence; no overlapping unauthorized origin/target effects. |
| I05 | Execution reservations plus target holds fit each worker budget; source reservations fit canonical source quotas. |
| I06 | Stop/uncertainty does not release durable source quota merely due to inactivity. |
| I07 | Newer committed intent and terminal blockers are not erased by stale responses or metric loss. |
| I08 | Upstream replication identity and durable namespace remain stable during supported recovery; no silent fresh completed-pipeline copy. |
| I09 | Committed command payload/identity is immutable; claim expiry cannot prove non-delivery. |
| I10 | Slot/LSN observations and diagnostics cannot alter scheduling, retirement, retry authorization or checkpoints. |
| I11 | Healthy data-plane runs do not depend on controller or telemetry connectivity. |
| I12 | Expected logical source/destination values converge after restoration where supported; otherwise expose blocker and do not claim convergence. |
| I13 | All recovery timeouts, ambiguous outcomes and unavailable evidence remain visible rather than converted into a success. |

For an external-effect invariant, combine the existing protocol/transaction proof obligation with deterministic tests and pinned upstream investigation. A finite event history can establish the recorded test behavior, not a universal proof; if there is no trustworthy witness for an effect boundary, state the gap explicitly.

### 11.2 Evidence matrix

For every automated/chaos scenario produce a machine-readable record and human summary:

```text
scenario_id, run_id, seed, git_revision, topology
preconditions, injected_fault, observed_fault_window
expected_outcome, actual_outcome, invariant_results
request_counts, timing_observations, logical_verification
artifact_paths, limitations, final_status
```

Use statuses PASS, FAIL, INCONCLUSIVE and UNSUPPORTED. A safe blocked outcome can be PASS if that is the declared behavior and the safety evidence is valid. A failed injection is INCONCLUSIVE. UNSUPPORTED must explain what the pinned component cannot provide and how the orchestrator prevents unsafe recovery. No core M1–M6 guarantee may be quietly marked unsupported to obtain a passing release.

## 12. Operational runbooks

Write concise runbooks with symptoms, diagnostic steps, allowed actions, prohibited actions and verification. Every runbook should direct operators to durable state and explicit M5 procedures rather than interpreting monitoring signals as proof.

| Runbook | Required workflow |
| --- | --- |
| Source WAL growth | Inspect fresh slot positions, pinned slot lifecycle, WAL/headroom and ETL errors. Reduce test write rate or stop workload. Preserve slot/checkpoint. Escalate if required WAL is unavailable. |
| Initial sync stalled | Inspect supported table state, upstream error, source/destination and state-store health. Retry only under existing supported intent/lifecycle semantics. Verify actual table progress and data. |
| Worker unknown | Inspect accepted observation age, incarnation, network path and runtime evidence. Keep reservations. No cross-worker Start without M5 authorization. |
| Management DB outage | Check proxy/direct endpoints and store availability. Reject or resolve ambiguous management mutations by idempotency key after store returns. Verify CDC independently. |
| Handover blocked | Identify phase and exact missing prerequisites; inspect correlated retirement/evidence records. Use supported recovery or remain blocked. Never reset state to force success. |
| Queue/capacity saturation | Inspect eligible pending work, claims, retry delays, source demand, execution reservations and holds. Add compatible capacity or remove workload through supported lifecycle actions. |
| Destination/source outage | Diagnose data-plane dependencies and supported ETL behavior. Verify logical convergence once restored; do not infer completeness from a slot signal. |
| Telemetry outage | Mark monitoring unavailable, check direct health/API and read-only diagnostics. Restore collection and validate freshness, with no autonomous lifecycle changes. |

## 13. Functional requirements

| ID | Requirement |
| --- | --- |
| FR01 | All controller and worker instances expose internally scrapeable metrics. |
| FR02 | Each metric has a documented owner, type, unit, bounded labels and semantics. |
| FR03 | Shared catalog state is exported once per authoritative store in the reference deployment. |
| FR04 | Source diagnostics are read-only, scoped, bounded and version-compatible. |
| FR05 | Unknown, stale, unavailable and zero have distinct diagnostic handling. |
| FR06 | All significant management operations have structured correlated logs. |
| FR07 | Trace/correlation context follows management RPCs and asynchronous command replay without changing durable identity. |
| FR08 | Telemetry export failure is bounded and not part of correctness or readiness prerequisites. |
| FR09 | Dashboards provision automatically in the local reference environment. |
| FR10 | Alerts have explicit conditions, thresholds, missing-data behavior and runbooks. |
| FR11 | A deterministic source workload and logical destination verifier support initial sync and CDC. |
| FR12 | Benchmark runner emits run manifests, raw data, summaries and non-success counts. |
| FR13 | Real ETL and synthetic catalog workloads are distinguishable. |
| FR14 | One-vs-three-controller comparisons document resource budgets and configuration changes. |
| FR15 | Controller availability, operation convergence and replication visibility are measured separately. |
| FR16 | Required fault scenarios are reproducible with observed injection/restore evidence. |
| FR17 | Deterministic race seams and seeded bounded chaos tests evaluate M1–M6 invariants. |
| FR18 | Fault harness has safety limits, test-only controls and restoration procedures. |
| FR19 | Unsupported upstream progress or recovery semantics are documented and never fabricated. |
| FR20 | Validated release evidence includes architecture, guarantees, failure matrix, runbooks and benchmark report. |

## 14. Non-functional requirements

- **Isolation:** No new synchronous network dependency for normal worker replication or management commits.
- **Bounded resource use:** Cap metric cardinality, exporter buffers, diagnostic query time, sampling, polling, benchmark queues and retries.
- **Compatibility:** Validate against pinned upstream ETL, PostgreSQL and destination versions; document metric/diagnostic adapters.
- **Security:** Internal endpoints, least-privilege read-only diagnostic credentials, redacted logs, no public fault-injection interface or secrets in results.
- **Correctness:** Preserve all prior invariants; do not modify authoritative state through telemetry.
- **Reproducibility:** Version all scenario configuration, fixture seeds, tool versions, run commands and result schemas.
- **Performance transparency:** Measure telemetry overhead rather than presume it negligible; justify actual resource use.
- **Graceful degradation:** Export outages and stale samples do not block healthy replication; store or upstream failures remain separate dependencies.
- **Maintainability:** Keep collector, workload, verifier and fault infrastructure separate from consensus/ownership logic.
- **Honesty:** No unconditional SLA, exactly-once, automatic disaster recovery, theoretical maximum throughput or production-ready claim based on this demo.

## 15. Automated test plan

### 15.1 Instrumentation and diagnostics

| ID | Test | Expected outcome |
| --- | --- | --- |
| T01 | Metric naming/type/unit schema | Stable documented definitions |
| T02 | Vary arbitrary pipeline/command/error IDs | No unbounded series growth |
| T03 | Scrape three controllers, one collector | Correct local counters; shared gauges not tripled |
| T04 | Collector timeout/unavailable | Stale or unknown, not zero |
| T05 | Empty healthy queue vs failed collection | Distinct diagnostic outcomes |
| T06 | Missing/null/invalid LSN | Unknown/invalid; no numeric zero fallback |
| T07 | Incompatible source lineage | No cross-source LSN subtraction |
| T08 | Legitimately removed table-sync slot | Not incorrectly reported as missing required slot |
| T09 | Stopped pipeline with retained source quota | Correct separate accounting and slot diagnostics |
| T10 | Counter reset/restart and histogram aggregation | Valid rates and aggregated quantile semantics |
| T11 | Stop tracing exporter / full export buffer | Bounded behavior; no semantic change or blocking |
| T12 | Error contains credentials/payload | Redacted logs, labels and traces |
| T13 | Alert rules with missing/stale data | Correct monitoring alert, no healthy false zero |
| T14 | Read-only diagnostic user | Cannot mutate catalog/slots/state through collector |
| T15 | Shared resource pressure snapshots | Holds and execution reservations distinct; coherent aggregates |

### 15.2 Harness and correctness validation

| ID | Test | Expected outcome |
| --- | --- | --- |
| T16 | Same seed and fixture | Deterministic expected logical changes |
| T17 | Destination missing/unexpected/stale key | Verifier identifies each divergence |
| T18 | Legitimate physical replay duplicates | Logical verification applies correct destination semantics |
| T19 | Final marker visible while another key diverges | Full verifier fails; marker alone not success |
| T20 | Marker polling/timeout | Observation bounds and unresolved samples retained |
| T21 | Ambiguous source commit | Read-back resolution; no false successful write |
| T22 | Open-loop overload | Offered rate, scheduling delays/dropped requests and actual rate reported |
| T23 | Synthetic catalog vs actual runs | Results clearly typed and never conflated |
| T24 | Unobserved fault seam | Inconclusive, not pass |
| T25 | Fault harness exception | Network/process controls restored; artifacts retained |
| T26 | Invariant monitor sees invalid transition in synthetic history | Explicit failure with correlated evidence |
| T27 | Seeded random test fails | Seed/action trace and replay instructions recorded |
| T28 | All telemetry unavailable | No unauthorized change to control/data plane |
| T29 | Fault matrix F01–F30 | Run separately with evidence, oracle and expected result |
| T30 | Prior milestone regression suite | All existing accepted M1–M6 guarantees still pass |

Run real PostgreSQL concurrency tests rather than replacing transactional correctness with fake storage. Use actual ETL/ClickHouse integration for delivery, cleanup and data convergence claims. Include at least one multi-controller run per relevant chaos case. Keep deterministic fast tests in normal CI and bounded real-service suites in an explicit integration/chaos CI job or documented local command.

## 16. Manual verification

Commands are illustrative and follow M6's endpoint/service conventions. Adapt service names and ports to the current repository and publish the exact verified commands in the README. Do not run against production databases.

### 16.1 Bring up the complete environment

```bash
docker compose up -d
docker compose ps

for port in 8081 8082 8083; do
  curl -fsS "http://127.0.0.1:$port/readyz"
done

export API=http://127.0.0.1:8080/v1
curl -fsS "$API/workers" | jq
curl -fsS "$API/source-budgets" | jq
curl -fsS "$API/pipelines" | jq
```

Check Prometheus targets (for example localhost:9090), Grafana dashboards (for example localhost:3000), the management proxy and direct controller endpoints. Verify internal-only metrics, provisioning, fresh collection and known source quotas. Use the actual labeled endpoints for workers and collectors. Establish real pipelines with a bounded workload and record upstream identities, assignments, run IDs and reservations.

### 16.2 Establish a data baseline

1. Seed deterministic source rows, start the pipeline using the existing management API and wait for the M1 initial-sync readiness/completion conditions.
2. Verify destination logical state matches the source.
3. Start inserts/updates/deletes and periodic unique markers.
4. Verify metrics update, logs correlate operations and available WAL diagnostics are fresh.
5. Stop workload, perform the full logical verifier, then resume controlled writes for the fault tests.

### 16.3 Controller loss and all-controller outage

```bash
# Use actual Compose service names; account for restart policies.
docker compose stop controller-a
curl -fsS http://127.0.0.1:8082/readyz
curl -fsS "$API/pipelines" | jq
docker compose start controller-a
```

For the precise post-commit/pre-receipt case, use the test harness and its documented barrier. Confirm recovery by a different replica and unchanged logical command identity. Observe marker delivery independently of management requests. Then stop all controllers for a bounded window, continue fixture writes, query ClickHouse directly, restart controllers and verify recovered pending work. Report user-facing API failures during that window rather than claiming total availability.

### 16.4 Safe handover and uncertain worker

1. Select a streaming pipeline with a compatible target and free capacity.
2. Start a planned M5 handover via the existing endpoint and continue marker writes.
3. Observe target hold, retirement, required evidence, cutover, target admission and catch-up.
4. Verify unchanged upstream replication identity, no unauthorized origin restart, resource accounting and complete logical convergence.
5. Repeat with an origin management-path partition or interrupted retirement response. If evidence is insufficient, confirm explicitly blocked status and no target execution.
6. Restore connectivity and follow the documented M5 recovery procedure. Never terminate source backends or manipulate slots to make the experiment pass.

### 16.5 Monitoring failure

Stop Prometheus and the tracing backend (when configured), while executing management probes and source writes. Verify workers continue and valid controller operations still converge. Stop the diagnostic collector or induce a bounded read-only query timeout; verify missing/stale data is not rendered as zero. Restart components and verify collection resumes and no unauthorized command was created.

### 16.6 Run benchmarks and inspect results

Run the repository's implemented benchmark and chaos commands. The README must contain exact shell invocations for B01–B11, F01–F30, a fixed-seed adversarial run, logical verification and restoration. Commands should accept explicit environment/scenario/seed/output settings and return nonzero for failed required assertions. Do not claim these executables already exist merely because they are specified here.

Examine each run manifest, result status, raw samples, invariant failures, timing and data-verification output. Compare control-plane-only load with actual CDC and single controller with three controllers. Investigate timeouts and unsupported paths before publishing results.

## 17. Deliverables and final repository presentation

- `README.md`: clearly state the replication-specific value, quickstart, exact test/demo commands, what the project does **not** solve, measured results and actual limitations.
- `docs/architecture.md`: data/control-plane separation, transactional authority, command ordering, scheduler accounting and evidence-based handover, with readable diagrams.
- `docs/guarantees.md`: responsibility boundaries for PostgreSQL, ETL, destination and orchestrator; safety vs availability trade-offs; no overstated guarantees.
- `docs/handover-safety.md`: pinned upstream cleanup/effect analysis and required operator-assisted recovery procedures.
- `docs/failure-matrix.md`: expected/actual results for each required fault and remaining blockers.
- `docs/benchmark-report.md`: methodology, environment, measured results, charts, errors/timeouts, interpretation and limitations.
- `observability/`: provisionable dashboards, scraping and alert rules, metric inventory and freshness semantics.
- `docs/runbooks/`: required troubleshooting guides.
- `benchmarks/` and `tests/chaos/`: reproducible fixtures, runner, fault injection and raw/summary evidence (exclude sensitive and unreasonably large artifacts; document how to regenerate).
- A short recording or terminal transcript demonstrating real ETL, controller crash recovery, observed safe handover and a case that remains safely blocked.

### 17.1 Recommended Supabase engineering demo

Aim for a five-to-eight-minute demonstration.

1. Explain why the project exists alongside Kubernetes: replication lifecycle/workflow visibility, resource-aware placement and learning the precise failure boundaries, not a replacement container orchestrator.
2. Show three controllers and independent ETL workers with a live source-to-ClickHouse workload.
3. Kill a controller after a committed management operation. Show another replica completing the same durable command.
4. Show that CDC keeps running when all controllers are offline, while management becomes unavailable.
5. Restore controllers and demonstrate a planned relocation with stable upstream identity and verified origin retirement.
6. Show a management partition where safe relocation stays blocked instead of guessing that the worker is dead.
7. Present a measured benchmark/failure report and describe remaining dependencies: orchestration database, local proxy, exact upstream cleanup contract and destination semantics.

The strongest result is not a pretty dashboard or a claim that the system never fails. It is a clear explanation of which component guarantees what, why the system chooses safety over availability in specific cases, and reproducible evidence.

## 18. Definition of done

- [ ] Prometheus scrapes all required direct targets; Grafana and alerts provision reproducibly.
- [ ] Metric catalog, bounded cardinality, histogram semantics and telemetry freshness verified.
- [ ] Structured logs and trace correlation cover key lifecycle/command/recovery paths without sensitive data.
- [ ] Diagnostic collector cannot mutate state; telemetry failures have no lifecycle side effects.
- [ ] Source LSN/WAL measurements are correctly interpreted and unsupported signals documented.
- [ ] Deterministic workload verifies initial sync, CDC, stopped-write backlog, supported recovery and logical destination state.
- [ ] B01–B11 run with documented parameters, actual measurements and failures/limitations; core repeatable comparisons have at least three repetitions.
- [ ] F01–F30 evaluated with real or appropriately scoped deterministic evidence; required invariants pass and safe blocking is explicitly demonstrated.
- [ ] Seeded bounded chaos runner produces replayable action traces; failed or inconclusive runs remain visible.
- [ ] No prior milestone safety guarantee is weakened or replaced with observation-based guesses.
- [ ] API availability, durable operation convergence and replication visibility independently measured.
- [ ] Remaining single points of failure, unsupported paths and assumptions documented in the final report.
- [ ] Runbooks and exact local/CI test commands verified by running them.
- [ ] Final repository demo and documentation delivered.
- [ ] Formatting, linting, build and relevant tests pass.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Include the actual additional integration, benchmark and chaos commands. A required failing scenario blocks acceptance until fixed; a genuinely unsupported upstream recovery mode must be explicitly classified, shown to fail safely, and must not undermine a previously accepted guarantee. Do not present an unexecuted specification or placeholder report as validated results.

## 19. Engineering questions to resolve yourself

1. How do you collect shared gauges without double counting across active-active controllers?
2. Which telemetry deserves a metric and which identifiers belong only in traces/logs?
3. How do you measure freshness without mistaking an unavailable signal for zero?
4. Which pinned ETL signals represent decoded, applied, acknowledged and query-visible changes?
5. Why does confirmed flush LSN not prove complete destination delivery or handover safety?
6. How will you measure end-to-end latency without synchronizing clocks across workers?
7. How do you avoid coordinated omission and report censored samples under overload?
8. How do you design an oracle that detects temporary unauthorized overlap, rather than merely checking the final catalog?
9. How do you deterministically pause a controller after database commit but before the RPC result is persisted?
10. Why is injecting a lost response different from injecting a lost request?
11. How do you distinguish logical replay correctness from ClickHouse physical duplicates?
12. How can an experiment demonstrate safety even when the expected outcome is blocked progress?
13. What evidence isolates orchestration overhead from ETL/destination throughput limits?
14. How do you make monitoring failure completely independent of worker authorization?
15. Which limitations would you explain to a Supabase engineer before discussing the benchmark results?
16. If you deployed this on Kubernetes, which process-level duties would you delegate to it, and which replication-aware workflows would remain in the orchestrator?

## 20. Final roadmap

| Milestone | Focus | Evidence at completion |
| --- | --- | --- |
| M1 | Replication runtime | Concurrent reliable local execution. |
| M2 | Persistent control plane | Durable intent and local reconciliation. |
| M3 | Distributed execution boundary | Independent workers and ordered lifecycle commands. |
| M4 | Replication-aware placement | Transactional resource-aware initial scheduling. |
| M5 | Safe recovery and handover | Verified break-before-make relocation and conservative crash recovery. |
| M6 | Highly available control plane | Interchangeable controllers reconcile through shared authoritative state. |
| M7 | Operational validation | Reproducible telemetry, benchmarks, chaos evidence and documented limitations. |

M7 is the final planned milestone. Further extensions such as orchestration-store HA, deployment integration, richer destination support or production security would require separate designs and acceptance criteria. Do not expand M7 until it becomes another orchestration platform.

## 21. References

Use documentation matching the pinned dependency versions. The following references explain the building blocks; they do not prove the correctness of the orchestrator.

- [Supabase ETL repository](https://github.com/supabase/etl)
- [ETL architecture](https://supabase.github.io/etl/explanation/architecture/)
- [PostgreSQL pg_replication_slots](https://www.postgresql.org/docs/current/view-pg-replication-slots.html)
- [PostgreSQL administrative functions (including WAL/LSN functions)](https://www.postgresql.org/docs/current/functions-admin.html)
- [Prometheus metric and label naming](https://prometheus.io/docs/practices/naming/)
- [Prometheus instrumentation practices](https://prometheus.io/docs/practices/instrumentation/)
- [Prometheus histograms and summaries](https://prometheus.io/docs/practices/histograms/)
- [Prometheus query functions](https://prometheus.io/docs/prometheus/latest/querying/functions/)
- [OpenTelemetry traces](https://opentelemetry.io/docs/concepts/signals/traces/)
- [Toxiproxy](https://github.com/Shopify/toxiproxy)

---

**Current scope: Milestone 7 only.** Measure and validate the system built in M1–M6 without introducing another replication or coordination authority. Establish concrete evidence of correct behavior, conservative recovery and known operational limits.
