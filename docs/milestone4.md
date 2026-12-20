# Replication Orchestrator — Milestone 4: Replication-Aware Placement

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Ready for implementation after Milestone 3 acceptance  
**Specification version:** 1.0  
**Date:** December 18, 2026  
**Predecessor:** [Milestone 3 — Distributed execution boundary](milestone3.md)

> Automatically place new PostgreSQL replication pipelines across a fleet of independent workers using durable, capacity-aware scheduling and replication-specific admission constraints. Preserve existing assignments, avoid duplicate execution, and keep replication independent of the control plane.

## 1. Context and motivation

M1 established local pipeline execution using Supabase ETL. M2 persisted operator intent and introduced reconciliation. M3 separated the controller from worker processes and implemented gRPC, worker identity, command ordering, static assignments, and conservative recovery after worker replacement.

Until now, the operator chooses the worker for every pipeline. That is impractical when operating hundreds or thousands of pipelines. M4 introduces an automatic placement scheduler that selects an eligible worker for previously unbound pipelines and manages admission for both new and existing bindings. The scheduler is a control-plane component; it does not process replication records or own ETL state.

### 1.1 Why replication-aware placement instead of a generic scheduler?

A worker with an available execution slot is not necessarily a suitable destination for a pipeline. It also needs the correct source, destination and ETL-state connection profiles. Multiple pipelines may share the same PostgreSQL source cluster and compete for its finite replication slots and WAL senders. Initial synchronization can create additional table-sync slots; permanent inactive slots may retain WAL even after a pipeline stops.

The scheduler therefore accounts for two distinct resources:

- **Worker execution capacity:** reusable capacity for active pipeline attempts and admitted requests that may become active.
- **Source replication-slot budget:** conservative, durable quota for each bound pipeline's stable replication identity, including its possible table-sync slots. A stopped pipeline may still occupy source resources; stopping it must not automatically release this budget.

These are logical admission budgets, not a guarantee about physical PostgreSQL resource availability or CPU/memory isolation. Supabase ETL and PostgreSQL remain responsible for actual replication, slot creation/consumption and progress. Kubernetes could provide the underlying infrastructure in a production version; this project explores the replication-specific policy independently.

### 1.2 Core design principles

- Reuse M3's worker identity, authorized incarnation, command replay protection and generation ordering.
- Place only pipelines whose initial binding can safely be created. Never move an existing binding in M4, even after it stops.
- Persist assignment and resource reservations before remote execution. A scheduling recommendation is not authorization to start.
- A missing heartbeat is not a lease expiration. Never free uncertain capacity or create a replacement on another worker because management connectivity is lost.
- Do not duplicate ETL checkpoints, invent new replication identities to avoid conflicts or forcibly release PostgreSQL slots.
- Separate policy from persistence and remote execution, allowing deterministic scheduler tests without real databases.

## 2. Objective and scope

### 2.1 Objective

Deliver a scheduler that automatically binds eligible unassigned pipelines to appropriate workers, queues requests when resources are unavailable, and reconciles them when conditions improve. It must safely handle concurrent requests, controller restarts, capacity changes and management partitions without oversubscribing the configured logical budgets.

### 2.2 In scope

- A pure, deterministic placement policy with eligibility filtering, scoring and diagnostic rejection reasons.
- Worker capabilities, profile compatibility, configured execution capacity and fresh runtime observations.
- Explicit per-source cluster slot budgets; stable per-pipeline slot demand.
- Durable assignments, worker execution reservations and source quota reservations.
- Automatic initial binding for desired Running pipelines, explicit binding as an operator override subject to the same constraints, and admission for already-bound pipelines.
- Queue fairness, bounded reconciliation concurrency, backoff and capacity waiting.
- Transactional validation, idempotency and durable recovery of scheduling decisions.
- Management API visibility, structured logs, scheduling tests, real ETL demonstration and fault injection.

### 2.3 Out of scope

- Cross-worker relocation, preemption, eviction, dynamic rebalancing, automated worker failover or release of existing bindings (M5).
- Multiple active controllers, distributed consensus and fencing (M6 if justified).
- Autoscaling workers, Kubernetes integration, per-tenant billing, production auth and arbitrary dynamic topology changes.
- Automatic replication-slot deletion, custom WAL/checkpoint management, forced PostgreSQL session termination, dynamic publication/table changes and source-primary failover.
- Hard CPU, memory and network isolation; automatic throughput estimation; optimization based on runtime replication lag. Full operational telemetry and benchmarks follow in M7.

## 3. Architecture

```mermaid
flowchart TD
    U[Operator / REST API] --> C[Durable catalog and reconciler]
    C --> Q[Eligible pending intents]
    Q --> S[Placement policy: filter and score]
    I[Fresh verified worker inventories] --> S
    B[Configured source budgets and committed reservations] --> S
    S --> T[Transactional assignment and admission]
    T --> PG[(Orchestration PostgreSQL)]
    PG --> R[M3 command reconciler]
    R <-->|Versioned gRPC| W1[Worker A]
    R <-->|Versioned gRPC| W2[Worker B]
    R <-->|Versioned gRPC| W3[Worker C]
    W1 --> E1[Local M1 runtime / ETL]
    W2 --> E2[Local M1 runtime / ETL]
    W3 --> E3[Local M1 runtime / ETL]
    P[(Source PostgreSQL clusters)] --> E1 & E2 & E3
    E1 & E2 & E3 --> D[(ClickHouse)]
    E1 & E2 & E3 --> ST[(Durable ETL state)]
```

The scheduler decides **where to bind and whether to admit**. The store commits the decision and accounting. The M3 reconciler delivers ordered, idempotent commands to the verified authorized incarnation. The worker's M1 manager remains the final authority for local execution admission. No worker must query the scheduler or renew a lease to continue processing replication data.

### 3.1 Component responsibilities

| Component | Responsibility |
| --- | --- |
| Scheduler policy | Pure candidate filtering/scoring, deterministic ordering, explanations of no fit. No database writes or RPCs. |
| Scheduling coordinator | Discover eligible work, load snapshots, invoke policy, attempt transactional commits, retry on conflicts. |
| Orchestration store | Atomic binding, reservation accounting, uniqueness, expected-generation validation and durable queue metadata. |
| Worker registry | Verified identities and incarnations, reachability, capabilities, capacity and freshness from M3. |
| Command reconciler | Observe execution, deliver M3 commands, correlate outcomes, safely release execution reservations. |
| Worker runtime | Atomic local admission, task supervision, command watermark, terminal outcome and cleanup evidence. |
| Source budget configuration | Declared source-cluster quota and pipeline maximum expected slot demand; not a slot management service. |

### 3.2 Suggested workspace changes

```text
replication-orchestrator/
├── crates/
│   ├── common/
│   ├── replication/
│   ├── worker/
│   ├── controller/       # Scheduling coordinator + existing reconciler/API
│   ├── store/            # Reservation, binding and queue transactions
│   ├── protocol/         # Extend worker capability observations if necessary
│   └── scheduler/        # Pure placement policy, resource model, unit tests
├── config/               # Worker capabilities and source-cluster budgets
├── migrations/           # M4 schema migrations
├── tests/
│   ├── integration/
│   └── chaos/
├── docs/
│   ├── milestone1.md
│   ├── milestone2.md
│   ├── milestone3.md
│   ├── milestone4.md
│   ├── architecture.md
│   └── guarantees.md
└── docker-compose.yml
```

The scheduler can start as a module inside the controller if extracting a crate does not improve testability. Retain existing Rust, Tokio, SQLx, Axum, Tonic/Prost and pinned ETL dependencies. Do not add a message broker, distributed lock service, external scheduler or new database.

## 4. Resource and capability model

### 4.1 Worker resources

| Field | Meaning |
| --- | --- |
| Worker ID / authorized incarnation | M3 durable logical identity and verified boot identity. |
| Execution limit | Configured maximum concurrent active pipeline attempts; positive integer. |
| Reported capacity | Limit and active executions from a fresh verified worker inventory. |
| Profile capabilities | Declared source, destination and ETL-state profile identifiers supported by this worker. |
| Status | Reachable, verified, fresh, protocol-compatible and not draining/recovery-required. |
| Reserved executions | Durable admissions for this worker, including commands that might still be in flight. |

Use one execution unit per pipeline in M4. A future extension can support weighted resource vectors, but do not invent per-pipeline CPU or memory measurements. A worker's effective limit for new reservations is the smaller of the administratively configured limit and the freshly reported runtime limit. Actual local capacity is still enforced by M1.

Count Starting, Running, Stopping and admitted-but-unconfirmed work. Do not add the same observed execution and its corresponding reservation twice. Every managed active execution must match a durable reservation by assignment and authorized incarnation. If an unexpected/untracked live execution is discovered, mark the worker inconsistent and block new admissions until reviewed; do not silently assume it is safe to start more work or kill that execution.

A fresh inventory is a bounded observation, not an atomic resource lock. Capacity can change between observation and dispatch. The reservation ledger prevents the controller from double-booking its own budget; the worker handles real-time admission and can reject an otherwise valid reservation.

### 4.2 Source identity and slot budgets

Define a canonical administrative `source_cluster_id` for each physical PostgreSQL cluster in configuration. All source profiles resolving to that cluster must map to the same ID, even if publications/databases differ. Slot budgeting is cluster-wide, not per worker or per publication. Distinct aliases that incorrectly identify one cluster as two remain outside the supported trust model.

For each cluster, configure an integer `managed_slot_budget`: the maximum quota available for orchestrator-managed replication slots after allowing for unrelated logical/physical slots and operational headroom. The operator derives this from the source's actual configuration and workloads. Check `max_replication_slots` and `max_wal_senders`; they are distinct limits. M4 models slot quota explicitly; WAL-sender capacity is a documented deployment prerequisite, not a separately enforced scheduler budget. Do not assume a source permits unlimited worker connections just because its slot budget fits.

For each pipeline, persist immutable `slot_demand` for its binding. Default conservative estimate: one apply slot plus one slot per declared table that could undergo initial synchronization, adapted to the pinned ETL revision's actual slot naming and lifecycle. It is a planning upper bound under declared stable publication membership, not an inferred instantaneous slot count. Require a positive explicit demand and record the assumptions used to calculate it. If publication membership/ETL behavior differs from the declaration, quota accuracy is no longer assured; surface discovered discrepancies and stop new placements for that source until operator review. Dynamic membership is out of scope. Do not lower demand merely because a table-sync slot was observed inactive or absent.

Example configured source budgets (illustrative, not PostgreSQL defaults):

| Cluster | Managed quota | Pipeline plan | Reserved total |
| --- | ---: | --- | ---: |
| `pg-east` | 6 | users (2), orders (2), inventory (2) | 6 |
| `pg-west` | 4 | products (2), shipments (2) | 4 |

Slot demand represents all expected slots of the managed pipeline, including retained state from prior runs. Do not subtract existing managed slots from the quota a second time if they are already covered by reservations. Any unaccounted slots outside the managed fleet must be covered by the administrative headroom or separately reviewed. A reservation does not create, own, lock or drop a PostgreSQL slot.

The controller may optionally expose read-only slot diagnostics. They must have timestamps and provenance and must not be used as sole evidence that a pipeline has stopped or safely released resources. The project retains no authoritative confirmed LSN or checkpoint state.

### 4.3 Pipeline resource requirements

Extend the immutable M2 definition with source-cluster identity and slot demand (or explicit model metadata from which demand is derived). Existing source, destination and durable-state profile references are also placement requirements. Optional administrative affinity labels are allowed only if they are simple hard eligibility filters; no topology optimizer is required.

Profile names and canonical IDs must resolve consistently on each eligible worker. Capability declarations are nonsecret and are not proof that a remote database is currently accessible. Missing/incorrect credentials or source publication errors remain execution failures handled by M2/M3. Never transfer raw credentials to the scheduler or expose them in diagnostic output.

## 5. Persistent model and reservation lifecycle

### 5.1 Durable records

Add versioned migrations for the following concepts. Exact schema and Rust types are implementation decisions.

| Record | Required properties |
| --- | --- |
| Pipeline definition | Existing immutable identity + source cluster, declared slot demand, profile requirements. |
| Binding | One immutable worker ID and assignment ID per pipeline, origin (`automatic` or `manual`), M3 authorized incarnation. |
| Source reservation | One durable quota allocation per binding, associated with source cluster and slot demand. |
| Execution reservation | Zero or one outstanding execution admission per binding; associated with worker, authorized incarnation and relevant intent/run. |
| Queue metadata | Stable time/order of eligibility or waiting, latest generation, reason; durable enough to avoid reordering on every restart. |
| Budget configuration | Effective limits and identifiable configuration version; validation and transactional comparison against committed reservations. |
| Decision metadata | Chosen worker, decision timestamp, resource snapshot/reasons and algorithm version or concise policy identifier. |

Do not introduce another pipeline lifecycle registry competing with M1/M2/M3. Reservations are admission/accounting records, not proof of liveness. Persist enough information to reconstruct them after restart without treating incomplete inventories as empty.

### 5.2 Separate source quota and execution reservations

| Situation | Source reservation | Worker execution reservation |
| --- | --- | --- |
| Unassigned, Stopped | None | None |
| Initial manual binding while Stopped | Allocate | None |
| Automatic binding for eligible Running intent | Allocate | Allocate atomically with binding |
| Bound Stopped requests Running | Retain | Allocate if eligible |
| Starting / Running / Stopping | Retain | Retain |
| Start sent, reply lost or worker unreachable | Retain | Retain |
| Current start rejected for capacity (no admission) | Retain | Keep the one reservation and retry with backoff; never reserve a second unit |
| Confirmed clean stop, with M3 ordering barrier | Retain | Release atomically after correlating evidence |
| Confirmed terminal failure, cleanup complete | Retain | Release after relevant terminal marker/cleanup is recorded; do not auto-retry blocked generation |
| Cleanup unresolved or inventory stale | Retain | Retain |

Source reservations are tied to the stable binding for all of M4. No API to delete bindings or release their source quota is added; safe permanent decommissioning is a later design question. This is intentionally conservative and can leave unused quota on stopped pipelines.

Execution reservations are reusable after confirmed cleanup and safe ordering. They are not time-limited. An accepted start may be in flight even if a complete inventory currently shows no run. Before freeing that reservation on a stop, obtain the M3 newer stop watermark/barrier plus confirmed absence/cleanup from the authorized incarnation, or prove no start could have been issued using atomic durable dispatch bookkeeping. Do not release merely on desired Stopped or a timeout. Conditional release must not free an admission required by a newer Running generation.

If a newer Running intent arrives while a reservation is being released, either retain the existing reservation for the newer reconciled run or atomically release then require new admission before dispatch. Stop/start/retry ordering remains M3's responsibility. A same-generation start replay cannot create another reservation or run. A worker replacement must use M3 explicit authorization; reconcile old reservation/outcome records after verified termination and compatible new incarnation, never create another reservation alongside an unresolved old one.

### 5.3 Migration from M3

Preserve all existing definitions, immutable bindings, generations, dispatch correlation, incarnation authorization and failure markers. Backfill source reservations for all existing bindings using validated per-pipeline declarations. Conservatively reconstruct execution reservations for all active/possibly admitted runs (including ambiguous dispatches); verify fresh inventories where possible. If evidence is incomplete, block new admissions for affected workers until it is reconciled. Do not stop healthy pipelines to make migration simpler.

If an existing budget is already exceeded, enter an explicit over-budget condition and block new allocations in that scope. Existing reservations, healthy replication and safe stop requests remain valid. Require an operator to correct configuration or wait for safe execution-capacity release; do not delete slots, evict or relocate pipelines. Missing slot demand/source mapping must be supplied before new scheduling can be enabled for the affected cluster. Test upgrade using a populated M3 database, not just fresh migrations.

## 6. Placement algorithm and admission

### 6.1 Eligibility

An unassigned pipeline is eligible for automatic initial placement when its latest durable intent is Running, its definition and quota metadata are valid, no current terminal block exists, and it has no earlier execution/binding history outside the M3 trusted migration boundary. An unassigned Stopped pipeline stays unassigned unless manually bound. The automatic scheduler never chooses a new worker for an existing binding.

An already-bound Running pipeline that has no active or reserved attempt is eligible only for admission on its assigned worker, after M3 verified incarnation and cleanup/order checks. A live compatible run is observed/adopted rather than restarted. A current terminal block requires explicit M2 retry/new intent with confirmed cleanup.

### 6.2 Hard filters

For automatic initial placement, reject candidates that fail any required condition:

1. Worker is not configured, protocol-compatible, verified, authorized, reachable and freshly observed.
2. Worker is draining, recovery-required, identity-conflicted or has unresolved inventory inconsistency.
3. Required source/destination/ETL-state profiles or administrative hard constraints are missing.
4. Worker has no free execution reservation units under its effective limit.
5. Source quota is insufficient for the pipeline's declared slot demand, or the source scope is blocked/over-budget.
6. Definition, current intent or assignment is no longer eligible.

Source quota is shared across candidates; a different worker cannot solve source-slot exhaustion. Compute that constraint once per pipeline where practical. No fit produces a documented waiting/blocked reason, not an ETL terminal error. Pending work must remain discoverable without volatile events.

Manual binding while Stopped requires a verified compatible worker and available source quota, but does not require a free execution unit because it cannot launch a task. Starting that bound pipeline later follows normal admission. Reject a manual rebind or a manual request that would overcommit source quota.

### 6.3 Scoring and tie-breaking

Default policy: spread new work across eligible workers using the lowest **projected normalized reservation utilization** after admitting the pipeline. This compares workers of different capacities more meaningfully than raw free slot counts.

```text
projected_utilization = (reserved_execution_units + 1) / effective_limit
```

Choose the smallest value. Break ties deterministically by stable worker ID (ascending). Compare using exact integer ratios or a documented deterministic representation; avoid overflow/division by zero. A zero available limit is ineligible, not scored. Worker freshness and compatibility are hard filters, not weights that can be outweighed by a good utilization score.

Example: a worker at 1/2 has projected utilization 2/2 = 100%; another at 2/4 has projected utilization 3/4 = 75%. Prefer the second if both otherwise fit. Never move already-bound executions to achieve balance. This is a simple spread heuristic, not an optimal bin-packing algorithm or a measured load-balancing guarantee. The policy may evolve if benchmarks justify it; document any chosen alternative and keep deterministic results.

### 6.4 Initial placement transaction

The planner's candidate snapshot is advisory. Before issuing any remote mutation, atomically validate and commit the decision. The transaction must:

- Re-read/validate current pipeline intent generation, unassigned state (or expected binding for an admission), absence of a relevant terminal block and stable definition.
- Validate the chosen worker authorization/incarnation, configured capability/budget revision and applicable reservation limits. Use a recently verified inventory when selecting; do not claim the database transaction can atomically verify live network health.
- Recheck committed resource totals for the worker and source, as applicable, under a concurrency-safe database boundary.
- For automatic initial placement, insert the one immutable binding, its source reservation and its execution reservation together. For bound admission, insert only the execution reservation. For manual stopped binding, insert only the binding and source reservation.
- Save decision metadata and commit. A conflicting manual/automatic binding or budget race must abort/retry using current state, not overwrite a winner.

Choose and justify the transaction strategy (e.g. lock relevant budget rows in a stable order, conditional counters, or serializable transactions with bounded retry). Simple read-sum-insert under ordinary read-committed isolation without serialization is not sufficient under concurrent admission. Use database constraints for uniqueness; check invariants under concurrent writers in real PostgreSQL. Maintain nonnegative accounting and never decrement counters twice. If duplicated counters are used, provide consistency checks against the reservation records.

No transactions across worker RPC or ETL operations. After commit, M3 reconciliation records its durable dispatch before any start RPC and targets exactly the committed binding's currently verified authorized incarnation. Revalidate current intent and reservation before dispatch; M3 handles the race in which a newer intent arrives afterward. A controller crash between reservation commit and dispatch must not lose work or create another binding on restart.

### 6.5 Queue policy and bounded scheduling

Use a durable FIFO eligibility order (stable sequence or timestamp plus pipeline ID), for both unassigned Running and bound Running pipelines waiting for admission. A new Running intent or explicit retry may receive a new queue position; repeated equivalent requests must not reset it. Within a pass, skip temporarily infeasible requests and continue evaluating eligible later work. Do not block the whole fleet behind one full worker, one unavailable source or a large slot request.

Use bounded batches and per-pass work limits with a fair scan/cursor so a long prefix of blocked requests cannot starve feasible requests outside the batch. Revisit waiting work periodically, and optionally wake the scheduler after relevant capacity release, new worker verification or new intent. Back off transient database/RPC errors with jitter and avoid busy loops. Existing M3 stop and observation work must not be starved by scheduling.

FIFO-with-skip is best effort: a request that never fits may wait indefinitely, and small requests may exhaust source quota before a large request can fit. Document starvation limitations, report wait age and reasons, and do not claim strict fairness or global optimality. Reservations are never revoked due to queue age. A permanently unsatisfiable demand is visible as a configuration blocker rather than repeatedly spinning.

### 6.6 Reconciliation decision table

| Durable intent / binding | Observed condition | Action |
| --- | --- | --- |
| Stopped, unassigned | No execution history | No automatic placement. |
| Running, unassigned | Eligible fit | Transactionally bind + reserve source and execution units, then reconcile start. |
| Running, unassigned | No fit | Wait with explicit reason; never send RPC. |
| Running, bound | Clean absence, unblocked | Reserve execution capacity on bound worker; dispatch via M3. |
| Running, bound | Compatible live/starting run | Observe; retain reservation; no duplicate start. |
| Running, bound | Worker admission rejected for capacity | Retain binding/reservation; bounded retry of same eligible command. |
| Stopped, bound | Active or previously dispatched start could be in flight | Reconcile stop/barrier; retain reservation until safe evidence. |
| Stopped, bound | Clean absence + ordering safe | Release execution reservation, retain binding and source quota. |
| Any bound | Unreachable / unknown | Retain binding and reservations; no takeover. |
| Any bound | Unexpected incarnation | M3 recovery required; no new commands until explicitly authorized. |
| Running, bound | Terminal block with confirmed cleanup | Release execution reservation if safe; preserve block and source quota; await explicit retry. |

## 7. Management API and observability

Preserve the M2/M3 REST routes and durable acknowledgment semantics. The following additions are proposed contracts, not implementation code.

| Method | Route | Behavior |
| --- | --- | --- |
| POST | `/v1/pipelines` | Accept validated source cluster and slot-demand declarations alongside existing definition fields. |
| POST | `/v1/pipelines/{id}/start` | Commit Running intent; automatically queue eligible unassigned pipelines for initial placement. |
| PUT | `/v1/pipelines/{id}/assignment` | Preserve M3 explicit binding for eligible Stopped pipelines; validate compatibility and source quota. |
| GET | `/v1/pipelines/{id}` | Include assignment origin, placement/admission reason, generation, reservation state and last trustworthy observation. |
| GET | `/v1/workers` | Include effective limits, reserved/observed counts, profile capabilities and freshness; preserve M3 recovery conditions. |
| GET | `/v1/source-budgets` | List configured cluster quotas, reserved slot demand, available quota, config revision and over-budget/blocked conditions. |
| GET | `/v1/scheduling/queue` | Show waiting pipeline IDs, generation, wait age, binding if any and reason; deterministic ordering and documented limit. |

An optional read-only placement preview can explain candidates without committing anything. If implemented, label it advisory: availability may change before actual admission. Do not create a second execution path through a preview endpoint.

### 7.1 Status contract

A start response means intent committed, not assigned, running, synchronized or caught up. Keep desired state, runtime observation (including Unknown), scheduling condition and ETL progress distinct. Return stable machine-readable scheduling reasons, for example:

- `WaitingForAssignment` / `NoEligibleWorker`
- `WaitingForCapacity` (bound or unassigned; identify scope)
- `WaitingForSourceBudget`
- `WorkerUnreachable` / `WorkerRecoveryRequired`
- `IncompatibleProfiles` / `InvalidResourceDeclaration`
- `ResourceAccountingInconsistent` / `SourceBudgetExceeded`
- `AdmissionReserved` / `StartPending`
- `TerminalFailureBlocked` / `CleanupUnconfirmed`
- `Converged`

Use reason codes plus human-readable messages; include last observation time and whether it is fresh. Avoid returning a giant candidate-by-candidate report for every pipeline on normal list requests; bounded diagnostic details are sufficient. Do not expose secret profile contents.

Example waiting pipeline (illustrative JSON):

```json
{
  "id": "inventory",
  "desired_state": "Running",
  "intent_generation": 1,
  "assignment": null,
  "observed_state": "Pending",
  "scheduling": {
    "condition": "WaitingForSourceBudget",
    "source_cluster_id": "pg-east",
    "required_slot_units": 2,
    "available_slot_units": 1,
    "execution_reserved": false
  }
}
```

For a never-dispatched unassigned pipeline, Pending is appropriate. For a remote pipeline with stale or incomplete observation, use Unknown, not Pending or Stopped. Preserve last-known status separately. An ordinary resource wait is not a terminal replication failure and does not require manual retry. Manual binding conflicts return 409; an asynchronous start may return 202 while waiting indefinitely. Store failures return 503 under M2 semantics.

### 7.2 Telemetry

Emit structured events for scheduling decisions, no-fit reasons, reservation creation/release, rejected stale decisions, transaction conflicts, worker capacity rejection and budget discrepancies. Include pipeline ID/generation, worker ID/incarnation, assignment ID and reservation correlation where applicable.

At minimum, make the following visible through API/status or logs: pending count, wait age, reserved execution units vs effective limit, active observed runs and freshness, per-source reserved vs configured slot quota, decision latency, reservation lifecycle and retry counts. Prometheus metrics are optional at M4; full benchmarking and dashboards are M7. Never label a quota unit as measured memory or actual source slot occupancy.

## 8. Failure handling and correctness boundary

### 8.1 Important recovery cases

| Failure/event | Required behavior |
| --- | --- |
| Controller crashes before assignment transaction commits | No committed binding/reservation; retry from durable intent after restart. |
| Crash after assignment/reservation commit, before RPC dispatch | Reconstruct allocation; dispatch to same eligible authorized worker using M3 bookkeeping. |
| Crash/timeout after start RPC may have reached worker | Keep reservation and binding; observe/replay ordered command. Do not schedule another worker. |
| Stop arrives before scheduler commit | Reject stale placement using generation/intent validation. If placement already committed, reconcile stop and keep the binding. |
| Stop arrives after dispatch but before start runs | Apply M3 stop barrier; retain execution capacity until clean absence or proven no command escaped. |
| Concurrent scheduler passes choose last free capacity | At most one transaction allocates that unit; loser retries or waits. |
| Worker rejects start due to changed local capacity | Keep binding and reservation, surface waiting reason, retry with bounded backoff; no duplicate reservation or new worker. |
| Worker becomes unreachable | No initial placement/admission to it; keep previously committed allocations and healthy runs. |
| Worker reachable but new incarnation | Require M3 verified replacement authorization. Do not infer old process death from new endpoint. |
| Orchestration PostgreSQL unavailable | No new placements/reservations/dispatch from stale cache. Healthy data-plane work continues. |
| Worker config limit drops below reservations | Mark worker over-budget; block new allocations, respect local admission, allow stops; do not evict. |
| Source budget drops below reservations | Mark source over-budget; block additional source allocations; retain previously committed quota, permit safe stops. |
| Source slot creation or credentials fail despite a fit | Use existing ETL retry/terminal outcome policy. Logical admission is not proof of available PostgreSQL resources. |

Management-only failures must not change an ETL worker's right to continue already-admitted replication. A new pipeline may be placed on another eligible worker when an unrelated worker is unavailable, but an already-bound pipeline must never be relocated automatically.

### 8.2 Budget/configuration changes

Budget/profile changes may be applied through validated startup configuration or a documented administrative mechanism; hot reload is optional. Maintain a consistent revision in the store for admission decisions. If capacity decreases, never erase existing reservations to fit the new limit. For a lowered source quota, allow execution admission of existing bindings using their already-reserved source units, provided the resource declaration is still valid and the source is not blocked for a safety/configuration inconsistency. Block only *additional source allocations* due to a numerical over-budget state. For an unresolved source mapping/declaration discrepancy, withhold new starts in that scope until reviewed, while allowing existing runs and safe stops to continue.

Increasing a capacity/quota may make waiting work eligible. Polling/reconciliation must discover that change without requiring the operator to repeat start. Worker capability removal prevents fresh admission using that capability, but M4 does not forcibly cancel existing healthy runs solely because scheduling metadata changed.

### 8.3 What we can and cannot guarantee

Under the M3 trust model (one active controller, unique logical workers, correct canonical profile mappings and explicit worker replacement), M4 prevents new controller allocations from exceeding configured budgets. Existing allocations may exceed a newly lowered budget; this is a visible condition, not a reason for unsafe eviction. The scheduler never allocates the same logical pipeline to multiple workers or exceeds a budget simply because parallel reconciliation passes saw the same free capacity.

Eventual placement/admission is conditional on stable eligible intent, available store, known compatible/reachable worker, appropriate source quota, capacity, no blocker and fair repeated scanning. No guarantee under permanent shortages, partitions or incompatible configuration. No hard physical CPU/memory, disk/WAL, sender, slot-availability, or throughput guarantee follows from declared logical resources. ETL inherits its prior delivery and recovery model; exactly-once data delivery and safe cross-worker takeover remain outside M4.

## 9. Functional requirements

| ID | Requirement |
| --- | --- |
| M4-FR-01 | Implement a deterministic, independently testable placement policy with hard filters, scoring and no-fit explanations. |
| M4-FR-02 | Observe verified worker capacity, incarnation, profile compatibility, availability and freshness via M3. |
| M4-FR-03 | Configure canonical source-cluster identities, managed slot budgets and validated immutable per-pipeline slot demand. |
| M4-FR-04 | Add durable binding origin, source reservations, execution reservations and queue/decision metadata. |
| M4-FR-05 | Migrate populated M3 catalogs without changing ETL identity, existing bindings, intent, failure markers or dispatch evidence. |
| M4-FR-06 | Automatically place eligible unassigned Running pipelines; do not place unassigned Stopped pipelines automatically. |
| M4-FR-07 | Preserve safe explicit binding for Stopped pipelines using the same source-quota and compatibility constraints. |
| M4-FR-08 | Atomically allocate binding/source/execution reservations for new automatic placements; reject conflicting or stale decisions. |
| M4-FR-09 | Admit existing bound pipelines on their assigned worker only, using transactional execution-capacity reservation. |
| M4-FR-10 | Keep waiting intents durable; implement bounded queue scanning and retry when relevant conditions improve. |
| M4-FR-11 | Release reusable execution reservations only after ordered cleanup/absence evidence or proof that dispatch could not occur. |
| M4-FR-12 | Retain source reservations for all bindings, including stopped/failed/unreachable pipelines; no automatic source-quota release. |
| M4-FR-13 | Recover committed placements, reservations and queue metadata after controller restart; reconcile ambiguous dispatch through M3. |
| M4-FR-14 | Apply M3 incarnation/replay/ordering constraints and M1 final local admission; handle worker rejection without duplicate reservations. |
| M4-FR-15 | Handle stop/start/retry races, terminal failures and competing manual/automatic placement without duplicate tasks. |
| M4-FR-16 | Report over-budget or inconsistent scopes and prevent new affected allocations without destroying existing work. |
| M4-FR-17 | Exclude unavailable/incompatible workers from new placement while leaving their existing bindings and healthy replication intact. |
| M4-FR-18 | Expose worker budgets, source budgets, scheduling queue and meaningful pipeline placement/admission status in the API. |
| M4-FR-19 | Preserve independent worker execution during controller/store/management network failures; no automatic takeover. |
| M4-FR-20 | Provide reproducible multi-worker real ETL demo, deterministic concurrency tests, migrations and manual fault tests. |

## 10. Correctness invariants

| ID | Invariant |
| --- | --- |
| M4-INV-01 | A pipeline has at most one immutable binding and one source reservation; no cross-worker reassignment in M4. |
| M4-INV-02 | Every new automatic binding atomically includes its source and execution reservations. Manual stopped binding needs source quota but cannot dispatch without execution admission. |
| M4-INV-03 | A new allocation cannot exceed the committed resource limit in its scope. Existing over-budget reservations after limit reduction are retained and block further affected allocations. |
| M4-INV-04 | Each binding has at most one outstanding execution reservation. Replays, retries and duplicate reconciliation cannot double-charge capacity or admit duplicate tasks. |
| M4-INV-05 | No Start RPC is sent without matching durable binding, execution reservation and M3 dispatch record, validated against current intent and target authorization. |
| M4-INV-06 | An execution reservation is not released by timeout, stale inventory, heartbeat loss or desired state alone. Release cannot discard a newer admission. |
| M4-INV-07 | A source reservation remains allocated for the binding even after clean stop or terminal failure; no quota release based on inactive slots. |
| M4-INV-08 | A worker's actual execution count remains bounded by M1 local admission; scheduler estimates never override worker rejection. |
| M4-INV-09 | Stale generations, incarnations, assignment conflicts and older completion messages cannot modify newer admitted state. |
| M4-INV-10 | A crash cannot leave a committed automatic binding without its required source/execution reservations at placement time, nor lose accepted desired intent. |
| M4-INV-11 | No healthy execution requires a continuously reachable controller, scheduler or orchestration store. |
| M4-INV-12 | No scheduling or ordinary lifecycle operation changes replication identities, resets ETL state, drops slots or advances checkpoints. |
| M4-INV-13 | No placement decision is made solely from missing/unknown information; unknown executions are never treated as free capacity. |

## 11. Non-functional requirements

| ID | Requirement |
| --- | --- |
| M4-NFR-01 | Keep the pure policy side-effect-free; separate scoring from transactional allocation and RPC dispatch. |
| M4-NFR-02 | Bound candidate snapshots, per-pass queue size, scheduler/reconciler concurrency, transaction deadlines and retry backoff. |
| M4-NFR-03 | Keep database transactions short; avoid transactions across network operations and use stable lock order or bounded serialization retries. |
| M4-NFR-04 | Preserve stop responsiveness and independent progress across workers despite slow/unreachable targets or blocked queue entries. |
| M4-NFR-05 | Use deterministic tie-breaks and reproducible policy inputs for tests; document comparison and queue-order rules. |
| M4-NFR-06 | Use typed errors/reasons and sanitized structured logs; never expose credentials or raw connection strings. |
| M4-NFR-07 | Pin tested ETL/dependency/container versions; preserve original upstream integration unless a justified upgrade is regression-tested. |
| M4-NFR-08 | Provide deterministic concurrency/fault tests and bounded waits; record scheduling observations without invented SLOs. |
| M4-NFR-09 | Document logical quotas, source metadata assumptions, static binding limitations, and trusted local network/single-controller boundary. |

For the target learning scenario, measure the pure policy on synthetic catalogs of 100 and 1,000 pipelines and fleets of 10 and 100 workers. Record machine, build mode, input distribution and observed decision time. A linear scan across candidates is a reasonable starting point; optimize only if measurement justifies it. Do not claim these synthetic measurements represent real ETL throughput or full cluster scheduling latency.

## 12. Automated testing

Retain M1–M3 regressions. Use deterministic barriers/fake runtime and transport for races, real PostgreSQL for transactional claims, and real ETL for end-to-end verification. Test outcomes, not only HTTP response codes or scheduler logs.

### 12.1 Pure scheduler policy tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| S01 | Empty worker roster | NoEligibleWorker; no allocation. |
| S02 | Equal eligible workers | Deterministic tie-break independent of input order. |
| S03 | Heterogeneous execution limits | Lowest projected normalized utilization wins. |
| S04 | Worker full or limit zero | Ineligible; no invalid scoring. |
| S05 | Unreachable, stale, incompatible or draining worker | Excluded with diagnostic reason. |
| S06 | Missing required source/destination/state profile | Excluded even with spare capacity. |
| S07 | Exact worker capacity boundary | Last unit fits; next does not. |
| S08 | Exact source quota boundary | Last declared demand fits; excess waits. |
| S09 | Shared source represented by multiple profiles | Same canonical source quota applied across all workers. |
| S10 | Separate source scopes | Full source does not block feasible pipeline on another source. |
| S11 | Existing binding | No alternative placement even if a different worker is empty. |
| S12 | Invalid slot declaration or missing canonical mapping | Clear blocker; no placement. |
| S13 | Reservation corresponds to observed run | No double counting; unknown/untracked execution blocks new admissions. |
| S14 | Very different limit/count inputs | No overflow or divide-by-zero; scoring remains deterministic. |

### 12.2 Store/concurrency and reconciliation tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| C01 | Concurrent schedulers claim last worker unit | Only budget-fitting admissions commit. |
| C02 | Parallel placement on different workers sharing final source quota | Source quota never overcommitted. |
| C03 | Manual and automatic binding race | One immutable binding, one source reservation. |
| C04 | Parallel duplicate placement of same pipeline | One binding and execution reservation. |
| C05 | Stop commits before stale placement transaction | Stale generation rejected, no new binding/admission. |
| C06 | Stop commits after placement but before send | No stale dispatch when recheck sees stop; release only with ordering evidence. |
| C07 | Stop during ambiguous in-flight start | Reservation remains until M3 barrier and cleanup confirmed. |
| C08 | Duplicate release / stale completion | No double release or removal of newer admission. |
| C09 | Stopped pipeline restarts while other pipeline uses freed unit | Wait on bound worker; no relocation. |
| C10 | Terminal failure with clean vs uncertain cleanup | Release only after safe correlated evidence; durable block preserved. |
| C11 | Start capacity rejection, retry same command | One reserved unit and binding; eventual admission if eligible. |
| C12 | Crash before atomic allocation commit | No partial binding or reservation. |
| C13 | Crash after commit before dispatch | Existing reservation reused; intent discovered on recovery. |
| C14 | Crash/timeout after dispatch | Matching observation/replay; no extra execution or release on silence. |
| C15 | Store outage during admission | No new successful allocation or RPC based on stale intent. |
| C16 | Freshness/authorization changes after candidate selection | Revalidate; stale/conflicting target blocked; no unsafe alternative. |
| C17 | Worker partition with outstanding reservations | Reservations retained; unaffected workers continue scheduling eligible independent work. |
| C18 | New worker incarnation | M3 RecoveryRequired; no duplicate accounting until verified recovery. |
| C19 | Worker limit reduction below reservations | Over-budget visible; new worker allocations blocked; stops still permitted. |
| C20 | Source quota reduction below reservations | No additional source reservations; existing quota retained. |
| C21 | Source budget/capacity increases | Waiting work discovered without repeating start. |
| C22 | Long prefix of blocked queue entries | Later feasible work evaluated; no head-of-line starvation due solely to batch limit. |
| C23 | Repeated equivalent intent + controller restart | Queue order and reservations preserved. |
| C24 | Populated M3 migration, including ambiguous dispatch | Existing bindings and intent preserved; conservative accounting or explicit blocker. |
| C25 | Identity/configuration discrepancy in migration | Fail closed for affected new scheduling; no cleanup or ETL reset. |

### 12.3 Real ETL integration tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| E01 | Auto-place three independent real pipelines across workers | Expected policy choices at controlled admission points; all replicate correct isolated logical data. |
| E02 | Worker with spare capacity lacks required profile | Pipeline selects compatible worker or waits; no unsafe execution attempt. |
| E03 | Worker execution capacity exhausted; stop one healthy run | Waiting eligible pipeline admitted after confirmed release; stopped binding/source quota retained. |
| E04 | Source quota exhausted across workers with spare execution capacity | New pipeline waits; stopping prior pipeline does not free its source quota. |
| E05 | Separate source cluster with available quota | Independent placement despite another source's exhaustion. |
| E06 | Controller restart with live pipelines and waiting work | Same assignments and live run IDs; no duplicate reservation/dispatch; queue restored. |
| E07 | Management partition of one worker | Its healthy replication continues and allocations remain; new independent work may use other eligible workers. |
| E08 | Stop intent during partition and subsequent reconnect | No false capacity release; cleanup barrier then reusable execution capacity. |
| E09 | Orchestration-store outage | No uncommitted scheduling; healthy CDC continues; reconciliation resumes. |
| E10 | Terminal ETL failure and explicit retry | Source quota persists; release/reacquire worker capacity safely; no silent resnapshot. |
| E11 | Verified same-worker replacement through M3 | Existing binding/quota preserved; no extra worker reservation or cross-worker takeover. |

## 13. Manual verification plan

The commands below illustrate the proposed interface. Adapt fields, service names, identity types and routes to the actual implementation and document runnable commands in the README. Use an isolated local development environment; never run crash tests against production.

### 13.1 Prepare fixture

Start three independently running worker processes and the controller. Keep the source, ClickHouse, durable ETL state and orchestration database separately stoppable. Use two local source PostgreSQL clusters or instances with canonical IDs and valid logical replication settings; distinct databases within the same cluster do not count as separate slot budgets.

| Worker | Execution limit | Source profile capabilities | Destination/state |
| --- | ---: | --- | --- |
| `worker-a` | 2 | east | local ClickHouse and ETL state |
| `worker-b` | 2 | east, west | same compatible profiles |
| `worker-c` | 1 | west | same compatible profiles |

Set east managed slot quota to 6, west to 6. Use separate source tables/publications and destination namespaces for every pipeline; each contains one table and declares two slot units for this controlled fixture, subject to verification against the pinned ETL version. Seed rows before starting and verify source setup, permissions, available slots/WAL senders and existing volumes. Choose test data markers unique to each pipeline.

```bash
docker compose up -d
export API=http://127.0.0.1:8080/v1
curl -fsS "$API/workers" | jq
curl -fsS "$API/source-budgets" | jq
```

### 13.2 Automatic placement

Create the M1-style `users`, `orders`, `products` pipelines without calling the assignment endpoint. Example creation (profile names/identity type illustrative):

```bash
curl -fsS -X POST "$API/pipelines" \
  -H 'Content-Type: application/json' \
  -d '{"id":"users","etl_identity":"users-01","source_profile":"east-local","source_cluster_id":"pg-east","slot_demand":2,"publication":"users_pub","destination_profile":"clickhouse-local","destination_namespace":"users_db","state_profile":"etl-state-local"}'
curl -fsS -X POST "$API/pipelines/users/start"
curl -fsS "$API/pipelines/users" | jq
```

Create `orders` on east and `products` on west in the same manner, using distinct identities, publications and targets. Start them in order, waiting for each reservation to commit before issuing the next start for a deterministic demonstration. With all workers initially fresh and empty, tie-break gives users to A; orders fits B with lower projected utilization; products can use B or C and has projected utilization 100% on either, so tie-break gives it to B. Record actual reservation snapshots and compare to policy rather than assuming an asynchronous batch always has the same order.

Check that each pipeline has exactly one binding, one source reservation, one execution reservation and one active run. Insert unique source data and verify ClickHouse logical state. No worker lacking the source profile is selected.

### 13.3 Execution capacity and waiting

For this test use a clean fixture or reset only the test environment intentionally before running it. Place enough west/east pipelines to fill a chosen worker using eligible explicit Stopped bindings or automatic placement. For example, with B full and C at its one execution limit, request another west pipeline while at least two west slot units remain; use a fixture with sufficient configured west quota if needed. Expect WaitingForCapacity, no remote task and no automatic binding if unassigned.

Stop one active compatible pipeline and wait for fresh confirmation of cleanup. Verify its execution reservation is released, but its binding and source reservation remain. The waiting pipeline should be admitted without repeating start if both source quota and worker capacity fit. Restart the stopped original pipeline when the worker is full; it must wait on its existing binding instead of moving elsewhere.

### 13.4 Source budget exhaustion

Use east pipelines with demand two and quota six. Bind three separate east pipelines (manual Stopped bindings are sufficient and leave reusable worker capacity free), then request a fourth unassigned east pipeline. Expect WaitingForSourceBudget even when worker capacity is available. Stop an existing east pipeline if active; the source allocation remains six and the fourth stays blocked. Create/start a compatible west pipeline with spare quota and capacity; it should proceed independently.

Increase the east configured quota to eight through the documented validated configuration mechanism **only after verifying physical PostgreSQL slot and WAL-sender capacity and headroom**. If a compatible worker is free and the request remains eligible, the waiting pipeline should now be placed automatically. Confirm the source reservation total changes once, not on every retry.

### 13.5 Concurrent requests and deterministic accounting

Prepare a fixture with only one execution unit or only two slot units remaining in a shared source budget. Create additional independent pipelines. Submit their start requests concurrently:

```bash
for id in extra-1 extra-2 extra-3; do
  curl -fsS -X POST "$API/pipelines/$id/start" &
done
wait
curl -fsS "$API/scheduling/queue" | jq
curl -fsS "$API/workers" | jq
curl -fsS "$API/source-budgets" | jq
```

Only the requests that fit may receive durable allocations. All valid start requests may still be acknowledged as desired Running. Verify reservation records using the implementation's read-only diagnostics and check run IDs. Repeat identical start requests; totals must not grow. Manual concurrency is supporting evidence, not a substitute for deterministic transactional race tests.

### 13.6 Controller restart and ambiguous admission

With real pipelines Running and additional desired Running requests waiting, stop/restart the controller only:

```bash
docker compose stop controller
# Insert source markers and verify they arrive in ClickHouse while controller is down.
docker compose start controller
curl -fsS "$API/pipelines" | jq
```

Verify exact binding IDs, worker incarnations, active run IDs, reservations and queue order survive. Use a test seam to suspend or terminate the controller after the placement commit and before the first start RPC; recover and verify the same binding is used, not a new worker. Separately inject a lost start response and prove reservation retention and same-run replay. A simple uncontrolled kill that misses the intended window is inconclusive.

### 13.7 Management partition and capacity retention

Reuse M3's Toxiproxy setup on the controller-to-worker-A RPC path only. Keep ETL source, destination and state connections healthy. Isolate worker A while it has an active pipeline and at least one reserved admission.

1. Observe A's stale/Unknown status and retained reservations.
2. Insert source records and verify healthy A replication continues.
3. Submit a stop for the active A pipeline; expect durable acceptance but no confirmed stop or capacity release.
4. Submit independent new work that can safely fit on B or C with available source quota; verify scheduling progresses there, never relocating A's binding.
5. Restore connectivity. Verify same incarnation, delivery of latest stop and M3 ordered cleanup evidence. Only then may the worker execution reservation be released. Verify source quota remains allocated.

### 13.8 Orchestration-store outage and budget reduction

Stop only orchestration PostgreSQL, verify healthy ETL continues and API mutations cannot acknowledge uncommitted state. Restore and check reconciliation recovers. Separately lower a test worker's configured placement limit beneath its current reservations, using the documented configuration mechanism without restarting the worker runtime if possible. Existing running pipelines stay alive; no additional worker allocation succeeds in that scope. Stop one safely and verify the over-budget condition resolves when totals fit. Perform the equivalent source-quota reduction test; do not expect stopping an execution to release source quota.

### 13.9 PostgreSQL diagnostics (read-only)

Run against each source cluster, using the same canonical mapping as the scheduler:

```sql
SHOW max_replication_slots;
SHOW max_wal_senders;
SELECT slot_name, slot_type, active, active_pid,
       restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots
ORDER BY slot_name;
```

Compare actual observed apply/table-sync slots to declared demands and reserved quotas, accounting for unrelated slots. Do not assume inactive means unused permanently, and do not manually drop slots or advance checkpoints to make the scheduler appear correct. Record any divergence between planned quota and physical source resources as a result to investigate.

## 14. Definition of done

- [ ] M1–M3 regression tests pass; populated M3 migrations preserve identities, bindings, intent and ambiguous dispatch evidence.
- [ ] Scheduler policy is independently testable, deterministic and explains why each pipeline cannot be placed.
- [ ] Three workers with different capabilities/capacity and at least two source clusters can be managed reproducibly.
- [ ] Eligible unassigned Running pipelines are automatically bound and admitted; Stopped ones are not automatically assigned.
- [ ] Manual binding and auto-placement use common source/resource constraints; binding cannot be overwritten.
- [ ] Database transactions prevent worker and shared-source quota overcommit during concurrent admission.
- [ ] Source and execution reservations have separate lifecycles and are exposed clearly.
- [ ] Execution reservation release respects M3 ordered stop/cleanup evidence; source quota remains allocated for stopped bindings.
- [ ] Capacity shortage, source shortage, incompatible profiles and stale observations are distinguishable in the API.
- [ ] Wait queue progresses independent feasible work and reacts to safe capacity release/configuration changes.
- [ ] Controller restart restores reservations and existing runs; no duplicate binding or admission after ambiguous dispatch.
- [ ] Management partition and store outage preserve healthy replication and never trigger takeover or false reservation release.
- [ ] Unexpected worker incarnation, terminal errors and retry preserve earlier milestone guarantees.
- [ ] Real data convergence is verified in ClickHouse, accounting for ETL replay semantics.
- [ ] Policy measurements for synthetic catalogs are reproducible and not misrepresented as real replication benchmarks.
- [ ] README documents actual commands, budget calculation assumptions, local setup, tests, failure demonstration and known limitations.
- [ ] Formatting, linting, workspace build and relevant tests pass (or specific upstream blockers are documented).

Suggested baseline commands:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Document exact commands for database-backed tests that are not part of the default test suite.

## 15. Engineering questions to resolve yourself

These are intended to guide your implementation decisions, not prescribe Rust code.

1. How will you model worker runtime capacity versus durable reservations without double counting active runs?
2. Where are the linearization points for a binding and each kind of resource reservation?
3. How will your SQL transaction prevent different workers from simultaneously consuming the last shared source quota?
4. How will you reconstruct execution reservations for M3's ambiguous dispatches on migration?
5. What is your rationale for projected-utilization scoring and tie-breaking? When would bin packing be preferable?
6. How will you enforce canonical source identity across different profiles without claiming to detect all aliases automatically?
7. How will you derive conservative slot demand from the pinned ETL revision and published tables? What assumptions could invalidate it?
8. Why must source quota survive an ordinary pipeline stop while execution capacity can be reused?
9. How will you prove a timed-out start cannot later consume a reservation you released? What M3 barrier is required?
10. How will you design queue scanning so bounded batches do not indefinitely hide feasible work behind blocked requests?
11. What happens when a manual bind races an automatic placement or a stop commits during placement?
12. How can capacity observations become stale between selection and dispatch, and what should the worker do?
13. How will you recover reservations after controller restart without treating missing inventory as free capacity?
14. Why isn't a heartbeat failure sufficient evidence for reassignment? What would M5 need to establish first?
15. Which replication-related measurements would justify improving the policy beyond explicit capabilities, worker capacity and source slot budgets?

## 16. Roadmap after M4

| Milestone | Focus | Exit condition |
| --- | --- | --- |
| M1 | Local replication runtime | Reliable concurrent ETL execution. |
| M2 | Persistent control plane | Durable intent and lifecycle reconciliation. |
| M3 | Distributed execution boundary | Independent workers, correct remote command delivery and observations. |
| M4 | Replication-aware placement | Safe automatic initial placement, admission budgets and waiting under contention. |
| M5 | Safe recovery and handover | Establish a concrete handover safety contract, then support justified cross-worker relocation/recovery. |
| M6 | Controller availability | Concurrent controllers only when requirements justify additional coordination. |
| M7 | Operational validation | Read-only replication telemetry, reproducible performance and chaos tests. |

M5 must consider apply/table-sync slot ownership, outstanding destination writes, ETL state mutations, old command barriers and verified cleanup. Do not assume moving a database row or expiring a lease fences the underlying writes. Do not introduce extra infrastructure unless the failure analysis demonstrates its necessity.

## 17. Review and delivery workflow

Implement M4 as a coherent increment and keep a short decision log. When requesting review, provide the repository/archive, scheduler implementation, migrations, configuration examples, policy tests, transaction race tests, manual test results and synthetic measurements. Review will focus on correctness of reservation accounting, transaction boundaries, deterministic placement, queue progress, ambiguity handling and adherence to the earlier control/data-plane separation.

Recommended GitHub README demo: start three workers and automatically place independent pipelines; show the worker and source quotas; exhaust a shared source quota despite spare worker capacity; then demonstrate that confirmed stopping releases worker capacity but not source quota. Partition one worker's management connection and show continued CDC and safe accounting. This directly communicates the replication-specific value of the project beyond a generic scheduler.

## 18. References

Consult the docs corresponding to the pinned dependency and PostgreSQL versions. These references support upstream behavior; they do not specify the proposed M4 implementation.

- [Supabase ETL repository](https://github.com/supabase/etl)
- [Configure PostgreSQL for ETL — replication slots](https://supabase.github.io/etl/guides/configure-postgres/#replication-slots)
- [Supabase ETL architecture](https://supabase.github.io/etl/explanation/architecture/)
- [PostgreSQL logical replication configuration](https://www.postgresql.org/docs/current/logical-replication-config.html)
- [PostgreSQL logical decoding concepts](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [PostgreSQL pg_replication_slots](https://www.postgresql.org/docs/current/view-pg-replication-slots.html)
- [PostgreSQL transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)
- [PostgreSQL explicit locking](https://www.postgresql.org/docs/current/explicit-locking.html)

---

**Current scope: Milestone 4 only.** Schedule new work safely and account for replication resources; keep existing bindings immutable. Do not build cross-worker failover until M5 establishes how to perform handover safely.
