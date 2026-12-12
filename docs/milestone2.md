# Replication Orchestrator — Milestone 2: Persistent Control Plane

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Ready for implementation after Milestone 1 acceptance  
**Specification version:** 1.0  
**Date:** December 12, 2026  
**Predecessor:** [Milestone 1 — project specification and replication runtime](milestone1.md)

> Build a durable, declarative management layer for PostgreSQL replication pipelines, powered by the existing Supabase ETL runtime. Persist operator intent and reconcile it with actual execution without making healthy replication depend on continuous controller availability.

## 1. Context and architectural refinement

Milestone 1 established the contract for a standalone worker that embeds Supabase ETL, runs several independent pipelines concurrently, supervises their lifecycle and resumes using durable ETL state. Milestone 2 builds on that contract; it does not rewrite the runtime. This specification assumes M1 is complete or that its remaining issues are explicitly documented before M2 integration.

### 1.1 Feedback from the Supabase engineer

Two observations from the discussion with a Supabase engineer shape the design:

- PostgreSQL already guarantees that only one receiver can consume a particular logical replication slot at a time. A separate distributed lock solely to provide this guarantee adds unnecessary infrastructure.
- Supabase's replicators do not know about the control plane. The data plane need not continually consult management services to continue healthy replication.

These observations motivate our own design; they are not a complete description of Supabase's internal production architecture.

**Architectural decisions for this project:**

1. Use PostgreSQL's replication-slot exclusivity rather than implementing a second slot lock.
2. Leave snapshots, table synchronization, checkpointing, WAL feedback and internal replication retries to ETL.
3. Keep the controller off the replication data path. An unavailable controller or orchestration database is not, by itself, a reason to stop a healthy pipeline.
4. Do not equate slot exclusivity with end-to-end pipeline fencing. Different slots, outstanding destination writes, ETL state mutations and in-flight snapshot work require separate consideration before allowing cross-worker takeover.
5. Build only coordination mechanisms justified by demonstrated requirements. Kubernetes remains a viable infrastructure substrate in production; this project is an independent learning and engineering exploration, not a replacement for it.

M1's local uniqueness, task supervision and shutdown invariants remain in force. This document supersedes the earlier assumption that worker leases and ownership epochs are necessarily the solution for later milestones. Their necessity must be established through failure analysis, not assumed in advance.

### 1.2 What does the controller actually add?

| Responsibility | Owner |
| --- | --- |
| Exclusive consumption of a particular logical slot | Source PostgreSQL |
| Initial snapshot, CDC, table state, replication progress and supported retries | Supabase ETL |
| Local execution, capacity, task cancellation and cleanup | M1 worker runtime |
| Persistent pipeline catalog, desired lifecycle state, management API and reconciliation | M2 controller |
| Workload placement and remote execution | Future orchestration milestones |

The main problem in M2 is **durable desired-state reconciliation**: after an operator asks for a pipeline to run or stop, the system should remember that decision and converge to it, even after a controller restart. This is distinct from managing WAL offsets or scheduling pods.

## 2. Objective and scope

### 2.1 Objective

Extend M1 with a single-instance control plane that:

- Persists immutable pipeline definitions and mutable desired state in PostgreSQL.
- Exposes a minimal REST management API.
- Reconciles desired state against the existing local worker's observed lifecycle state.
- Recovers committed operator intent after control-plane/process restarts.
- Handles concurrency, stale outcomes, database outages and terminal pipeline errors explicitly.
- Allows healthy replication to continue when only the management/reconciliation layer is unavailable.

### 2.2 In scope

- Axum HTTP server and SQLx-backed orchestration store; versioned database migrations.
- Pipeline creation, retrieval, listing, start, stop and explicit retry.
- Desired versus observed state and per-pipeline intent generations.
- Reconciliation with bounded concurrency, backoff and capacity handling.
- Durable terminal failure metadata and manual retry policy.
- Runtime adapter to M1, configuration/secret resolution, health and structured logging.
- Automated tests, real database tests and reproducible manual validation.

### 2.3 Out of scope

- Remote workers, gRPC, worker registration, heartbeats and distributed scheduling (M3/M4).
- Concurrent controllers, leader election, consensus, global leases and forced cross-worker takeover.
- Database-primary failover, custom slot management, custom WAL decoding and a second replication checkpoint store.
- Automatic retries of terminal ETL failures; ETL's internal retries are unaffected.
- Pipeline deletion, mutable replication definitions, destructive reset/re-snapshot, publication changes and credential rotation via the API.
- Authentication, authorization, TLS termination, public deployment, UI, production secret manager and multi-tenant security.

## 3. Architecture

### 3.1 Deployment model for M2

Use one application process containing independently managed controller and M1 runtime components. The controller calls the runtime through a local interface. This avoids introducing a temporary network protocol before M3 and retains the M1 implementation. The REST server and reconciliation loop must not own the lifetime of individual ETL tasks.

```mermaid
flowchart TD
    O[Operator / curl] --> A[Axum management API]
    A --> S[(Orchestration PostgreSQL)]
    R[Reconciliation loop] --> S
    R <-->|Local runtime interface| W[M1 pipeline manager]
    W --> E1[ETL pipeline A]
    W --> E2[ETL pipeline B]
    W --> E3[ETL pipeline C]
    P[(Source PostgreSQL)] --> E1 & E2 & E3
    E1 & E2 & E3 --> D[(ClickHouse)]
    E1 & E2 & E3 --> T[(Durable ETL state)]
```

**Important distinction:** restarting the controller component while the M1 runtime stays alive is different from restarting the entire application process. In the first case, already-running pipelines should stay active. In the second, local ETL tasks also terminate and must resume from their durable state. Do not claim independent process availability before M3 separates the worker and controller.

A controller outage does not mean that the process can accept new management requests or guarantee a requested stop. It means existing healthy data-plane activity does not require repeated controller authorization.

### 3.2 Component responsibilities

| Component | Responsibility |
| --- | --- |
| Management API | Validate request shape, commit operator intent, return typed errors and status. |
| Domain/application layer | Define lifecycle semantics, identity, generation changes and business validation. |
| Orchestration store | Atomic writes, uniqueness constraints, durable failure markers and catalog retrieval. |
| Reconciler | Observe runtime, compare with intent, request permitted operations and surface blockers. |
| Runtime boundary | Expose M1 start, stop, status, list and cleanup confirmation; translate domain configuration without leaking ETL internals. |
| Configuration resolver | Resolve references to local secrets and connection profiles at execution time. |
| Bootstrap/supervisor | Run migrations, initialize components, supervise tasks and handle process shutdown. |

The controller may trigger pipeline start or stop, but ETL itself must not import the controller, query its desired state or depend on its availability. Avoid duplicating M1's lifecycle registry in a competing in-memory manager.

### 3.3 Suggested workspace structure

```text
replication-orchestrator/
├── Cargo.toml
├── Cargo.lock
├── crates/
│   ├── common/                 # Shared identities/configuration/errors as needed
│   ├── replication/            # Existing ETL integration
│   ├── worker/                 # Existing runtime and local supervision
│   ├── controller/             # HTTP API, application service, reconciliation
│   │   └── tests/              # Controller/API integration tests
│   └── store/                  # SQLx orchestration persistence
│       └── tests/              # PostgreSQL persistence tests
├── migrations/                 # Orchestration schema (or store-owned directory)
├── config/
├── docs/
│   ├── milestone1.md
│   ├── milestone2.md
│   ├── architecture.md
│   └── guarantees.md
├── docker-compose.yml
└── README.md
```

This is a suggested layout. Adapt it to the actual M1 codebase. No empty future crates, distributed RPC protocol or generic framework are required.

## 4. Persistent domain model

### 4.1 Logical pipeline definition

Persist the following conceptual fields. Exact Rust types, SQL column names and normalization are design decisions.

| Field | Contract |
| --- | --- |
| Pipeline ID | Stable, operator-visible unique identifier; preferably client-supplied for safe create retries. |
| ETL identity | Stable identity from M1, reused across attempts and process restarts. |
| Source identity/profile | Canonical configured source scope plus connection/secret reference. |
| Publication | Explicit source publication. |
| Destination identity/profile | Canonical destination scope and target namespace plus connection/secret reference. |
| ETL state identity/profile | Durable state-store location and namespace/identity required by the pinned ETL revision. |
| Supported runtime settings | Validated settings compatible with M1; no arbitrary ETL reset flags. |
| Desired state | `Running` or `Stopped`. |
| Intent generation | Monotonically increasing per-pipeline revision for actual intent changes and explicit retry. |
| Failure marker | Sanitized terminal failure information for a specific generation and run, when durably recorded. |
| Audit timestamps | Creation and last intent update; optionally last observation. |

Creation defaults to `Stopped`. Definitions that determine replication identity are immutable in M2. This avoids accidentally restarting a pipeline with an incompatible source, publication, destination or ETL state.

### 4.2 Identity constraints

Use database-backed constraints for logical IDs and declared resource identities where practical. Prevent conflicting catalog definitions even when concurrent requests arrive. The same source may be used by independent pipelines, provided their ETL identities/slot namespaces and destination targets are compatible and isolated under the M1 contract.

For the demonstration, use one canonical source profile and distinct ETL identities, publications and destination namespaces. Reject overlapping declared destination targets and ETL state namespaces. Canonical profile IDs are administrative declarations: they cannot prove that two different DNS names or credential profiles do not point at the same physical server. Document that limitation rather than claiming universal conflict detection.

A slot is scoped to its PostgreSQL cluster; ETL may use multiple slots per pipeline, including table-sync slots. Use the pinned upstream naming/identity rules instead of assuming one slot equals an entire pipeline.

### 4.3 Desired, observed and reconciliation status

Keep these concepts separate:

| Field | Values / meaning |
| --- | --- |
| Desired state | `Running`, `Stopped`; durable operator intent. |
| Observed execution | M1 `Pending`, `Starting`, `Running`, `Stopping`, `Stopped`, `Failed`, or `Unknown` when no trustworthy observation is available. |
| Reconciliation condition | Examples: `Converged`, `Pending`, `WaitingForCapacity`, `Blocked`, `Unknown`; reason explains mismatch. |
| Intent generation | Current catalog revision. |
| Run identity | Unique execution attempt identity, including process incarnation if needed to avoid collisions across restarts. |
| Last observation | Timestamp and optional source of observation; cached observations are not live proof. |
| Failure reason | Sanitized error category and actionable explanation. |

A persistent observation cache is optional. If one is implemented, a previously recorded `Running` status is historical after a restart until the runtime confirms it. Never use it as proof that a task still exists or has stopped.

`Running` means the execution has reached the M1 readiness condition, not that all tables are synchronized or that the destination is caught up. Do not infer replication progress from controller state.

### 4.4 State ownership

The orchestration store is authoritative for the catalog and intent. The worker runtime is authoritative for its local execution and cleanup. ETL and PostgreSQL are authoritative for their replication state and WAL feedback.

Do not create a second authoritative `confirmed_flush_lsn`, checkpoint or per-table sync state column in the orchestration schema. Later read-only telemetry may report those values, with provenance and observation time. Never use cached telemetry to advance or overwrite upstream progress.

The orchestration database may share a physical PostgreSQL instance with the ETL state store in development, but separate logical schemas/databases and migrations are required. Use separate services in the control-store outage test so it does not inadvertently disable ETL's dependencies.

## 5. Management API contract

Use a versioned local REST API, e.g. `/v1`. The following routes and response codes are proposed defaults; equivalent documented behavior is acceptable.

| Method | Endpoint | Behavior | Success |
| --- | --- | --- | --- |
| POST | `/v1/pipelines` | Validate and persist a new stopped pipeline. | 201 |
| GET | `/v1/pipelines` | List definitions and current status/conditions. | 200 |
| GET | `/v1/pipelines/{id}` | Read one pipeline's definition and status. | 200 |
| POST | `/v1/pipelines/{id}/start` | Persist desired Running; do not wait for replication. | 202 |
| POST | `/v1/pipelines/{id}/stop` | Persist desired Stopped; do not wait for termination. | 202 |
| POST | `/v1/pipelines/{id}/retry` | Explicitly retry a blocked/failed Running pipeline when cleanup is confirmed. | 202 |
| GET | `/healthz` | Process/API liveness. | 200 |
| GET | `/readyz` | Management readiness: migrations, store and reconciliation availability. | 200 or 503 |

### 5.1 Semantics

- A successful mutation response means intent was durably committed, not that the worker completed the action. Return the committed generation and desired state.
- Repeated start/stop requests with unchanged desired state are idempotent; do not increment generation or start a second run. An idempotent response may be 200 rather than 202; document the choice.
- Start on a blocked pipeline already desired Running is a no-op with its blocker visible. Retry is the explicit recovery action. A stop followed by start creates new intent and clears the previous generation's block, but must still respect cleanup/identity constraints.
- Retry is allowed only when desired state is Running, the current generation is terminally blocked, and the previous execution is confirmed cleaned up. Bind it to the expected generation (body field or equivalent precondition) so a replay cannot retry a newer failure. Concurrent/replayed retries for the same failed generation cannot create additional accepted retry generations.
- Create with an existing ID must not overwrite the definition. An identical replay may return the existing resource or a documented conflict; a conflicting replay must be rejected.
- Concurrent conflicting intent changes are serialized by the store; the latest committed intent wins. Optional optimistic preconditions may reject stale clients instead. Document the policy.
- A stop accepted while a start is underway does not imply instantaneous termination. The reconciler must converge to the latest committed intent and M1 must supervise cancellation.
- If commit fails or its outcome is unknown, do not claim success or issue a runtime operation based on an uncommitted request. The client may re-read/retry to resolve ambiguity.
- List output is deterministically ordered and secret-free. Document limits; pagination is optional for the small local demonstration catalog.

### 5.2 Example request and response

Illustrative JSON contract, not implementation code. Profile names refer to local configuration; do not submit live credentials through the API.

```json
{
  "id": "users",
  "etl_identity": "users-01",
  "source_profile": "source-local",
  "publication": "users_pub",
  "destination_profile": "clickhouse-local",
  "destination_namespace": "users_db",
  "state_profile": "etl-state-local"
}
```

Example status after start has been committed but capacity is unavailable:

```json
{
  "id": "users",
  "desired_state": "running",
  "observed_state": "stopped",
  "generation": 1,
  "condition": "waiting_for_capacity",
  "run_id": null,
  "reason": "worker_capacity_exhausted"
}
```

Generation numbers in examples are illustrative. Choose and document whether creation begins at zero or one.

### 5.3 Errors and security boundary

| HTTP status | Meaning |
| --- | --- |
| 400 / 422 | Malformed request or invalid domain configuration. |
| 404 | Unknown pipeline. |
| 409 | Identity conflict, invalid retry precondition or incompatible lifecycle operation. |
| 503 | Orchestration store or management dependency unavailable. |
| 500 | Unexpected internal failure, without sensitive detail. |

Use a stable machine-readable error code with a sanitized message. Never leak connection strings, passwords, tokens or raw driver errors containing secrets. Bind the server to loopback by default; if container networking requires a wider bind, publish only to a trusted local interface. This is not a public production API.

## 6. Reconciliation

### 6.1 Model

The API writes intent. The reconciler independently observes the runtime and acts on discrepancies. It must work without an in-memory notification from the API: periodic rescan or equivalent durable discovery is required so a crash after commit but before notification cannot lose an operation. Notifications may accelerate convergence.

```mermaid
flowchart TD
    A[Read committed intent] --> B[Observe local runtime and cleanup]
    B --> C{Trustworthy observation?}
    C -->|No| X[Report Unknown / block unsafe action]
    C -->|Yes| D{Desired state satisfied?}
    D -->|Yes| E[Report status; no action]
    D -->|No| F{Eligible and safe to act?}
    F -->|No| G[Wait or report blocker]
    F -->|Yes| H[Recheck intent and request M1 operation]
    H --> I[Observe outcome and record relevant status]
    E --> J[Next bounded reconciliation pass]
    G --> J
    X --> J
    I --> J
```

### 6.2 Decision table

| Desired | Observed / condition | Action |
| --- | --- | --- |
| Running | Pending / Stopped, clean and not blocked | Request start if capacity is available. |
| Running | Starting / Running | No duplicate start; observe. |
| Running | Stopping | Wait for confirmed termination, then reconsider latest intent. |
| Running | Failed, current generation terminally blocked | No automatic terminal retry; await explicit retry or new intent. |
| Running | Capacity exhausted | Keep intent; mark waiting and retry admission with bounded polling/backoff. |
| Running | Unknown or cleanup unconfirmed | Do not start a competing attempt; report uncertainty. |
| Stopped | Starting / Running | Request graceful stop. |
| Stopped | Stopping | Observe completion; do not repeat conflicting cleanup. |
| Stopped | Pending / Stopped, no execution | No action; converged. |
| Stopped | Failed, cleanup confirmed | No restart; report terminal execution history and stopped intent satisfied. |
| Stopped | Unknown / cleanup unconfirmed | Do not report a clean stop; resolve observation or surface blocker. |

### 6.3 Concurrency and convergence rules

- Serialize reconciliation actions per logical pipeline; allow independent pipelines to make progress concurrently with a finite concurrency limit.
- Use M1's atomic admission and duplicate protection as the final local guard. A status read followed by start is not itself atomic.
- Re-read or validate the latest intent immediately before issuing an operation. A newer intent may still commit after this check; guarantee eventual reconciliation, not instantaneous cancellation across the database/runtime boundary.
- Never hold a store transaction or shared manager lock across ETL startup, shutdown or unbounded I/O.
- Associate operation outcomes with run identity and the relevant generation. Re-observe existing live runs after controller restart; do not discard a real live run just because a newer intent exists.
- Persist failure markers/status changes with conditional writes so stale outcomes cannot overwrite the latest generation or newer attempt.
- If a run fails and cleanup is confirmed, block further starts for that generation. A failure produced by cancellation for superseded intent is not automatically a terminal failure of the new generation.
- Do not starve stop operations behind starts waiting for capacity. Polling and queueing must remain bounded; document the ordering/fairness policy.
- Controller reconciliation must never directly delete a slot, reset checkpoints or force a resnapshot.

### 6.4 Terminal failure policy

Distinguish between:

- **Transient orchestration failure:** catalog read/write timeout or runtime observation unavailable. Back off and recover when possible; do not kill healthy executions.
- **Capacity exhaustion:** wait for capacity without turning the pipeline into terminal failure.
- **Internal ETL retry:** observe execution; do not launch a competing run.
- **Terminal execution failure:** surface sanitized failure, block that generation and require explicit retry/new intent after cleanup.
- **Uncertain cleanup:** report blocked/unknown and refuse restart while the prior execution may remain active.

A recorded terminal failure must survive a controller/process restart. If the orchestration store is unavailable when a terminal event occurs, retain a pending local failure marker and suppress retries until it can be persisted. If the entire process crashes before the failure marker commits, that volatile outcome can be lost; a fresh process may resume the last durable Running intent once the prior process is confirmed dead. Document this crash window and do not claim durable exactly-once execution or failure recording. No automatic loop of rapid terminal restarts is acceptable within a live controller session.

## 7. Recovery and operational guarantees

### 7.1 Single-instance boundary

M2 is deliberately single-instance. One controller owns one local worker runtime; do not start another process or an external M1 worker with the same pipeline identities. Configure deployment to run one instance and document how operators verify the old process has exited before replacement. A same-host process guard is optional defense in depth, not distributed fencing. No automatic second-instance takeover is supported.

M2 cannot prove that remote or external workers are absent, nor does it safely take over their destination writes. A PostgreSQL slot conflict should be reported via ETL's existing behavior; do not terminate another session to bypass it.

### 7.2 Controller-component restart

If the HTTP/reconciler components are stopped and restarted while the local worker survives:

1. Do not cancel healthy ETL tasks just because management components restart.
2. Load persisted definitions and desired intent.
3. Observe existing worker executions rather than starting replacements blindly.
4. Resume reconciliation, including persisted stop requests that had not been applied.
5. Preserve run identities for executions that never stopped.

Provide a reproducible test seam (component-level harness or equivalent) to exercise this distinction without killing the whole process.

### 7.3 Full application restart

When the previous process is confirmed terminated, initialize an empty local runtime, load catalog and reconcile from committed intent:

- Desired Stopped pipelines remain stopped.
- Desired Running pipelines without a durable terminal block are eligible to resume using the same ETL identity and durable state.
- Recorded terminal failures remain blocked until explicit retry/new intent.
- If a stale PostgreSQL session still occupies a slot, use the pinned ETL retry behavior. Do not create alternate slots or forcibly terminate sessions to claim recovery.

Crash recovery is conditional on compatible configuration, retained WAL, valid slots, durable ETL state and destination durability. ETL's at-least-once semantics permit replay. No zero-data-loss claim under arbitrary failures is made.

### 7.4 Orchestration-store outage

During a controller-store outage, assuming the source, ETL state store and destination remain healthy:

- Existing healthy pipelines continue replicating independently.
- Mutation endpoints fail explicitly instead of acknowledging uncommitted intent.
- Reconciliation does not issue new operations from stale cached desired state; already-issued operations may complete.
- Observations may be shown only with explicit freshness/uncertainty; endpoints requiring catalog access may return 503.
- Reconciliation resumes from authoritative durable intent when connectivity returns.

Do not configure an external liveness policy that automatically kills healthy pipelines solely because management readiness is false. In a co-located M2 process, that would defeat the intended failure isolation.

### 7.5 Graceful application shutdown

Stop admitting new management requests and reconciliation actions, then invoke M1's worker shutdown and wait for its bounded cleanup policy. Process shutdown is not an operator instruction to change every desired state to Stopped. Preserve intent so a later process can resume previously desired Running pipelines. Report unsuccessful cleanup truthfully.

## 8. Functional requirements

All are mandatory unless explicitly marked optional.

| ID | Requirement |
| --- | --- |
| M2-FR-01 | Apply versioned orchestration migrations and initialize PostgreSQL persistence. |
| M2-FR-02 | Create a validated, initially stopped, immutable pipeline definition. |
| M2-FR-03 | Enforce catalog identity uniqueness under concurrent creation. |
| M2-FR-04 | Retrieve/list pipeline definitions with desired/observed state, generation and sanitized conditions. |
| M2-FR-05 | Persist start and stop intent atomically; repeated equivalent requests are idempotent. |
| M2-FR-06 | Discover committed intent through periodic reconciliation without relying on transient API notifications. |
| M2-FR-07 | Integrate M1 start/stop/status and retain its concurrency, capacity and cleanup guarantees. |
| M2-FR-08 | Reconcile multiple pipelines concurrently within finite limits; eventually admit waiting pipelines when capacity becomes available and intent remains eligible. |
| M2-FR-09 | Handle simultaneous start/stop/retry safely and converge to the latest committed generation. |
| M2-FR-10 | Record terminal failures durably when the store is available; require explicit retry/new intent and confirmed cleanup. |
| M2-FR-11 | Reject stale retry requests and ignore stale status/failure updates. |
| M2-FR-12 | Recover controller components without duplicating live pipeline executions. |
| M2-FR-13 | Restore persisted intent after full process restart, with stable ETL identities and correct stopped/blocked behavior. |
| M2-FR-14 | Keep healthy replication running during a management-only outage; fail mutations clearly and recover reconciliation. |
| M2-FR-15 | Support bounded graceful application shutdown without modifying persistent desired state. |
| M2-FR-16 | Expose liveness/readiness and structured logs with actionable failure reasons. |
| M2-FR-17 | Provide reproducible local setup, example configurations, manual API commands and integration tests. |

## 9. Correctness invariants

| ID | Invariant |
| --- | --- |
| M2-INV-01 | A successful intent mutation is backed by a committed orchestration-store record. |
| M2-INV-02 | At most one catalog definition exists per logical ID; declared incompatible identities cannot be admitted concurrently. |
| M2-INV-03 | Intent generation never regresses or changes for a repeated equivalent start/stop. |
| M2-INV-04 | Within the supported single-runtime boundary, no pipeline has overlapping active attempts, and M1 capacity is never exceeded. |
| M2-INV-05 | Status from an old run/generation cannot overwrite a newer run/generation's durable failure state. |
| M2-INV-06 | No restart occurs while cleanup is unresolved; unknown does not mean stopped. |
| M2-INV-07 | A current durably recorded terminal block prevents automatic starts until valid new intent. |
| M2-INV-08 | The controller cannot advance/reset ETL checkpoints or drop slots as part of ordinary lifecycle operations. |
| M2-INV-09 | Healthy execution does not depend on continual controller or orchestration-store connectivity. |
| M2-INV-10 | Application shutdown preserves committed operator intent and does not misrepresent cleanup. |
| M2-INV-11 | Convergence is eventual under a stable intent, working dependencies, available capacity, eligible pipeline and responsive runtime; it is not guaranteed under permanent failures. |

## 10. Non-functional requirements

| ID | Requirement |
| --- | --- |
| M2-NFR-01 | Use async, bounded database and runtime-control operations; do not block Tokio executor threads. |
| M2-NFR-02 | Configure reconciliation interval, action concurrency, store connection/statement deadlines and shutdown deadline. Document defaults and trade-offs. |
| M2-NFR-03 | Use bounded backoff during dependency failures; no busy loops, unbounded task spawning or infinite retry storms. |
| M2-NFR-04 | Keep SQL transactions short and avoid holding synchronization primitives across unbounded I/O. |
| M2-NFR-05 | Use typed errors and structured logs with pipeline ID, intent generation, run ID and operation outcome; redact secrets. |
| M2-NFR-06 | Keep domain/API logic separate from SQL and ETL-specific integration; reuse M1 interfaces and avoid speculative abstractions. |
| M2-NFR-07 | Retain M1's tested ETL revision and lockfile unless an upgrade is explicitly justified and regression-tested. Pin compatible container versions. |
| M2-NFR-08 | Provide deterministic race tests, bounded integration waits and isolated fixtures. |
| M2-NFR-09 | Document local-only deployment and known crash windows; no claims of HA, global fencing or exactly-once execution. |

No numerical throughput or latency SLO is required yet. Record reconciliation latency and recovery observations as development evidence rather than production benchmarks.

## 11. Testing and acceptance criteria

### 11.1 Unit and concurrency tests

Use a controllable fake M1 runtime and, where appropriate, a fake store. Use barriers or explicit signals to arrange race conditions, not arbitrary sleeps. Database atomicity must additionally be tested against real PostgreSQL.

| Test ID | Scenario | Expected result |
| --- | --- | --- |
| UT-01 | Create valid/invalid definition | Correct validation; no credentials exposed. |
| UT-02 | Reconcile Running with a stopped clean runtime | Exactly one admitted start; status eventually reflects observed execution. |
| UT-03 | Repeated reconciliation of Starting/Running | No duplicate start. |
| UT-04 | Reconcile Stopped with active runtime | Graceful stop requested; no premature Stopped claim. |
| UT-05 | Commit stop while start is underway | Latest intent eventually wins; no orphan execution. |
| UT-06 | Start while prior run is stopping | Wait for cleanup before starting again. |
| UT-07 | Rapid alternating start/stop requests | Stable final intent converges; no overlapping attempts. |
| UT-08 | Stale completion after newer generation/run | No overwrite of current failure marker or observation. |
| UT-09 | Capacity unavailable, then released | Waiting condition; eligible pipeline eventually starts. |
| UT-10 | Capacity wait concurrent with stop | Stop is not starved; no start for a canceled waiting intent. |
| UT-11 | Terminal ETL error | Current generation blocked; no terminal retry storm. |
| UT-12 | Concurrent/replayed retry | One new intent generation per eligible failed generation. |
| UT-13 | Cleanup cannot be confirmed | No restart; status remains blocked/unknown. |
| UT-14 | Runtime observation fails | Unknown surfaced, no competing start. |
| UT-15 | Store read fails during reconciliation | Backoff; no new operations from cached intent; healthy execution unaffected. |
| UT-16 | Store write fails while recording terminal failure | Pending failure retained locally; no retry until persisted. |
| UT-17 | Controller component stops/restarts with live runtime | Existing run adopted through observation; no replacement or duplicate. |
| UT-18 | Shutdown while reconciliation is active | New actions rejected, owned work accounted for, desired state unchanged. |

### 11.2 PostgreSQL store and API integration tests

| Test ID | Scenario | Expected result |
| --- | --- | --- |
| DB-01 | Apply migrations to fresh database and restart | Schema initializes; migration application remains safe and versioned. |
| DB-02 | Concurrent create with same logical ID | One definition; no overwrite. |
| DB-03 | Concurrent create with conflicting declared resource identities | Database-enforced conflict. |
| DB-04 | Repeated and concurrent intent writes | Atomic changes and monotonic generations according to documented policy. |
| DB-05 | Conditional update from obsolete generation | Stale failure/status write rejected. |
| DB-06 | Concurrent retry for one failed generation | At most one accepted retry generation. |
| DB-07 | Commit succeeds but notification is lost | Reconciliation discovers durable intent independently. |
| DB-08 | Store unavailable during API mutation | No success response or direct runtime action. After recovery, actual committed state is authoritative. |
| DB-09 | API error and status contracts | Correct not-found/conflict/unavailable responses; secret redaction. |
| DB-10 | Restart with persisted definitions and terminal failure | Catalog, desired state and current failure marker restored. |

### 11.3 End-to-end tests with real ETL

Keep source, ETL state, destination and orchestration-store persistence intact except when a test explicitly targets one dependency. Use isolated fixtures and bounded polling. M1's full suite remains a regression requirement.

| Test ID | Scenario | Expected result |
| --- | --- | --- |
| IT-01 | Create pipeline through REST; start it | Initial snapshot and CDC converge to expected logical destination state. |
| IT-02 | Manage three independent pipelines through API | Concurrent replication; capacity and isolation preserved. |
| IT-03 | Stop one pipeline and generate changes; start again | Other pipelines unaffected; stopped pipeline resumes from valid durable state. |
| IT-04 | More desired Running pipelines than available capacity | Extra pipeline waits and starts after capacity is freed. |
| IT-05 | Restart management component while worker remains alive | Same run identities; no replication interruption caused by management restart. |
| IT-06 | Gracefully restart full application with mixed desired states | Running resumes; Stopped stays stopped; persisted failure stays blocked. |
| IT-07 | Kill application after committed start/stop intent | After confirming prior process exit, recovered catalog converges to persisted intent; no lost accepted commands. |
| IT-08 | Shut down only orchestration PostgreSQL during CDC | Existing pipelines continue, API reports unavailability, and reconciliation resumes after store recovery. |
| IT-09 | Terminal failure and explicit retry | Error is visible and persists; no automatic terminal retry; successful retry after fixing cause and cleanup. |
| IT-10 | Abrupt process termination during active replication | Stable ETL identity and valid retained WAL/state allow eventual logical convergence; replay permitted. |

For recovery tests, compare destination logical values and relevant upstream replication progress indicators, not just row counts. Confirm no unexpected initial re-copy or alternate replication identity. Report any upstream retry or cleanup behavior that limits the test.

## 12. Manual verification plan

The commands below illustrate the proposed interface. The implementation must provide actual runnable commands in the README, including the real application binary, profile configuration, service names and ETL identity type. These are not commands that have been executed against the user's implementation.

### 12.1 Start the development environment

Use the existing M1 source, durable ETL state and ClickHouse setup. Add an independent orchestration PostgreSQL service with a named volume, for example `orchestration-db`. Configure profiles `source-local`, `clickhouse-local` and `etl-state-local` in the application; prepare the M1 `users`, `orders` and `products` publications and isolated destination namespaces.

```bash
docker compose up -d
# Run the M2 application using the documented binary/configuration.
# Example only, assuming the binary belongs to crates/controller:
cargo run -p controller
```

Set the API endpoint and verify readiness:

```bash
BASE=http://127.0.0.1:8080
curl -fsS "$BASE/healthz"
curl -fsS "$BASE/readyz"
```

The port is an illustrative development default. Use the configured port.

### 12.2 Create and start a pipeline

```bash
curl -fsS -X POST "$BASE/v1/pipelines" \
  -H 'Content-Type: application/json' \
  -d '{"id":"users","etl_identity":"users-01","source_profile":"source-local","publication":"users_pub","destination_profile":"clickhouse-local","destination_namespace":"users_db","state_profile":"etl-state-local"}'

curl -fsS "$BASE/v1/pipelines/users"
curl -fsS -X POST "$BASE/v1/pipelines/users/start"
curl -fsS "$BASE/v1/pipelines/users"
```

Expected: creation records Stopped intent without an active ETL execution. Start changes desired state to Running; observed state converges asynchronously. Adapt the example ETL identity to the pinned revision's required type. Insert a uniquely identifiable row at the source, then verify its logical state in ClickHouse.

### 12.3 Exercise idempotency and concurrent requests

```bash
for i in $(seq 1 10); do
  curl -fsS -X POST "$BASE/v1/pipelines/users/start" &
done
wait
curl -fsS "$BASE/v1/pipelines/users"
```

Expected: unchanged desired generation for equivalent requests; exactly one active run. Inspect runtime logs and replication identity. Do not infer uniqueness solely from the final API response.

Issue start and stop concurrently, then explicitly set a final desired state. Verify convergence to the final committed intent after all earlier requests have completed. The deterministic race tests remain necessary because manual timing cannot reliably exercise every interleaving.

### 12.4 Verify independent execution and capacity waiting

Register `orders` and `products` with distinct ETL identities, publications and namespaces. Configure local capacity to two, then start all three. Verify two active pipelines and one waiting for capacity. Stop one of the active pipelines and confirm that the waiting pipeline starts after cleanup. Verify the stopped pipeline no longer processes new changes; verify the other two do.

### 12.5 Verify management-only outage

With at least one pipeline actively replicating:

```bash
# Replace with the actual orchestration-store Compose service name.
docker compose stop orchestration-db
```

1. Insert a new marker row into the source and confirm it reaches ClickHouse while the orchestration store is down.
2. Call `/readyz` and attempt an intent mutation. Readiness should fail and the mutation must not be acknowledged as successful without a commit.
3. Restore only the orchestration store:

```bash
docker compose start orchestration-db
```

4. Wait for readiness and inspect the catalog. Confirm healthy pipelines were not restarted just because management was unavailable. Reissue any uncommitted operator intent and verify convergence.

This test must use a separate orchestration-store service, not a shared database instance that also hosts ETL's state or the replication source.

### 12.6 Verify controller-component and full-process recovery

Use the implementation's component test harness to suspend/recreate the reconciler and HTTP server while keeping the local runtime alive. Verify continuous CDC and unchanged run IDs. A normal process kill cannot test this property in M2 because the runtime is co-located.

For full-process recovery:

1. Keep `users` desired Running, stop `orders`, and leave one pipeline in a durably blocked terminal state if possible.
2. Stop the application gracefully. Verify stored desired states do not change.
3. Restart the application with the same catalog and ETL state.
4. Verify users resumes, orders remains stopped and the blocked pipeline does not automatically restart.
5. Repeat with abrupt termination in the isolated development environment; confirm the previous process exited before starting a replacement. Keep the database volumes and replication slots intact.

For the commit-before-action crash window, use a test seam to stop the reconciler after a successful API mutation and before it acts. Restart the controller or application and confirm the committed action is discovered without relying on a lost notification.

### 12.7 Verify terminal failure and retry

Use a dedicated test pipeline whose configured secret/profile can temporarily resolve to invalid credentials. Trigger a reproducible terminal ETL error, allowing upstream internal retries to finish. Confirm desired state remains Running, observed failure is visible, and the generation is blocked. Restart the controller/application and confirm the durable block persists.

Repair the secret outside the API without changing replication identity, confirm cleanup, and call retry with the current blocked generation:

```bash
# Replace 1 with the actual blocked generation returned by the API.
curl -fsS -X POST "$BASE/v1/pipelines/users/retry" \
  -H 'Content-Type: application/json' \
  -d '{"expected_generation":1}'
```

Use the affected test pipeline ID rather than a healthy users pipeline if they differ. Confirm a new generation starts and replication succeeds. Replaying the old retry request must not authorize another run.

### 12.8 Inspect PostgreSQL without modifying replication progress

Use a read-only diagnostic query on the **source** PostgreSQL instance:

```sql
SELECT slot_name, active, active_pid, restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_type = 'logical'
ORDER BY slot_name;
```

Inspect the expected apply and table-sync slots according to the pinned ETL revision. A temporary inactive slot does not automatically mean a pipeline is safe to take over. Do not drop a slot or terminate another replication connection to make a test pass.

## 13. Definition of done

- [ ] M1 acceptance criteria and regression tests still pass.
- [ ] Versioned orchestration migrations and reproducible database setup are committed.
- [ ] REST API supports create, list, get, start, stop, retry, liveness and readiness.
- [ ] Pipeline definitions and operator intent survive process restarts.
- [ ] API acknowledgment is based on durable commit, not task launch.
- [ ] Reconciliation discovers persisted changes without transient notifications.
- [ ] Repeated start/stop and concurrent requests respect M1 uniqueness/capacity.
- [ ] Desired and observed state are separate; stale or unknown status is not misrepresented.
- [ ] Three real pipelines can be managed through the API.
- [ ] Capacity waiting, cancellation and latest-intent convergence are tested.
- [ ] Terminal failure is durably blocked; explicit retry is generation-aware.
- [ ] Management-component restart does not interrupt an otherwise healthy local runtime.
- [ ] Full-process restart restores Running/Stopped/Blocked intent correctly.
- [ ] Management-only database outage does not stop healthy replication.
- [ ] Graceful shutdown preserves intent and reports accurate cleanup outcomes.
- [ ] ETL identities, slots and durable state are not reset by ordinary orchestration operations.
- [ ] Credentials do not appear in logs, API responses or committed example configuration.
- [ ] README includes actual setup commands, API examples, failure demonstration and limits.
- [ ] Architecture and guarantees documentation reflect the revised design.
- [ ] Formatting, lint, build and test checks pass, or any upstream limitations are precisely documented.

Suggested baseline checks:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Document a separate exact command for database-backed tests if excluded from the default suite.

## 14. Engineering design questions

Resolve these yourself before or during implementation. The specification defines outcomes, not the solution code.

1. Where are the transaction/linearization points for creating a pipeline and changing intent?
2. How will you make immutable ETL/resource identities unique without claiming to detect undeclared aliases?
3. What is the simplest reconciliation mechanism that cannot lose a committed command?
4. How will you serialize actions per pipeline without holding locks across long ETL operations?
5. How will you associate a run's terminal event with the right intent generation when stop/start requests race?
6. How will you distinguish an internal ETL retry, a terminal error, a transient store error and an unknown observation?
7. How will you prevent a terminal failure from being repeatedly restarted if persisting its failure marker temporarily fails?
8. How will you detect or avoid capacity starvation, particularly if starts are slow and stop requests arrive?
9. How will you distinguish controller-component shutdown from worker/process shutdown in Tokio task ownership?
10. What does your readiness endpoint mean, and why should a readiness failure not kill healthy replication?
11. How will you test a crash between commit and runtime action and between terminal outcome and durable failure recording?
12. How would this local runtime boundary evolve to remote workers in M3 without forcing ETL to depend on controller heartbeats?
13. Which future replication-specific requirements actually justify more coordination than PostgreSQL, ETL and Kubernetes already provide?

## 15. Revised roadmap after M2

| Milestone | Objective | Exit condition |
| --- | --- | --- |
| M1 — Replication runtime | Local concurrent ETL lifecycle. | Existing M1 acceptance criteria met. |
| M2 — Persistent control plane | Durable intent, REST, local reconciliation. | Committed intent survives failures; management outage does not stop healthy local execution. |
| M3 — Distributed execution boundary | Separate controller and worker processes; remote commands and observation. | Multiple workers can be managed; replication remains independent of management connectivity. |
| M4 — Replication-aware placement | Capacity-aware placement and resource/admission policy. | Predictable placement and waiting, including slot budget and other measurable constraints where supported. |
| M5 — Safe recovery and handover | Validate graceful relocation, crash recovery and partition behavior. | Takeover only when its safety contract is demonstrated; no unnecessary coordination primitives. |
| M6 — Controller availability | Support multiple controller instances if justified. | Concurrent reconciliation does not create conflicting valid assignments. |
| M7 — Operational validation | Read-only replication telemetry, benchmarks and fault injection. | Reproducible results and explicit limitations. |

This is a direction, not a complete specification for later milestones. M3 may use worker registration/heartbeats for observation, but missing heartbeats must not automatically revoke a healthy ETL execution. M5 must distinguish active-slot exclusivity from complete pipeline/destination/state safety. If safe handover cannot be demonstrated, withhold takeover rather than inventing stronger guarantees.

## 16. Review and delivery workflow

Implement M2 as one coherent increment. Provide the repository or archive, setup instructions, test results, a brief decision log and known shortcomings when requesting review. The main review areas will be transaction boundaries, reconciliation correctness, generation handling, local runtime integration, crash windows, failure isolation and whether abstractions are justified.

For the project README, show a short demonstration of creating a pipeline through the API, observing asynchronous convergence, restarting the controller/application, and continuing replication during an orchestration-store outage. That is more informative than adding extra infrastructure without a concrete requirement.

## 17. References

Primary references; consult the versions corresponding to the project's pinned dependencies.

- [Supabase ETL repository](https://github.com/supabase/etl) — runtime integration and source code.
- [Supabase ETL architecture](https://supabase.github.io/etl/explanation/architecture/) — snapshot, CDC, durable recovery and delivery semantics.
- [Configure Postgres for ETL](https://supabase.github.io/etl/guides/configure-postgres/) — replication slots, permissions, retries and slot budgeting.
- [PostgreSQL logical decoding concepts](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html) — logical slot semantics and single active receiver guarantee.
- [PostgreSQL pg_replication_slots](https://www.postgresql.org/docs/current/view-pg-replication-slots.html) — read-only operational state and LSN observations.
- [Axum](https://docs.rs/axum/) — management API framework.
- [SQLx](https://docs.rs/sqlx/) — PostgreSQL integration and migrations.
- [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown) — task lifecycle and cancellation.
- [Kubernetes controllers](https://kubernetes.io/docs/concepts/architecture/controller/) — declarative reconciliation as a conceptual reference, not an M2 dependency.

---

**Current scope: Milestone 2 only.** Make pipeline management durable, observable and reconciled before adding distributed worker communication. Reuse PostgreSQL and Supabase ETL guarantees; introduce new coordination only where an actual correctness or operational requirement calls for it.
