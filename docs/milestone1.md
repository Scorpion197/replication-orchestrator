# Replication Orchestrator — Project specification & Milestone 1

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Milestone 1 — ready for implementation  
**Specification version:** 1.0  
**Date:** December 8, 2026

> A fault-tolerant distributed control plane for PostgreSQL replication pipelines, built in Rust and powered by Supabase ETL. Designed to support horizontal scaling, automatic recovery, and reliable pipeline lifecycle management.

## 1. Project overview

### 1.1 Motivation

A CDC engine solves the problem of moving database changes from a source to a destination. Operating many independent CDC pipelines introduces a separate set of problems: placement, lifecycle management, resource contention, failure detection, ownership, recovery, and observability.

Consider an organization operating 1,000 replication pipelines across a fleet of worker machines. When a worker crashes, the system should eventually recover its assigned pipelines on healthy workers, without allowing competing owners to make unsafe writes. Operators should be able to create, stop, inspect, and recover pipelines without manually managing individual replication processes.

This project builds that orchestration layer. It is an independent open-source project, not an implementation of or claim about Supabase's internal managed control plane.

### 1.2 Goals

- Embed Supabase ETL as the replication execution engine rather than rebuild PostgreSQL CDC.
- Manage many independent pipelines concurrently on each worker.
- Distribute pipelines across workers using capacity-aware scheduling.
- Persist desired state, assignments, and ownership metadata.
- Recover pipelines after worker or controller failures.
- Prevent unsafe concurrent ownership through a documented fencing strategy.
- Make replication and orchestration behavior observable and testable.
- Demonstrate engineering correctness through reproducible failure tests and benchmarks.

### 1.3 Non-goals

- Implementing a new WAL decoder, CDC engine, storage engine, or consensus algorithm.
- Replacing PostgreSQL or ClickHouse.
- Building a web dashboard, billing system, or hosted SaaS product in the initial version.
- Claiming exactly-once delivery, zero downtime, or zero data loss under arbitrary failures.
- Delegating the core scheduling and ownership logic to Kubernetes.

### 1.4 Terminology

| Term | Meaning |
| --- | --- |
| Pipeline | A logical replication job with a stable identity, source, publication, destination, and ETL state. |
| Worker | A process that hosts and supervises one or more pipeline executions. |
| Controller | A process that reconciles desired state and manages pipeline placement. |
| Desired state | The operator's persistent intent, such as running or stopped. |
| Observed state | The worker's latest known execution state. |
| Assignment | A record identifying the worker selected to run a pipeline. |
| Lease | A time-limited ownership grant that requires renewal. |
| Fencing epoch | A monotonically increasing ownership generation; effective only when protected resources reject stale owners. |
| Checkpoint | Durable ETL replication progress used when resuming from retained PostgreSQL WAL. |
| Run | One execution attempt of a logical pipeline; separate from the persistent pipeline identity. |

## 2. Target system architecture

```mermaid
flowchart TD
    U[Operator / CLI] --> API[Management API]
    API --> CP[Control plane]
    CP --> S[(Orchestration PostgreSQL)]
    CP <-->|gRPC| W1[Worker 1]
    CP <-->|gRPC| W2[Worker 2]
    CP <-->|gRPC| W3[Worker N]
    subgraph DP[Data plane]
        W1 --> E1[ETL pipeline A]
        W1 --> E2[ETL pipeline B]
        W2 --> E3[ETL pipeline C]
        W3 --> E4[ETL pipeline D]
    end
    P[(Source PostgreSQL databases)] --> E1 & E2 & E3 & E4
    E1 & E2 & E3 & E4 --> D[(Destination databases)]
    E1 & E2 & E3 & E4 --> T[(Durable ETL state)]
```

### 2.1 Control plane

The control plane decides where and when pipelines should execute. Its responsibilities include:

- **Pipeline manager:** configuration, desired state, and management operations.
- **Worker registry:** membership, heartbeat tracking, and capacity reports.
- **Scheduler:** selects a suitable worker for each eligible pipeline.
- **Reconciler:** detects differences between desired and observed state and initiates corrective actions.
- **Lease manager:** coordinates time-limited ownership and renewal.
- **Health monitor:** detects potentially unavailable workers and pipelines.
- **Management API:** exposes pipeline and cluster operations to operators.

The eventual control plane should support multiple controller replicas. Scheduling, assignment, and reconciliation must remain safe when multiple controllers act concurrently.

### 2.2 Data plane

Each worker executes multiple independent Supabase ETL pipelines in a shared Tokio runtime. A worker owns local pipeline supervision, configuration validation, lifecycle operations, error reporting, and graceful shutdown. Workers report observed state to controllers and eventually obey ownership and fencing rules.

Pipeline data flows directly from source to ETL to destination; it does not flow through the control plane.

### 2.3 Persistence and ownership boundaries

The orchestration PostgreSQL store will contain pipeline definitions, desired state, worker metadata, assignments, leases, and ownership generations. Supabase ETL's durable store will separately retain its own checkpoints, schemas, table state, and destination metadata. These can share a physical PostgreSQL instance in development, but their logical responsibilities must remain separate.

The orchestrator must not manipulate ETL-owned checkpoints to simulate recovery. A pipeline must retain its logical identity and compatible ETL state when restarted or reassigned.

### 2.4 Target technology stack

| Component | Technology | Introduction |
| --- | --- | --- |
| Implementation | Rust | M1 |
| Async runtime | Tokio | M1 |
| Replication | Supabase ETL (pinned Git revision) | M1 |
| Source database | PostgreSQL with logical replication | M1 |
| Destination | ClickHouse | M1 |
| Replication state | ETL-supported durable PostgreSQL store | M1 |
| Serialization/configuration | Serde | M1 |
| Structured logging | Tracing | M1 |
| Local environment | Docker Compose | M1 |
| Orchestration state | PostgreSQL / SQLx | M2 |
| Management API | Axum | M2 |
| Worker RPC | gRPC / Tonic / Prost | M3 |
| Metrics and dashboards | Prometheus / Grafana | M7 (basic logging earlier) |
| Network failure injection | Toxiproxy or equivalent | M5–M7 |

These are proposed technology choices, not requirements to add every dependency immediately. Pin upstream ETL to a tested revision and document the compatible Rust and database versions. ClickHouse is chosen for local development; review its upstream maturity and limitations at that revision before making any production claims.

### 2.5 Target repository structure

```text
replication-orchestrator/
├── Cargo.toml                  # Workspace manifest
├── Cargo.lock
├── crates/
│   ├── common/                 # Shared domain types and errors
│   ├── replication/            # ETL integration boundary
│   ├── worker/                 # Pipeline supervision and worker binary
│   ├── controller/             # API, reconciliation, cluster control (M2+)
│   ├── store/                  # Orchestration persistence (M2+)
│   ├── scheduler/              # Placement policies (M4+)
│   ├── protocol/               # RPC contracts (M3+)
│   └── cli/                    # Operator client (later)
├── proto/                     # gRPC schemas (M3+)
├── migrations/                # Orchestration migrations (M2+)
├── config/                    # Example configurations, no real secrets
├── tests/
│   ├── integration/
│   └── chaos/
├── benchmarks/
├── docs/
│   ├── milestone1.md
│   ├── architecture.md        # Evolve with implementation
│   └── guarantees.md         # Correctness contracts and limitations
├── docker-compose.yml
├── .gitignore
└── README.md
```

This is a target layout, not a mandate to create empty crates. For Milestone 1, `worker`, `replication`, and optionally `common` are sufficient. Keep boundaries clear without unnecessary abstractions. Integration tests may live inside their owning crates or a dedicated workspace test crate so Cargo actually discovers them.

## 3. Implementation roadmap

| Milestone | Objective | Exit condition |
| --- | --- | --- |
| M1 — Replication runtime | Embed ETL and supervise concurrent local pipelines. | Three isolated real pipelines can run, stop, fail, and resume independently. |
| M2 — Control plane | Persist definitions and desired state; expose management operations and reconcile state. | A controller can restore operator intent after its own restart. |
| M3 — Distributed workers | Add registration, gRPC, heartbeats, and capacity reporting. | Multiple worker processes can join a cluster and report lifecycle state. |
| M4 — Scheduler | Implement placement and capacity-aware assignments. | Pipelines are distributed within worker limits, with predictable handling of insufficient capacity. |
| M5 — Recovery and fencing | Implement leases, safe ownership transfer, and failure recovery. | Fault tests demonstrate the stated failover guarantees; stale-owner writes are rejected or takeover is withheld. |
| M6 — HA control plane | Support concurrent controllers with atomic reconciliation. | Controller failover and racing controllers cannot create conflicting valid assignments. |
| M7 — Operational validation | Add metrics, load tests, chaos tests, and operational documentation. | Reproducible performance and recovery results with explicitly documented limitations. |

M3–M4 introduce distribution but do not yet imply safe automatic failover. Enable cross-worker recovery only once the ownership and fencing contract is implemented and verified in M5.

## 4. Milestone 1 — Replication runtime

### 4.1 Objective

Build a standalone Rust worker that embeds Supabase ETL and reliably manages multiple independent PostgreSQL-to-ClickHouse replication pipelines in a single process.

The result is a reusable execution unit that the future control plane can schedule on different machines. No networked control plane is needed yet.

### 4.2 In scope

- Typed pipeline configuration and validation.
- Embedded Supabase ETL integration with durable state.
- Local pipeline lifecycle management and concurrent execution.
- Task supervision, failure reporting, and graceful cancellation.
- Local duplicate-start protection and execution capacity limits.
- Restart/resume with stable pipeline identity.
- Structured logging, reproducible local infrastructure, automated tests.

### 4.3 Out of scope

- REST/gRPC servers, worker registration, cluster membership, scheduling across machines.
- Persistent orchestration catalog, leases, fencing, leader election, consensus, and automatic distributed recovery.
- Automatic retry policies, hot configuration changes, and dynamic publication membership changes.
- Custom CDC processing, unsupported schema changes, other destinations, and production-grade security or resource isolation.

### 4.4 Runtime architecture

```mermaid
flowchart TD
    B[Worker bootstrap / local control] --> M[Pipeline manager]
    M --> R[Local pipeline registry and observed status]
    M --> S[Execution supervision]
    S --> A[Pipeline A runtime]
    S --> C[Pipeline B runtime]
    S --> D[Pipeline C runtime]
    A & C & D --> E[Supabase ETL adapter boundary]
    P[(PostgreSQL sources)] --> E
    E --> K[(ClickHouse destinations)]
    E --> T[(Durable ETL state)]
```

The diagram represents a shared integration abstraction, not a single ETL pipeline instance. Each execution has its own ETL instance and isolated replication identity/state.

| Component | Responsibility |
| --- | --- |
| Worker bootstrap | Load configuration, initialize dependencies/logging, start the local runtime, handle process termination. |
| Pipeline manager | Accept lifecycle operations, enforce valid transitions and local uniqueness, expose status snapshots. |
| Registry | Retain execution metadata, including terminal results, without holding secrets in status output. |
| Supervisor | Observe completion, errors and panics; coordinate cancellation and ensure tasks are joined. |
| ETL adapter | Translate configuration and lifecycle operations into the selected ETL API and report execution outcomes. |

These are logical responsibilities, not prescribed Rust types, modules, or concurrency primitives.

### 4.5 Configuration contract

A pipeline definition must be able to represent the following information. The exact names, serialization format, Rust types and storage layout are implementation decisions.

| Field | Requirement |
| --- | --- |
| Logical pipeline ID | Stable, unique identifier used by the orchestrator. |
| ETL pipeline identity | Stable identifier compatible with upstream ETL, used consistently across restart and recovery. |
| Source | PostgreSQL connection information or reference to it. |
| Publication | Explicit name of the publication to replicate. |
| Destination | ClickHouse endpoint, database/namespace, and credential references. |
| ETL state store | Durable store connection and identity/namespace required by the pinned ETL API. |
| Runtime options | Supported tuning options, if needed; rely on upstream defaults where appropriate. |

Worker configuration must include a finite maximum number of active executions and a shutdown policy with a bounded grace period. Default values may be chosen during implementation and must be documented. The shutdown budget should be compatible with the selected ETL revision's drain and cleanup behavior.

Validation must reject duplicate logical IDs, conflicting ETL identities/slots within a source cluster, incompatible overlapping destination targets, malformed connection configuration, and invalid capacity/shutdown settings within the configured local scope. Do not pretend local validation can detect conflicts on external workers in this milestone.

The three demonstration pipelines must use isolated destination databases or namespaces. Use distinct source publications/tables and unambiguous ETL identities. If ETL state is stored on the source, explicitly exclude ETL metadata from replicated publications.

### 4.6 Functional requirements

| ID | Requirement | Priority |
| --- | --- | --- |
| M1-FR-01 | Load and validate one or more pipeline definitions and worker settings; report invalid configuration clearly. | Must |
| M1-FR-02 | Start an identified pipeline dynamically through a local callable interface, without restarting the worker. | Must |
| M1-FR-03 | Run at least three independent ETL pipelines concurrently on one worker. | Must |
| M1-FR-04 | Request and observe graceful shutdown of a single pipeline without stopping unrelated pipelines. | Must |
| M1-FR-05 | Retrieve an individual pipeline's current lifecycle status and latest sanitized error, if any. | Must |
| M1-FR-06 | List managed pipeline identities and status snapshots, including stopped and failed pipelines. | Must |
| M1-FR-07 | Detect unexpected execution completion, returned errors, and task panics; transition to an appropriate terminal state. | Must |
| M1-FR-08 | Prevent overlapping local executions of the same logical pipeline under concurrent operations. | Must |
| M1-FR-09 | On process shutdown, reject new starts, request shutdown of all active pipelines, and await cleanup within a documented policy. | Must |
| M1-FR-10 | Restart an eligible stopped or failed pipeline with unchanged identity and durable ETL state. | Must |
| M1-FR-11 | Enforce configured worker execution capacity, including concurrent start requests. | Must |
| M1-FR-12 | Provide a testable replication boundary so lifecycle behavior can be tested without real PostgreSQL or ClickHouse. | Must |
| M1-FR-13 | Provide a runnable local demonstration or test harness for lifecycle operations. An interactive CLI is optional. | Must |

### 4.7 Pipeline lifecycle and semantics

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Starting: Start accepted
    Pending --> Stopped: Stop before start
    Starting --> Running: Execution initialized
    Starting --> Stopping: Stop requested
    Starting --> Failed: Startup fails
    Running --> Stopping: Stop requested
    Running --> Failed: Unexpected terminal outcome
    Stopping --> Stopped: Clean shutdown confirmed
    Stopping --> Failed: Shutdown failure / forced cancellation
    Stopped --> Starting: Explicit restart
    Failed --> Starting: Explicit restart after cleanup
```

| State | Meaning |
| --- | --- |
| Pending | Definition is known; execution has not started. |
| Starting | Start is accepted and initialization is underway. |
| Running | ETL execution is initialized according to the adapter's documented readiness signal. It may still be performing initial synchronization or retrying internally. |
| Stopping | Shutdown is requested, but termination and cleanup are not yet confirmed. |
| Stopped | No owned execution remains; shutdown was clean or execution never started. |
| Failed | Execution terminated unsuccessfully, or required forced cancellation; error details are available. |

The status above describes **worker execution lifecycle**, not ETL's per-table synchronization state. `Running` does not imply all tables are synchronized or the destination is caught up. If the pinned ETL API lacks an explicit readiness signal, document the observable condition used for `Running` and its limitations.

Required operation behavior:

| Operation / situation | Expected behavior |
| --- | --- |
| Start unknown ID | Return a typed not-found error. |
| Start Pending, Stopped, or Failed | Accept only if the previous execution is fully cleaned up, configuration is valid, and capacity is available. |
| Start Starting, Running, or Stopping | Reject as already active or conflicting. Never launch a second execution. |
| Stop Starting or Running | Accept shutdown request and expose Stopping until termination is confirmed. |
| Repeated stop | Idempotent for Stopping and Stopped; document no-op behavior for Failed. |
| Stop unknown ID | Return a typed not-found error. |
| Execution exits without a stop request | Record unexpected completion as Failed, even if the engine reports a successful return for an otherwise continuous pipeline. |
| Start while worker is shutting down | Reject. |
| Capacity exhausted | Reject explicitly; automatic queuing is deferred. |
| Shutdown timeout | Attempt supported cancellation/cleanup, report failure clearly, and do not claim a clean shutdown. |

An accepted start/stop command is not proof that initialization/termination completed. Define how callers observe asynchronous completion. Status updates from a previous run must not overwrite the state of a newer run. Automatic restarts are not required; upstream ETL's own internal retry behavior remains independent.

### 4.8 Correctness and concurrency requirements

| ID | Invariant |
| --- | --- |
| M1-INV-01 | At most one execution attempt for a logical pipeline can be active in a worker at a time. |
| M1-INV-02 | Active attempts, including starting and stopping attempts, never exceed configured capacity. |
| M1-INV-03 | An attempt's status transitions follow the documented lifecycle, and stale completion notifications cannot modify a newer attempt. |
| M1-INV-04 | A pipeline cannot be restarted until its previous execution and owned cleanup are confirmed complete. |
| M1-INV-05 | A failure or cancellation of one pipeline does not automatically terminate other healthy pipelines. |
| M1-INV-06 | Controlled shutdown does not return a clean result while owned pipeline tasks are still executing. |
| M1-INV-07 | Restart/resume preserves ETL identity, publication, compatible destination mapping, and durable state; ordinary stop never deletes slots or checkpoints as a cleanup shortcut. |
| M1-INV-08 | Failure and shutdown paths do not silently swallow errors or leave an execution indefinitely marked Running. |

The implementation must avoid holding shared manager locks across unbounded database or network operations. Lifecycle operations should remain responsive while ETL performs I/O. For a shutdown timeout where complete cleanup cannot be proven, fail the worker shutdown or quarantine the affected execution; do not allow unsafe local reuse. Process termination is a last resort, not evidence of graceful shutdown.

### 4.9 Replication and recovery guarantees

Supabase ETL handles the initial snapshot, ongoing logical replication, and persisted replication progress. Its documented delivery model permits replay after failures. Our runtime inherits that model rather than introducing a stronger guarantee.

- **At-least-once:** duplicates may be replayed after a restart. Validate destination logical state using its documented query/deduplication semantics, not raw physical row counts.
- **Durable resume:** supported only when ETL state, compatible configuration, source replication slot and required WAL remain available, and the destination has honored its durability contract.
- **Crash recovery:** an abrupt process exit may leave in-flight work for replay. A controlled shutdown should use the pinned ETL API's shutdown/drain procedure.
- **Isolation:** local execution isolation is required; hard CPU/memory isolation, machine failures and network partitions remain future concerns.
- **No global exclusivity:** local duplicate prevention does not prevent a separate worker from starting the same pipeline. Global fencing is deferred to M5.
- **No silent reinitialization:** invalidated slots, lost state, missing WAL or incompatible destinations must be surfaced; do not reset state or create a fresh pipeline behind the operator's back.

### 4.10 Non-functional requirements

| ID | Requirement |
| --- | --- |
| M1-NFR-01 | Async lifecycle operations; no blocking I/O on Tokio executor threads. |
| M1-NFR-02 | Bounded local execution admission; document ETL buffering and shared-resource limitations. |
| M1-NFR-03 | Typed domain/operation errors and contextual ETL errors. No panic-based handling of expected failures. |
| M1-NFR-04 | Structured logs for start, readiness, shutdown request, terminal outcome, restart, and failure, with pipeline and run identifiers. |
| M1-NFR-05 | Credentials must not appear in logs, status snapshots, committed configs, or error messages. Use environment-based secrets or equivalent local secret references. |
| M1-NFR-06 | Clear module boundaries, idiomatic Rust, and minimal dependencies. Avoid speculative distributed abstractions. |
| M1-NFR-07 | Repeatable setup and tests; document prerequisites, supported versions and exact commands. |
| M1-NFR-08 | Commit the lockfile and pin ETL to an exact tested Git revision. |
| M1-NFR-09 | Shutdown and integration-test waits must have explicit deadlines; no unbounded test hangs. |

No throughput, latency, or recovery-time SLO is established yet. Report observed behavior without inventing performance claims. Formal benchmarks come in later milestones.

## 5. Development and test environment

Provide a Docker Compose environment containing PostgreSQL and ClickHouse. A separate PostgreSQL database for ETL state is recommended to make its persistence boundary explicit; a second instance is optional. Use named volumes for persistence during restart tests.

Document how to:

1. Start the infrastructure and wait for readiness.
2. Enable PostgreSQL logical replication and configure sufficient replication slots and WAL senders.
3. Configure a replication user with the upstream-required permissions and any required schema helpers.
4. Create three small source datasets and explicit publications, with stable primary keys and replica identity settings supported by the selected destination.
5. Create isolated ClickHouse target namespaces and initialize the durable ETL state store using the supported upstream setup.
6. Start the worker and the demonstration harness; verify destination contents.
7. Stop/restart the worker without deleting volumes or replication state.
8. Tear down or deliberately reset the environment for a fresh test run.

Pin container versions compatible with the chosen ETL revision. Never use real credentials in example configuration. Health checks and bounded readiness polling should replace fixed sleep-based assertions where practical.

## 6. Testing requirements and acceptance criteria

### 6.1 Unit and concurrency tests

Use a controllable fake replication runtime to exercise lifecycle behavior independently of the real engine. Tests should use synchronization signals to control startup, termination and cancellation races rather than relying only on timing.

| Test ID | Scenario | Expected result |
| --- | --- | --- |
| UT-01 | Valid and invalid configuration | Valid definitions load; invalid/duplicate definitions are rejected with clear errors. |
| UT-02 | Unknown pipeline operation | Start/stop/status return the documented not-found error. |
| UT-03 | Start and clean stop | Lifecycle transitions are valid and owned execution is joined. |
| UT-04 | Multiple simultaneous starts for one ID | Exactly one start is accepted; no duplicate execution is created. |
| UT-05 | Stop while starting | The stop request is observed; the pipeline reaches a valid terminal state without an orphan task. |
| UT-06 | Start while stopping | Rejected until the previous execution has fully terminated. |
| UT-07 | Repeated stop requests | Operations are idempotent and do not create conflicting cleanup work. |
| UT-08 | Startup failure | Status becomes Failed, error is visible, and resources are cleaned up. |
| UT-09 | Unexpected completion/error/panic | The supervisor observes each outcome and records a failure. |
| UT-10 | Failure isolation | A failed execution does not stop unrelated healthy executions. |
| UT-11 | Concurrent starts at capacity | The active count never exceeds the configured limit. |
| UT-12 | Restart after failure or stop | New execution retains logical identity; stale results cannot overwrite it. |
| UT-13 | Global shutdown races with start | New starts are rejected once shutdown begins; admitted executions are accounted for. |
| UT-14 | Non-responsive execution on shutdown | Deadline handling reports failure; no clean shutdown or safe restart is claimed while cleanup is unresolved. |
| UT-15 | Status/list during concurrent lifecycle changes | Operations remain responsive and return valid snapshots. |

### 6.2 Integration tests

Use real PostgreSQL, ClickHouse, and the ETL durable store. Give each test isolated data and identifiers; avoid dropping shared slots or destination data when tests run concurrently.

| Test ID | Scenario | Expected result |
| --- | --- | --- |
| IT-01 | Seed rows before starting | Initial snapshot reaches the destination with expected logical contents. |
| IT-02 | Insert, update and delete rows after initial sync | Destination logical state converges to expected values within a documented deadline. |
| IT-03 | Start three independent pipelines concurrently | All three replicate their own datasets correctly; no destination cross-contamination. |
| IT-04 | Stop one pipeline while others run | Targeted pipeline terminates cleanly; other pipelines continue to replicate new changes. |
| IT-05 | Write changes while one pipeline is stopped, then restart it | With valid retained WAL/state, the pipeline resumes and the destination converges without resetting its state. |
| IT-06 | Stop and restart the entire worker | Existing durable identities/state are reused; all configured pipelines can be explicitly started and recover. |
| IT-07 | Kill the worker process during replication, restart with same configuration | Persisted state and retained WAL are reused; replay is allowed and expected logical data eventually converges. |
| IT-08 | Make one pipeline fail during startup or execution | A reproducible terminal failure is surfaced; healthy pipelines remain operational. Internal ETL retry is not itself a terminal failure. |
| IT-09 | Send a supported termination signal to the worker | Active pipelines receive shutdown requests; the worker reports accurate cleanup outcomes within its configured policy. |

For IT-07, first establish durable replication progress, then terminate the worker while processing further changes. Keep the source slot and durable state intact. Record checkpoints or another upstream-supported progress indicator, where available, to distinguish actual resume from an accidental fresh snapshot. Do not treat arbitrary lost-WAL scenarios as covered by this test.

### 6.3 Definition of done

- [ ] Cargo workspace builds with a pinned ETL revision and committed lockfile.
- [ ] Local infrastructure and configuration examples are reproducible.
- [ ] A real PostgreSQL-to-ClickHouse pipeline completes initial sync and ongoing replication.
- [ ] Three independent real pipelines execute concurrently in one worker process.
- [ ] A single pipeline can be started and stopped without affecting other healthy pipelines.
- [ ] Concurrent duplicate starts are prevented and configured capacity is enforced.
- [ ] Startup errors, unexpected task termination, and panics are detected and reported.
- [ ] Stop-during-start and restart races are tested.
- [ ] Pipeline restart preserves replication identity and durable ETL state.
- [ ] Controlled worker shutdown and abrupt worker restart are tested separately.
- [ ] Lifecycle and failure handling are tested with a fake runtime and real databases.
- [ ] Logs and status output contain no credentials.
- [ ] README documents commands, architecture, demonstrated guarantees, and known limitations.
- [ ] Formatting, linting, build and relevant tests pass (or any unavoidable upstream issues are documented precisely).

Suggested baseline checks:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Document the exact separate command for database-backed integration tests if they are excluded from the default test suite.

## 7. Design questions to resolve before implementation

These are intentionally open engineering decisions. The specification defines expected behavior but does not prescribe the implementation.

1. What is the distinction between a logical pipeline definition and an individual execution attempt?
2. Which concurrency model should the pipeline manager use? What are the linearization points for start, stop and capacity admission?
3. How will lifecycle requests, shutdown signals and execution outcomes be communicated?
4. How will unexpected completion or panic be detected without leaking tasks?
5. How will cancellation work while initialization is in progress?
6. How will the implementation ensure that a stale execution result cannot overwrite a newer run's status?
7. How will restart preserve ETL identity while avoiding conflicts between independent pipelines?
8. What should Running mean with the readiness information provided by the pinned upstream API?
9. How will the integration boundary expose enough functionality for the manager while keeping ETL details out of lifecycle logic?
10. What is the shutdown policy when an execution does not cooperate, and how will the manager prevent reuse of resources whose cleanup is unconfirmed?
11. How will tests distinguish real checkpoint recovery from re-copying existing data?
12. Which state and error details should be visible in status output, and how will credentials be redacted?

## 8. Review and delivery workflow

Implement Milestone 1 as one coherent increment rather than requesting approval for each small step. Keep a short record of decisions and trade-offs as they emerge. At review time, provide the repository or archive, local setup instructions, test results, and any known shortcomings.

Review will focus on architecture and module boundaries, concurrency correctness, task ownership, cancellation and error propagation, ETL integration, persistent recovery, failure isolation, test quality, and reproducibility. Advance to Milestone 2 only after the M1 acceptance criteria are met or explicitly revisited.

Later milestones must not assume that leases alone prevent split brain. The selected fencing design must protect the actual write/checkpoint boundaries, or the controller must refuse takeover while an old owner could still write. The project will document this as a correctness requirement rather than claiming safe failover prematurely.

## 9. References

Primary upstream references (consult the documentation corresponding to the selected Git revision):

- [Supabase ETL repository](https://github.com/supabase/etl) — engine, examples, dependency setup and upstream constraints.
- [First pipeline](https://supabase.github.io/etl/guides/first-pipeline/) — embedding a working ETL pipeline.
- [ETL architecture](https://supabase.github.io/etl/explanation/architecture/) — synchronization, persistence, replay and shutdown model.
- [Configure PostgreSQL](https://supabase.github.io/etl/guides/configure-postgres/) — source setup, permissions, publications and replication slot identities.
- [Standalone replicator](https://supabase.github.io/etl/guides/standalone-replicator/) — example of a durable ETL deployment.
- [Destination reference](https://supabase.github.io/etl/reference/destinations/) — ClickHouse maturity, mapping and limitations.
- [ETL extension points](https://supabase.github.io/etl/explanation/traits/) — storage and destination contracts.
- [PostgreSQL logical replication](https://www.postgresql.org/docs/current/logical-replication.html) — replication semantics and configuration.
- [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown) — asynchronous shutdown concepts.
- [Cargo workspaces](https://doc.rust-lang.org/cargo/reference/workspaces.html) — workspace organization.

---

**Current scope:** Milestone 1 only. Build the local replication runtime first. The distributed scheduler, RPC protocol, controller persistence, leases, and fencing will be specified in detail in their respective milestones.
