# Replication Orchestrator — Milestone 3: Distributed Execution Boundary

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Ready for implementation after Milestone 2 acceptance  
**Specification version:** 1.0  
**Date:** December 12, 2026  
**Predecessors:** [Milestone 1 — Replication runtime](milestone1.md) · [Milestone 2 — Persistent control plane](milestone2.md)

> Separate management from replication execution. Run independent worker processes on different nodes, manage them through a typed remote protocol, and preserve healthy replication during controller outages and asymmetric network partitions.

## 1. Context and motivation

M1 implemented the local execution contract: concurrent Supabase ETL pipelines, lifecycle supervision, capacity, graceful shutdown and durable resume. M2 introduced a persistent pipeline catalog, desired-state reconciliation, an HTTP management API and generation-aware terminal failures. In M2 the controller and runtime share a process.

M3 replaces that local execution boundary with a network boundary. The controller must be independently restartable, and the worker must run without continuous controller connectivity. This is the first milestone in which the orchestrator is genuinely distributed across processes and can run on multiple machines.

### 1.1 Lessons from the discussion with the Supabase engineer

The engineer pointed out that PostgreSQL already guarantees exclusivity for an active consumer of a particular replication slot, and that their replicators do not know about the control plane. These observations motivate the following design decisions for our project; they are not a description of all of Supabase's internal infrastructure:

- Do not build a distributed lock service solely to guarantee exclusive consumption of a PostgreSQL slot.
- Keep management connectivity off the replication data path. A heartbeat is an observation, not a lease that authorizes replication.
- Keep snapshots, table synchronization, WAL feedback, checkpoints and upstream retries inside ETL.
- Do not treat an unavailable worker as dead or an inactive slot as proof of full execution cleanup.
- Do not assume slot exclusivity fences destination writes, ETL state writes or snapshot work associated with a pipeline.

M3 deliberately trades automatic recovery from ambiguous worker failures for a smaller, verifiable safety boundary. Automatic placement is M4; cross-worker handover and fencing analysis are M5. We will not build a second Kubernetes, a consensus system or a distributed lock manager just to demonstrate distributed systems concepts.

### 1.2 What M3 adds

| Responsibility | Owner |
| --- | --- |
| Exclusive active receiver of a particular logical slot | Source PostgreSQL |
| Snapshot, CDC, checkpoints, replication retries | Supabase ETL |
| Local lifecycle, capacity, task supervision, shutdown | M1 runtime |
| Catalog, durable intent, REST, terminal failure policy | M2 controller |
| Worker discovery, remote command delivery, observations, transport failure handling | M3 controller and worker RPC adapter |
| Explicit static pipeline-to-worker bindings | M3 controller/store |
| Automatic resource-aware placement | M4 |
| Safe cross-worker recovery/relocation | M5 |

## 2. Objective and scope

### 2.1 Objective

Deliver a single logical controller that manages at least two independently running workers. Each worker embeds the existing M1 runtime. The controller uses the M2 catalog and reconciliation semantics through gRPC instead of direct local calls. All healthy pipelines continue running when the controller or its orchestration store is unavailable, provided their own ETL dependencies remain healthy.

### 2.2 In scope

- Separate `controller` and `worker` binaries; reproducible independent deployment.
- Tonic/Prost RPC protocol for commands and observations; versioned protocol contract.
- Stable configured worker IDs, process incarnation IDs, discovery/registration and periodic heartbeat-equivalent observation.
- Durable static pipeline assignment and dispatch bookkeeping; explicit operator placement, not a scheduler.
- Remote start, stop, status, inventory, capacity and terminal failure observation through the M1 runtime.
- Idempotent remote commands, generation ordering, ambiguous outcomes and stale-response handling.
- Recovery after controller restart and explicit, conservative recovery of a replaced worker process on the same logical worker ID.
- Management API additions for worker visibility and assignment/recovery; status freshness and unreachable conditions.
- Network partition testing, real ETL integration, documentation and reproducible manual verification.

### 2.3 Out of scope

- Automatic assignment, rebalancing, cross-worker migration, autoscaling and placement optimization.
- Automatic takeover of an unreachable worker, heartbeat-based eviction, lease expiration or distributed fencing.
- Multi-controller HA, leader election, Raft or consensus; a single active controller is an operational assumption.
- New ETL checkpoint stores, custom replication protocol, reset/re-snapshot, terminating source sessions, slot deletion or source database failover.
- Production-grade auth/TLS, public exposure, multi-tenant security, service discovery platform and Kubernetes deployment requirements.
- Guaranteed exactly-once command execution across process crashes, exactly-once CDC or a production RTO/SLO.

## 3. Architecture

```mermaid
flowchart TD
    U[Operator / REST client] --> A[Axum API]
    A --> C[Controller / reconciler]
    C <--> S[(Orchestration PostgreSQL)]
    C <-->|gRPC commands + inventory polling| W1[Worker A / RPC adapter]
    C <-->|gRPC commands + inventory polling| W2[Worker B / RPC adapter]
    W1 --> R1[M1 runtime A]
    W2 --> R2[M1 runtime B]
    R1 --> E1[ETL pipelines A and B]
    R2 --> E2[ETL pipeline C]
    P[(Source PostgreSQL)] --> E1 & E2
    E1 & E2 --> D[(ClickHouse)]
    E1 & E2 --> T[(Durable ETL state)]
```

No synchronous management RPC occurs in the ETL data path. Workers have no dependency on the orchestration database. Only their RPC adapters know about the management protocol; ETL and its local runtime must not import controller code or check controller availability to process replication events.

### 3.1 Deployment and failure domains

Run one controller process, two worker processes, a source PostgreSQL service, an orchestration PostgreSQL service, a durable ETL state store and a ClickHouse service. Logical separation alone is not sufficient for outage tests: the orchestration database must be independently stoppable without stopping source PostgreSQL or ETL persistence.

Workers expose internal RPC ports. The controller exposes the existing HTTP API. Use static configured worker endpoints for M3. Workers may start before the controller; they must be able to finish bootstrap and listen for commands independently. A fresh worker starts with no ETL executions and must not blindly start all catalog definitions.

M1's manual CLI remains useful in standalone development, but it must not provide a second execution authority in managed mode. Reject or disable unmanaged starts/stops of managed pipelines.

### 3.2 Suggested workspace changes

```text
replication-orchestrator/
├── Cargo.toml
├── Cargo.lock
├── crates/
│   ├── common/                  # Shared domain contracts as needed
│   ├── replication/             # Existing ETL adapter
│   ├── worker/                  # Existing runtime + worker binary / RPC adapter
│   ├── controller/              # REST, registry, reconciler, remote runtime client
│   ├── store/                   # M2 store + M3 migrations
│   └── protocol/                # Generated RPC types and versioned protocol
├── proto/
│   └── worker/v1/worker.proto
├── config/                      # Controller worker roster; per-worker profiles
├── migrations/
├── tests/
│   ├── integration/
│   └── chaos/
├── docs/
│   ├── milestone1.md
│   ├── milestone2.md
│   ├── milestone3.md
│   ├── architecture.md
│   └── guarantees.md
└── docker-compose.yml
```

Adapt these paths to the actual codebase. Do not introduce empty crates merely to match this tree. Prefer retaining the M2 runtime abstraction and implementing a remote adapter. The controller must not call ETL directly to execute a pipeline in managed mode.

### 3.3 Technology choices

| Component | Technology / default |
| --- | --- |
| Language and async runtime | Rust, Tokio (existing workspace) |
| REST | Axum (existing M2 API) |
| RPC | Tonic, Prost, Protocol Buffers |
| Orchestration persistence | SQLx, PostgreSQL (existing M2 store) |
| Replication | Same pinned Supabase ETL revision as M1/M2 |
| Initial destination | ClickHouse (existing fixture) |
| Telemetry | Tracing; basic counters/timers; full metrics work deferred |
| Local multi-process environment | Docker Compose |
| Network fault injection | Toxiproxy or equivalent isolated RPC-path proxy |

Select compatible dependency versions against the existing lockfile. Record any ETL upgrade separately and run regression tests. This specification does not assume any new upstream ETL API.

## 4. Worker identity, discovery and health

### 4.1 Identity model

| Concept | Meaning / required properties |
| --- | --- |
| Worker ID | Stable configured logical name, e.g. `worker-a`. Unique within the cluster roster. |
| Endpoint | Controller-configured address of that worker's RPC service. Endpoint is not an identity. |
| Incarnation ID | Fresh unique value at every worker process boot. Never reuse it for another process. |
| Run ID | Unique runtime attempt identity, scoped by worker ID and incarnation, preserving M1 semantics. |
| Protocol version | Supported API version or compatibility range. Reject incompatible peers. |
| Capacity | Configured maximum active pipelines, including Starting and Stopping. Worker is authoritative. |

An incarnation changes on process restart, not on RPC reconnect. A controller restart must not change the incarnation or run IDs of surviving workers. Time of boot is diagnostic information, not a globally ordered epoch or proof of identity.

Operational assumption: one live process per configured worker ID and one active controller. Static Compose service definitions should make this easy to follow. Reject duplicate roster IDs/endpoints; a local process guard is useful but optional. A UUID alone does not fence two live processes with the same worker ID. Document this limitation and do not claim safety against misconfigured duplicate processes.

### 4.2 Discovery and heartbeat-equivalent polling

Default design: controller-driven polling of a configured roster rather than a worker-to-controller heartbeat stream. `DescribeWorker` and `ListExecutions` act as registration/handshake and heartbeat observations. This keeps workers independent of a central registration dependency. A push heartbeat implementation is acceptable only if it preserves the same semantics and adds no replication availability dependency.

On controller startup:

1. Read and validate the roster and load durable pipeline assignments.
2. Discover each endpoint and verify the returned worker ID, incarnation and compatible protocol.
3. Compare the incarnation with the last authorized/recorded one. A changed incarnation is not automatically the same execution context.
4. Obtain a complete inventory for a trustworthy initial observation before dispatching lifecycle commands.
5. Continue periodic bounded polling; changes in connectivity update health/status only.

Suggested development defaults (configurable, not production SLOs):

| Setting | Default |
| --- | --- |
| Poll interval | 2 seconds |
| RPC deadline | 2 seconds for control requests (not ETL completion) |
| Unreachable threshold | 3 consecutive failed polls |
| Retry backoff | 250 ms initial, exponential with jitter, capped at 10 seconds |
| Per-worker concurrent control RPCs | Small finite limit, e.g. 4 |
| Reconciliation concurrency | Finite and configurable, preserving per-pipeline serialization |

Define status explicitly: `Unknown` before first trustworthy observation; `Reachable` after successful verification; `Suspect` after a failed poll; `Unreachable` after the configured threshold; `IdentityConflict` or `RecoveryRequired` on incompatible or unexpected identity; `Draining` if the worker refuses new starts during shutdown. Keep identity/recovery conditions distinct from connectivity where appropriate.

Use controller-local receipt times (monotonic elapsed time for freshness decisions) rather than comparing wall clocks across hosts. Display wall timestamps as diagnostics. A failed poll is a loss of knowledge immediately, even before the threshold for labeling the worker Unreachable. Cached Running status must be marked historical/stale when observation is no longer trustworthy.

### 4.3 What a missed heartbeat means

A missed poll does **not** mean the worker has stopped, lost ownership, released its slot, or stopped writing to a destination. Do not revoke an assignment, expire a lease, stop a pipeline or schedule a replacement based solely on this information. A worker isolated from the controller continues its already admitted execution and upstream ETL retries.

## 5. Persistent assignment and observation model

### 5.1 Extend the M2 catalog

Add versioned migrations for the following conceptual fields; exact schema and indexes remain implementation decisions.

| Data | Contract |
| --- | --- |
| Pipeline binding | Optional stable worker ID; one logical pipeline has at most one binding. |
| Authorized incarnation | Worker process identity authorized to receive commands for the binding; initially established after a trusted empty bootstrap. |
| Assignment identity | Stable ID for the binding, used in commands to prevent accidental cross-binding confusion. Not a fencing token. |
| Dispatch record | Durable correlation of current intent generation, command kind/identity and target worker/incarnation; record before sending any state-changing RPC. |
| Worker identity history | Last authorized incarnation and recovery state needed to detect replacement after controller restart. |
| Observations | Optional persisted last-known execution/worker data; always explicitly stale after loss of verification. |

Keep M2 intent generation, terminal failure markers, resource identity constraints and immutable replication definition unchanged. Do not copy authoritative LSNs, table-sync states or checkpoint data into the orchestration store.

### 5.2 Static assignment policy

In M3 the operator explicitly binds a pipeline to a configured worker. Creating a pipeline still defaults to Stopped; existing M2 records migrate as unassigned. Preserve ETL identities and durable state during migration. Perform an orderly M2 shutdown before switching modes; do not run the old co-located runtime alongside M3 with the same identities.

- Allow binding only for a stopped, never-dispatched pipeline, or an existing M2 pipeline whose old execution has been explicitly confirmed terminated during migration.
- A replay of the same binding is idempotent. Reject a conflicting binding, unknown worker or concurrent attempt to bind elsewhere.
- Once bound, the worker ID is immutable in M3, including after a clean stop. Cross-worker reassignment is deferred to M5.
- An unassigned pipeline may accept desired Running intent under the existing M2 asynchronous API, but expose `WaitingForAssignment`; it must not execute. To bind it, first persist Stopped intent. Alternatively reject unassigned start with 409 and document that API choice. Use one policy consistently; the examples assume the first policy.
- Never automatically assign based on reported capacity. If a bound worker is full, the pipeline waits on that worker. Capacity reported by a remote observation is advisory; M1 admission remains authoritative.
- A controller may issue commands only to the binding's verified authorized incarnation, with current intent and a durable dispatch record. An outage must not lead to creation of a new binding or incarnation authorization from stale cache.

### 5.3 Observation provenance

Status returned by REST must distinguish desired state, target worker, authorized incarnation, observed incarnation, observed lifecycle, last known lifecycle, run ID, generation and last observation time. `Running` still means M1 runtime readiness, not that all tables are synchronized or the destination is caught up.

An incomplete inventory, missing RPC response, timeout, identity conflict or stale observation cannot establish that a run is absent. Never report a clean stop or allow a new execution on the basis of missing information. Complete inventories must include active and relevant terminal records and must identify their process incarnation. If the API paginates inventories, establish completeness before reasoning about absence; for M3 a bounded complete inventory is simpler.

## 6. Worker RPC contract

### 6.1 Proposed service surface

Define a versioned protobuf package, e.g. `replication.worker.v1`. Exact field names and generated Rust types are implementation decisions. These are interface requirements, not implementation code.

| RPC | Required behavior |
| --- | --- |
| `DescribeWorker` | Return worker ID, incarnation, protocol version, admission/draining state and capacity. |
| `ListExecutions` | Return complete bounded inventory of managed pipeline executions and relevant terminal/cleanup records, with identity and observation ordering metadata. |
| `GetExecution` | Return one pipeline's known execution, command watermark and cleanup status, or explicit absence scoped to this incarnation. Optional if inventory is sufficient. |
| `ApplyIntent` | Request Running or Stopped for a pipeline and generation; validate binding/identity, apply lifecycle command idempotently via M1, return admission/result metadata. Equivalent separate Start/Stop RPCs are fine if all ordering semantics are retained. |

Prefer unary calls and periodic reconciliation. Streaming status/events can be added later as an optimization; no message broker, bidirectional stream or worker-side controller client is required. Polling must recover lost notifications naturally.

### 6.2 Command envelope

Every mutation must carry:

- Logical pipeline ID, assignment ID, target worker ID and target incarnation ID.
- M2 intent generation and desired action (`Running` or `Stopped`).
- Stable command identity for replay across controller restarts (e.g. derived from assignment, incarnation, generation and action, or persisted before dispatch).
- For a start: immutable replication definition and profile references necessary to start using M1. No raw credentials in the catalog or RPC by default.
- For stop: execution scope restricted to the assigned pipeline in the target incarnation. If the protocol uses attempt-specific stops, include expected run ID and reconcile mismatches without stopping an unrelated newer attempt.

Workers resolve connection/profile references locally. Source, destination and state profiles must refer to the same resources on all authorized attempts; missing or incompatible profiles must fail clearly. Document administrative alias and configuration consistency assumptions. Reject conflicting immutable definitions for an already known assignment. Reject commands addressed to another worker or another incarnation before invoking M1.

### 6.3 Command acknowledgments and errors

An RPC acknowledgment means a command was admitted or its previously recorded outcome recognized, not that ETL has completed startup or shutdown. Return command identity, generation, worker/incarnation and available run/operation status. Continue observing M1 to determine actual completion.

| Result / condition | Semantics |
| --- | --- |
| Accepted | Lifecycle action admitted; observe asynchronous outcome. |
| Already applied / replay | Same command recognized; no duplicate task or destructive side effect. |
| Capacity unavailable | Temporary admission rejection; retain desired intent and retry same logical command later when eligible. |
| Stale generation / wrong target | Reject without touching local execution. Refresh observation or reconcile newer intent. |
| Conflicting definition or command payload | Reject as invalid/conflict; surface to controller. |
| Unknown cleanup | Block restart; surface uncertainty. |
| Draining | Reject new starts, allow safe observation/stop requests where possible. |
| Timeout / unavailable / cancelled RPC | Outcome unknown; request may have taken effect. Re-observe and retry idempotently if still current. |
| Terminal ETL failure | Execution outcome, not an RPC network failure. Apply M2 durable terminal-block policy. |

Use typed domain errors or documented gRPC status codes and structured error details. No raw driver exceptions, connection strings or secrets in RPC errors, REST responses or logs. Transport errors alone never change a pipeline to Failed/Stopped.

### 6.4 Ordering and idempotency

Remote delivery is not exactly once. A request can be duplicated, delayed, reordered, or executed after the client times out. Persisting intent and serializing controller calls are not sufficient to prevent stale commands at the worker.

The worker must enforce a per-assignment, per-incarnation intent-generation watermark (or an equivalent monotonic ordering mechanism) under the same synchronization boundary used for local admission. Required semantics:

1. A command older than the highest recognized intent generation is rejected without effect. The worker cannot reject a newer intent it has not yet learned about; eventual convergence is still required.
2. A same-generation replay with the same immutable payload must not create an extra run after admission, even if the original run has already failed or stopped. A same-generation conflicting payload/action is rejected.
3. Capacity rejection may be retried at the same generation, because no execution was admitted. Retain enough ordering information to prevent an older command from taking effect after a newer intent is recognized.
4. A newer Stopped intent must advance the watermark even when no task exists. A no-op stop is a barrier against a delayed old start. A controller status read that finds no active task is not a substitute for this barrier when a start may have been dispatched.
5. A newer Running intent may adopt an already active compatible run without restarting it, or wait for a stopping run to finish. If it waits, do not treat that waiting response as a completed start; reconcile again without duplicate admission. A terminal outcome must be correlated to the applicable run and generation(s), preserving the M2 policy.
6. A delayed stop must never stop a newer execution after a newer Running intent has been recognized. A newer stop may cancel an older active attempt; M1 must confirm cleanup before a subsequent start.
7. Command admission, watermark changes and the recording of a run/terminal result must be coordinated locally. Do not hold locks across unbounded ETL operations. Bound history with a high watermark plus relevant current outcome; do not evict information in a way that enables an old command to execute again.

Generation ordering is scoped to a live worker incarnation. On process restart the in-memory watermark may be lost; commands for the old incarnation are rejected and a new incarnation is handled under Section 8. This is not global fencing or an exactly-once claim.

## 7. Controller integration and reconciliation

### 7.1 Extend the M2 API

Keep all M2 endpoints and their durable acknowledgment semantics. Add the following proposed routes (equivalent documented names accepted):

| Method | Route | Behavior |
| --- | --- | --- |
| GET | `/v1/workers` | Configured workers, observed identity, connectivity, capacity, freshness and recovery conditions. |
| GET | `/v1/workers/{id}` | Details for one worker, including authorized vs observed incarnation. |
| PUT | `/v1/pipelines/{id}/assignment` | Commit a static binding for an eligible pipeline. Body: `{ "worker_id": "worker-a" }`. |
| POST | `/v1/workers/{id}/recover` | Explicitly authorize an observed replacement incarnation after operator confirmation of old process termination (Section 8). |

Example pipeline observation (illustrative, secret-free):

```json
{
  "id": "users",
  "desired_state": "Running",
  "intent_generation": 3,
  "assignment": { "worker_id": "worker-a", "authorized_incarnation": "boot-a-1" },
  "observed_state": "Unknown",
  "last_known_state": "Running",
  "observation_fresh": false,
  "condition": "WorkerUnreachable",
  "run_id": "run-17",
  "last_observed_at": "2026-12-12T12:00:00Z"
}
```

The last run ID in a stale observation is historical; it must not be treated as a confirmed live run. A 202 for start/stop means intent committed, even if the worker is unreachable. A stop may remain pending indefinitely until management connectivity returns or a documented recovery path is exercised.

Use 404 for unknown IDs, 409 for conflicts/recovery preconditions, 422 or 400 for invalid configuration, and 503 for store unavailability, consistent with M2. A single unreachable worker does not make the entire management API unavailable. Management readiness reflects catalog/reconciler operation; worker connectivity is a per-worker condition.

### 7.2 Reconciliation loop

```mermaid
flowchart TD
    A[Read durable catalog and binding] --> B{Authorized target reachable and verified?}
    B -->|No| C[Report Unknown / waiting / recovery required]
    B -->|Yes| D[Read trustworthy inventory and command watermark]
    D --> E{Terminal block or uncertain cleanup?}
    E -->|Yes| F[Persist or surface blocker]
    E -->|No| G{Current intent satisfied and command ordering safe?}
    G -->|Yes| H[Observe, no duplicate dispatch]
    G -->|No| I[Validate latest generation and persist dispatch]
    I --> J[Send idempotent RPC]
    J --> K[Re-observe and conditionally persist outcome]
    C & F & H & K --> L[Next bounded pass]
```

Do not hold SQL transactions or shared locks across RPCs. Record dispatch before sending to preserve the fact that a command may have escaped even if the controller crashes. Recovery must reuse the same command identity or recognize the worker's existing watermark/outcome. Validate the latest durable intent and authorized incarnation before each dispatch/retry. A newer commit after this validation is possible; ordering and reconciliation, not instantaneous cancellation, provide correctness.

### 7.3 Decision table

| Desired / situation | Observation | Action |
| --- | --- | --- |
| Running, unassigned | None | WaitingForAssignment; no execution. |
| Running, assigned | Verified target, clean absence, no blocker | Request start if eligible; worker enforces capacity. |
| Running | Starting/Running compatible run | Adopt/observe; advance intent watermark when needed. |
| Running | Stopping | Wait for cleanup; reconcile latest intent. |
| Running | Current-generation terminal failure | Persist block; no automatic terminal retry. |
| Running | Capacity unavailable | Wait and retry with bounded backoff. No other worker is selected. |
| Stopped | Verified active run | Dispatch stop; observe confirmed cleanup. |
| Stopped | Verified absent but earlier start may be in flight | Apply stop barrier and confirm it; do not claim convergence beforehand. |
| Stopped | Verified clean absence and safe watermark | Converged; no new task. |
| Any | Unreachable or stale inventory | Unknown; retain binding; no new competing execution. |
| Any | Unexpected incarnation / identity conflict | RecoveryRequired; no mutation until resolved. |
| Any | Uncertain prior cleanup | Block unsafe start; report uncertainty. |

### 7.4 Terminal outcomes and inventory retention

A terminal ETL outcome is different from a transient RPC error, worker reachability failure or ETL internal retry. Preserve M2 explicit-retry behavior and generation-aware conditional persistence.

Workers must retain relevant terminal results and command watermarks while alive even if the controller is disconnected. The controller must discover failures by polling after reconnecting; an optional best-effort event stream cannot be the only source of truth. Never restart an admitted failed command merely because its response was lost. Pending terminal failure persistence suppresses retries until resolved, just as in M2.

Keep sufficient terminal records until safely persisted or superseded by confirmed newer intent. For a bounded M3 catalog, retaining relevant per-pipeline current/terminal state for the life of the worker is acceptable. Define an explicit memory bound and do not silently drop failure records or replay protection. If worker and controller both fail before a terminal event is durably recorded, that volatile event may be lost. Document this crash window; operator recovery may resume durable Running intent only under Section 8. No automatic tight failure/restart loop is acceptable.

### 7.5 Concurrent operations

- Preserve per-pipeline serialization and bounded parallelism across independent pipelines.
- Do not serialize all workers behind one unreachable worker or a slow RPC.
- Stop commands and status polling must not starve behind capacity-waiting starts.
- M1 local capacity and duplicate prevention remain atomic final guards.
- Associate all outcomes with assignment, worker incarnation, run ID and generation. A late response from an old incarnation or superseded generation cannot overwrite the current record.
- If using concurrent polls, discard older observations using ordered request/snapshot metadata. Alternatively serialize each worker's inventory polls to simplify ordering.
- Reject unsafe or unauthorized transitions rather than relying on eventual slot conflicts to protect a pipeline.

## 8. Recovery, shutdown and failure behavior

### 8.1 First authorization and controller restart

On first deployment, authorize a roster worker only after verifying identity and complete empty inventory, under the operational assumption that no external/old runtime owns these pipelines. Persist the authorization before dispatch. An unexplained nonempty inventory is a recovery blocker, not a reason to adopt arbitrary executions or shut them down automatically.

When the controller restarts, reload its catalog, assignments, authorized incarnations, dispatch records and failure markers. Verify worker identities and inventories before issuing commands. Adopt matching active executions instead of restarting them, and reconcile any committed but not yet applied intent. The worker's boot and run IDs remain unchanged. An unreachable worker stays assigned to its existing binding.

### 8.2 Worker process replacement (same logical worker ID)

A new incarnation is not proof that the old process is dead. The endpoint may have been rerouted while an old worker remains live. In M3, authorization of a replacement requires an explicit operator recovery action rather than an automatic response to a heartbeat failure.

Recovery procedure:

1. Detect the unexpected incarnation and mark the worker `RecoveryRequired`. Stop dispatching mutations to it; keep other workers operational.
2. Verify externally that the previous process has terminated (e.g. inspect the specific local Compose container and ensure no duplicate/remote instance remains). A missing heartbeat, inactive slot or successful RPC to a replacement is insufficient. Do not use this procedure for an ambiguous partition.
3. Verify the replacement worker's identity, new incarnation and empty execution inventory, and ensure the same source, publication, ETL identity, destination mapping and durable ETL state are available. The operator checks the deployment/configuration boundary; the controller cannot prove all these external facts.
4. Submit an explicit recovery operation containing the expected previously authorized incarnation, observed replacement incarnation and acknowledgment of old-process termination. Record the recovery reason and audit timestamp. The operation must fail on stale expected identity, incompatible inventory, unavailable store or concurrent conflicting recovery.
5. Atomically update authorization and relevant dispatch correlation for the worker's existing bindings. Keep the binding worker IDs, ETL identities, intent generations and durable terminal failure markers unchanged. Re-observe the new incarnation before dispatch. A repeated recovery for the already-authorized replacement is idempotent.
6. Reconcile: eligible desired Running pipelines may resume on the new incarnation; desired Stopped pipelines remain stopped; durable terminal blocks remain blocked. The previous incarnation's delayed messages are rejected. If PostgreSQL still holds an old replication session, rely on ETL's supported slot retry behavior, not forced termination or a new slot.

This is a trusted, local-development operational recovery mechanism, **not automated fencing**. Operator attestation is not proof supplied by the software. If termination or compatibility cannot be established, leave recovery blocked. If a prior run had uncertain cleanup or terminal state that was not durably recorded, expose that uncertainty and require the operator to review it before authorizing recovery. Replay after abrupt process termination is subject to the upstream durability assumptions in M1/M2.

### 8.3 Controller outage or RPC network partition

| Failure | Expected behavior |
| --- | --- |
| Controller process exits | Worker processes and healthy ETL executions continue. No new commands until controller returns. |
| Controller-to-worker RPC path is interrupted | Existing replication continues; target becomes stale/unknown; no automatic reassignment. |
| Controller can reach one worker but not another | Reachable worker continues to receive management commands independently. |
| Controller store is unavailable | API mutations fail explicitly; no dispatch based on stale catalog. Previously admitted commands may complete. |
| Worker RPC service becomes unavailable but runtime survives | Existing healthy tasks continue. Reconnect to the same incarnation and observe inventory; do not restart pipelines just to restore RPC. |
| Source or destination is unavailable | ETL's existing retries and terminal behavior apply. Distinguish this from management-path failure. |
| Worker process actually crashes | Its tasks stop, but the controller cannot infer death from RPC failure alone. Wait for verified replacement recovery. |

When a partition heals, refresh verified inventory before acting. Reconcile the latest committed intent. Example: if a stop was accepted during disconnection, replication may continue until the worker receives the stop. The API must not report that the stop completed before the worker confirms it.

```mermaid
sequenceDiagram
    participant C as Controller
    participant W as Worker A
    participant P as Source PostgreSQL
    participant D as ClickHouse
    C->>W: ApplyIntent Running, gen 1
    W-->>C: Accepted, run R1
    P->>W: WAL changes
    W->>D: Apply changes
    Note over C,W: Management network partition
    C--xW: Inventory RPC fails
    Note over C: Worker Unknown; assignment retained
    P->>W: More WAL changes
    W->>D: Replication continues
    Note over C: Operator commits Stopped, gen 2
    Note over C,W: Connectivity restored
    C->>W: Verify identity and inventory
    W-->>C: Same incarnation, run R1
    C->>W: ApplyIntent Stopped, gen 2
    W-->>C: Accepted / Stopping
    C->>W: Poll inventory
    W-->>C: Cleanup confirmed / Stopped
```

### 8.4 Independent graceful shutdown

Controller shutdown stops HTTP admission and reconciliation, drains/cancels bounded in-flight RPCs and leaves worker executions untouched. A cancelled RPC may still have been admitted remotely; preserve dispatch records and recover by observation. Do not broadcast Stop on controller shutdown or change desired intent.

Worker shutdown rejects new starts, requests M1 graceful shutdown for owned executions and waits for its bounded cleanup policy. Expose Draining while observable; do not report clean process exit while tasks remain unaccounted for. Worker shutdown does not rewrite catalog intent. For restart, use Section 8.2. Provide separate container/process shutdown commands for each service; stopping the whole Compose project is not a controller-only outage test.

### 8.5 Explicit guarantees and limitations

- Local duplicate prevention and capacity are inherited from M1. Under one active controller, a unique worker roster and correct operator recovery, static bindings prevent the controller from assigning one pipeline to multiple workers in M3.
- PostgreSQL guards active consumption of an individual slot; the project does not claim end-to-end distributed execution fencing.
- Healthy data-plane tasks continue during management-only outages; this does not guarantee a requested stop can be delivered while disconnected.
- Eventual convergence requires a reachable verified worker, available store, compatible configuration, capacity, no terminal block and sufficiently stable intent. An indefinite partition or missing recovery confirmation may block progress indefinitely.
- Remote commands can be replayed; admission is idempotent and ordered within an incarnation. No exactly-once RPC or exactly-once data delivery claim is made.
- Resume requires retained WAL, durable compatible ETL state and destination durability. A source failure, invalidated slot or lost state is not fixed by worker restart.
- Multiple controllers, malicious clients, duplicate worker IDs, external replication processes and unauthorized resource aliases are outside the M3 trust model.

## 9. Functional requirements

All requirements are mandatory unless explicitly marked optional. Retain M1/M2 behavior except for the documented deployment and assignment changes.

| ID | Requirement |
| --- | --- |
| M3-FR-01 | Build and run separate controller and worker binaries with independent configuration and process lifetimes. |
| M3-FR-02 | Manage at least two independent worker processes through a typed, versioned gRPC protocol. |
| M3-FR-03 | Discover configured workers, verify stable IDs and unique process incarnations, reject incompatible identities/protocols. |
| M3-FR-04 | Periodically observe worker reachability, freshness, capacity and admission state using bounded RPCs. |
| M3-FR-05 | Persist static pipeline bindings, worker authorization and dispatch correlation using versioned migrations. |
| M3-FR-06 | Provide REST endpoints for worker inspection, explicit binding and replacement authorization; preserve M2 intent endpoints. |
| M3-FR-07 | Execute remote start/stop via M1; observe execution inventory, readiness, run identity and confirmed cleanup. |
| M3-FR-08 | Validate command target, incarnation, generation and immutable definition before runtime admission. |
| M3-FR-09 | Make remote command replays idempotent, including accepted-start replay after failure or shutdown. |
| M3-FR-10 | Reject stale commands and enforce a stop barrier even when no task exists. |
| M3-FR-11 | Handle timed-out/lost responses through durable dispatch correlation, observation and safe replay. |
| M3-FR-12 | Respect worker-local capacity and expose waiting; never automatically move a bound pipeline. |
| M3-FR-13 | Reconcile latest committed intent independently across workers; preserve bounded concurrency and stop responsiveness. |
| M3-FR-14 | Continue healthy replication during controller shutdown, orchestration-store outage and management network partitions. |
| M3-FR-15 | Recover controller state by observing surviving workers without restarting their tasks. |
| M3-FR-16 | Detect unexpected worker incarnation and block lifecycle commands until explicit recovery authorization. |
| M3-FR-17 | Resume eligible pipelines after verified same-worker process replacement with original replication identity and state. |
| M3-FR-18 | Preserve terminal failure markers and explicit retry semantics; recover worker-held terminal outcomes after reconnect. |
| M3-FR-19 | Expose unknown/stale status honestly; do not report remote absence or clean shutdown without evidence. |
| M3-FR-20 | Gracefully shut down workers using M1 cleanup policy without rewriting desired state; controller shutdown must not stop workers. |
| M3-FR-21 | Provide reproducible multi-worker development setup, real replication tests and isolated management-path fault injection. |

## 10. Correctness invariants

| ID | Invariant |
| --- | --- |
| M3-INV-01 | One durable static binding per logical pipeline; no automatic reassignment in M3. |
| M3-INV-02 | Only the verified, authorized worker incarnation receives commands for a binding. Workers reject wrong-target commands locally. |
| M3-INV-03 | Within a worker, M1 local uniqueness, capacity and cleanup constraints remain enforced under concurrent RPC admission. |
| M3-INV-04 | Within an incarnation, an admitted start cannot be re-executed by replay of the same command after completion/failure. |
| M3-INV-05 | A recognized newer intent prevents older commands from changing execution state; an absent-run stop advances the ordering barrier. |
| M3-INV-06 | An unknown RPC outcome is not equivalent to rejection; unknown/stale inventory is not evidence of absence. |
| M3-INV-07 | No controller/store/RPC availability requirement is introduced into ongoing ETL data processing. |
| M3-INV-08 | Missing heartbeats never revoke execution, authorize a new incarnation or trigger another worker to start the pipeline. |
| M3-INV-09 | Terminal outcome writes and observations are correlated with generation, assignment, incarnation and run; stale results cannot overwrite newer truth. |
| M3-INV-10 | A committed intent is discoverable after controller restart without relying on volatile notifications. |
| M3-INV-11 | Dispatch is recorded durably before a remote mutation; controller recovery preserves uncertainty about in-flight requests. |
| M3-INV-12 | Worker process replacement requires explicit verified operational recovery; stale commands for an old incarnation cannot affect the replacement. |
| M3-INV-13 | No normal lifecycle or recovery operation resets ETL state, drops slots, changes ETL identity or invents a checkpoint. |
| M3-INV-14 | API success means durable intent committed; clean stop and convergence require fresh, correctly ordered evidence. |

These invariants assume trusted components and the deployment constraints in Sections 4 and 8. Do not describe them as a proof of global fencing under arbitrary failures.

## 11. Non-functional requirements

- **Bounded resources:** configure RPC deadlines, maximum message sizes, concurrency, inventory limits, backoff and shutdown budgets. No unbounded task spawning or retry loops. Avoid a single global network lock.
- **Isolation:** failure or slow response of one worker cannot block management of unrelated reachable workers. Controller health checks must not cascade into data-plane termination.
- **Observability:** structured logs include worker ID, incarnation, pipeline ID, generation, command ID and run ID where relevant; log connectivity transitions and ambiguous outcomes. Basic counts of RPC failures, observation age, active executions and reconciliation latency are encouraged.
- **Security:** trusted local development network only. Bind HTTP to loopback by default; do not publish worker RPC ports publicly. Resolve credentials locally from profiles; never log DSNs, passwords or secret values. Document that authentication and TLS are required for deployment across untrusted networks.
- **Compatibility:** pin the upstream ETL revision, Cargo dependencies and container versions. Protocol mismatch must fail explicitly. No silent deserialization defaults that reinterpret lifecycle commands.
- **Testability:** use a fake runtime and controllable transport for deterministic race/failure tests. Use bounded polling and isolated fixtures for real ETL tests; avoid fixed sleeps as the only synchronization method.
- **Maintainability:** keep transport, controller logic and runtime independent. Favor simple contracts over speculative abstractions for future schedulers.
- **Documentation:** state all operational assumptions, timeout behavior, recovery preconditions and known crash windows. Do not claim production HA, automatic failover, exactly-once delivery or numerical performance without measurement.

## 12. Automated testing and acceptance criteria

Use isolated ETL identities and destination namespaces. Keep earlier milestone regressions. The following scenarios are required; combine tests where appropriate, but demonstrate each outcome explicitly.

### 12.1 Worker/protocol unit and concurrency tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| W01 | Wrong worker ID / incarnation | Rejected before runtime invocation. |
| W02 | Unsupported protocol or malformed command | Typed rejection, no side effects. |
| W03 | Conflicting immutable definition / command payload | Rejected, current execution unchanged. |
| W04 | Concurrent identical start requests | Exactly one local admission. |
| W05 | Start accepted, reply lost, same command replayed | Same run/outcome; no second task. |
| W06 | Replay accepted start after terminal failure | No restart without newer authorized intent. |
| W07 | Capacity rejected, then capacity frees | Same current command becomes eligible without duplicate admission. |
| W08 | Stop arrives before delayed older start | Stop watermark advances; delayed start rejected even if no run existed. |
| W09 | Newer Running arrives before older stop | Older stop cannot cancel newer recognized intent. |
| W10 | Stop during Starting; newer Running while Stopping | Wait for confirmed cleanup before new run. |
| W11 | Concurrent starts exceed configured capacity | M1 capacity never exceeded. |
| W12 | Worker draining | No new starts; cleanup behavior remains valid. |
| W13 | Worker runtime terminal event during RPC disconnection | Terminal result retained and observable on reconnect. |
| W14 | Inventory completeness or size limit | No silent truncation interpreted as absence; bounds enforced. |
| W15 | New process incarnation receives old command | Rejected even if local watermark history was lost. |

### 12.2 Store, API and controller integration tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| C01 | Upgrade M2 schema and migrate existing catalog | Definitions, generations and failure markers retained; no automatic conflicting execution. |
| C02 | Concurrent assignment to different workers | One binding wins; conflicting operation rejected. |
| C03 | Replay identical binding; attempt reassignment | Replay idempotent; reassignment rejected. |
| C04 | Start unassigned pipeline | Documented waiting or rejection policy, no remote start. |
| C05 | Commit start, crash before dispatch | Reconciliation discovers intent after restart. |
| C06 | Persist dispatch, crash before/after RPC reaches worker | Recovery observes/replays safely; one admitted execution. |
| C07 | Lost stop response | Do not claim stopped until ordered observation confirms cleanup. |
| C08 | Empty inventory while old start is in flight | Stop barrier required before convergence. |
| C09 | Delayed response from superseded generation/incarnation | Cannot overwrite current status or durable terminal block. |
| C10 | Worker poll failure before unreachable threshold | Observation becomes stale immediately; no replacement. |
| C11 | One worker times out repeatedly | Other worker's lifecycle and inventory calls remain responsive. |
| C12 | Controller store fails before dispatch commit | No new remote mutation is sent from uncommitted state. |
| C13 | Store unavailable during terminal failure recording | Suppress retries until failure marker can be persisted. |
| C14 | Controller restarts with live workers | Reuses assignments and run IDs; no duplicate start. |
| C15 | Unexpected incarnation with empty inventory | RecoveryRequired; no start without authorization. |
| C16 | Recovery with stale expected incarnation / invalid precondition | Reject atomically, no authorization change. |
| C17 | Valid recovery and replay | Preserve binding/intent, update authorization once, reject old messages. |
| C18 | Durable failed generation during worker replacement | Remains blocked; explicit retry required. |
| C19 | Roster ID mismatch / duplicate endpoint | Refuse unsafe dispatch and surface identity error. |
| C20 | API start/stop during worker outage | Durable response with desired state; observed Unknown and no false convergence. |

### 12.3 End-to-end tests using real PostgreSQL and ClickHouse

| ID | Scenario | Expected result |
| --- | --- | --- |
| E01 | Three pipelines assigned across two workers | All replicate independent tables into isolated namespaces. |
| E02 | Initial sync and CDC updates/deletes | Destination logical state converges under pinned ETL semantics. |
| E03 | Stop one remote pipeline | Its cleanup confirmed; unrelated pipelines continue. |
| E04 | Restart stopped pipeline | Same replication identity, catch up missed changes without silent reset. |
| E05 | Kill/restart controller only | Workers keep replicating; same run identities after rediscovery. |
| E06 | Partition controller-to-worker A only | A continues replicating; B remains manageable; no takeover. |
| E07 | Commit stop while A is disconnected, heal partition | Stop remains pending until A receives it; latest intent converges afterward. |
| E08 | Stop orchestration DB only | Healthy ETL continues; management mutations fail; reconciliation resumes after restoration. |
| E09 | Kill worker A process, start new incarnation | RecoveryRequired; no automatic start; other worker stays healthy. |
| E10 | Verify A's old process dead and authorize replacement | Resume from durable ETL progress; catch up and preserve IDs. |
| E11 | Force a terminal execution failure in isolated pipeline | Terminal state survives controller restart; explicit retry semantics retained. |
| E12 | Graceful worker shutdown vs controller shutdown | Worker cleans up owned tasks; controller shutdown does not interrupt workers. |

A passing end-to-end test checks destination logical data, not only controller-reported status. Use the M1 destination query semantics and account for at-least-once replay. A test that misses the intended failure window is inconclusive; do not mark it as passed.

## 13. Manual verification guide

### 13.1 Start the environment

Use the actual service and binary names documented in your README. The following commands and payloads are proposed examples; they are not claims about an existing implementation.

```bash
docker compose up -d
export API=http://localhost:8080/v1
curl -fsS "$API/workers" | jq
```

Confirm that `worker-a` and `worker-b` have different stable IDs and boot incarnations, that both are verified and that the configured capacities are visible. Configure worker A with capacity 2 and worker B with capacity 1 for the initial demonstration. Use M1 fixtures (users, orders, products) and M2 pipeline creation payloads. Use separate orchestration DB and ETL state DB services.

### 13.2 Assign three pipelines to two workers

Create `users`, `orders`, `products` using the M2 API with distinct identities, source publications and destination namespaces. All begin desired Stopped. Bind explicitly:

```bash
curl -fsS -X PUT "$API/pipelines/users/assignment" \
  -H 'Content-Type: application/json' -d '{"worker_id":"worker-a"}'
curl -fsS -X PUT "$API/pipelines/orders/assignment" \
  -H 'Content-Type: application/json' -d '{"worker_id":"worker-a"}'
curl -fsS -X PUT "$API/pipelines/products/assignment" \
  -H 'Content-Type: application/json' -d '{"worker_id":"worker-b"}'
for id in users orders products; do
  curl -fsS -X POST "$API/pipelines/$id/start"
done
curl -fsS "$API/pipelines" | jq
```

Poll until all reach their documented readiness condition. Record assignment, incarnation and run IDs. Insert/update/delete rows in each source table and verify the logical destination data. Pass if the workers execute independently with capacity respected and no data mixing.

### 13.3 Verify command idempotency and capacity

Send repeated start requests, including concurrent requests, and verify that the run ID remains unchanged. Attempt a conflicting reassignment of `users` to worker B and expect a conflict. Create an extra independent test pipeline assigned to worker A and request start while A is full. It must wait on A, not move to B. Stop one A pipeline, observe cleanup, and verify the extra pipeline becomes eligible. Restore the original three-pipeline fixture for the remaining tests.

HTTP idempotency alone does not exercise RPC replay; use the automated transport tests to inject duplicates, delayed commands and lost acknowledgments.

### 13.4 Stop and restart the controller process only

```bash
docker compose stop controller
# Insert identifiable new source records while the controller is stopped.
# Query ClickHouse directly and verify new records arrive.
docker compose start controller
curl -fsS "$API/pipelines" | jq
```

Pass if existing workers and ETL executions remain alive during the outage, new data arrives, and the controller rediscovers the same worker incarnations and run IDs. Do not stop all Compose services for this test.

### 13.5 Simulate an asymmetric management network partition

Put a Toxiproxy (or an equivalent controllable proxy) on the controller-to-worker-A RPC endpoint only. Configure the controller to use the proxy; keep source, destination and ETL state connections direct. Give worker B a separate unaffected endpoint.

1. Disable the worker A RPC proxy or inject a connection failure. Do not disconnect the entire worker network.
2. Observe `Suspect`/`Unreachable`, with pipeline observations stale/Unknown. Worker B stays reachable.
3. Insert uniquely identifiable source rows for A and B. Query both destination namespaces directly; healthy replication should continue on A as well as B.
4. Confirm that no replacement runs appear on B. Inspect source slot activity and worker logs as supporting evidence, not proof of global fencing.
5. Submit a stop request for `users` while A is disconnected. Expect durable acceptance, not confirmed stop. Insert another row and verify the healthy run may still replicate it.
6. Exercise a management operation on B to prove isolation (e.g. stop then restart `products`).
7. Re-enable the proxy. The controller must verify A's same incarnation, observe existing executions, deliver the latest stop intent and wait for cleanup. `orders` should retain its run identity.
8. Insert a user row after confirmed stop; it should not reach the destination until `users` is restarted. Start it and verify catch-up.

Pass if the management partition never stops healthy replication by itself, never triggers automatic takeover, and pending intent converges after connectivity returns.

### 13.6 Stop the orchestration database only

```bash
docker compose stop orchestration-db
# Verify new source rows still arrive in ClickHouse.
# A management mutation should return a documented service-unavailable error.
docker compose start orchestration-db
```

Verify that the source PostgreSQL, ETL state store, destination and worker processes were not stopped. Confirm that no uncommitted mutation is acknowledged as successful and reconciliation resumes from durable intent after restoration.

### 13.7 Kill and replace one worker process

Use the development environment only. Generate enough source changes to observe an actual replication interruption. Record worker A's boot ID and relevant source slot state before the crash.

```bash
docker compose kill -s SIGKILL worker-a
docker compose ps -a worker-a
```

Disable any automatic worker restart policy for this controlled test, or account for it explicitly. Verify the old process is terminated using the actual container/process identity and deployment setup. Insert more source changes while A is down; B should continue replicating. Confirm no replacement is started on B. Restart A:

```bash
docker compose start worker-a
curl -fsS "$API/workers/worker-a" | jq
```

The new incarnation must be visible and require recovery. No assigned execution starts before authorization. After checking the recovery preconditions in Section 8.2, submit an explicit request (replace IDs with observed values):

```bash
curl -fsS -X POST "$API/workers/worker-a/recover" \
  -H 'Content-Type: application/json' \
  -d '{"expected_incarnation":"boot-a-1", "replacement_incarnation":"boot-a-2", "previous_process_terminated":true, "reason":"Verified old local container process exited after crash test"}'
```

Wait for eligible Running pipelines to resume, verify catch-up and confirm previously stopped/blocked pipelines are not automatically restarted. New run IDs are expected, but ETL identities and durable replication state must be unchanged. A stale PostgreSQL connection may delay slot acquisition; let upstream retry behavior work. Do not drop slots or force sessions to terminate just to pass the test.

### 13.8 Observe replication state read-only

On source PostgreSQL, use diagnostics compatible with the pinned ETL version:

```sql
SELECT slot_name, active, active_pid, restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_type = 'logical'
ORDER BY slot_name;
```

Record slot identities, activity and progress. Inspect apply/table-sync slot distinctions as appropriate. This query is diagnostic only: it does not prove that all destination writes or ETL cleanup are complete. Never manually advance WAL progress or reset state in ordinary M3 tests.

### 13.9 Verify shutdown behavior

Stop the controller and confirm workers continue. Restore it, then gracefully stop a worker and inspect M1 cleanup logs; desired state remains durable. Verify no healthy unrelated worker is stopped. Use the explicit same-worker recovery process when starting a replacement incarnation.

## 14. Definition of done

- [ ] M1 and M2 regression tests pass; migration and deployment transition are documented.
- [ ] Controller and workers are separately runnable; two workers can be managed simultaneously.
- [ ] gRPC protocol is versioned and documented; identities, deadlines and typed outcomes are validated.
- [ ] Worker discovery and freshness reporting work without heartbeat-based execution leases.
- [ ] Static assignment and incarnation authorization are persisted and recoverable.
- [ ] Three independent real ETL pipelines replicate across two workers.
- [ ] Local capacity, lifecycle, task supervision and cleanup semantics are preserved remotely.
- [ ] Replayed starts, stale stops, out-of-order commands and lost responses pass deterministic tests.
- [ ] No-op stop barriers and ambiguous dispatch recovery are validated.
- [ ] Controller restart preserves live worker runs and committed intent.
- [ ] Asymmetric management partition test proves continued replication and no automatic takeover.
- [ ] Reachable workers remain manageable when another worker is unreachable.
- [ ] Management-store outage test proves replication remains independent.
- [ ] Terminal outcomes are retained across disconnection and durably blocked when persisted.
- [ ] New worker incarnation requires explicit verified recovery; old commands are rejected.
- [ ] Worker replacement resumes eligible pipelines from existing ETL state with no silent reset.
- [ ] API never misrepresents unknown status or pending stop as confirmed completion.
- [ ] Controller and worker shutdown semantics are tested separately.
- [ ] No raw secrets in API, logs, RPC or example configs; worker ports are not public.
- [ ] README includes actual commands, architecture diagram, manual fault-test results and limitations.
- [ ] Architecture/guarantees docs reflect static bindings, no automatic failover and upstream delivery semantics.
- [ ] Formatting, lint, build and test checks pass, or known upstream blockers are documented precisely.

Suggested checks (document separate database-backed test commands if needed):

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## 15. Engineering questions to resolve yourself

The milestone defines observable outcomes, not implementation code. Before coding, make a short decision log answering the following:

1. How can the M2 runtime abstraction support a remote adapter without exposing transport types to the domain or ETL runtime?
2. Why is polling sufficient for M3? What would justify a bidirectional streaming protocol later?
3. How will you distinguish stable worker identity, endpoint, process incarnation, assignment identity, run identity and intent generation?
4. Where is the atomic admission boundary for updating a worker's command watermark and accepting an M1 task?
5. How will you distinguish an admitted command replay from a retryable capacity rejection at the same generation?
6. How will a stop request for an absent pipeline prevent an old, delayed start from being admitted afterward?
7. What happens if the controller crashes immediately before or after sending a command? What does a durable dispatch record prove, and what does it not prove?
8. How will the controller decide whether observations are trustworthy without relying on synchronized host clocks?
9. How will you prevent an unreachable worker or a slow poll from blocking reconciliation for other workers?
10. How will you keep a terminal failure observed during a network partition from becoming an accidental automatic retry?
11. What information must be retained in a worker's inventory to support safe replay and controller restart? How will you bound it?
12. Why is a new worker incarnation not proof that the previous worker has stopped? What can an operator verify that the controller cannot infer?
13. What happens when a stop is accepted by the REST API while the worker is unreachable? How should clients understand the returned status?
14. How will you inject a management-only network failure without breaking ETL connections?
15. Which guarantees does PostgreSQL provide for slots, and which pipeline-level side effects remain outside that guarantee?
16. What concrete operational measurements in M3 would justify resource-aware placement in M4 or safe handover work in M5?

## 16. Roadmap after M3

| Milestone | Focus | Exit condition |
| --- | --- | --- |
| M1 — Replication runtime | Local ETL lifecycle | Concurrent reliable local execution. |
| M2 — Persistent control plane | Durable intent and REST | Persistent desired state reconciles against runtime. |
| M3 — Distributed execution boundary | Remote workers and static assignments | Independently deployable workers remain autonomous during management failures. |
| M4 — Replication-aware placement | Initial automatic placement, resource admission and capacity policy | Assign unbound pipelines predictably; no automatic migration of uncertain executions. |
| M5 — Safe recovery and handover | Graceful relocation, crash/partition analysis, justified coordination | Demonstrate resource-boundary safety before allowing cross-worker takeover. |
| M6 — Controller availability | Multiple controllers if justified | No conflicting assignment or stale command authority under concurrent management. |
| M7 — Operational validation | Read-only replication telemetry, performance and chaos testing | Reproducible measurements and explicitly documented guarantees. |

M3 is complete without automatic failover. Its value is demonstrating that the network boundary is correct under retries, lost observations and independent failures. M4 should not weaken the static-assignment safety boundary for already-running pipelines; M5 owns the handover design. New distributed coordination primitives require a specific demonstrated need.

## 17. Review and delivery workflow

Implement this milestone as one coherent increment. When requesting review, provide the repository or archive, the actual protocol definition, schema migrations, decision log, setup commands, test results and known limitations. Review will focus on RPC ordering/idempotency, durable dispatch crash windows, incarnation and assignment correctness, task supervision, separation of control/data planes and honest status reporting.

Recommended README demonstration: show two worker terminals and one controller, start three real pipelines, isolate worker A's management connection, show new rows arriving in ClickHouse, commit a stop while isolated, then restore the connection and show convergence. Follow with a controller restart retaining run IDs. This is more meaningful than a demonstration that simply starts multiple containers.

## 18. References

Consult documentation corresponding to the project's pinned dependency versions. The following are engineering references, not claims that the proposed RPC contract is provided by Supabase ETL.

- [Supabase ETL repository](https://github.com/supabase/etl)
- [Supabase ETL architecture](https://supabase.github.io/etl/explanation/architecture/)
- [Configure PostgreSQL for ETL](https://supabase.github.io/etl/guides/configure-postgres/)
- [PostgreSQL logical decoding concepts](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [PostgreSQL replication slot diagnostics](https://www.postgresql.org/docs/current/view-pg-replication-slots.html)
- [Tonic](https://docs.rs/tonic/)
- [Prost](https://docs.rs/prost/)
- [gRPC deadlines](https://grpc.io/docs/guides/deadlines/)
- [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown)
- [Toxiproxy](https://github.com/Shopify/toxiproxy)

---

**Current scope: Milestone 3 only.** Establish reliable distributed execution and observation before building placement and handover mechanisms. Keep healthy replication independent of management connectivity, reuse PostgreSQL and ETL guarantees, and refuse unsafe actions when execution state is uncertain.
