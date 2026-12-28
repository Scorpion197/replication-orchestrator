# Replication Orchestrator — Milestone 6: Highly Available Control Plane

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Ready for implementation after Milestone 5 acceptance  
**Specification version:** 1.0  
**Date:** December 28, 2026  
**Predecessors:** [Milestone 3 — Distributed execution boundary](milestone3.md) · [Milestone 4 — Replication-aware placement](milestone4.md) · [Milestone 5 — Safe recovery and handover](milestone5.md)

> Run multiple independent controller replicas against one authoritative orchestration PostgreSQL database. Preserve operator intent, scheduling consistency, ordered command delivery and safe handover when controllers fail, restart, pause or become partitioned. Keep already-admitted replication independent of the control plane.

## 1. Motivation and architectural choice

M1–M5 established a working distributed replication orchestrator: a local ETL runtime, persistent intent, remote workers, transactional resource-aware placement and verified break-before-make handover. The system currently assumes **one active controller**. If that process fails, healthy replication can continue, but scheduling, management and handover reconciliation wait for it to return.

M6 removes this application-level single point of failure. It does not remove the authoritative database dependency or introduce a new replication protocol.

### 1.1 Why active-active controllers?

Two reasonable approaches exist:

| Design | Advantage | Trade-off |
| --- | --- | --- |
| Active-passive with database-backed leader election | One reconciler simplifies coordination | Leadership transfer delays work; paused old leaders and previously sent RPCs still require request ordering and durable evidence. |
| Active-active with transactional work coordination | Any healthy replica accepts commands and progresses eligible work; no global leadership transition | Every authoritative transition must be concurrency-safe, and remote delivery must tolerate duplicate/late commands. |

**Chosen design:** active-active controllers using the existing orchestration PostgreSQL database as the authority, with short transactions, immutable command records, recoverable dispatch claims, and M3/M5 worker-side ordering.

A claim is an optimization for distributing reconciliation work, not a lease authorizing a replication worker to keep running. Claim expiry does not establish that a controller stopped or that an RPC was never sent. PostgreSQL is already a dependency, so adding another coordination service or implementing Raft is not justified for this milestone.

### 1.2 Relationship to the Supabase feedback

Continue relying on source PostgreSQL for exclusive active consumption of an individual logical slot. Keep workers/ETL independent of ongoing management availability. Controller availability is separate from the availability or authority of a replicator.

Multiple controllers do not change the safety contract from M5: assignment generations and command ordering protect management authority, while verified retirement and external-effect safety protect handover. Neither database transactions nor controller claims fence outstanding external writes by themselves.

## 2. Objective and scope

### 2.1 Objective

Deploy at least three interchangeable controller replicas. Any reachable replica with access to the authoritative database should accept management requests, recover pending work and make progress without depending on a particular controller identity. Competing replicas must preserve the existing pipeline, assignment, reservation and retirement invariants.

### 2.2 In scope

- Independent controllers with unique process incarnation identifiers and shared durable catalog.
- Management API behind a local load balancer or equivalent multi-endpoint test client.
- Transactional coordination of intents, scheduling, reservations, worker authorization and handover transitions.
- Durable command outbox extending M3/M5 dispatch bookkeeping; immutable replay identity and bounded retry.
- Recoverable work claims and concurrent reconciliation with no transactions held across RPCs.
- Ordered worker observations and conditional application of command outcomes.
- Global request idempotency for non-idempotent or delayed/retried management mutations.
- Automatic recovery of controller work after controller crash or restart, without requiring failover of ETL workers.
- Failure injection, concurrency tests against real PostgreSQL, manual verification and measured management recovery time.

### 2.3 Out of scope

- PostgreSQL HA, primary election, multi-primary writes, asynchronous replica promotion, backup/restore and loss of the authoritative catalog.
- Consensus algorithm, distributed lock service, external message broker, Kubernetes controller manager or a new coordination database.
- Heartbeat-based worker eviction, arbitrary automatic worker takeover, active-active replication of the same logical pipeline, or any weakening of M5 evidence.
- Alternative CDC engines, destination migrations, reset/re-snapshot, slot manipulation or a second checkpoint authority.
- Production authentication/authorization, public network exposure, global multi-region control plane, zero-downtime upgrades across arbitrary versions.
- Full telemetry platform and production performance/SLO claims (M7).

### 2.4 Exit condition

With real independent workers and three controllers, kill or isolate any controller while management requests and handovers are in flight. Another controller completes eligible committed work through durable reconciliation. Existing healthy pipelines retain their run and replication identity unless an explicitly authorized lifecycle or safe handover operation changes them. Concurrent requests cannot overcommit budgets, duplicate a logical run, resurrect a retired assignment, or bypass required cleanup evidence.

## 3. Architecture

```mermaid
flowchart TD
    O[Operator / REST client] --> L[Local load balancer]
    L --> C1[Controller A]
    L --> C2[Controller B]
    L --> C3[Controller C]
    C1 <--> DB[(Authoritative orchestration PostgreSQL)]
    C2 <--> DB
    C3 <--> DB
    C1 & C2 & C3 -->|Committed ordered gRPC commands| W1[Worker A]
    C1 & C2 & C3 -->|Committed ordered gRPC commands| W2[Worker B]
    W1 --> E1[M1 runtime / Supabase ETL]
    W2 --> E2[M1 runtime / Supabase ETL]
    P[(Source PostgreSQL)] --> E1 & E2
    E1 & E2 --> D[(ClickHouse)]
    E1 & E2 --> T[(Durable ETL state)]
```

The load balancer serves management traffic only. Workers do not send replication data through controllers or the orchestration database. Every controller uses the same durable authority and protocol semantics. There is no elected global leader in the default design.

### 3.1 Component responsibilities

| Component | Responsibility |
| --- | --- |
| REST/application service | Validate requests, transact durable intent and idempotency, return shared status. |
| Scheduling coordinator | Discover eligible pipelines, calculate candidate placement, attempt atomic M4 allocation. |
| Handover coordinator | Advance M5 workflow using conditional transactions; consume correlated retirement evidence. |
| Shared command outbox | Persist logical commands and immutable targets/payloads before network delivery. |
| Dispatcher | Claim ready commands, issue bounded RPCs, record correlated outcomes and retry safely. |
| Observer | Poll authorized workers, validate incarnation and inventory completeness/order, publish fresh shared observations. |
| Orchestration store | Enforce uniqueness, state revisions, budgets, outbox, durable workflow and claims. |
| Worker RPC adapter | Reject wrong assignment/incarnation and stale commands; deduplicate admission and preserve retirement tombstones. |
| ETL runtime | Existing replication, supervision, durable resume and verified cleanup. |

### 3.2 Suggested workspace

```text
replication-orchestrator/
├── crates/
│   ├── common/
│   ├── replication/
│   ├── worker/
│   ├── controller/       # API, concurrent reconciler, outbox dispatcher
│   ├── store/            # Transactions, claims, migrations, idempotency
│   ├── protocol/         # Ordered worker snapshots and correlation
│   └── scheduler/
├── migrations/
├── config/               # Shared deployment config and replica-specific IDs
├── tests/
│   ├── integration/      # Real PostgreSQL concurrency tests
│   └── chaos/            # Controller crash/pause/partition scenarios
├── docs/
│   ├── milestone1.md
│   ├── milestone2.md
│   ├── milestone3.md
│   ├── milestone4.md
│   ├── milestone5.md
│   ├── milestone6.md
│   ├── handover-safety.md
│   └── guarantees.md
└── docker-compose.yml
```

Keep dependencies minimal: Rust/Tokio, Axum, SQLx, Tonic/Prost, existing scheduler, pinned Supabase ETL and ClickHouse. Use a simple local HTTP reverse proxy or test client, not a new control-plane coordination dependency.

## 4. Failure model and authority

### 4.1 Assumptions

- One authoritative, durable PostgreSQL primary for orchestration; all controller decisions read/write it, not asynchronously replicated catalog readers.
- A committed transaction survives application failures. Database failover, split-brain database primaries and restoring an old catalog are explicitly outside this contract.
- Trusted controller and worker implementations follow the protocol; one live worker per configured logical identity, except verified M3/M5 replacement procedures.
- Controllers can independently crash, restart, pause, lose DB connectivity or lose worker connectivity. RPC requests and responses may be delayed, duplicated, reordered or lost.
- No controller can infer process death or external-effect quiescence from a timeout.
- No globally synchronized controller/worker wall clock is required for correctness.
- Incarnations are unique per process boot, not a fencing proof for unrelated processes.

### 4.2 Identity and ownership

| Identity | Purpose |
| --- | --- |
| Controller replica ID | Configured name for logs/diagnostics. |
| Controller incarnation | Fresh unique process boot ID; used for dispatch claims and diagnostics. |
| Pipeline ID / ETL identity | Immutable logical pipeline and replication identity. |
| Intent generation | Operator desired-state/retry ordering (M2). |
| Assignment ID/generation | Current placement authority, changed only by M5 cutover. |
| Worker ID/incarnation | Exact authorized runtime endpoint/process identity. |
| Logical command ID | Immutable request identity shared by all controller retries. |
| Claim attempt/revision | Distinguishes individual delivery claims; not a worker authority token. |
| Workflow revision | Conditional transition version for handover or drain operations. |
| Worker observation sequence | Monotonic snapshot ordering within one worker incarnation. |

No controller owns a pipeline merely because it acquired a work claim. PostgreSQL committed state establishes which assignment and command are authorized. Workers need not recognize a particular controller as leader. They must enforce the existing assignment, intent and incarnation ordering contract for commands regardless of sender.

### 4.3 Why a controller token alone is insufficient

Consider controller A claiming Start, pausing after commit, then resuming after B has taken over work. B may have delivered Stop meanwhile. A may still send the old Start. Claim expiry cannot fence that network message. Correctness requires the worker to reject Start after the newer Stop watermark is recognized, or reject it irrevocably if the assignment was retired. Until the relevant ordered barrier and cleanup are confirmed, the controller retains ambiguous reservations.

A start could still arrive before the worker learns a newer committed intent. That is compatible with eventual reconciliation; the newer intent must then be applied safely. Do not claim instantaneous cancellation or exactly-once remote execution.

## 5. Persistent coordination model

### 5.1 Canonical records

Extend the M5 store using versioned migrations. The following is a conceptual schema; choose concrete names, constraints and indexes yourself.

| Record | Required fields or constraints |
| --- | --- |
| Pipeline/catalog | Immutable definition, desired state/generation, current assignment and durable terminal-block marker. |
| Assignment | Current pointer and unique generation/ID per pipeline; historical retired assignments. |
| Budget/reservation | M4/M5 worker execution reservations, target holds, stable source quota, configuration revision and accounting state. |
| Handover / drain | Durable workflow, revision, evidence, phase, operator request identity. |
| Command outbox | Unique logical command identity, immutable payload/target, correlation and delivery state (Section 7). |
| Work claims | Claiming replica/incarnation, attempt revision, DB-relative expiry, bounded retry metadata; optional for non-RPC planning. |
| Worker authorization | Authorized incarnation, roster/config revision, sticky recovery conditions. |
| Worker observations | Authorized incarnation, snapshot sequence, current known status/cleanup/watermarks, poll provenance and freshness. |
| API idempotency | Request scope/key, payload fingerprint, committed outcome/reference. |
| Controllers | Optional bounded replica diagnostics (boot ID, version, last successful DB interaction); no authority derived from existence/absence. |

All replicas share the same policy configuration. Persist a canonical configuration revision/fingerprint for worker roster, profiles and budgets; reject a controller with incompatible revision or protocol from performing new authoritative mutations. Administrative configuration changes are serialized in the database and adoption is explicit. Do not let different local environment files create separate budget universes.

### 5.2 Migration from M5

Preserve definitions, assignment generations, retired identities, terminal failure markers, handover phases/evidence, target holds, reservations and prior potentially escaped dispatches.

Stop old single-controller writers before migration; the already admitted workers can continue replicating. Apply migrations using one explicitly coordinated migration process. Convert all outstanding M3/M5 dispatch records into immutable command entries with conservative delivery status. A record that may have escaped is not reset to never-sent; recover by observation, replay or stop/retirement barrier. Preserve original logical command identity/payload across migration. If the original identity or evidence is insufficient, block that scope rather than guessing.

Only activate multi-controller writers once compatible migrations and worker protocol capability are verified. Do not claim mixed-version HA safety if older controllers can bypass the new invariants. Upgrade workers through M5 drain/verified recovery when required; controller upgrades must not silently reauthorize old incarnations.

## 6. Transaction boundaries and reconciliation

### 6.1 Transactional state changes

All authoritative operations must be safe when executed by different controller replicas. In-memory mutexes, channels and per-replica reconciliation serialization are useful local optimizations but cannot protect shared state.

| Operation | Required atomic validation and write |
| --- | --- |
| Create pipeline | Immutable resource identities, unique ID, request key and catalog creation. |
| Start/stop/retry | Validate expected intent where required; change generation only for a new valid intent; persist idempotency outcome. |
| Initial placement | Pipeline still eligible/unassigned; chosen authorized worker compatible; budget rows fit; binding and source/execution reservations commit together. |
| Bound admission | Current assignment/incarnation and intent eligible; one execution reservation; capacity and configuration fit. |
| Prepare logical command | Confirm authority, generation, reservation/workflow phase; write immutable command and relevant durable state together. |
| Release execution reservation | Verify exact expected assignment/run/generation, ordered cleanup/absence evidence, and no unresolved earlier start can consume it. |
| Request/advance/cancel handover | Compare workflow revision, origin/target, holds and phase; cancellation must not race possible retirement delivery. |
| Cutover | Validate matching M5 safety evidence and target hold; retire old assignment, create new authority, transfer reservations atomically. |
| Worker authorization/recovery | Compare old/new incarnation and evidence; exclude retiring/retired assignments; update affected records consistently. |
| Terminal failure update | Match current assignment, run and intent generation; record failure block before eligible admission can be reused. |
| Drain / budget revision | Persist maintenance/config revision with admission constraints; no eviction or automatic reassignment of existing runs. |

Choose a single coherent transaction approach, e.g. short row-locking transactions using a documented lock order, or serializable transactions with bounded retries. If using explicit locks, use durable rows for pipeline, affected worker/resource scopes and source quota even when no reservation exists; locking only existing reservation rows can miss concurrent inserts. Use constraints for uniqueness and conditional versions for stale results. If using serializable isolation, retry the whole transaction on serialization failure with recomputed inputs; do not retry external side effects inside the transaction.

Illustrative lock discipline: affected pipeline rows in sorted ID order, then worker/budget scope rows in sorted canonical order, then associated workflow/reservation/command rows. Configuration/recovery operations affecting several scopes must follow the same discipline or use an explicitly justified alternative. Audit actual code paths for inverse acquisition order. Handle deadlocks and contention with bounded jittered backoff, diagnostics and no partial commits.

No database transaction may remain open while waiting on a worker RPC, ETL shutdown, source/destination query or sleep. An uncertain commit must be resolved by reading the stable operation or command ID from the authoritative database. Do not assume a client timeout means rollback.

### 6.2 Reconciliation model

```mermaid
flowchart TD
    A[Read durable eligible work] --> B[Build candidate from current state]
    B --> C[Short transaction: lock / compare revisions]
    C --> D{Preconditions still valid?}
    D -->|No| E[Discard stale plan and retry later]
    D -->|Yes| F[Commit transitions / reservations / command]
    F --> G[Dispatcher claims committed command]
    G --> H[Send immutable RPC outside SQL transaction]
    H --> I[Observe result / retry ambiguity]
    I --> J[Conditional update with correlated evidence]
    E & J --> A
```

All controllers are eligible to scan pending work. Multiple controllers may compute the same plan; only the one whose conditional transaction succeeds changes authoritative state. A failed comparison is normal contention, not a terminal pipeline failure. Avoid blocking unrelated pipelines behind a single unavailable worker or locked row.

Use bounded scan batches, fair cursor/order, stable M4 queue metadata and bounded retries. Work notifications are optional latency optimizations; lost notifications must not lose committed intent. A reconciliation scan must eventually revisit owed operations, including retryable commands and incomplete handovers.

### 6.3 Work claims versus correctness

For expensive planning/polling, a short per-item claim can reduce redundant work. For dispatch, require a committed claim before any state-changing RPC send. Claims use database time and a unique attempt revision, permit recovery after expiry, and never revoke worker execution.

Use a queue-like query with an indexed ready time and short atomic acquisition (e.g. row locking with SKIP LOCKED where supported). SKIP LOCKED can avoid contention on queue candidates but returns an incomplete view. It is not an authoritative inventory or a substitute for the budget/assignment transactions. Revisit skipped entries and ensure queue scans do not starve older reachable work.

Choose development defaults and document them (e.g. 1-second scan, 3-second RPC deadline, 15-second dispatch claim, bounded exponential backoff). These are tunable defaults, not production targets. Compare expiry using the authoritative DB clock, not the local host's wall clock. Timing helps liveness, never determines whether a command could have executed. Clock jumps or process pauses may lead to duplicate claims/sends; correctness must still hold.

## 7. Durable command outbox

### 7.1 Contract

There is no atomic commit spanning PostgreSQL and a worker RPC. The outbox is the explicit bridge. It replaces ad hoc send-after-state-change paths with recoverable, inspectable records. A command may be sent more than once, never exactly-once delivery.

A logical command record includes:

- Stable command ID and kind (ApplyIntent Running/Stopped, RetireAssignment, or other explicitly supported M3/M5 mutation).
- Exact pipeline ID, assignment ID/generation, target worker/incarnation and definition fingerprint.
- Intent generation and/or handover ID/revision as applicable.
- Immutable payload hash/version, creation time and relevant authorization/configuration revision.
- Delivery state, durable `may_have_escaped` flag, latest claim/retry metadata, response/observation correlation.

A unique logical key prevents competing controllers from creating different IDs for the same authorized operation. Define that key based on the full command scope and action (including incarnation and assignment identity, not controller ID). A replay never changes payload, target or generation. A new valid operator generation or M5 assignment is a distinct logical operation.

### 7.2 Delivery lifecycle

```mermaid
stateDiagram-v2
    [*] --> Ready: Committed immutable record
    Ready --> SupersededUnsent: Atomically proved never claimed
    Ready --> Claimed: Commit claim + may-have-escaped
    Claimed --> AwaitingObservation: RPC acknowledged or outcome ambiguous
    Claimed --> RetryReady: Deadline / claim expiry / retryable result
    AwaitingObservation --> RetryReady: Replay still required and authorized
    RetryReady --> Claimed: New attempt, same logical command
    AwaitingObservation --> Resolved: Ordered evidence of outcome
    RetryReady --> Resolved: Superseded and barrier/cleanup verified
```

This is a conceptual model. Delivery outcome and domain outcome are separate: an acknowledged Start does not mean Running, and an acknowledged Retire does not mean handover safe. A network timeout is not a terminal ETL error.

### 7.3 Send protocol

1. Select committed ready command; in a short transaction revalidate relevant current authority/revision and claim eligibility. Mark `may_have_escaped=true` persistently **before handing the payload to any code permitted to send it**. Commit claim and immutable command identity. If commit outcome is unknown, resolve it first.
2. Send the exact immutable request outside SQL transactions, with a bounded RPC deadline. Use a best-effort final authorization recheck if useful, but do not rely on it to fence a paused sender.
3. Record acknowledgment, error or uncertainty with command ID and attempt revision. Older attempts cannot overwrite newer dispatch state or current domain state.
4. Reconcile actual worker status, retirement receipt or ordered absence/cleanup. Resolve only under appropriate M3/M5 conditions.
5. If a claim times out or holder crashes, another replica may claim/replay the same command when still authorized. Keep `may_have_escaped` sticky even when a claim is reclaimed or the logical action is superseded.

An old controller may resume and send its previously claimed request after another replica has delivered a newer request. It must not synthesize a new command or adjust its payload. Worker ordering and retirement protection are the final guards. Do not use an expired claim to conclude no request escaped.

### 7.4 Supersession and barriers

When newer operator intent commits, avoid dispatching obsolete normal commands that have not escaped. The decision to mark a command provably unsent must serialize with its first claim and require evidence that no sender was previously given permission to send it. Once claim permission was issued, lack of a local attempt or RPC response cannot prove absence.

For possibly escaped starts, preserve M3 stop-generation barrier plus confirmed cleanup before releasing capacity or treating stopped intent as converged. M5 retirement remains irreversible once the retirement dispatch record crossed its existing may-have-sent/freeze boundary; do not reopen origin authority because the outbox appears empty or no claim is active. A new controller must replay/observe retirement or use verified assisted-recovery evidence. A retired assignment is rejected regardless of a late command's operator generation.

Outbox state is bookkeeping, not permission to weaken these guards. Deduplication/watermarks/tombstones maintained by workers remain authoritative within their incarnation. Retain necessary command history and unresolved ambiguity. Archive completed records only under a documented policy that preserves replay correlation, durable request deduplication and old-assignment rejection; never delete unresolved work to reduce the queue.

### 7.5 Ambiguous response handling

If replica A sends Start, worker admits it, and A crashes before recording the reply, B must recover the same logical command. It may observe a matching run and recognize the prior admission, or replay and receive the same result. A replay after the run has already failed must not restart that failed generation. If source/destination failure is terminal, persist the M2 failure block and require explicit new retry intent.

Stale acknowledgments are not authoritative evidence of present runtime state. Accept a matching current domain result only with the correct assignment/incarnation/run/generation and relevant observation ordering. A stale or superseded result may be kept as historical evidence, especially for retirement, but cannot mutate a newer reservation or placement.

## 8. Shared worker observations

### 8.1 Why M3 polling needs refinement

M3 could serialize one controller's polls. With A and B polling concurrently, a delayed complete inventory from A may arrive after B has observed a newer run or a successful stop barrier. Arrival time alone cannot establish which inventory was captured later.

Extend the worker snapshot contract to include a monotonically increasing observation sequence within the worker incarnation. Generate ordered snapshots under the same consistency boundary as lifecycle state and watermarks (or a documented equivalent). A complete response must identify worker ID, boot incarnation, sequence and relevant assignment/run/command evidence. An incomplete or truncated snapshot is not proof of absence.

### 8.2 Observation acceptance

- Store accepted snapshots conditionally by exact authorized worker incarnation, configuration/authorization revision and increasing sequence. A delayed older snapshot cannot overwrite newer state, cleanup or retirement receipts.
- Use bounded polling RPC deadlines. Record poll issue time (DB-relative) and completion/receipt diagnostics; reject/mark stale observations outside a configured freshness window. A newly persisted delayed snapshot must not be treated as newly sampled.
- Keep per-controller connectivity outcomes separate from authoritative execution evidence. A failed RPC from A does not establish worker death or erase a recent verified observation from B.
- If aggregating health, use fresh successful paths and report per-path uncertainty; an expired observation is stale/Unknown. Do not use a threshold of failed polls to authorize a new incarnation or release capacity.
- A report of an unexpected incarnation/identity mismatch sets a conservative recovery blocker on the applicable authorization revision. Do not clear it with a stale response from the old incarnation; explicit identity resolution/M3 recovery is required. Sequence numbers from different boots cannot be compared.
- Use only correlated evidence for stop/release/retirement. A historical retirement receipt may remain valid under M5 permanence assumptions if it concerns the exact origin and is independently validated; a fresh status response alone never implies full external-effect cleanup.
- Gate dispatch on current authorization and sufficiently fresh compatible observations. A controller that cannot reach a worker may leave dispatch for another replica. A DB claim is not a guarantee of current network accessibility.

For M6, a single durable latest complete snapshot per worker (or bounded normalized records) and a small per-replica reachability view are adequate. If workers lack snapshot ordering, implement it before enabling concurrent polling or use a rigorously serialized polling protocol with equivalent safeguards against stale completions.

## 9. Management API, availability and deployment

### 9.1 Replica-independent API semantics

All M2–M5 APIs are usable through any healthy controller. A mutation success refers to the shared committed record, not the accepting replica's volatile memory or an RPC result.

Require an idempotency key for management requests that can otherwise be repeated after an ambiguous response (create, start, stop, retry, placement, handover, cancel, evidence submission, drain, undrain, recovery/config changes). Scope key to the documented caller/project and operation/resource context. Persist payload fingerprint and committed response/reference in the same transaction as mutation. Repeated identical requests through another replica return the existing outcome even if newer intent has since committed; conflicting reuse yields 409. Read current state separately rather than reapplying historical intent.

Keep M2 generation-aware retry and M5 expected-assignment/workflow checks. Provide expected intent generation/conditional mutation where needed to prevent a delayed distinct request from unexpectedly overriding newer operator intent. If blind start/stop remains supported for compatibility, document that distinct intents are serialized by commit order, not HTTP arrival time. Same-key retries must not generate extra intent generations.

Define retention for keys with explicit semantics. For this bounded development catalog, retaining durable keys indefinitely is acceptable. Do not silently evict a key while clients may retry and thereby turn a stale request into a new intent. If bounded retention is chosen, reject expired keys or require a documented precondition rather than claim indefinite idempotency.

### 9.2 Health and routing

| Route | Semantics |
| --- | --- |
| `GET /healthz` | Local process/API liveness; no destructive worker action. |
| `GET /readyz` | Compatible configuration/schema and ability to use authoritative orchestration store; 503 if not ready. |
| `GET /v1/controllers` | Optional bounded replica diagnostics; no authority or failure guarantee. |
| Existing pipeline/worker/queue/source-budget/handover routes | Shared committed state and qualified observations, independent of replica. |

The load balancer sends management requests to ready controllers. Do not claim endpoint availability if every controller loses DB connectivity or the load balancer itself fails. In the local demo it may be a single proxy; direct per-controller endpoints are useful for verifying replica independence and fault isolation. The proxy is not an in-scope HA component.

Use 503 for unavailable authoritative state; do not acknowledge uncommitted mutations. Separate local liveness from database readiness to avoid process restart storms during a shared DB outage. A single worker being unreachable does not make all management operations unavailable. Keep observation status fresh/unknown semantics in responses.

### 9.3 Example deployment

Run three independently configured controller services against one orchestration database, and at least two workers with separate data-plane dependencies. Each controller boot has a fresh incarnation. All use the same canonical roster, profile and budget configuration revision. Expose a trusted local API endpoint through a simple proxy and optional separate localhost ports for test inspection. Worker RPC ports are internal.

Configure per-replica SQLx pool limits and concurrency with the total DB connection budget in mind. Three controllers may triple naive polling/load; bound aggregate claims, polling frequency, command attempts and queue scans. Prefer shared scan/claim scheduling where it demonstrably reduces unnecessary load. Do not add speculative sharding.

### 9.4 Controller shutdown

On graceful shutdown, stop accepting new requests and claims, allow short bounded in-flight transactions to resolve, stop local loops and drain/cancel bounded RPCs. Any possibly escaped RPC remains durable and recoverable by another replica. Do not broadcast Stop to workers, clear reservations, retire assignments, or rewrite desired state. A crash follows the same durable recovery contract without graceful cleanup.

## 10. Handover and failure recovery under multiple controllers

### 10.1 M5 safety remains mandatory

Two controllers may concurrently inspect a handover; only one compare-and-set transition can advance its revision. All resource holds, retirement commands and cutover writes obey M5's atomic transaction boundaries. A target hold remains non-executing until the exact committed cutover. No replica may bypass the origin retirement/external-effect evidence gate.

Retire delivery must be idempotent across senders. A lost receipt allows another controller to query/replay the same retirement; a stale acknowledgment does not imply cleanup. Controller disappearance is irrelevant to the worker's irreversible assignment tombstone. When the origin is unavailable, maintain M5 verified crash-recovery requirements; no automatic cross-worker takeover.

An assisted recovery evidence submission arriving at two replicas is one durable workflow operation. Require exact expected origin and workflow revision; coordinate worker-incarnation authorization with all affected bindings. A delayed controller cannot authorize an old incarnation or start a transferring/retired assignment by reusing cached configuration.

### 10.2 Example: paused dispatcher

```mermaid
sequenceDiagram
    participant A as Controller A
    participant DB as Orchestration DB
    participant B as Controller B
    participant W as Worker
    A->>DB: Commit Start gen 1 claim / may-have-escaped
    Note over A: Process pauses before sending
    B->>DB: Commit Stop gen 2
    B->>DB: Commit ordered Stop command
    B->>W: Apply Stop gen 2
    W-->>B: Stop watermark / cleanup evidence
    B->>DB: Conditionally resolve and release capacity
    Note over A: Process resumes
    A->>W: Stale immutable Start gen 1
    W-->>A: Rejected: stale generation
    A->>DB: Historical result only
```

If Start arrives before Stop, the worker may admit it; Stop must subsequently close the ordering barrier and clean up before the reservation is released. The test must cover both orderings. The claim itself does not fence RPCs.

### 10.3 Controller failover versus worker failover

| Event | Expected behavior |
| --- | --- |
| Controller A crashes | B/C continue API and reconciliation; recover durable work. No ETL restart caused by controller loss. |
| A paused with expired claim | B can reclaim eligible work; A's delayed send is handled by immutable identity and worker ordering. |
| A loses DB but can still reach workers | No new authority from stale cache; an already claimed command may have escaped. B reconciles on shared DB. |
| A loses access to worker A, B can reach it | B progresses eligible management work; A's failure does not revoke worker ownership. |
| All controllers unavailable | Healthy replication continues; new management requests/reconciliation unavailable. |
| Orchestration DB unavailable to all replicas | Mutations return unavailable; no new committed allocations/commands; existing healthy ETL continues if its dependencies remain healthy. |
| Worker crashes or is partitioned | M3/M5 recovery rules apply unchanged. No assumption of death from management outages. |

## 11. Observability and operational measurements

Log and expose identifiers for controller replica/incarnation, logical command ID and attempt, pipeline, intent/assignment revision, worker incarnation and workflow. Sanitize errors and never log credentials, raw connection strings or payload secrets.

At minimum record:

- Management HTTP request/result and durable mutation latency.
- Ready controllers and per-replica DB availability (diagnostic).
- Pending reconciliation/outbox counts, oldest item age and active claims.
- Claim reclaim count, duplicate/replayed commands, stale command/result rejection.
- Transaction conflicts, serialization/deadlock retries and queue wait.
- Worker snapshot age, out-of-order snapshot drops, reachability uncertainty.
- Per-source and per-worker reservations including handover holds.
- Handover phase duration and blocked reasons.

Full metrics export and dashboard work are M7; structured logs/counters and reproducible measurements are sufficient for M6.

Distinguish management request availability, management convergence/recovery time and replication interruption. Measure observed intervals in a controlled test: kill one controller during an operation, record time until another ready replica accepts a request and until the committed operation converges. In parallel insert source markers and measure destination arrival. Record actual configuration, sample size, hardware, failure window and failures/percentiles when enough samples exist. Do not promise zero interruption or a fixed RTO without measured evidence. Database primary and local proxy remain single points of failure.

## 12. Failure matrix

| Failure or race | Required result |
| --- | --- |
| Two controllers receive the same create/start request key | One durable effect; equivalent replay returns prior result. |
| Same key with a different payload | Conflict; no additional mutation. |
| Commit succeeds, API response lost | Retry on another replica finds committed request; no new generation. |
| Concurrent distinct start/stop intents | Serialize durable generations; worker converges to latest eligible committed intent. |
| Two controllers pick the same unassigned pipeline | One binding/source reservation; losing plan discarded. |
| Multiple controllers compete for last worker/source unit | No over-allocation under transactional checks. |
| One controller writes placement with outdated profile/config revision | Reject stale decision; refresh configuration. |
| Controller dies before outbox transaction commits | No authorized network send; durable intent rediscovered. |
| Controller dies after command commit, before claim | Another replica claims committed command. |
| Controller dies after claim, before send | Assume may-have-escaped; reclaim/replay safely. |
| Controller sends command, reply lost | Observe/replay same identity; no extra run or terminal retry. |
| Paused claimant resumes after newer claim | Same immutable request; stale claim result cannot overwrite current dispatch metadata. |
| Delayed Start after ordered Stop | Worker rejects stale generation; no capacity leak or unauthorized restart. |
| Delayed Start after irreversible retirement | Old assignment tombstone rejects it. |
| Older worker snapshot arrives after newer observation | Reject stale snapshot; no regression to prior runtime/cleanup state. |
| One replica sees a timeout, another fresh worker inventory | Preserve qualified shared knowledge; no takeover due to timeout. |
| Unexpected worker incarnation or conflicting identity | Recovery blocker; require M3/M5 evidence, not automatic authorization. |
| Concurrent retirement/cancellation | Serialize irreversible boundary; no reopening old authority after possible dispatch. |
| Concurrent cutover from same workflow | Exactly one next assignment and atomic reservation transfer. |
| Controller crashes after cutover, before Start | Recover current target assignment only; no origin rollback. |
| Shared DB connection loss with workers healthy | No new durable authority; already admitted replication continues. |
| All controller processes stop | Replication continues; management unavailable; resume durable work when a controller returns. |
| Orchestration DB returns after outage | Reconcile uncertain dispatch and latest intent; no mass restarting healthy workers. |

## 13. Functional requirements

| ID | Requirement |
| --- | --- |
| M6-FR-01 | Run at least three independent controller replicas against one authoritative orchestration PostgreSQL database. |
| M6-FR-02 | Expose replica-independent management API with local routing and readiness/liveness semantics. |
| M6-FR-03 | Validate shared schema, configuration, roster and protocol revision; refuse incompatible mutation authority. |
| M6-FR-04 | Provide transactional global request idempotency across replicas, including response-loss replay and payload conflict detection. |
| M6-FR-05 | Make catalog and intent generation transitions concurrency-safe across controller processes. |
| M6-FR-06 | Serialize initial placement and execution/source quota accounting, including concurrent target holds. |
| M6-FR-07 | Coordinate handover, cancellation, drain, cutover and worker authorization with versioned conditional transactions. |
| M6-FR-08 | Persist immutable logical command records atomically with required authoritative state, with unique replay identities. |
| M6-FR-09 | Claim dispatch work transactionally, mark possible escape before send, and recover expired claims without changing command identity. |
| M6-FR-10 | Deliver ordered idempotent worker commands outside SQL transactions; handle duplicates, timeouts and delayed responses. |
| M6-FR-11 | Preserve M3 stop barrier and M5 retirement evidence for ambiguous earlier commands; release reservations only when safe. |
| M6-FR-12 | Make worker snapshots ordered, complete and incarnation-correlated; reject stale observations and results. |
| M6-FR-13 | Keep per-path reachability separate from execution authority and preserve recovery blockers on identity conflict. |
| M6-FR-14 | Reconcile durable work after controller crash/restart without relying on lost in-memory notifications. |
| M6-FR-15 | Preserve worker autonomy during partial or total controller outage and shared management-store outage. |
| M6-FR-16 | Keep unrelated management operations responsive under contention and individual worker/controller failures. |
| M6-FR-17 | Migrate populated M5 catalogs preserving ambiguous dispatch records, authority, reservations and handover evidence. |
| M6-FR-18 | Expose sanitized operation/replica/queue diagnostics and measure management recovery separately from data-plane behavior. |
| M6-FR-19 | Provide reproducible deployment, deterministic concurrent/failure tests and real ETL HA demonstration. |
| M6-FR-20 | Gracefully terminate individual controllers without changing persistent desired state or stopping worker pipelines. |

## 14. Correctness invariants

| ID | Invariant |
| --- | --- |
| M6-INV-01 | Committed PostgreSQL state is the only authoritative control-plane record; controller-local caches cannot authorize new transitions. |
| M6-INV-02 | Same idempotency key/payload produces at most one durable logical mutation across replicas; conflicting reuse is rejected. |
| M6-INV-03 | Intent generations and assignment generations are monotonic in their respective scopes; one current assignment and at most one active handover per pipeline. |
| M6-INV-04 | All budget/reservation allocations and transfers maintain M4/M5 invariants under concurrent transactions. |
| M6-INV-05 | Every remote mutation is correlated to a committed immutable logical command and a durable may-have-escaped claim. |
| M6-INV-06 | Claim expiry, controller death, timeout or missing response never establishes that an issued command had no effect. |
| M6-INV-07 | Replayed logical commands cannot create an additional admitted run; M3 ordered stop barriers and M5 retirement tombstones remain effective. |
| M6-INV-08 | Stale claim attempts, snapshots, run results or workflow revisions cannot overwrite newer authoritative state. |
| M6-INV-09 | No reservation release occurs on uncertainty alone; release requires correctly correlated ordering/cleanup or proof no command escaped. |
| M6-INV-10 | A committed cutover requires M5 verified origin safety, compatible target hold/authorization and atomic authority change. |
| M6-INV-11 | No controller restart, missing heartbeat or application claim permits worker takeover or old assignment resurrection. |
| M6-INV-12 | Existing healthy ETL replication does not depend on controller count, controller identity or controller/store connectivity. |
| M6-INV-13 | Committed operator intent and outstanding work remain discoverable after controller failures; no single process is required. |
| M6-INV-14 | No orchestrator action changes upstream replication identity, invents checkpoints, drops/advances slots or forces a source session to terminate. |

Safety applies under the stated single-authoritative-database and trusted-process model. Liveness requires eventual DB availability, reachable compatible workers, feasible resources, supported M5 evidence, finite contention and stable enough intent. A permanently blocked operation is visible, not silently completed. Application HA is not a claim of database HA, exactly-once RPC, or universally safe arbitrary worker failover.

## 15. Non-functional requirements

| ID | Requirement |
| --- | --- |
| M6-NFR-01 | Use short bounded SQL transactions, documented locking/isolation strategy and bounded conflict retry. |
| M6-NFR-02 | Do not hold DB transactions across network calls, ETL operations or sleeps. |
| M6-NFR-03 | Bound worker polling, command claims, in-flight RPCs, queue scans and SQLx pools per replica and across deployment assumptions. |
| M6-NFR-04 | Ensure fair repeated discovery; avoid a blocked pipeline, row or worker starving unrelated eligible items. |
| M6-NFR-05 | Preserve deterministic and testable domain policy; separate store coordination, RPC delivery and worker execution. |
| M6-NFR-06 | Provide structured sanitized diagnostics and stable machine-readable blocker/reason codes. |
| M6-NFR-07 | Version migrations and protocol; explicitly document compatible rollout and rollback limits. |
| M6-NFR-08 | Provide deterministic concurrency/failure seams and bounded test waits, not only timing-dependent chaos tests. |
| M6-NFR-09 | Measure controller recovery and additional contention/load with reproducible fixtures; no invented performance claims. |
| M6-NFR-10 | Document trust, clock, durability, retention, operator recovery and remaining single-point-of-failure assumptions. |

## 16. Automated testing

Retain M1–M5 regression tests. Use deterministic barriers for race windows, actual separate controller processes for crash tests, real PostgreSQL for transaction/claim correctness, and real ETL/ClickHouse for end-to-end claims. Fake runtimes and simulated transports are useful but do not establish upstream cleanup safety.

### 16.1 Domain and protocol tests

| ID | Scenario | Pass condition |
| --- | --- | --- |
| U01 | Canonical command key constructed by different controllers | Same scope has same logical ID; differing generation/incarnation/action produces different scope. |
| U02 | Conflicting payload for existing logical command | Rejected; original immutable. |
| U03 | Duplicate command after successful admission | Same run/outcome; no duplicate. |
| U04 | Duplicate start after terminal failure | No restart without valid new intent. |
| U05 | Late lower-generation start after stop barrier | Rejected; no task is created. |
| U06 | Late start before stop barrier | Any admission is cleaned safely before release. |
| U07 | Old start after M5 retirement (including higher intent generation) | Rejected by retirement tombstone. |
| U08 | Old retirement after return A → B → A | New assignment unaffected. |
| U09 | Stale/partial worker snapshot | Cannot establish absence, cleanup or current admission capacity. |
| U10 | Snapshot sequence from another incarnation | Not comparable; require correct authorization/recovery. |
| U11 | Older claim attempt reports success after reclaim | Cannot overwrite new dispatch state; preserve relevant historical evidence. |
| U12 | Controller shutdown | No stop broadcast or persistent intent change. |

### 16.2 Store and concurrent-controller tests

| ID | Scenario | Pass condition |
| --- | --- | --- |
| C01 | Concurrent identical API request key on two replicas | Single durable operation. |
| C02 | Concurrent conflicting key/payload | One original; conflict for mismatch. |
| C03 | Commit followed by lost response and retry on another replica | Prior outcome returned; generation unchanged. |
| C04 | Concurrent distinct start/stop with expected-generation checks | Correct conflict/commit ordering. |
| C05 | Old request retry after newer intent | Historical idempotent result, not new mutation. |
| C06 | Concurrent initial assignment to different workers | One binding and reservation set. |
| C07 | Last worker unit contested by different pipelines | No excess allocation. |
| C08 | Shared source quota contested across workers | No excess source reservation. |
| C09 | Concurrent handover target holds | Only fitting holds commit. |
| C10 | Concurrent request for two handover targets | One active workflow; conflicting request rejected. |
| C11 | Concurrent retire/cancel at irreversible boundary | Exactly one valid outcome; no authority reopening. |
| C12 | Concurrent cutover after safe evidence | One new assignment/generation and correct reservations. |
| C13 | Stale recovery authorization concurrent with handover | Retired/transferring assignment not reauthorized. |
| C14 | Two replicas plan same logical command | Unique immutable record; no competing payload. |
| C15 | Claim acquisition competes with proven-unsent cancellation | Atomic winner; may-have-escaped remains sticky when claimed. |
| C16 | Crash before command transaction commits | No network permission; intent rediscovered. |
| C17 | Crash after command commit, before claim | Another replica finds and claims it. |
| C18 | Claim expires after process pause | Reclaim same command; no inference of unseen/absent execution. |
| C19 | Lost result after worker admission | Observe/replay; exactly one admitted run. |
| C20 | Commit outcome unknown | Resolve stable key/record; no uncommitted dispatch. |
| C21 | Superseded possibly escaped Start | No reservation release before ordered barrier and cleanup. |
| C22 | Older snapshot received after newer snapshot | Conditional update rejects stale sequence. |
| C23 | Unexpected incarnation and late old snapshot | Sticky recovery blocker; no automatic authority renewal. |
| C24 | Terminal event from old assignment after cutover | Current state/reservation unaffected. |
| C25 | Controller configuration revision changes during allocation | Stale plan rejected; no budget bypass. |
| C26 | Deliberate contention/deadlock/serialization failure | Whole transaction safely retried; no external effect inside aborted transaction. |
| C27 | Blocked queue prefix plus later eligible work | Bounded scanning eventually progresses feasible work. |
| C28 | Populated M5 migration with ambiguous and retired commands | Preserve authority/evidence or explicit blocker; no silent reset. |

### 16.3 End-to-end and chaos scenarios

| ID | Scenario | Pass condition |
| --- | --- | --- |
| E01 | Three controllers, two or more workers, real pipelines | Shared management state; correct logical destination data. |
| E02 | Submit changes through different controller endpoints | Correct durable intent/generation and no duplicate run. |
| E03 | Kill accepting controller after durable API mutation | Another replica reconciles committed operation; workers unchanged unless requested. |
| E04 | Kill dispatcher at claim-before-send seam | Recovered work; correct accounting. |
| E05 | Kill after RPC reached worker, before outcome stored | Same command replay/observation; single local run. |
| E06 | Pause A after claim, let B deliver newer Stop, resume A | Old Start rejected; capacity release safe. |
| E07 | Isolate controller A from DB while worker path stays healthy | A cannot issue new authority; B/C progress; escaped work handled. |
| E08 | Isolate A from a worker while B can reach it | B progresses eligible management work; no worker eviction. |
| E09 | Crash controller during M5 retirement and again after cutover | One workflow, safe evidence gate, correct target; no origin resurrection. |
| E10 | Partition origin worker management path from all controllers | Healthy ETL continues; no automatic replacement even with many controllers. |
| E11 | Stop all controllers, then start one | Real source writes continue replicating; durable work recovered. |
| E12 | Stop only orchestration DB, then restore | No uncommitted management success; healthy ETL persists; reconciliation resumes. |
| E13 | Concurrent explicit drains and ordinary scheduling | Correct quota/holds and isolation; no unsafe takeover. |
| E14 | Graceful shutdown one replica during load | Remaining endpoints available; no pipeline interruption from controller departure. |

For E09/E10, reuse M5's validated real-mode contract. Unsupported crash recovery must safely block rather than pass by faking cleanup evidence. Verify the fault window was hit, not merely that processes were restarted. Inspect actual command histories, assignment and reservation records and destination logical data.

## 17. Manual verification

The following commands illustrate the proposed interface and Compose service names. Adapt to the implementation, and provide actual runnable commands in your README. All fault injection is performed against isolated development services; preserve durable volumes.

### 17.1 Environment

Use the M4/M5 fixture with two or three workers, independent source, ETL-state store, destination, orchestration store, and three controllers.

Example local endpoints:

| Service | Development endpoint |
| --- | --- |
| Management proxy | http://127.0.0.1:8080 |
| Controller A | http://127.0.0.1:8081 |
| Controller B | http://127.0.0.1:8082 |
| Controller C | http://127.0.0.1:8083 |

```bash
docker compose up -d
for port in 8081 8082 8083; do
  curl -fsS "http://127.0.0.1:$port/readyz"
done
export API=http://127.0.0.1:8080/v1
curl -fsS "$API/workers" | jq
curl -fsS "$API/source-budgets" | jq
```

Create distinct real pipelines through the M4 API, ensuring adequate declared slot quotas and compatible worker profiles. Establish CDC on `users` and `orders`. Record worker incarnations/run IDs, assignment IDs, ETL identity and current resource accounting.

### 17.2 Cross-replica idempotency

Run equivalent requests against multiple replica endpoints. The header is a proposed convention; document actual API contract.

```bash
for port in 8081 8082 8083; do
  curl -fsS -X POST "http://127.0.0.1:$port/v1/pipelines/users/start" \
    -H 'Idempotency-Key: users-start-demo-001' &
done
wait
curl -fsS "$API/pipelines/users" | jq
```

Use a fresh stopped test pipeline for the generation-change assertion. Verify one accepted intent change and one logical command/run, not three. After a newer stop commits, replay the old Start key via a different controller and verify the old outcome is returned without changing desired intent. Attempt conflicting request reuse and verify a conflict.

### 17.3 Concurrent scheduling

Prepare only one free worker execution unit or one remaining source quota allocation. Create several independent pipelines that can compete for it. Submit Running intents through rotating replica endpoints. Verify only budget-fitting assignments and reservations commit; other valid intents remain queued. Use read-only store diagnostics and worker inventory, not HTTP success count, to prove no overcommit. Stop one eligible execution, verify ordered cleanup and capacity release, then observe another waiting request progress.

### 17.4 Controller process crash

While source writes continue and at least one management operation is pending:

```bash
docker compose kill -s SIGKILL controller-a
curl -fsS http://127.0.0.1:8082/readyz
curl -fsS "$API/pipelines" | jq
```

Use the actual service names; disable or account for automatic restarts. Insert unique source markers, verify arrival in ClickHouse and confirm unchanged run IDs for unrelated healthy pipelines. Verify B/C recover the pending operation. Restart A and confirm it rejoins with a fresh controller incarnation without reinitializing workers.

Repeat using deterministic seams for crash after API commit, after command commit, after claim and after worker admission but before receipt persistence. Verify the same command and workflow identities recover. A normal kill that misses the intended seam is inconclusive.

### 17.5 Paused controller and delayed command

Use a controllable test transport or harness to hold controller A after its durable Start claim but before delivery. Let its claim become reclaimable. From B, commit a newer Stop and ensure the worker recognizes the Stop watermark and confirms cleanup. Resume A so its old immutable Start actually reaches the worker. Verify rejection, no new run and no corruption of shared status/reservations.

Repeat with the original Start reaching the worker before Stop; the system must wait for ordered cleanup before freeing the execution unit. Show that the expiry of A's claim itself was never treated as proof of no delivery.

### 17.6 Asymmetric controller network partitions

Use independent controllable proxies or test network paths:

1. Isolate A only from orchestration PostgreSQL, leaving its worker path alive. New requests through A must not succeed without a durable commit. An already claimed message may be delayed; recover safely through B.
2. Isolate A only from worker A while B/C retain connectivity. The healthy worker continues replicating, and other controllers can manage it without revoking its binding.
3. Isolate worker A's management path from all controllers while keeping its source/destination/store connectivity. Verify no automatic takeover; if a handover is pending, it remains blocked until M5 evidence is available.
4. Restore each connection and verify current generations, ordered worker snapshots and reservation counts remain consistent.

### 17.7 Handover while controllers fail

Request a planned `users` move from worker A to B using the current M5 assignment ID/generation and a unique request key. Use M5 target capacity and safety prerequisites. Restart/kill the responsible controller at each persisted phase: target hold, retirement dispatch, verified receipt, cutover commit before target start. Other replicas advance the same workflow after safe observation. Verify exactly one new assignment; old assignment remains retired; source quota is unchanged; target start requires the proper committed reservation.

Introduce inserts/updates/deletes between origin retirement and target start. Verify logical destination convergence with the same ETL identity and documented upstream replay. A blocked retirement is not overridden just because all other replicas are healthy.

### 17.8 Shared management outage

```bash
docker compose stop controller-a controller-b controller-c
# Insert source markers; verify delivery directly in ClickHouse.
docker compose start controller-b
curl -fsS http://127.0.0.1:8082/readyz
curl -fsS "$API/pipelines" | jq
```

Then stop only the orchestration database, not source or ETL persistence:

```bash
docker compose stop orchestration-db
# Verify replication continues; authoritative management mutations fail.
docker compose start orchestration-db
```

Confirm store recovery does not create new runs for healthy existing pipelines, and pending committed intents/commands resume. Do not use `docker compose down -v` in these tests.

### 17.9 Measure availability and overhead

Compare a one-controller fixture and three-controller fixture with the same worker count and logical workload. Measure API success/failure during single-replica loss, time until an eligible committed operation converges, retry/conflict rates, queue delay and pool usage. Include fresh verification of destination markers while controllers fail. Report actual sample counts and limits, not theoretical scaling.

## 18. Definition of done

- [ ] M1–M5 regressions pass; prior catalog and ambiguous dispatches migrate safely.
- [ ] Three controllers run independently with shared authoritative configuration and compatible worker protocol.
- [ ] Multi-endpoint API and durable cross-replica idempotency pass response-loss and concurrent mutation tests.
- [ ] Real PostgreSQL transaction tests establish no duplicate bindings, capacity/slot quota overcommit or competing cutovers.
- [ ] All state-changing worker RPCs use committed, immutable logical commands and persistent possible-escape tracking.
- [ ] Claims can be reclaimed after process loss without assuming prior delivery did not happen.
- [ ] Worker command ordering, stop barriers and retirement tombstones survive stale/duplicate cross-replica sends.
- [ ] Ordered complete observations and correlated conditional writes reject stale worker/controller outcomes.
- [ ] Another controller resumes committed intents, dispatch and handover workflows after a controller dies.
- [ ] Controller pause/partition tests demonstrate stale sender safety, not just fast restart.
- [ ] Healthy real ETL pipelines continue during single/all-controller and management-store outages.
- [ ] M5 safe cross-worker relocation and conservative recovery evidence remain mandatory.
- [ ] Source quota, execution reservations, target holds and terminal blocks remain correct under contention.
- [ ] README includes deployment, actual commands, reproducible failure seams, measurements, assumptions and remaining single points of failure.
- [ ] Formatting, linting, build and relevant tests pass; specific upstream blockers are documented.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Provide exact additional commands for real PostgreSQL, multi-process and fault-injection tests.

## 19. Engineering design questions

Resolve these yourself; the specification states the constraints rather than providing Rust implementation code.

1. Why does active-active controller availability not require active-active replication or necessarily require global leader election?
2. Which invariants must PostgreSQL enforce rather than a controller's Tokio mutex?
3. What transaction strategy and lock ordering will prevent concurrent source/worker budget oversubscription?
4. Where is the linearization point for a new operator intent and how will you handle a lost commit response?
5. How will you scope idempotency keys so replay after a newer intent cannot unexpectedly reapply an old operation?
6. What is the difference between durable command identity and temporary dispatch claim revision?
7. Why must possible-escape be persisted before a sender can obtain permission to send an RPC?
8. What exactly happens when a controller pauses after claiming a command and resumes after another controller has committed a later intent?
9. How do you distinguish provably unsent work from uncertain delivery, and why does an expired claim not count as proof?
10. What worker snapshot ordering mechanism lets multiple controller pollers reject out-of-order results?
11. How can one controller's network failure coexist with another's successful observation, and what status should API clients see?
12. How will you atomically coordinate worker incarnation authorization, retirement and cutover when several replicas reconcile?
13. How do you preserve a terminal failure marker if one replica observes the failure while another tries admission?
14. How will you bound claim/retry pressure and avoid queue starvation without compromising recovery?
15. What can you guarantee if the shared PostgreSQL store is unreachable? What assumptions would be needed to make that store HA?
16. How should mixed-version controllers/workers behave during upgrades, and what migration evidence is required for uncertain commands?
17. What measurements distinguish availability of the controller API, reconciliation progress and replication data delivery?

## 20. Roadmap and review

| Milestone | Focus | Exit condition |
| --- | --- | --- |
| M1 | Replication runtime | Concurrent reliable local execution. |
| M2 | Persistent control plane | Durable intent and local reconciliation. |
| M3 | Distributed execution boundary | Independent remote workers and ordered lifecycle commands. |
| M4 | Replication-aware placement | Transactional resource-aware initial scheduling. |
| M5 | Safe recovery and handover | Verified break-before-make relocation and conservative crash recovery. |
| M6 | Highly available control plane | Concurrent controller replicas safely reconcile through shared authoritative state. |
| M7 | Operational validation | End-to-end telemetry, load/chaos benchmarks, documentation and measured limitations. |

For review, provide the repository/archive, schema and isolation choices, protocol/observation changes, outbox and claim design, actual deployment, deterministic tests, failure demonstration and measurements. Focus on transaction boundaries and how the protocol survives paused controllers, not only process crashes.

Recommended GitHub demo: run three controllers and real pipelines, submit duplicate management requests through different replicas, kill the dispatcher after a committed request, show recovery by another replica with the same command identity, then demonstrate stale Start rejection after a newer Stop. Finish with controller outage during M5 handover and verify unchanged logical replication identity and destination convergence. Clearly state that the authoritative database and actual external-resource safety assumptions remain dependencies.

## 21. References

Use the versions matching the pinned environment. These references explain building blocks; they do not establish the correctness of the proposed HA implementation.

- [Supabase ETL repository](https://github.com/supabase/etl)
- [ETL architecture](https://supabase.github.io/etl/explanation/architecture/)
- [PostgreSQL transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)
- [PostgreSQL explicit locking](https://www.postgresql.org/docs/current/explicit-locking.html)
- [PostgreSQL SELECT locking clauses and SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html)
- [PostgreSQL date/time functions and database clock](https://www.postgresql.org/docs/current/functions-datetime.html)
- [gRPC deadlines](https://grpc.io/docs/guides/deadlines/)
- [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown)

---

**Current scope: Milestone 6 only.** Make control-plane processes interchangeable without adding a second authority or weakening the worker/handover safety contract. Keep PostgreSQL as the shared transactional authority and preserve replication autonomy when management fails.
