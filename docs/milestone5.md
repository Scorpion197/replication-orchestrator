# Replication Orchestrator — Milestone 5: Safe Recovery and Handover

**Project:** `replication-orchestrator`  
**Language:** Rust  
**Status:** Ready for implementation after Milestone 4 acceptance  
**Specification version:** 1.0  
**Date:** December 23, 2026  
**Predecessors:** [Milestone 3 — Distributed execution boundary](milestone3.md) · [Milestone 4 — Replication-aware placement](milestone4.md)

> Move PostgreSQL replication pipelines between workers without overlapping unsafe execution. Recover from verified worker failures using the same durable replication identity, preserve healthy replication during network partitions, and explicitly block takeover when safety cannot be established.

## 1. Context and motivation

M1 implemented local Supabase ETL pipeline execution. M2 added persistent intent and reconciliation. M3 introduced independent worker processes, gRPC, static assignments, process incarnations and ordered, idempotent commands. M4 added automatic initial placement, durable execution reservations and source-cluster replication-slot quotas.

Until M4, once a pipeline is assigned, the worker identity is immutable. This protects against unsafe takeover but makes maintenance and recovery unnecessarily difficult when another suitable worker is available.

M5 introduces an explicit, durable handover workflow. It must solve two distinct problems:

1. **Planned relocation:** move a pipeline from a reachable worker to another compatible worker, with verified graceful retirement of its original execution.
2. **Verified crash recovery:** recover a pipeline from a terminated worker process only when the old execution cannot resume and the upstream replication/destination recovery contract makes the transfer safe.

An unreachable worker is not necessarily a failed worker. During an asymmetric network partition, it may still communicate with PostgreSQL and ClickHouse. Preserve this healthy execution rather than force automatic takeover.

### 1.1 Feedback from the Supabase engineer

PostgreSQL ensures that at most one receiver consumes a particular logical replication slot at a time. The engineer also noted that Supabase's replicators do not know about the control plane. We incorporate both observations without claiming to reproduce their production architecture.

Slot exclusivity is valuable, but it does not make every pipeline effect exclusive:

- An ETL pipeline can use an apply slot and separate table-sync slots.
- A destination request may be in flight after the replication connection closes.
- ETL may write durable table states or checkpoints outside a particular slot-consuming session.
- Initial snapshot operations can have destination-side effects, including resetting a table for a legitimate retry under the upstream contract.
- A delayed management command may start an old execution after the controller has changed its assignment.

PostgreSQL protects a particular slot, not the entire pipeline across all resources. An orchestration epoch or controller-side lease also cannot fence resources that never check that epoch.

### 1.2 Chosen approach

Start with **break-before-make handover**: retire the old execution, establish its safe completion, commit the new assignment and resume using the same ETL state.

This is not zero-downtime migration. There may be a replication interruption and backlog while the new worker starts. The source remains writable and the destination should converge after catch-up, conditional on retained WAL, valid slots, compatible durable state and correct destination behavior.

Avoid adding etcd, Redis locks, Raft, a new checkpoint protocol or per-event control-plane calls. Introduce additional fencing only if analysis and tests establish a requirement that cannot be satisfied through verified quiescence.

## 2. Scope and success criteria

### 2.1 In scope

- Durable handover state machine and restart-safe reconciliation.
- Operator-requested relocation of a bound pipeline to a different eligible worker.
- Optional automatic target selection using M4 policy, triggered only by an explicit relocation/recovery request.
- Assignment generations (separate from operator intent generations), permanent retirement of old assignment authority within a worker incarnation and rejection of stale commands.
- Destination/ETL-state quiescence evidence for graceful retirement, validated against the pinned ETL revision.
- Operator-assisted recovery from a confirmed terminated worker under a documented, verified resource-boundary safety contract.
- Transfer of worker execution reservations without double-charging source quota; target capacity reservation before disrupting the source.
- Worker draining for planned maintenance, reusing per-pipeline handover workflows.
- Partition behavior, crash windows, status reporting and deterministic fault tests with a real ETL demonstration.

### 2.2 Out of scope

- Automatic failover initiated solely by heartbeat loss, slot inactivity, timeout or unreachable status.
- Concurrent controllers, election, consensus and multi-controller authority (M6).
- Active-active replication, overlapping pipeline execution, hot migration or zero interruption.
- PostgreSQL primary failover, slot synchronization to a standby, source-cluster migration, destination migration or dynamic publication changes.
- Arbitrary external workers using the same replication identity, malicious clients, automatic fencing of an unavailable host, and public production deployment.
- Automatic slot deletion, WAL advancement, checkpoint rewriting, forced session termination, silent reset, and permanent pipeline decommissioning.
- Guaranteed exactly-once delivery, universal RPO/RTO guarantees, and a second authoritative replication state store.

### 2.3 Exit condition

Demonstrate graceful transfer of a real pipeline between compatible workers, preserving its stable replication identity and durable state; demonstrate safe refusal to start a replacement during an ambiguous partition; demonstrate restart-safe workflow recovery at every important crash boundary. Demonstrate operator-assisted recovery in a controlled, verified failure scenario. If real upstream cleanup/recovery cannot satisfy the proposed safety contract, block that mode and document the precise missing evidence rather than weakening the gate to pass tests.

## 3. Architecture

```mermaid
flowchart TD
    U[Operator / REST API] --> H[Handover coordinator]
    H --> S[(Orchestration PostgreSQL)]
    H --> P[M4 scheduler and reservation ledger]
    H --> R[M3 command reconciler]
    R -->|Retire old assignment| A[Worker A]
    A -->|Correlated retirement evidence| R
    S -->|Atomic cutover after safe retirement| R
    R -->|Start new assignment| B[Worker B]
    A --> EA[Old ETL execution]
    B --> EB[New ETL execution]
    PG[(Same source PostgreSQL)] --> EA & EB
    EA & EB --> D[(Same destination)]
    EA & EB --> T[(Same durable ETL state)]
```

The diagram depicts the two execution phases, not concurrent authorization to replicate. Worker A must be safely retired before Worker B is allowed to start.

### 3.1 Responsibilities

| Component | Responsibility |
| --- | --- |
| Handover coordinator | Persist workflow, choose target, validate evidence, advance state and coordinate cutover. |
| Store | Atomic phase transitions, assignment versions, reservation transfers, workflow history and conditional writes. |
| Scheduler | Select compatible target and reserve capacity using M4 rules, excluding the origin. |
| Worker RPC adapter | Retire assignment irreversibly, supervise cleanup, expose evidence and reject stale commands. |
| M1 runtime/ETL adapter | Terminate owned tasks and establish the documented resource-level completion contract. |
| ETL | Recover snapshots, streaming, persisted table states and checkpoints according to pinned upstream behavior. |
| PostgreSQL | Exclusive active consumption of an individual logical slot and WAL retention under configured limits. |
| Operator | Verify external termination/quiescence in scenarios where the controller cannot prove them. |

The controller and orchestration store remain off the replication data path. Keep ordinary ETL execution independent of controller connectivity.

### 3.2 Suggested workspace changes

```text
replication-orchestrator/
├── crates/
│   ├── common/                  # Assignment and handover domain types
│   ├── replication/             # ETL cleanup/evidence integration
│   ├── worker/                  # Retire command and runtime supervision
│   ├── controller/              # Handover coordinator, maintenance API
│   ├── store/                   # Workflow and cutover transactions
│   ├── protocol/                # Versioned retirement/observation contracts
│   └── scheduler/               # Compatible target selection
├── proto/
├── migrations/
├── config/
├── tests/
│   ├── integration/
│   └── chaos/
├── docs/
│   ├── milestone1.md
│   ├── milestone2.md
│   ├── milestone3.md
│   ├── milestone4.md
│   ├── milestone5.md
│   ├── handover-safety.md
│   ├── architecture.md
│   └── guarantees.md
└── docker-compose.yml
```

Reuse the existing Rust, Tokio, SQLx, Axum, Tonic/Prost, ClickHouse and ETL dependencies. A separate handover crate is optional. Pin the actual ETL revision and compatible container versions.

## 4. Safety contract and upstream investigation

### 4.1 Evidence required before cross-worker start

A successful transfer needs two independent properties:

**A. Old execution authority is retired.** No old RPC, retry, local restart, or future management action can reactivate that assignment on the old incarnation.

**B. Old execution effects are quiescent or explicitly safe.** No old task or outstanding external operation can conflict with the next execution's state or destination writes. This covers source replication sessions, apply/table-sync tasks, ETL checkpoint/table-state mutations, destination buffering, asynchronous inserts and snapshot/reset actions.

A successful Stop RPC acknowledgment only establishes command admission. A completed local shutdown is stronger but may still be insufficient if the selected driver/destination has unresolved server-side asynchronous work. A durable retirement receipt must be tied to the actual implemented completion contract.

### 4.2 Mandatory investigation before implementation

Review the exact pinned Supabase ETL dependency (record Git commit and relevant files in `docs/handover-safety.md`). Establish:

1. How the pipeline sends shutdown signals, waits for apply/table-sync workers, propagates errors and handles cancellation.
2. Whether shutdown waits for destination responses and destination-specific background tasks; whether buffered writes are drained, completed or abandoned according to the supported contract.
3. When ETL persists checkpoints, schemas, table state and destination metadata, and how durable destination writes relate to progress.
4. How the chosen ClickHouse destination handles replay, ordering, update/delete events, table-copy retry and any asynchronous write operations.
5. How recovery behaves during initial synchronization, catch-up and continuous streaming.
6. Which operations may survive caller cancellation or process loss (database queries, server-side commits, asynchronous destination requests), and how their outcomes can be resolved.
7. What happens when slots remain active after disconnect, when a slot or retained WAL is missing, or when ETL's own retry window expires.
8. Whether the adapter can distinguish successful cleanup from unknown/forced cleanup without patching upstream. If not, describe a minimal integration change or restrict the supported transfer mode.

Do not assume current documentation matches the project's pinned revision. Upstream ETL describes an at-least-once delivery contract: a destination write can commit before corresponding progress is persisted and consequently replay. Correct current-state handling requires the chosen destination to tolerate replay and avoid older changes overwriting newer values according to its actual implementation. That does not automatically make arbitrary old concurrent snapshot drops or ETL-state writes safe.

Record the evidence, limitations and exact supported shutdown/recovery combinations. A fake runtime can test the workflow but cannot establish real ClickHouse/ETL safety.

### 4.3 Evidence classes

| Evidence | What it establishes | Transfer decision |
| --- | --- | --- |
| Worker heartbeat missed | Connectivity uncertainty | Block |
| Inactive apply slot | No active consumer observed for one slot now | Block |
| Complete runtime inventory absent | No local task at observation time | Insufficient without command retirement and resource evidence |
| Stop RPC success | Stop request admitted/replayed | Wait |
| Old process confirmed terminated | Process cannot initiate more work; old incarnation cannot return under trust assumptions | Insufficient alone for unresolved remote effects |
| Correlated successful retirement and resource-level cleanup | Old assignment cannot restart; owned operations completed safely under validated contract | Eligible for graceful transfer |
| Verified process termination plus verified external-operation quiescence or validated crash/replay safety for every unresolved operation | Old execution cannot return or produce unsafe conflicting effects | Eligible for assisted recovery |
| Cleanup failure, unresolved asynchronous write, missing state or mismatched identity | Safety/compatibility unknown | Block with specific reason |

Do not use elapsed time alone to upgrade uncertainty into a safe result. Source-slot inactivity is supporting evidence only. A new incarnation UUID, successful call to a replacement, or an operator clicking a generic confirmation is not an automated fencing proof.

### 4.4 Crash recovery boundary

For abrupt process loss, require an explicit supported procedure in the isolated development environment:

- Verify the old process/container is actually terminated, no duplicate or supervisor can restart that incarnation, and no other instance uses the same ETL identity. Record exact incarnation/process identity and evidence.
- Prevent controller authorization/recovery from creating an execution on the old worker during the transfer.
- Establish that old server-side destination and ETL-state operations have completed, or demonstrate from the pinned implementation that the unresolved operation classes are safe under sequential restart/replay. Include snapshot/destructive side effects, not just ordinary streaming inserts.
- Verify compatible source, retained state and destination mapping on target; let upstream handle stale source sessions and slot retries.

An operator's attestation is part of the trusted operational model, not proof supplied by the orchestrator. If the concrete destination/store combination has no adequate independent evidence for unresolved requests, leave crash takeover blocked. A minimum real recovery test may use a deterministic test seam that stops issuance of new operations, verifies no outstanding unsafe operations, then kills the old process before orderly cleanup and resumes on another worker. Also test an uncontrolled/ambiguous crash and require the controller to refuse unsupported takeover. Do not generalize the controlled test into a claim of arbitrary crash safety.

## 5. Persistent identities and authority

### 5.1 Identity model

| Identity | Meaning |
| --- | --- |
| Pipeline ID | Immutable logical catalog identity. |
| ETL identity | Immutable upstream replication identity; same across all relocations. |
| Source reservation | Stable quota allocation for the pipeline and canonical source cluster. |
| Assignment ID | Unique ID of one placement incarnation; never reused even if returning to the same worker. |
| Assignment generation | Monotonically increasing placement revision per pipeline. |
| Intent generation | M2 operator Running/Stopped/retry revision; independent from assignment generation. |
| Worker ID / boot incarnation | M3 logical worker and specific process instance. |
| Run ID | Unique attempt within an authorized assignment and incarnation. |
| Handover ID | Unique durable operation correlating retirement, evidence and target selection. |

M5 supersedes the M4 rule that a worker binding never changes. The pipeline has at most one **current authorized assignment**; previous placements remain historical/retired and cannot be reused. Only a committed handover cutover creates a new assignment for an already-bound pipeline.

Assignment generation is not a distributed data-plane fencing token. It identifies placement authority for management commands. Old destination calls do not automatically check it. Safety comes from retirement and verified resource quiescence.

### 5.2 Durable workflow record

| Record | Required information |
| --- | --- |
| Current assignment | Pipeline, assignment ID/generation, worker, authorized incarnation, definition fingerprint and status. |
| Historical assignment | Retired ID/generation, previous worker/incarnation, handover ID and evidence reference. |
| Handover | ID, mode, pipeline, expected origin assignment, proposed target, phase, revision, reason, timestamps and latest blocker. |
| Retirement dispatch | Stable command ID, exact origin scope, handover ID and durable record before send. |
| Evidence | Correlated origin, assignment generation, run/cleanup status, evidence class, procedure/version, observation time and sanitized detail. |
| Target hold | Durable separate capacity hold, target worker/incarnation, handover ID; not execution authorization. |
| Source quota | Existing M4 slot allocation keyed to immutable logical pipeline identity (or transferred atomically without changing demand). |
| Failure marker | Existing generation/run-correlated terminal failures and uncertain outcomes; not erased by relocation. |

Migrate populated M4 catalogs with one current assignment per bound pipeline (initial generation e.g. 1). Preserve identity, reservations, current worker incarnations, command/dispatch correlation and failure markers. Upgrade workers before enabling handover. An old worker version that lacks retirement/tombstone support must not be used as a handover origin. Mixed-version ordinary replication can remain supported only if earlier guarantees still hold.

Enforce at most one nonterminal handover per pipeline using durable database constraints or equivalent concurrency-safe transactions. Do not hold a PostgreSQL transaction across any RPC or ETL operation.

## 6. Worker retirement protocol

### 6.1 Extend M3 RPC

Use a versioned, compatible protocol or explicitly negotiated feature. Add `RetireAssignment` (proposed name) and observe its status through inventory or `GetRetirement`. Each retirement command carries:

- Pipeline ID; assignment ID/generation; origin worker/incarnation.
- Handover ID and stable duplicate-safe command identity.
- Expected immutable ETL definition identity.
- Relevant command/intent ordering metadata.

A worker validates scope before acting. Retirement targets the old assignment, never a pipeline ID alone; a delayed retirement for assignment A1 cannot stop assignment A3 after the pipeline later returns to that worker.

### 6.2 Irreversible retirement barrier

Under the same synchronization boundary as M1 admission and M3 command watermarks:

1. Mark the scoped assignment retiring and reject **all subsequent starts for that assignment**, even starts with a higher intent generation. A regular Stopped intent barrier is not sufficient because operator Running intent may change.
2. Cancel/stop the owned run via the supported M1/ETL shutdown path, including one still starting.
3. Wait for task termination and the validated resource completion contract. Keep the barrier active even if cleanup fails.
4. Mark retired with correlated completion evidence, or report retirement blocked/cleanup unknown. A request accepted/replayed is not successful retirement.
5. Retain the retirement tombstone for the entire worker incarnation. Replayed retirement returns its existing status; a late start for a retired assignment is rejected without invoking ETL.

If the old start was delayed and no local run exists, still install the retirement barrier. Inventory absence alone is not enough. A worker with no prior knowledge of that assignment may install its scoped tombstone without admitting an execution when addressed correctly under the trusted management protocol.

For a return to the same worker, a strictly newer distinct assignment may be admitted only under the normal controller authorization rules, with no overlapping local attempt. Do not delete tombstones or bypass them on memory pressure; impose an explicit bounded managed-assignment history limit and refuse new admissions or perform controlled worker retirement when necessary. A process boot changes incarnation and rejects all old-incarnation messages; never allow stale authority through M3 replacement authorization.

### 6.3 Effect on local execution

The worker continues executing unrelated pipelines. It does not need to check the controller to replicate data. Retirement is an explicit management command, not a heartbeat watchdog. A controller partition during retirement does not reverse the barrier. The worker should finish its local shutdown and keep the result available for later observation.

A worker becoming unavailable after receipt but before producing verified completion leaves the workflow blocked until it reconnects or the supported assisted-recovery evidence is established. A forced task abort alone is not a clean retirement.

## 7. Handover workflow

### 7.1 State machine

```mermaid
stateDiagram-v2
    [*] --> Requested
    Requested --> WaitingForTarget
    WaitingForTarget --> TargetReserved
    Requested --> Cancelled: No retirement dispatched
    WaitingForTarget --> Cancelled: No retirement dispatched
    TargetReserved --> Cancelled: No retirement dispatched
    TargetReserved --> RetiringOrigin: Persist retirement dispatch
    TargetReserved --> AwaitingEvidence: Freeze origin for assisted recovery
    RetiringOrigin --> OriginSafe: Retirement evidence verified
    RetiringOrigin --> AwaitingEvidence: Timeout or unresolved cleanup
    AwaitingEvidence --> OriginSafe: Valid correlated evidence
    OriginSafe --> CutoverCommitted: Atomic assignment transfer
    CutoverCommitted --> StartingTarget: Running desired, eligible
    CutoverCommitted --> Completed: Stopped desired, no start
    StartingTarget --> Completed: Target reaches M1 readiness
    StartingTarget --> TargetBlocked: Terminal failure or uncertainty
    TargetBlocked --> StartingTarget: Explicit valid retry / recovery
    TargetBlocked --> Completed: Stopped and ordered cleanup confirmed
```

This is a conceptual state model. Phases and blockers may be represented separately, so a transient RPC timeout does not erase durable progress. The workflow is forward-only after retirement dispatch may have escaped or assisted recovery has durably frozen origin authority. A start failure on target does not roll back to the retired origin.

### 7.2 Request and preflight

Request relocation for an existing binding, supplying expected assignment identity/generation, explicit target or automatic selection, mode and idempotency key. Verify no other handover is active. Validate source/destination/ETL-store profiles, pinned definition fingerprint, old authorization, source quota and target eligibility. The target must not be the current worker, draining, unverified, stale or recovery-required.

For planned relocation, normally require origin reachable and verified before retiring, but if it becomes unavailable later, let the workflow wait safely. Reject a request for a currently terminally blocked generation unless the operator first establishes explicit valid retry intent or chooses a Stopped relocation; preserve the failure block. Never treat relocation itself as retry authorization.

### 7.3 Reserve target first

For a planned Running pipeline, use the M4 policy to choose a compatible target with a free execution unit. Atomically reserve a **handover target hold** before issuing retirement. This prevents stopping a healthy pipeline merely to discover that no target capacity exists. The hold has no power to start a task, is associated with the target incarnation, and consumes one unit of target budget.

Use the same preflight/hold policy for Stopped transfers as a conservative default, even though the hold is released on stopped cutover. This can make moving an inactive pipeline wait for capacity; document that trade-off. Do not charge a second source slot reservation, because the same logical identity will move, not replicate concurrently.

### 7.4 Retire origin

Persist the workflow phase and retirement dispatch before sending the remote command. From this transaction forward, suppress ordinary M3 start/retry dispatch to the origin regardless of later Running intent. Previously escaped starts may arrive; the origin's irreversible retirement barrier prevents them from acting once retirement is recognized. The target cannot start before evidence is accepted. Ordinary stop requests remain durable; coordinate their delivery with retirement rather than starting competing shutdown work.

Send/replay retirement only against the committed exact origin scope. Wait for verified retirement evidence. On timeout, treat the outcome as unknown; keep reservations and the existing binding. Query inventory/retirement status, retry idempotently, and expose the blocker. For crash mode, establish equivalent evidence under Section 4.4 rather than sending commands to an unreachable old worker.

### 7.5 Atomic cutover

After origin safety evidence is verified and durably associated with the operation, validate current workflow revision, origin assignment, target hold, target authorization, compatible metadata and source reservation in a short transaction:

- Mark the previous assignment retired/historical.
- Create a new assignment ID and next assignment generation; switch the current pointer.
- Preserve immutable ETL identity, source cluster/publication, destination mapping, state-store namespace, source quota and current operator intent.
- Release the old execution reservation only when evidence justifies it, and convert the target hold into exactly one execution reservation if current Running intent is eligible. For Stopped/terminal-blocked intent, release the target hold without creating a runnable reservation.
- Commit workflow phase `CutoverCommitted` with evidence reference and enough metadata to recover before dispatch.

If the target becomes unavailable or changes incarnation, do not cut over or dispatch using stale authorization. Keep the operation blocked and retain relevant reservations; the target hold must be revalidated after M3 explicit recovery before use. Withholding progress is acceptable. A budget reduction may make the operation blocked rather than evicting another run; do not create new allocations beyond configured limits. Do not release the hold on heartbeat loss.

### 7.6 Start target or remain stopped

After committed cutover, normal reconciliation resumes against the new assignment. Re-read latest desired state and generation; any start needs the corresponding execution reservation and durable M3 dispatch record. The new worker loads existing ETL state, uses the same stable replication identity/slots and relies on upstream-supported replay.

A successful M1 readiness observation permits completion for Running intent; it does not mean fully caught up. Report replication catch-up separately with read-only observations where available. A Stopped request completes without starting target once ordered absence/cleanup is confirmed, including any potentially escaped target start.

If target startup fails, preserve the new binding and M2 terminal failure marker. Expose explicit retry/recovery or a future distinct relocation from the current binding when safe. Never automatically revert to the old assignment or manufacture a new ETL identity.

### 7.7 Cancellation and concurrent intent

Allow cancellation only before any retirement dispatch could have escaped or assisted recovery has durably frozen origin authority, using an atomic phase check. Remove the target hold, leave origin binding and execution reservation unchanged, and reconcile latest intent. A lost cancellation response must be safely replayable.

After retirement is dispatched, reject cancellation with a documented conflict. Complete the safe transition forward or remain blocked. User start/stop writes continue committing normal intent generations; they do not reopen the origin. A Stopped intent may result in a stopped target binding. Retry remains subject to M2 failure guards. Serialize handover transitions with scheduling and lifecycle dispatch; use conditional writes to avoid stale results and do not hold transactions across network operations.

No automatic target retargeting after retirement dispatch in M5. A target outage may therefore temporarily strand a workflow until its target recovers; document this deliberate limitation. An operator must not bypass it by creating a second handover.

## 8. Reservation and maintenance semantics

### 8.1 Reservations across phases

| Phase | Origin execution unit | Target unit | Source slot quota |
| --- | --- | --- | --- |
| Requested/waiting for target | Existing M4 reservation if any | None | Exactly one |
| Target reserved | Retain existing unit | One non-executing hold | Exactly one |
| Retiring/unknown cleanup | Retain unresolved unit | Retain hold | Exactly one |
| Origin safe, before cutover | Retain until atomic cutover (conservative) | Retain hold | Exactly one |
| Cutover with eligible Running | Release old | Convert hold to execution reservation | Exactly one |
| Cutover with Stopped/blocked | Release old | Release hold | Exactly one |
| Target active | None for origin | Execution reservation | Exactly one |
| Cancel before retirement dispatch | Unchanged | Release hold | Exactly one |

The brief double accounting of worker execution capacity is intentional: a hold on B protects the migration while A is still active. It is not two concurrent runs. Source quota accounts for one stable set of possible slots. A target hold and an execution reservation must never double-charge the same unit when converted. Use the M4 transactional resource checks, count holds when allocating other tasks, and correlate all releases with operation/assignment revisions.

M4's ordinary reservation-release logic must not race the handover ledger. During handover delegate the origin/target transition to the workflow; after cutover, use the new current assignment. Old terminal/status callbacks may be retained as history, but must not free the new worker's reservation or overwrite current failure state.

### 8.2 Worker draining

Add a persisted controller-side maintenance flag preventing new placement and execution admission on the draining worker (except necessary shutdown/retirement commands). Distinguish it from worker process shutdown and from M3 observed runtime Draining.

Provide an operator action to begin draining and report the list of bound pipelines. For each affected bound pipeline, create or reuse an explicit handover to a compatible destination. Use bounded parallelism, target holds and the same evidence gate; do not implement a separate migration mechanism. Pending, stopped and failed bindings still require safe retirement/transfer if they are to leave the worker. If compatibility/capacity is insufficient, report remaining bindings and wait. Do not force eviction or terminate the process just to make drain complete.

Drain completion requires no remaining current bindings on that worker (or an explicitly documented narrower execution-only maintenance mode, not called fully drained), no unresolved operations/reservations and trustworthy cleanup evidence. Ending drain permits new placements but never resurrects retired assignments. Worker-side admission should also honor an explicit draining state where implemented; stale management mutations must remain subject to assignment retirement barriers.

## 9. Operator-assisted recovery and partition policy

### 9.1 Verified crash recovery

Reserve a target and create a durable recovery workflow under the same membership and resource checks. Before accepting termination/effect evidence, atomically freeze dispatch authority for the origin assignment and advance the workflow to AwaitingEvidence; this is the irreversible boundary for assisted recovery and excludes competing same-worker authorization. Unlike planned retirement, this path need not send an RPC to the dead process. Record the old process identity, expected incarnation, evidence of termination, external effect-resolution procedure and verification result. Re-check the supported contract from Section 4; a generic boolean `worker_dead=true` is not sufficient evidence.

If the old worker hosts other pipelines, its incarnation termination and M3 recovery authorization must be coordinated with the recovery workflows. A replacement authorization must enumerate only current, non-retiring assignments and cannot create fresh authority for a retired/transferring assignment. For pipelines not relocated, M3 same-worker recovery must apply the same relevant external-effect safety assumptions before restarting. M5 strengthens this part of the M3 operational contract.

Once origin is safe, atomically transfer assignment and reservations as in planned relocation. If a stale PostgreSQL backend still occupies a slot but cannot produce unsafe effects, use the pinned ETL retry policy and report its behavior. Never forcibly terminate a backend, advance the slot, use alternate slot names or reset ETL state to force recovery.

### 9.2 Asymmetric management partition

```mermaid
sequenceDiagram
    participant C as Controller
    participant A as Worker A
    participant P as Source PostgreSQL
    participant D as ClickHouse
    participant B as Worker B
    P->>A: WAL changes
    A->>D: Apply changes
    Note over C,A: Controller-to-worker RPC fails
    C--xA: Inventory / management RPC
    P->>A: More WAL changes
    A->>D: Replication continues
    Note over C,B: Binding retained; no replacement start
    Note over C,A: Partition heals
    C->>A: Verify incarnation / observe
    C->>A: Retire old assignment if relocation requested
    A-->>C: Verified retirement evidence
    Note over C: Atomic cutover to new assignment
    C->>B: Start authorized new assignment
    P->>B: Resume existing replication identity
    B->>D: Apply replay / new changes
```

No missing heartbeat, expired timeout or stale observation changes execution authority by itself. A user-requested safe handover may wait while the origin remains disconnected; the replication pipeline may continue until it receives retirement. Another unrelated unassigned pipeline can still be scheduled on a compatible worker if M4 quota permits.

### 9.3 Controller and store outages

A controller crash never authorizes a new worker. Recover from committed workflow phase, evidence and dispatch record. Re-observe exact incarnations, replay stable commands and advance conditionally. Do not recreate target holds or repeat cutover.

When the orchestration store is unavailable, stop issuing new lifecycle/retirement mutations from stale cache; operations already dispatched may complete. Healthy data-plane tasks continue. After store restoration, recover latest durable state. A retirement already accepted locally is irreversible even if the controller never received the reply.


## 10. Replication continuity and validation

### 10.1 Stable replication identity

A relocation is not creation of a new replication pipeline. Never change the upstream pipeline ID, source cluster/database, publication, durable store namespace, destination mapping or relevant ETL configuration to bypass an error. Worker IDs, assignment IDs and run IDs change independently.

Before a previously started pipeline resumes, check the prerequisites using supported upstream metadata and read-only source diagnostics: compatible durable state, expected slot identity and required WAL availability. If the pinned upstream engine can silently create a new apply slot when a previously used slot is missing, document and prevent that path for recovery unless its explicit supported recovery semantics preserve the required data contract. Do not simply assume a successful start proves resume. A never-started pipeline or upstream-authorized retry of an unfinished table snapshot may legitimately create a slot/copy; distinguish that from silently reinitializing a previously completed pipeline.

Some table-sync slots can legitimately be removed by ETL after synchronization. Do not demand that every historical slot still exist. Inspect the durable table lifecycle and the pinned ETL naming/cleanup rules. Inconsistent or unavailable state is a recovery blocker; no destructive slot operation belongs in M5.

### 10.2 Progress observations

Expose read-only progress evidence where upstream provides it:

- Source slot name, activity, `restart_lsn` and `confirmed_flush_lsn`.
- ETL durable checkpoint or table synchronization state through a supported read-only interface, if available.
- Destination logical state and the last successful test marker observed.
- Observation provenance, generation, incarnation and timestamp.

Never compare LSNs from different source clusters as though they were global offsets. A confirmed flush LSN is not automatically proof of last query-visible destination row or complete end-to-end quiescence. Use the pinned ETL acknowledgment semantics. WAL distance and elapsed catch-up time are observability measurements, not safety gates by themselves.

PostgreSQL slots can retain WAL while a pipeline is stopped. Use bounded test workloads; monitor retained WAL and disk space during handover. If WAL required for resume has been removed or a slot invalidated, report the issue and block unsafe recovery rather than resetting state.

### 10.3 Validate logical data, not physical rows

Create a fixture with stable primary keys and deterministic expected values. Seed initial snapshot data, insert/update/delete rows during streaming, write more changes while the original is stopped, then continue writes after target starts. Compare source and destination logical state using the destination's documented current-state query or deduplication semantics. Include an append/history fixture only if the chosen destination supports its documented event identity/deduplication semantics.

Verify both no missing expected logical changes and no regression to older values. Replay/physical duplicates may occur under the upstream at-least-once contract. Check unchanged ETL identity and durable progress, plus actual upstream lifecycle logs/state, to distinguish resume from a silent fresh snapshot. Initial-sync recovery may legitimately repeat unfinished copy operations under ETL's supported lifecycle; no independently invented resnapshot/reset is allowed.

### 10.4 Measure interruption and recovery

Record elapsed time from target reservation request, retirement admission, origin cleanup completion, cutover commit, target readiness, and arrival of a post-handover source marker. Report:

- Target wait time and retirement duration.
- Replication interruption observed by marker arrival or delivery timestamps.
- Time to target readiness and time to catch up to a known source marker.
- Source WAL retained during the interruption where diagnostic information is available.

Do not measure using unsynchronized worker wall clocks; use controller monotonic intervals where possible and a test harness for end-to-end marker timing. Report exact fixture, hardware, upstream revision, failure injection timing and observed limits. No invented production SLA. A fast readiness signal does not guarantee destination catch-up.

## 11. Management API

Preserve M2–M4 endpoints and ordinary durable intent semantics. The following proposed routes are illustrative; equivalent documented contracts are acceptable.

| Method | Route | Behavior |
| --- | --- | --- |
| POST | `/v1/pipelines/{id}/handover` | Commit explicit planned relocation or assisted recovery request; target worker optional for automatic eligible selection. |
| GET | `/v1/handovers/{id}` | Read operation phase, old/new assignment identities, reservations, evidence status and blocker. |
| GET | `/v1/handovers` | List bounded, ordered active/historical workflows. |
| POST | `/v1/handovers/{id}/cancel` | Cancel before retirement dispatch may have escaped; reject afterward. |
| POST | `/v1/handovers/{id}/recovery-evidence` | Submit evidence through the documented trusted recovery procedure; compare expected workflow/origin identities; never authorize from a generic flag. |
| POST | `/v1/workers/{id}/drain` | Commit maintenance intent and begin bounded per-pipeline relocation. |
| GET | `/v1/workers/{id}` | Include draining status, pending bindings, target holds and unresolved work. |
| POST | `/v1/workers/{id}/undrain` | Clear maintenance intent; do not cancel irreversible active handovers. |

Example planned request (illustrative):

```json
{
  "mode": "planned",
  "target_worker_id": "worker-b",
  "expected_assignment_id": "assign-a1",
  "expected_assignment_generation": 1,
  "request_id": "maintenance-users-001",
  "reason": "planned worker maintenance"
}
```

A successful mutation (e.g. 202) acknowledges durable workflow/intent, not completed retirement or takeover. Idempotently replay the same request ID and payload; conflicting reuse or an obsolete origin revision returns a conflict. Concurrent requests for different targets must not create multiple active workflows.

Example status while origin is unreachable:

```json
{
  "handover_id": "move-1",
  "pipeline_id": "users",
  "phase": "AwaitingEvidence",
  "origin": {
    "worker_id": "worker-a",
    "assignment_id": "assign-a1",
    "assignment_generation": 1,
    "incarnation": "boot-a1"
  },
  "target": {
    "worker_id": "worker-b",
    "incarnation": "boot-b1",
    "capacity_held": true,
    "execution_authorized": false
  },
  "desired_state": "Running",
  "origin_observed_state": "Unknown",
  "reason": "OriginRetirementUnconfirmed",
  "safe_to_cutover": false
}
```

Clearly distinguish request/phase from desired state and actual execution. Provide actionable reason codes: `WaitingForTargetCapacity`, `IncompatibleTargetProfiles`, `OriginUnreachable`, `OriginRetirementUnconfirmed`, `ExternalEffectsUnresolved`, `TargetRecoveryRequired`, `MissingReplicationState`, `TargetTerminalFailure`, `CutoverCommitted`, and `Completed` as appropriate. A worker outage must not make all management endpoints unavailable. Return 503 on unavailable authoritative store, 409 on conflicts/preconditions and typed validation errors as in previous milestones.

Store only sanitized operator evidence and diagnostic metadata. Do not expose secrets, DSNs, credentials or sensitive destination contents through APIs/logs. Remain on a trusted local development network; authentication, authorization and transport security are mandatory before any untrusted deployment, but outside this milestone.

## 12. Failure matrix and correctness boundary

| Failure or race | Expected result |
| --- | --- |
| Target full before retirement dispatch | Wait; origin continues normally. No target start. |
| Crash before workflow/hold commit | No partial workflow authority or allocation. Retry from durable request. |
| Crash after hold commit, before dispatch | Same hold and handover recovered; no duplicated capacity charge. |
| Retirement request lost or delayed | Keep origin reservation and hold; replay same command; never start target early. |
| Retirement accepted, reply lost | Origin local barrier persists; observe/replay same result. |
| Old start arrives after retirement barrier | Reject even if it carries a later intent generation. |
| Old start arrives before barrier | May be admitted under old ordering, but must be stopped and safely cleaned before transfer. |
| Origin returns cleanup error / timeout | Mark blocked; maintain barrier; no target start or automatic release. |
| Origin process dies mid-retirement | Do not treat process death as cleanup receipt; use supported verified evidence or remain blocked. |
| Old source slot becomes inactive unexpectedly | Supporting diagnostic only; not sufficient authorization. |
| Old destination write/server-side state action unresolved | Block unless explicitly demonstrated safe under validated recovery contract. |
| Controller crashes after receiving evidence but before persisting | Recover receipt from same incarnation, or establish alternative verified evidence; do not assume receipt existed. |
| Crash after evidence persisted, before cutover | Resume conditional cutover; never retire a different assignment. |
| Crash after cutover commit, before target start | New current assignment remains authoritative; recover the start on it. |
| Lost target start response | M3 ordered idempotent replay; no new assignment or reservation. |
| Old completion arrives after cutover | Historical only; cannot mutate current reservation, assignment or failure state. |
| Stop commits during handover | Remember latest Stopped intent; no start without current eligible Running; reconcile escaped target start if necessary. |
| Target fails startup after cutover | New assignment remains; durable terminal block, explicit retry. No rollback to retired assignment. |
| New incarnation appears at old endpoint | No authority for old assignment; M3 recovery only for current non-retiring bindings. |
| Return to a previously used worker | Fresh assignment ID/generation; stale retirement/start messages cannot affect it. |
| Concurrent drain, relocation and scheduling | One workflow/current assignment and transactional resource limits. |
| Management-only partition | Healthy replication continues until explicit retirement is received; no heartbeat-triggered takeover. |
| Orchestration-store outage | No new dispatch/cutover using stale data; admitted actions may complete. |
| Missing WAL/slot/state or incompatible mapping | Block unsupported resume; no secret reset or alternate slot. |

The supported safety model assumes one active controller, trusted worker implementations, correctly configured workers/profiles, durable orchestration store and no external duplicate replicators. It does not cover malicious clients, duplicated live worker IDs, unverified host fencing, arbitrary remote-effect survival, or database-primary failover.

The liveness model is conditional: when evidence, compatible target resources and dependencies are available, a stable eligible operation should advance. An indefinite partition, unresolved external side effect or permanently unavailable target may block indefinitely. A safety-preserving blocked state is a successful outcome of the failure policy, not a hidden bug.

## 13. Functional requirements

| ID | Requirement |
| --- | --- |
| M5-FR-01 | Investigate and document the pinned ETL runtime, destination/store completion, replay and crash recovery contracts. |
| M5-FR-02 | Persist assignment generations, historical assignment records, handover workflows, dispatch correlation and evidence. |
| M5-FR-03 | Migrate populated M4 catalogs preserving identities, intent, reservations, failure markers and dispatch uncertainty. |
| M5-FR-04 | Accept idempotent, generation-aware explicit relocation requests with optional compatible target selection. |
| M5-FR-05 | Enforce at most one active handover per pipeline under concurrent requests. |
| M5-FR-06 | Reserve compatible target execution capacity transactionally before retiring a healthy origin. |
| M5-FR-07 | Implement scoped, idempotent remote retirement with irreversible assignment tombstone. |
| M5-FR-08 | Stop owned apply/table-sync/runtime work and report validated quiescence evidence or specific unresolved cleanup. |
| M5-FR-09 | Reject stale starts/retirements, wrong assignment/incarnation and unsafe replay across relocation. |
| M5-FR-10 | Suppress origin start dispatch after irreversible retirement begins, regardless of later Running intent. |
| M5-FR-11 | Atomically commit new assignment only after matching safety evidence and target revalidation. |
| M5-FR-12 | Transfer worker reservation accounting without allocating a second source quota or releasing unknown executions. |
| M5-FR-13 | Resume target with unchanged ETL identity, compatible durable state and normal M3 command ordering. |
| M5-FR-14 | Preserve operator intent and terminal failure policy throughout relocation, including concurrent stop/start/retry. |
| M5-FR-15 | Permit safe pre-dispatch cancellation; reject rollback/cancellation after retirement might have escaped. |
| M5-FR-16 | Recover workflow phases, receipts and reservations after controller/store failures without duplicate dispatch/cutover. |
| M5-FR-17 | Provide operator-assisted crash recovery under explicitly verified supported termination and external-effects prerequisites; refuse unsupported evidence. |
| M5-FR-18 | Keep healthy replication running during management-only network partitions; never initiate takeover based on missed heartbeats. |
| M5-FR-19 | Support bounded worker maintenance/drain using the same handover workflow and capacity policy. |
| M5-FR-20 | Expose durable status, evidence/blocker, progress diagnostics and auditable operation history. |
| M5-FR-21 | Detect unsupported missing/incompatible replication state and report blockers rather than silently creating a fresh identity. |
| M5-FR-22 | Provide real ETL transfer/recovery demos, deterministic failure tests and reproducible manual verification instructions. |

## 14. Correctness invariants

| ID | Invariant |
| --- | --- |
| M5-INV-01 | A logical pipeline has at most one current authorized assignment and one nonterminal handover. |
| M5-INV-02 | ETL identity, source/destination/state mapping and immutable logical pipeline identity do not change on relocation. |
| M5-INV-03 | Previous assignments never regain authority; their IDs are not reused. |
| M5-INV-04 | A recognized retirement irreversibly forbids further starts for its scoped assignment in that worker incarnation. |
| M5-INV-05 | A target hold is never execution authorization; a target Start requires committed cutover and matching current intent/assignment/reservation. |
| M5-INV-06 | No cutover proceeds without matching origin-retirement and resource-safety evidence under the supported contract. |
| M5-INV-07 | An RPC timeout, missed heartbeat, inactive slot or changed process incarnation alone cannot establish a safe retirement. |
| M5-INV-08 | No ordinary dispatch reopens the old assignment once retirement could have been sent or recovery freezes origin authority. |
| M5-INV-09 | Exactly one persistent source quota reservation survives handover; all worker holds/admissions respect M4 allocation limits or explicit over-budget state. |
| M5-INV-10 | Uncertain origin cleanup cannot free an old execution admission; target hold conversion/release is atomic and cannot double-charge capacity. |
| M5-INV-11 | Stale workflow, run, generation or incarnation results cannot mutate newer assignment/intent/reservation state. |
| M5-INV-12 | A controller/store crash cannot turn partial handover state into authority to start on two workers. |
| M5-INV-13 | Known terminal blocks are not implicitly cleared by relocation; retry remains explicit and generation-aware. |
| M5-INV-14 | Controller availability is not required for an already-admitted healthy replication run. |
| M5-INV-15 | No orchestrator operation directly rewrites ETL checkpoints, advances/drops replication slots, or forces source sessions to terminate. |
| M5-INV-16 | Under verified safety prerequisites and a stable eligible intent, reconciliation eventually advances; under unresolved uncertainty it remains safely blocked. |

These are design/test invariants within the stated trust and upstream recovery assumptions, not a formal proof of universal fencing.

## 15. Non-functional requirements

| ID | Requirement |
| --- | --- |
| M5-NFR-01 | Bound workflow and retirement concurrency, RPC deadlines, polling, shutdown budgets and retry backoff; no uncontrolled task creation. |
| M5-NFR-02 | Keep transport-independent domain transitions testable; no store transaction across remote or ETL I/O. |
| M5-NFR-03 | Preserve worker/source capacity and management responsiveness; an unresolved operation cannot globally block independent pipelines. |
| M5-NFR-04 | Version protocol/schema and ensure retirement feature compatibility before enabling handover. |
| M5-NFR-05 | Use structured sanitized logs keyed by pipeline, operation, assignment, worker/incarnation, run, generation and command IDs. |
| M5-NFR-06 | Document retention bounds for retirement tombstones, receipts and historical operations; no unsafe eviction within a live incarnation. |
| M5-NFR-07 | Provide deterministic fault seams, bounded test waits, reproducible configurations and rollback-safe migrations. |
| M5-NFR-08 | Measure real handover interruption and catch-up using explicit fixtures; report limitations without invented SLOs. |
| M5-NFR-09 | Retain pinned ETL dependency or justify/test upgrade; document exact upstream safety evidence and unsupported destinations/modes. |
| M5-NFR-10 | Document single-controller/trusted-deployment boundary, external operational prerequisites and honest behavior during indefinite uncertainty. |

## 16. Automated tests

Keep M1–M4 regressions. Use a fake runtime and controllable RPC transport for deterministic delayed-message and cancellation tests, real orchestration PostgreSQL for transactional claims, and actual pinned ETL/PostgreSQL/ClickHouse for supported handover evidence. The following scenarios are required unless their real-mode prerequisite is explicitly unsupported; for unsupported cases, assert safe refusal and record the reason.

### 16.1 Worker retirement and protocol tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| W01 | Retire correct Running assignment | Barrier installed, shutdown initiated exactly once. |
| W02 | Retire Starting assignment | Initialization cannot leave an orphan task or bypass barrier. |
| W03 | Retire absent assignment | Tombstone installed; delayed start rejected. |
| W04 | Duplicate retirement / lost response | Same correlated result; no duplicate cleanup. |
| W05 | Late start with lower, equal or higher intent generation | Retired assignment rejected in all cases. |
| W06 | Late start admitted just before barrier | All admitted work included in retirement and evidence. |
| W07 | Retirement cleanup error or nonresponsive task | No successful receipt; barrier stays active. |
| W08 | Local tasks joined but fake external write unresolved | No verified resource completion evidence. |
| W09 | Delayed retirement targets previous assignment | New assignment/run unaffected. |
| W10 | Wrong worker, incarnation, assignment or conflicting payload | Rejected without side effects. |
| W11 | Same worker receives valid distinct newer assignment | Old tombstone retained; M1 local uniqueness preserved. |
| W12 | Worker reconnects after controller partition during retirement | Same operation status/receipt exposed. |
| W13 | New process receives old-incarnation command | Rejected even without previous in-memory tombstones. |
| W14 | Tombstone history capacity reached | Safe refusal or documented controlled retirement; no unsafe eviction. |

### 16.2 Workflow/store and fault-injection tests

| ID | Scenario | Expected result |
| --- | --- | --- |
| C01 | Migration of populated M4 schema | Current identity, quotas and uncertain dispatches preserved. |
| C02 | Concurrent relocation requests to different workers | One active workflow; conflicting request rejected. |
| C03 | Replay same operation request | Same handover ID and reservation; no duplicate. |
| C04 | Target has no capacity or incompatible profiles | Origin unchanged; safe waiting/rejection. |
| C05 | Parallel target holds compete for last unit | Only fitting reservations commit. |
| C06 | Cancel before retirement dispatch | Target hold released exactly once; origin retained. |
| C07 | Cancel races dispatch commit | One serialized winner; no cancellation after may-have-sent. |
| C08 | Crash after target hold before retirement | Recover same workflow/hold and resume. |
| C09 | Crash after dispatch record, before delivery | Replay exact origin retirement; no early target start. |
| C10 | Retire accepted, response lost | Observe receipt or wait; never assume cleanup. |
| C11 | Incorrect/stale retirement evidence | Reject cutover; preserve accounting. |
| C12 | Process termination only, unknown external effects | Recovery refused until supported evidence. |
| C13 | Inactive slot only / missed heartbeat only | Recovery refused. |
| C14 | Source reservation and target hold conversion | Atomic cutover with exactly one source quota and correct worker counts. |
| C15 | Crash before cutover commit | No partial assignment switch or premature release. |
| C16 | Crash after cutover, before target dispatch | New assignment recovered; no rollback to origin. |
| C17 | Delayed old terminal event after cutover | Cannot overwrite current failure/reservation. |
| C18 | Target startup response lost | Same admission replay; no duplicate run. |
| C19 | Target failure after cutover | Durable block; retry explicit, origin remains retired. |
| C20 | Stop during retirement then new Running | Latest intent applied only to new assignment; old authority closed. |
| C21 | Stop just before/after target dispatch | Ordered stop barrier; no false completion. |
| C22 | Target incarnation changes before cutover | Hold retained/revalidated under explicit recovery; no unsafe dispatch. |
| C23 | Recovery authorization on old worker races workflow | No new origin authority for transferring/retired assignment. |
| C24 | Source/target budget or capabilities change | Revalidation or blocker; no silent reallocation. |
| C25 | Multiple drain operations compete for target | Respect M4 holds and one workflow per pipeline. |
| C26 | Store unavailable before retirement/cutover dispatch | No new remote action from stale/uncommitted evidence. |
| C27 | Long blocked workflow alongside feasible work | Independent reconciliation and stop operations remain responsive. |

### 16.3 End-to-end tests with real ETL

| ID | Scenario | Expected result |
| --- | --- | --- |
| E01 | Planned relocation after initial sync | Same ETL identity; origin verified safe; target streams and destination converges. |
| E02 | Source inserts, updates, deletes during handover gap | Missed changes replay/catch up with correct logical values. |
| E03 | Planned transfer while initial table sync/catch-up is active | Supported cleanup/resume works, including legitimate ETL retry; otherwise explicit safety block. No unsafe competing copy. |
| E04 | Relocate stopped pipeline | Binding changes safely without target execution; source quota retained. |
| E05 | Saturated target | Origin keeps replicating until compatible target reserved. |
| E06 | Controller restart mid-transfer | Same operation/assignment history; no overlapping execution. |
| E07 | Isolate origin's management path only | Origin continues real replication; no takeover; reconcile after healing. |
| E08 | Controller/store outage after retirement sent | Local result retained and later reconciled; no early target. |
| E09 | Controlled verified origin process crash | Assisted recovery with complete supported evidence resumes same ETL identity. |
| E10 | Uncontrolled crash/unresolved external operations | Safe refusal unless supported external-effect recovery contract established. |
| E11 | Target startup failure / cancellation race | Preserve authority and explicit failure block; no origin resurrection. |
| E12 | Move pipeline A → B → A | Distinct assignment IDs, no stale command effects, unchanged ETL identity. |
| E13 | Drain worker with multiple pipelines | Bounded handovers, unrelated work unaffected; shortage visible. |
| E14 | Missing or invalid required replication state | Block unsupported resume; no silent reset. Use isolated sacrificial fixture. |

Tests must inspect logical destination state, worker task/run histories, source diagnostics and durable assignment/reservation records. Do not merely assert that an endpoint returned 202 or that the old apply slot is inactive. Use deterministic seams to prove each fault happened at the intended phase. If the fault window was missed, mark the result inconclusive.

## 17. Manual verification guide

The following REST payloads and commands illustrate the proposed API. Adapt them to the actual implementation and provide an executable README. Use independent source PostgreSQL, ETL-state PostgreSQL, orchestration PostgreSQL and ClickHouse services on a trusted local network. Do not run crash tests against production or delete persistent volumes during recovery.

### 17.1 Preparation

Use M4's workers and source-profile fixtures. Choose two workers capable of the **same** source, destination and ETL-state profiles (e.g. worker A and B with east profile). Keep at least one free execution unit on B. Create a pipeline named `users`; bind/start it on A. Create an independent pipeline `orders` to show failure isolation. Ensure initial synchronization completed and establish ongoing CDC progress in ClickHouse. Record:

- Current assignment ID/generation, worker/incarnation and run ID.
- Immutable ETL identity, source cluster/publication and destination namespace.
- Source quota and worker allocation counts.
- Apply/table-sync slot state and upstream progress, where available.

```bash
docker compose up -d
export API=http://127.0.0.1:8080/v1
curl -fsS "$API/pipelines/users" | jq
curl -fsS "$API/workers" | jq
curl -fsS "$API/source-budgets" | jq
```

### 17.2 Planned relocation

Submit a request using the actual current assignment ID/generation:

```bash
curl -fsS -X POST "$API/pipelines/users/handover" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"planned","target_worker_id":"worker-b","expected_assignment_id":"assign-a1","expected_assignment_generation":1,"request_id":"move-users-001","reason":"manual relocation test"}' | jq
```

Set the returned handover ID in a shell variable and poll:

```bash
export HANDOVER_ID="replace-with-returned-id"
curl -fsS "$API/handovers/$HANDOVER_ID" | jq
```

Observe target hold, retirement, evidence, cutover and target readiness. In a test seam pause after verified retirement but before cutover. While A is stopped, execute additional source changes (use M1 fixture schema):

```sql
INSERT INTO users (name) VALUES ('handover-marker');
UPDATE users SET name = 'after-handover-update' WHERE id = 1;
DELETE FROM users WHERE id = 2;
```

Resume the handover. Query ClickHouse using the pinned ETL destination's supported logical current-state query. The inserted marker and updated values must appear, and the deleted key must be absent. Verify a new run on B with the same ETL identity; A must not restart or write conflicting effects. The independent orders pipeline should remain operational.

### 17.3 Capacity and safe cancellation

Fill B's execution units using other independent pipelines. Request relocation of a Running pipeline on A. It must wait without stopping A. Cancel before retirement dispatch and verify no capacity leak; then free a B unit and request a new operation. Use a controlled test seam to attempt cancellation after durable retirement dispatch; expect a conflict. The workflow continues or remains safely blocked, never re-enabling old authority.

### 17.4 Management partition

Configure the existing M3/M4 proxy on the controller-to-A RPC path only. Leave A's PostgreSQL, ETL state and ClickHouse connections intact. Disable the RPC proxy and observe A become stale/Unknown.

1. Insert a unique source row; verify A still replicates it.
2. Request relocation or observe a pre-existing operation before safe retirement. The target must not start.
3. Verify A's old binding and reservations remain; if a target hold exists, it is not execution authorization.
4. Restore the proxy, verify A's exact incarnation and inventory, and allow explicit retirement to finish.
5. Resume on B only after validated evidence and atomic cutover.

Also test a partition without a relocation request. Nothing should hand over merely because observation is lost.

### 17.5 Crash during handover and controller recovery

Use deterministic test seams to pause the controller after (a) hold commit, (b) retirement dispatch, (c) retirement receipt commit, and (d) cutover commit before target RPC. For each independent run, restart only the controller:

```bash
docker compose stop controller
docker compose start controller
curl -fsS "$API/handovers/$HANDOVER_ID" | jq
```

For the actual crash-after-commit boundary, use abrupt termination of the controller test process if graceful stop would drain the intended window. Keep worker and database services alive. Verify the same handover ID, old/new authority, holds, durable evidence and source quota recover. If a progress event was lost, polling discovers it. Never restart the entire Compose project as a substitute.

### 17.6 Verified worker crash recovery

First run a controlled real ETL test where the harness establishes supported external-effect quiescence or another validated safe crash-replay boundary. Document the concrete procedure for the pinned destination and state-store clients. Prevent issuance of further operations, verify the required evidence and kill the specific old test process before graceful worker shutdown completes:

```bash
docker compose kill -s SIGKILL worker-a
docker compose ps -a worker-a
```

Disable/account for automatic restart; verify the specific old incarnation cannot return. Confirm controller sees unknown/recovery-required and does not launch replacement based on absence. Submit an assisted recovery handover and record the exact evidence through the proposed evidence endpoint using the implementation's documented schema. A generic confirmation flag is not sufficient.

If the supported procedure establishes safety, let cutover move the pipeline to B with unchanged ETL identity, then verify source changes made during interruption catch up. If evidence is missing (e.g. a server-side asynchronous write outcome cannot be resolved), the operation must remain blocked. Repeat with an uncontrolled RPC partition and with unresolved external effects; verify no unsafe takeover. This is deliberately not fully automatic arbitrary-crash failover.

### 17.7 Stale-command and reverse-relocation test

After successful A → B transfer, replay an old Start and Retire command using a controlled test client/harness. The retired assignment must reject Start; old retirement must not touch B or any newer assignment.

Perform a later explicit B → A transfer. Verify A receives a different assignment ID and higher generation, with unchanged ETL identity. Replay old A1 commands once more; the new A assignment continues unaffected. Do not expose unrestricted test RPCs publicly.

### 17.8 Drain a worker

Create enough compatible spare capacity on other workers. Mark A for maintenance:

```bash
curl -fsS -X POST "$API/workers/worker-a/drain" \
  -H 'Content-Type: application/json' -d '{}' | jq
curl -fsS "$API/workers/worker-a" | jq
```

Confirm no new placements or execution admissions there, observe bounded per-pipeline transfers, and verify the blocked status if any target lacks capacity/compatibility. Only after all bindings and unresolved work are retired or transferred should full drain report complete. Restore normal placement using undrain; no historical assignment restarts.

### 17.9 Read-only PostgreSQL diagnostics

Run on source PostgreSQL before, during and after the handover:

```sql
SELECT slot_name, slot_type, active, active_pid,
       restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_type = 'logical'
ORDER BY slot_name;
```

Correlate actual apply and table-sync slot names using the pinned ETL revision. The expected stable apply identity remains unchanged for a previously established pipeline; unused table-sync slots may legitimately be removed by ETL. Slot diagnostics by themselves do not prove resource quiescence. Do not drop slots, terminate backends or advance LSNs as recovery shortcuts. Track WAL retention during interruption and stop the test before exhausting source storage.

## 18. Definition of done

- [ ] M1–M4 regression tests pass; M4 catalog migration preserves intent, identities, reservations and prior dispatch uncertainty.
- [ ] Pinned upstream safety analysis documents real ETL shutdown, source, destination, state-store and replay assumptions.
- [ ] Durable, idempotent handover state machine handles restart/replay at all important crash boundaries.
- [ ] Retirement installs irreversible assignment tombstone; delayed commands cannot reactivate retired authority or cancel a newer placement.
- [ ] Target capacity is held before planned shutdown, with correct worker accounting; source quota remains allocated exactly once.
- [ ] Atomic cutover is gated on correlated authority retirement and resource-safety evidence.
- [ ] Planned real ETL relocation demonstrates unchanged replication identity, durable resume and correct logical convergence, or precisely records an upstream blocker without claiming success.
- [ ] Initial sync/catch-up cases are tested under supported upstream semantics or explicitly blocked.
- [ ] Controlled verified crash recovery is demonstrated; inability to establish external-effect safety causes explicit refusal, not forced takeover.
- [ ] Asymmetric partition demonstrates healthy replication continues and replacement does not start.
- [ ] Target startup failure, uncertain cleanup, stale observations and intent races retain safe authority and reservations.
- [ ] Controller and orchestration-store outages preserve durable workflow and worker autonomy.
- [ ] Worker drain reuses handover workflows and reports real completion/blockers.
- [ ] PostgreSQL slot state and destination logical data are validated read-only; no reset or forced session termination.
- [ ] Manual commands, exact test setup, measured interruption/catch-up, expected results and limitations are in the README.
- [ ] Format, lint, workspace build and relevant tests pass (or specific upstream blockers are documented).

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Document exact separate integration/chaos test commands and how to reproduce the controlled crash boundaries.

## 19. Engineering questions to resolve yourself

1. What does the pinned ETL shutdown path actually guarantee about apply workers, table sync workers, destination writes and checkpoint updates?
2. Which server-side effects can survive cancellation, connection loss or process death in your chosen destination and state store?
3. What evidence makes graceful transfer safe? How does the proof differ for an abrupt crash?
4. Why does PostgreSQL slot exclusivity not fence all snapshot, checkpoint and destination effects?
5. Why are assignment generation, intent generation, process incarnation and run identity separate?
6. Why is a regular stop watermark insufficient to retire an assignment permanently?
7. What is the worker-local linearization point between a start command and retirement barrier?
8. How will you bound tombstone memory without re-enabling stale commands?
9. What should happen if a retirement reply is lost, the controller crashes, then the worker's process changes?
10. Which state transitions and reservation updates must occur in a single SQL transaction?
11. How will you prevent M4 ordinary reservation release and M5 cutover from double releasing an origin unit?
12. What happens when an operator requests Stop or Retry during retirement or after cutover?
13. Why reserve target capacity before retirement? What are the utilization and liveness costs of holding two worker units temporarily?
14. What should happen when the preselected target disappears after origin is safely retired?
15. How will you coordinate worker replacement authorization across multiple pipelines while one pipeline is being transferred?
16. How will you test post-handover replay correctness without mistaking a fresh full snapshot for resume?
17. What safety proof would be required to automate takeover under asymmetric partitions in a future version? Which components would have to enforce fencing?
18. What observations can demonstrate useful recovery performance without making unsupported RPO/RTO or exactly-once claims?

## 20. Roadmap and review

| Milestone | Focus | Exit condition |
| --- | --- | --- |
| M1 | Replication runtime | Reliable concurrent local ETL execution. |
| M2 | Persistent control plane | Durable desired intent and lifecycle reconciliation. |
| M3 | Distributed execution boundary | Correct ordered remote execution and independent workers. |
| M4 | Replication-aware placement | Initial placement and durable capacity/source accounting. |
| M5 | Safe recovery and handover | Verified break-before-make transfer, conservative assisted recovery and partition-safe behavior. |
| M6 | Controller availability | Multiple controller replicas only with explicit authority/transaction guarantees; never weaken M5 retirement evidence. |
| M7 | Operational validation | Replication telemetry, benchmarks and chaos testing with reproducible results. |

For review, provide the repository/archive, ETL commit and safety investigation, protocol/schema changes, decision log, state-machine tests, real failure demonstrations and known unsupported cases. Focus the review on the distinction between control-plane authority, worker task lifetime and actual external-resource effects. The most valuable result is a justified safety contract, not the largest collection of distributed primitives.

Recommended GitHub demo: show real CDC on A, reserve B, retire A, write changes during the gap and resume B with the same identity. Then partition management connectivity and demonstrate continued replication without unsafe takeover, followed by a verified recovery. Include interruption measurements and limitations in the README.

## 21. References

Use documentation and source corresponding to the project's pinned dependencies. These references establish upstream behavior; they do not provide or guarantee the proposed M5 workflow.

- [Supabase ETL repository](https://github.com/supabase/etl)
- [ETL architecture and delivery guarantees](https://supabase.github.io/etl/explanation/architecture/)
- [ETL extension points — destination and store contracts](https://supabase.github.io/etl/explanation/traits/)
- [Configure PostgreSQL for ETL](https://supabase.github.io/etl/guides/configure-postgres/)
- [PostgreSQL logical decoding concepts and replication slots](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [PostgreSQL replication slot diagnostics](https://www.postgresql.org/docs/current/view-pg-replication-slots.html)
- [PostgreSQL transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)
- [gRPC deadlines](https://grpc.io/docs/guides/deadlines/)

---

**Current scope: Milestone 5 only.** Establish and demonstrate safe transfer between workers. Keep replication independent of the control plane, preserve upstream replication identity and durable progress, and refuse takeover when the old assignment or its external effects cannot be safely retired.
