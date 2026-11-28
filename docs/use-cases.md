# Keelflow use cases

This document explains situations that are often grouped together as “enqueue,”
“job,” “event,” or “outbox.” Each use case includes a flow, when to use it, its
benefits, and its limitations. This is a reader guide to current behavior and
possible architectures; it does not establish new product contracts.

## Quick distinction: three different things

- A **job** is work Keelflow stores for a worker to claim and run as a handler.
- An **event** is information about something that happened, delivered to
  subscribers so they can react.
- An **outbox** stores an event or job intent in a transaction so another process
  can handle it after commit. “Out” can mean outside the current transaction; it
  does not necessarily mean another service.

In the current Keelflow implementation, `keelflow_jobs` and
`keelflow_outbox` are separate flows. The event dispatcher does not copy events
into jobs. **Accepted decision 0002 changes this:** every subscriber reaction
becomes a real job, created at publish time inside the publishing transaction.
Decisions 0002-0004 are accepted directions whose implementation is deferred
until concrete need; sections below mark which parts describe current behavior
and which describe the accepted target design.

## Use case 1: Enqueue a job in the business transaction

**When to use:** The application data and Keelflow participate in the same
PostgreSQL transaction.

<small><em>Real-world example: A customer places an order; the application saves the order and enqueues a confirmation-email job in the same transaction.</em></small>

```mermaid
flowchart TD
    A[Application opens transaction]
    B[Write order]
    C[Enqueue Keelflow job]
    D{Commit transaction?}
    E[Rollback: neither order nor job exists]
    F[PostgreSQL commits both]
    G[Keelflow worker claims job]
    H[Handler performs the work]

    A --> B --> C --> D
    D -->|No| E
    D -->|Yes| F --> G --> H
```

**Benefits**

- The business data and job intent commit or roll back together.
- No separate relay/outbox is needed just to connect the transaction to Keelflow.
- Workers cannot see the job before the transaction commits.

**Limitations**

- The application and Keelflow must use the same database transaction; there is
  no atomic commit across two databases.
- Jobs are still executed at least once. Distinguish database effects from
  external effects; see [Use case 2: External effects and the crash window](#use-case-2-external-effects-and-the-crash-window).
- This is the flow Keelflow currently supports: enqueue writes `keelflow_jobs`,
  pushes through the kernel, and writes the `job.enqueued` event in the same UoW
  (`src/keelflow/engine/enqueue.py:145-185`).

## Use case 2: External effects and the crash window

**When to use:** A handler both writes data through `ctx.uow` and calls an
external provider or API.

<small><em>Real-world example: A payment job updates an invoice in PostgreSQL and then charges a card through a payment gateway.</em></small>

These two kinds of effects behave differently when a job fails:

| Effect | What happens when the handler fails or crashes before commit | How to handle it |
|---|---|---|
| Database write through `ctx.uow` | The transaction rolls back. A retry starts without those uncommitted database changes. | Keep related database writes inside Keelflow's UoW. |
| External email, payment, or webhook call | The provider may already have performed the action. A database rollback cannot undo it, so a retry may call it again. | Use a stable provider-supported idempotency key, an appropriate transactional outbox, or manual reconciliation. |

```mermaid
flowchart TD
    A[Worker starts handler]
    B[Write DB through ctx.uow]
    C[Provider performs external action]
    D{Do handler and job commit?}
    E[UoW rolls back]
    F[Job retries]
    G[Call provider again: duplicate is possible]
    H[Commit data and job status]

    A --> B --> C --> D
    D -->|Crash or error after provider call| E --> F --> G
    D -->|Success| H
```

**Benefits**

- Business database writes and the job's completion status commit together in the
  dispatch UoW.
- Provider idempotency can make repeated calls with the same key safe, if the
  provider supports it and retains keys long enough.

**Limitations**

- There is no shared transaction between PostgreSQL and the provider. A crash
  window remains after the provider acts but before the job commits.
- Do not generate a new key for every retry (for example, `uuid4()` inside the
  handler); that cannot deduplicate repeated calls. Derive a stable key from the
  business intent and effect type, then pass it to the provider.
- `ctx.execution.idempotency_key` has not been verified as a Keelflow API. This
  example requires the application to create and pass its own key. Do not rely on
  that attribute unless it is implemented and documented.

## Use case 3: One business event, multiple independent reactions

**When to use:** One business change requires both internal data updates and
other effects, but each reaction may need to fail or retry independently.

<small><em>Real-world example: When an order ships, update a reporting projection, email the customer, and sync the status to the CRM.</em></small>

| Reaction | Effect type | Failure and retry considerations |
|---|---|---|
| Update a projection in the same database | Database write | Transactional/idempotent; a suitable business key can prevent duplicate results on retry. |
| Send email | External effect | Use provider idempotency/deduplication if available; otherwise account for possible duplicate delivery. |
| Sync the CRM | External effect | Retry independently, respecting provider limits and CRM idempotency support. |

**Design principle:** Separate effects with different failure and retry lifecycles
into independent units of work. An email failure should not make a projection
update or CRM sync appear to be the same indivisible operation.

**Accepted design (decision 0002, implementation pending):** this fan-out is a
framework mechanism. The mapping `event_type → [job types]` is declared
statically, and at publish time Keelflow inserts one job row per subscriber in
the same transaction as the event. Missing job creation is impossible by
construction; a subscriber failure retries independently and exhausts into the
DLQ instead of silently dying. See use case 5 for the target flow.

**Current implementation:** the EventBus still calls subscribers directly; a
subscriber failure marks the event `failed` and is not retried automatically.

## Use case 4: The application and Job Manager use separate databases

**When to use:** The application cannot enqueue directly into Keelflow in its
business transaction because Keelflow uses a separate database.

<small><em>Real-world example: A sales system commits an order to its internal database, then a relay forwards an invoice-creation request to Keelflow on a shared platform database.</em></small>

The application writes an **application outbox** in the same transaction as its
business data. A relay reads committed outbox entries and enqueues jobs in
Keelflow. **Accepted decision 0003 makes this a framework capability**: Keelflow
will define the outbox contract (schema, acknowledgement, dedup derivation) and
provide the relay implementation. Implementation is pending; today no built-in
relay exists.

At scale this topology is the standard answer: step 1 stays light and local to
the application's own database; step 2 is an intermediary service (polling,
cron, or heartbeat-driven) that collects intents into `keelflow_jobs`. Fan-out
(decision 0002) happens inside the relay's transaction on the Keelflow
database — all fan-out job rows for one intent commit all-or-nothing with each
other. Atomicity is displaced across the database boundary, not lost.

```mermaid
flowchart TD
    A[Transaction in application DB]
    B[Write business data]
    C[Write job intent to application outbox]
    D{Commit?}
    E[Rollback: neither data nor intent exists]
    F[Application DB commits]
    G[Relay reads intent]
    H[Relay enqueues in Keelflow DB]
    I[Keelflow worker claims and runs job]
    J[Relay records intent as sent]

    A --> B --> C --> D
    D -->|No| E
    D -->|Yes| F --> G --> H --> I
    H --> J
```

**Benefits**

- Business data and job intent commit together in the application database even
  though the Job Manager has its own database.
- No distributed transaction across the two databases is needed.
- The write path of the application never depends on the health of the job
  system: a relay outage degrades to backlog, never to loss. The primary health
  signal is **outbox lag** (unacked count, or age of the oldest unacked intent).
- The application database technology does not matter as long as it can commit
  the intent atomically with business data (including non-PostgreSQL stores
  such as MongoDB, using their own transaction support); change streams/CDC
  can later replace polling for the relay.
- Keelflow's `deduplication_key()` helps when a relay retries the same intent:
  a duplicate enqueue for the same `(type, unique_key)` returns the existing
  job while it is non-terminal (`src/keelflow/engine/enqueue.py:80-85`).
  Decision 0003 extends this to durable idempotency on `(intent_id, job_type)`
  with a retention policy, closing the terminal-job crash window.

**Limitations and operational responsibilities**

- The relay must be run and monitored; forwarding adds latency.
- In the current implementation, deduplication applies only while a job with
  the same `(type, unique_key)` is non-terminal. If the job becomes terminal
  before the relay records the intent as sent, retrying the enqueue may create
  another job. Durable idempotency (decision 0003) is the accepted fix but is
  not yet implemented.
- Keep the outbox table narrow and prune rows after acknowledgement — a
  growing outbox makes polling scans increasingly expensive.
- CDC/WAL or push-hybrid transports are valid later optimizations for latency
  and throughput; polling is the correct baseline and does not need them for
  correctness.
- The application must implement the write side of the outbox contract inside
  its own transactions; failure, backlog, and poison-record handling on the
  relay side are framework responsibilities once the relay ships.

## Use case 5: Job-first integration with a protection key

**When to use:** The application cannot share a transaction with Keelflow and
chooses the inverse ordering: create the workflow/job in Keelflow first, then
commit the application record carrying the linkage key. Missing jobs are
impossible by construction; the residual risk is orphan jobs, which the
protection key neutralizes.

<small><em>Real-world example: A SaaS on MongoDB creates a shell workflow in Keelflow, then commits the merchant record with the protection key; reconciliation activates or stalls the run later.</em></small>

```mermaid
flowchart TD
    A[T1: create shell run in Keelflow - dormant, holds key K]
    B[T2: application transaction commits business record + K]
    C[T3: application calls activate - fast path]
    D[Reconciliation sweep revalidates dormant runs]
    E{K exists in application?}
    F[Activate run - jobs dispatch]
    G[Still dormant: next sweep]
    H[Terminal stalled - visible, no action needed]

    A --> B --> C --> F
    A --> D --> E
    E -->|Yes| F
    E -->|No, within grace window| G --> D
    E -->|No, past deadline| H
```

**Implementation status:** core mechanism implemented (shell runs,
idempotent activate, dispatch-time validation with grace window,
`stalled` terminal state with propagation, reconciliation sweep,
monitoring overview). See `tests/test_protection_key.py` and
`examples/protection_key_crossdb.py`. What remains deferred: the
framework-owned relay contract integration (decision 0003) and
durable idempotency retention.

Key semantics:

- The protection key K is attached at the instance level (workflow run) and
  inherited by all step jobs; it is the proof linkage between the two systems.
- Validation is three-way: **valid** (K exists), **negative** (hook succeeds,
  K absent), **error** (hook unreachable). Errors never count as negatives and
  never settle anything terminal - they pause the grace clock and surface as
  infrastructure telemetry.
- The dispatch path validates before executing a protected job: valid proceeds,
  negative inside the grace window re-schedules, negative past deadline settles
  the job as terminal `stalled` - distinct from `failed` because the job did
  not error; it is invalid. Stall propagates one-way: job, step_run, run;
  downstream steps never run. Revival is manual, never automatic.
- Activation is idempotent, so the application's fast-path activate call and
  the sweep cannot conflict. The activate API is an optimization; the sweep is
  the correctness backstop.

**Tradeoffs vs the relay path (use case 4)**

- The application write path depends on Keelflow availability when creating
  the shell - unlike the outbox path, whose step 1 is fully local.
- No outbox table or relay to operate on the application side; the cost moves
  into hook implementation plus dormant/stalled monitoring.
- Residual false-positive risk exists (application commit delayed past the
  deadline) - bounded by the grace window configuration and recoverable through
  manual revive.

Direct-path integrations (same database) never need any of this — the
run and the business record commit atomically in one transaction.

## Use case 6: Deliver internal events through Keelflow EventBus

**When to use:** Code needs to notify one or more subscribers about an event
that should be handled after the transaction commits, and each reaction must be
reliable — retryable, observable, never silently lost.

<small><em>Real-world example: After an order changes to “paid,” subscribers update the reporting projection, email the customer, and sync the CRM — each as its own retryable job.</em></small>

### Target flow (decision 0002, implementation pending)

```mermaid
flowchart TD
    A[Application or engine in transaction]
    B[EventBus.publish]
    C[keelflow_outbox: one event row]
    D[keelflow_jobs: one row per declared subscriber]
    E{Commit?}
    F[Rollback: no event, no jobs]
    G[Workers claim each job independently]
    H[Retry / DLQ per subscriber]

    A --> B --> C --> D --> E
    E -->|No| F
    E -->|Yes| G --> H
```

**Benefits (target)**

- Event and all reaction jobs commit or roll back atomically with the publishing
  transaction; missing job creation is impossible by construction.
- Each subscriber is a real job: independent retry policy, timeout, DLQ — a
  failing subscriber neither blocks nor kills the others, and its failure is
  visible in standard job monitoring instead of disappearing.
- The declared static mapping makes the expected fan-out set deterministic, so
  “expected vs actual” is auditable: one event row plus its linked job rows.
- Framework-derived dedup keys `(event_id, job_type)` make re-publish and
  reconcile-heal safe without application effort.

**Limitations (target)**

- Publish UoW grows by one insert per subscriber.
- Subscriber mapping is static; runtime-dynamic subscription is not supported.
- Transactional fan-out requires the event/job store to share the publishing
  transaction — same-database PostgreSQL for the direct path; cross-database
  applications use the relay pattern of use case 4.

### Current implementation (pre-redesign)

The dispatcher calls subscriber callbacks directly: no per-subscriber retry,
timeout, or job lifecycle. A subscriber exception marks the event `failed` and
increments `attempts`; the poller only claims `pending` rows, so failed events
are not retried automatically and no replay API exists. Subscribers must be
registered in the process running the dispatcher. This is the behavior being
replaced by decision 0002.

**Relationship to the State Machine:** State Machine transitions and workflow
triggers do not depend on subscribers. They run directly in their corresponding
transaction. The event outbox may carry events related to jobs or workflows for
application subscribers, but it is not the State Machine's execution mechanism.

## Use case 7: Publish events to an external broker

**When to use:** The application needs to notify another system through Kafka,
SQS, or another broker. This is different from enqueuing a job for a Keelflow
worker.

<small><em>Real-world example: After a payment is confirmed, the application publishes `payment.completed` so inventory and reporting systems can update their data.</em></small>

```mermaid
flowchart TD
    A[Application transaction]
    B[Update business data]
    C[Write event to application outbox]
    D{Commit?}
    E[Rollback: neither data nor event exists]
    F[Relay or CDC reads outbox]
    G[Publish event to broker]
    H[Consumer receives event]
    I[Consumer deduplicates or handles idempotently]

    A --> B --> C --> D
    D -->|No| E
    D -->|Yes| F --> G --> H --> I
```

**Benefits**

- No distributed transaction between the application database and broker is
  needed.
- Other systems can receive events without direct calls from the application.

**Limitations**

- A relay or CDC must be operated; CDC is not needed for internal jobs in the
  same PostgreSQL database.
- Delivery is generally at least once; consumers must tolerate duplicates.
- A polling relay should not use only `WHERE id > last_seen_id` as its checkpoint:
  sequence IDs are allocated before commit, so a transaction with a lower ID may
  commit late and be missed after the checkpoint advances. Use a claim/ack
  mechanism with overlap and deduplication, or CDC/WAL. A `created_at` grace
  period is only a heuristic, not a guarantee unless transaction duration is
  bounded.
- The current `keelflow_outbox` is not an application-to-broker relay. Under
  decision 0002 it remains the atomic event record that fan-out jobs reference —
  an internal audit/reconcile surface, not a broker integration seam.

## Choosing a flow

| Need | Use case | Keelflow status |
|---|---|---|
| Run background work in the same transaction as application data | Use case 1 | Supported directly |
| Call an external provider from a handler | Use case 2: external effect and idempotency | The application owns keys/reconciliation; no atomic transaction spans the provider |
| Split one business event into independent reactions | Use case 3: independent reactions | Design guidance; Keelflow does not currently fan out subscribers into separate jobs |
| Job Manager uses a separate database | Use case 4: application outbox + relay | Direction accepted (decision 0003): framework-owned relay + outbox contract + durable idempotency; not yet implemented |
| Cross-database integration without an outbox | Use case 5: job-first + protection key | Implemented (decision 0004): shell runs, validation hook, stalled state, sweep |
| React to an event after it commits, without silent loss | Use case 6: `keelflow_outbox` + fan-out jobs | Target design accepted (decision 0002); currently callbacks with no automatic retry |
| Publish events to another system through a broker | Use case 7: application outbox + relay/CDC | Application-owned integration; not the purpose of the current EventBus |

If you only need internal jobs and Keelflow shares the application's database,
start with Use case 1 — it is the only integration path implemented today.
Add an application-side relay/outbox or a protection-key integration only when
a separate database or broker boundary actually requires one. The
protection-key path is implemented today; the relay contract (decision
0003) and event fan-out (decision 0002) remain deliberately deferred.
