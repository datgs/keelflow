# keelflow — User Guide

How to build an application on keelflow: jobs, DAG workflows, human
tasks, state machines, workflow triggers, bulk imports, outbox events,
scheduling, and ops tooling. Everything below reflects the real API —
the `examples/invoice_flow` demo is a complete working app using all of it.

Requirements: Python ≥3.11, Postgres ≥14.

```bash
pip install keelflow
```

---

## 1. Mental model

```
┌────────────────────────── your application ──────────────────────────┐
│ handlers (business logic)   domain tables   FastAPI/UI                │
└──────────────┬───────────────────────────────────────────────────────┘
               │  same DB transaction
┌──────────────▼──────────── keelflow engine ──────────────────────────┐
│ keelflow_jobs · keelflow_workflow_runs · keelflow_step_runs          │
│ keelflow_chunks · keelflow_row_status · keelflow_outbox              │
│ keelflow_entity_state · keelflow_audit · keelflow_dlq                │
└──────────────┬───────────────────────────────────────────────────────┘
               │  claim / retry / schedule
┌──────────────▼──────────── NativeKernel (default) ───────────────────┐
│ Native claims keelflow_jobs; Chancy is an explicit opt-in adapter     │
└──────────────────────────────────────────────────────────────────────┘
```

Two invariants to remember:

1. **Transactional intent** — enqueue a job, publish an event, or record
   a state transition inside *your* transaction. Commit → the job is
   guaranteed to exist. Rollback → nothing leaks.
2. **Handlers must be idempotent** — the kernel may redeliver a job after
   a worker crash. Write domain effects with upserts/natural keys.

---

## 2. Setup

### 2.1 Database

```bash
docker run -d --name kf-pg -e POSTGRES_PASSWORD=postgres \
  -p 5544:5432 postgres:16-alpine
docker exec kf-pg createdb -U postgres keelflow
export KEELFLOW_DSN=postgresql://postgres:postgres@localhost:5544/keelflow
```

Apply the engine schema once (idempotent):

```python
import psycopg
from keelflow.postgres.schema import apply_async

async with await psycopg.AsyncConnection.connect(DSN) as conn:
    await apply_async(conn)          # creates keelflow_* tables
```

Or via alembic (`alembic upgrade head`) in real apps.

### 2.2 The two processes

keelflow separates **app-side calls** (in your transaction) from
**worker-side execution**:

| Process | Runs | Env needs |
|---|---|---|
| Your app (API, web, CLI) | `JobService.enqueue`, `sm.transition`, `human.complete` | `KEELFLOW_DSN` |
| Worker | `run_worker(registry)` — claims jobs, dispatches handlers | `KEELFLOW_DSN` |

```python
# worker process — blocks until SIGINT/SIGTERM
from keelflow.engine.worker import run_worker
run_worker(registry=build_registry())
```

`run_worker` uses NativeKernel by default and claims jobs from the
`keelflow_jobs` table. Chancy is opt-in and does not guarantee claim
fencing or bounded engine attempt accounting before dispatch starts.

### 2.3 App-side services

```python
from keelflow.engine.enqueue import JobService
from keelflow.engine.workflow import WorkflowService
from keelflow.engine.statemachine import EngineStateMachineService
from keelflow.engine.human import HumanTaskService
from keelflow.engine.audit import PostgresAuditService
from keelflow.engine.native_kernel import NativeKernel
from keelflow.postgres.storage import PostgresStorage

kernel = NativeKernel(DSN)
await kernel.migrate()
await kernel.declare_queue("default", upsert=True)

storage = PostgresStorage(DSN)
audit  = PostgresAuditService(storage)
jobs   = JobService(registry, kernel, storage)
wf     = WorkflowService(registry, jobs)
sm     = EngineStateMachineService(registry, kernel, audit=audit)
human  = HumanTaskService(registry, kernel, sm=sm)
```

This example stays on Native so the enqueue and worker paths share the
same backend. The integration proof for Native enqueue-to-claim is
`tests/test_native_kernel.py::test_native_claims_and_completes`. To opt
into Chancy, construct a `chancy.Chancy` client, wrap it with
`ChancyKernel`, declare its queue, and run the worker with
`--kernel chancy` or pass that same adapter to `run_worker`. Chancy's
pre-dispatch fencing and bounded-attempt gaps are accepted limitations, not a
claim that its reliability matches Native.

When choosing Chancy, the kernel prefix **must not** be `keelflow_` (engine
prefix) — kernel tables would collide with `keelflow_jobs`.

---

## 3. Defining job types

```python
from pydantic import BaseModel
from keelflow.sdk import JobHandler, JobResult, JobTypeSpec, RetryPolicy

class SendEmail(BaseModel):
    to: str
    subject: str

class SendEmailH(JobHandler):
    async def run(self, ctx, payload: SendEmail) -> JobResult:
        # domain work — optionally in the dispatch transaction (§4)
        return JobResult(status="done", outputs={"sent": True})

registry.register_job_type(JobTypeSpec(
    type="mail.send@v1",              # "domain.action@vN" — versioned
    input_schema=SendEmail,
    handler=SendEmailH,
    retry=RetryPolicy(max_attempts=5),
    concurrency=ConcurrencySpec(key="payload.to"),  # serialize per recipient
))
```

`JobResult(status="failed")` is a **declared failure** — the job ends
immediately, no retry burn. Raising an exception (or hitting
`timeout_seconds`) is a **technical failure** — the engine schedules a
redelivery after `RetryPolicy.backoff`/`base_seconds` (+`jitter`) until
`max_attempts`, then the job (and any workflow step it belongs to)
fails permanently and is copied to `keelflow_dlq`.

For a long-running handler that should remain active while it makes progress,
opt into application-reported progress. For example, report every 10 completed
items in a 1,000-item job:

```python
class ImportItemsH(JobHandler):
    async def run(self, ctx, payload):
        items = await load_items(ctx, payload)
        for completed, item in enumerate(items, start=1):
            await process_item(ctx, item)
            if completed % 10 == 0 or completed == len(items):
                await ctx.execution.report_progress(completed, len(items))
        return JobResult(status="done")

registry.register_job_type(JobTypeSpec(
    type="items.import@v1",
    input_schema=ImportItems,
    handler=ImportItemsH,
    progress_report_timeout_seconds=120,
    retry=RetryPolicy(max_attempts=3),
))
```

Choose the report cadence and the silence window together: here, the
120-second window must exceed the longest expected interval between
reports. Setting `progress_report_timeout_seconds` implies reporting
is enabled — no `progress_enabled=True` needed; set `progress_enabled`
alone when you want the progress snapshot with no stall detection. A
report-silence timeout cancels the local handler attempt, rolls back
its current UoW, and uses the normal retry
policy. It cannot guarantee that an already-issued external request stopped, so
retries need stable idempotency keys, outbox/receiver deduplication, or a
reconciliation strategy. Report after a committed or otherwise verifiable unit
when possible; reported progress itself does not prove business work committed.

`report_progress` takes integer `current` and `total` with
`0 <= current <= total`, an optional message (up to 256 characters), and
optional JSON object metadata (up to 8 KiB). Progress is persisted outside the
handler UoW and is fenced to the owning claim — a report from a claim
that lost ownership (a retry, reschedule, or ops reset replaced it) is
rejected with `ExecutionLostError` and that stale dispatch is abandoned
rather than retried. The in-process watchdog owns the deadline, so a
still-owning claim may report even when its claim-time signal is older
than the window (e.g. after waiting on a `concurrency_key` lock). The
visible `progress_at` is the claim time until the first report lands,
then the last report time — the stale-silence signal `list_stale_progress`
and the watchdog both measure against. It is application progress, not
an automatic worker/process-liveness heartbeat. SQLite does not
currently support persisted progress or the report-silence timeout.

```python
retry=RetryPolicy(max_attempts=5, backoff="exponential",
                  base_seconds=30, jitter=True),
timeout_seconds=60,    # absolute cap: kill the handler coroutine after 60s
result_warning_bytes=32768,   # soft: warn + record size, never fails
result_max_bytes=None,        # hard cap, opt-in; exceeded -> job fails
```

Handlers should return **references, not blobs** — outputs land in
`keelflow_jobs.result` and `keelflow_step_runs.outputs`, and every
`advance_run` loads step outputs into the interpolation scope. Both
tiers are measured at finish: the soft threshold logs a warning and
records `result_bytes`/`outputs_bytes`; find hot job types with
`monitoring.results_oversized(conn, threshold=32768)` (type, oversized
count, worst bytes).

Ops replay: `MonitoringService(jobs, registry=reg)` exposes
`dlq_list`/`dlq_replay`. A dead DAG-step job replays **into its run**
(`resume_step` — the run advances when the re-enqueued step finishes);
a non-step job re-enqueues standalone.

`ctx` (`JobContext`): `actor`, `tenant_id`, `correlation_id`,
`permissions`, `request_id`, `extra` (read-only in handlers — downstream
data goes through `outputs`). `ctx.require("perm")` raises
`PermissionError` for service-layer checks.

---

## 4. The handler unit of work (`ctx.uow`)

While your handler runs, `ctx.uow` is a `UnitOfWork` — **one transaction
that also finishes the job and advances the workflow**. On the Postgres
adapter, `ctx.uow` exposes `execute`/`cursor`/`executemany` at the
adapter edge (`uow.native` is the psycopg connection); a domain
repository may use them for app-owned SQL. Engine and SDK code use the
semantic `Storage` port instead, so the contract stays backend-neutral.

```python
async def run(self, ctx, payload):
    await ctx.uow.execute(
        "INSERT INTO orders (id, status) VALUES (%s, 'placed')"
        " ON CONFLICT (id) DO NOTHING",
        (payload.order_id,),
    )
    return JobResult(status="done")
```

If the handler raises, the unit rolls back — no partial domain writes,
no job marked done. This is how you get "job effect commits with domain
effect" without extra plumbing. `ctx.uow` is never serialized into the
job context; it is valid only inside `handler.run`.

---

## 5. Enqueueing

```python
session = await storage.connect()
async with session.begin() as uow:
    await uow.execute("UPDATE orders SET status='shipped' WHERE id=%s",
                      (order_id,))
    ref = await jobs.builder("mail.send@v1") \
        .payload({"to": user, "subject": "Shipped"}) \
        .context(ctx) \
        .concurrency_key(user) \
        .enqueue(uow)
    # commit → job + domain write visible together
```

`session.begin()` requires an idle session — it raises when a
transaction is already open rather than silently discarding it.

`.payload` takes a dict or `BaseModel` (validated at enqueue AND at
dispatch). `.run_at(ts)` delays. `.concurrency_key` serializes execution
per key via a Postgres advisory lock — same-key jobs never run in
parallel.

`.deduplication_key(k)` — **idempotent enqueue**: one non-terminal job per
`(type, unique_key)`. A duplicate (UI double-click, retry, replay)
returns the *existing* job's `JobRef` — no second kernel job or outbox
row, so intent stays exactly-once. The key frees once the job is
terminal; unrelated to `concurrency_key`.

## 6. DAG workflows

```python
registry.register_workflow(WorkflowDefinition(
    name="post.wf@v1",
    steps=(
        StepSpec(id="ledger", type="inv.post_ledger@v1",
                 input={"invoice_no": "${{ inputs.entity_id }}"}),
        StepSpec(id="record", type="inv.record_posting@v1",
                 needs=("ledger",)),
        StepSpec(id="gl_check", type="human.gl_check@v1",
                 input={"entity_id": "${{ inputs.entity_id }}"},
                 needs=("record",)),
    ),
))
```

- `needs` — dependencies; ready steps run in parallel.
- `input` — `${{ inputs.x }}` reads run inputs; `${{ steps.Y.outputs.z }}`
  reads a completed step's outputs.
- `if_expr` — optional guard: `if: "${{ steps.check.outputs.risk }} == 'low'"`.

```python
ref = await wf.start("post.wf@v1",
                     {"entity_type": "invoice", "entity_id": "INV-1"},
                     ctx, cur)
await wf.get_run(conn, ref.id)          # status + step details
await wf.resume_run(conn, ref.id, ctx)  # reopen a failed/rejected run
await wf.resume_step(conn, ref.id, "ledger", ctx)  # re-enqueue one step
```

`resume_run` is the recovery primitive: it resets the failed (or
business-rejected) step to `queued`, keeps successful siblings `done`,
and re-executes — same run id, no duplicate success effects.

### Definition drift — what happens and how to recover

Every run stores a snapshot of its definition document plus a canonical
hash at start. On every advance the live registry definition is
re-hashed; **any edit to the authored document** — guard text, input
wiring, `needs` edges, step set, step type — terminalizes the run
`failed` with a durable `failure_reason` instead of silently executing
hybrid old/new logic. Deleting the definition from the registry
terminalizes in-flight runs the same way. Handler code and retry
config are runtime bindings and do NOT trigger this.

Recovery is **revert-then-resume**:

1. Restore/re-register the original definition (this is why version
   discipline matters — keep old definitions registered under their
   original names).
2. `await wf.resume_run(conn, run_id, ctx)` — the advance re-checks
   the hash, sees the match, and continues. Completed steps are never
   re-enqueued. `failure_reason` is cleared on reopen.

`wf.get_run` / `monitoring.get_run` tell you which structure a run is
rendered from: `structure_source` is `"as-run"` (the snapshot — the
truth for that run), `"current-fallback"` (legacy pre-snapshot run —
not necessarily what it started with), or `"unavailable"` (definition
gone and no snapshot).

### Human steps in a DAG

A step whose type starts with `human.` parks the run (`waiting`) until a
person completes the task — no kernel claim involved:

```python
JobTypeSpec(type="human.gl_check@v1", input_schema=ReviewPayload,
            handler=_NoopH, is_human=True,
            human_task=HumanTaskOptions(assignee_role="gl"))
```

`human.complete` writes `result` into the step outputs →
`{"decision": "reject"}` makes the run's terminal outcome `rejected`
(business rejection, see §8); anything else counts as success.

### External-wait steps in a DAG

A step whose type is registered with `is_external_wait=True` (`wait.*` namespace)
parks the run `waiting` the same way — but it is resolved by your
application, not by a person and not by a worker. There is no kernel
job: a wait step consumes zero worker capacity for as long as it waits.

```python
JobTypeSpec(type="wait.bank_verify@v1", input_schema=Sup,
            is_external_wait=True)                      # no handler
StepSpec("bank", "wait.bank_verify@v1", input=i, needs=("validate",))
```

The boundary: the external system calls **your** application — your
route verifies it, correlates the provider reference to the wait
`job_id` (your table, your rules), translates the payload, and calls
`signal` inside a transaction you own. Domain writes (e.g. a check
result row) and the resolution commit together:

```python
await conn.execute("INSERT INTO check_results …", (…))
await jobs.signal(conn, wait_job_id,
                  {"verified": True}, svc_ctx)   # job.signal perm
await conn.commit()                              # all-or-nothing
```

- `signal` → job/step `done`, run advances. `signal_failure` → step
  `failed` → run `failed` (`on_failed` path). A domain "declined" is
  data in `result`, driven by `if:` guards — the engine never
  interprets it.
- First signal wins (row locked `FOR UPDATE`); duplicate or late
  callbacks on a terminal wait raise — safe for at-least-once
  webhooks.
- No engine buffer: a signal for a wait that doesn't exist yet fails
  fast. Call the provider *after* the wait commits (the `wait.opened`
  outbox event marks that point) — providers retry, or your adapter
  does.
- `jobs.cancel` on an open wait terminalizes the step `cancelled` —
  which cancels the run. Long waits never burn a worker.
- Direct `builder().enqueue()` of a `wait.*` type is rejected; waits
  only exist as DAG steps in v1.

---

## 7. Entity state machines

```python
registry.register_state_machine(StateMachineDefinition(
    name="invoice@v1", entity="invoice",
    states=("draft", "in_review", "posting", "posted", "needs_fix"),
    initial="draft",
    transitions=(
        TransitionSpec("draft", "in_review", "submit",
                       guard={"permission": "inv.submit",
                              "assignee_role": "finance",
                              "sm_actions": {"approve": "approve",
                                             "reject": "reject"}},
                       creates_job="human.review@v1"),
        TransitionSpec("in_review", "posting", "approve",
                       guard={"permission": "inv.approve"},
                       triggers_workflow=WorkflowTriggerSpec(
                           workflow="post.wf@v1",
                           on_succeeded="posted",
                           on_rejected="posting_rejected",
                           on_failed="posting_failed",
                           failure_job="human.posting_fix@v1")),
        TransitionSpec("in_review", "needs_fix", "reject"),
        TransitionSpec("posting", "posted", "posted"),
        ...
    ),
))
```

```python
async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
    await sm.transition(EntityRef("invoice", "INV-1"), "submit", ctx, cur)
    # entity row created-or-locked FOR UPDATE; guard checked; audit written;
    # creates_job + triggers_workflow side effects land in the same TX

state   = await sm.current(EntityRef("invoice", "INV-1"), conn)
actions = await sm.allowed_actions(EntityRef("invoice", "INV-1"),
                                   actor, conn,
                                   permissions=ctx.permissions)
```

Guard keys in `TransitionSpec.guard`:
- `permission` — `ctx.permissions` must contain it (`"*"` wildcard ok).
  The string must also be declared via
  `Registry.register_permission("inv.submit")` **before** the state
  machine is registered — an unknown permission raises `ValueError`
  at load time rather than failing as a 403 at runtime.
  (`InMemoryRegistry` pre-registers the engine's own `job.cancel` and
  `job.signal`.)
- `assignee_role` — the `creates_job` task goes to `role:<name>`.
- `sm_actions` — maps task decisions to SM actions (see §8).

Concurrent first transitions serialize on the entity row lock — two
simultaneous `submit`s can't both pass.

---

## 8. Human tasks

```python
# Resolve this list from your authenticated actor-to-role mapping.
roles = ["finance"]
tasks = await human.my_tasks(conn, actor, roles=roles)
await human.claim(conn, task_id, actor, roles=roles)  # assignment + first-claim-wins
await human.complete(conn, task_id, actor,
                     {"decision": "approve", "note": "ok"}, roles=roles)
await human.complete_and_transition(
    conn, task_id, actor, "approve", ctx, note="ok", roles=roles)  # SM tasks
```

**Strict completion contract.** Only a task **claimed by the completing
user** may be completed. Completing an unclaimed (`waiting`) task raises
`ValueError` even when the actor is the correct assignee — `claimed_by`
is the audit record of who did the work, and first-claim-wins is the
contention gate. In a UI, one-click completion SHOULD claim and complete
in the *same* caller transaction (the client completion pattern, spec
05): separate commits buy nothing — same row lock, no parallelism — and
leave a committed intermediate `claimed` state if the process dies
mid-action. Separate commits remain valid for multi-interaction flows
(claim-at-open, complete-at-submit). A claim never survives its
transaction: rolling back after claim releases the task.

Human tasks insert as `waiting` (they need an outside event — a person);
machine jobs insert as `queued` (self-progressing). Cancelling a
`waiting` task terminalizes it immediately — there is no owner to honor
a flag; a `claimed` task is only flagged (`cancel_requested`), and
completion wins unconditionally once claimed. Release, escalation, and
admin release/reassign are loss-of-ownership boundaries that check the
flag: a flagged task terminalizes `cancelled` instead of returning to
the pool. `release_as_admin`/`reassign` are the operator primitives for
moving a claimed task off someone (perm `human.release`, granted
`:all`-scoped — named scopes are invalid for single-object mutating
actions; mint bare/`job.*` host grants).

Two task kinds:

1. **SM-created** (`creates_job`): payload carries `sm_actions` → use
   `complete_and_transition`. The task completes *and* the mapped SM
   transition applies in one transaction — a rejected decision can't
   leave the task done while the entity stays put.
2. **Workflow-step** (`human.*` in a DAG): use `complete` — unblocks the
   run inside the same TX.

`escalate_overdue(conn, older_than_days=N, to_role="lead")` reassigns
stale open tasks.

---

## 9. Workflow triggers (SM → run → SM)

`WorkflowTriggerSpec` closes the loop between a state machine and a
workflow run:

- The transition that spawns the run records the entity + trigger
  config + initiating ctx on the run row.
- When the run terminalizes, the engine applies the configured SM action
  **in the run's own terminal transaction** — atomically, exactly once
  (`callback_state` guards replay).
- `on_rejected` fires when a human step ends with `decision="reject"`
  (business rejection — no retry burn, run status `done`, outcome
  `rejected`).
- `on_failed` fires on technical failure (retry exhaustion or declared
  fail — run status `failed`, outcome `failed`) and optionally spawns
  `failure_job`, a human fix-up task.
- `resume_run` from `posting_failed`/`posting_rejected` applies the
  matching exit transition (`retry_post`/`repost`) and re-executes the
  run in place.

This is how "approve invoice → post to ledger → GL signs off → posted"
becomes a single atomic story instead of polling + compensating code.

---

## 10. Bulk imports

```python
class ImportRows(BulkJobHandler):
    async def process_row(self, ctx, row, tx):
        await tx.execute(
            "INSERT INTO products (sku, name) VALUES (%s,%s)"
            " ON CONFLICT (sku) DO NOTHING",
            (row["data"]["sku"], row["data"]["name"]))
        return {"sku": row["data"]["sku"]}

bulk.register(registry)  # internal bulk.chunk@v1 type
registry.register_job_type(JobTypeSpec(
    type="import.products@v1", input_schema=BulkJobPayload,
    handler=ImportRows))
```

Stage rows and enqueue in **one** transaction:

```python
async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
    ref = await jobs.builder("import.products@v1") \
        .payload({"chunk_size": 1000, "atomic": "chunk"}) \
        .context(ctx).enqueue(cur)
    for i, row in enumerate(csv_rows):
        await cur.execute(
            "INSERT INTO keelflow_row_status (job_id, row_key, status, data)"
            " VALUES (%s, %s, 'queued', %s)",
            (ref.id, f"row-{i}", json.dumps(row)))
```

- `atomic="chunk"` — a chunk's rows commit together; one bad row fails the
  chunk. `atomic="row"` — per-row commits, bad rows land in the error
  queue without blocking siblings.
- The parent job partitions queued rows into chunks → `bulk.chunk@v1`
  children → fan-in marks the parent done when all chunks settle.
- Kill-resume re-executes only still-`queued` rows.
- Failed rows: `monitoring.rows_list_failed(conn, job_id)`.

### Row retention — `row_disposition`

Staging rows are per-row copies of the input. After fan-in the parent
result already holds the totals, so `done` rows are disposed per job:

```python
await jobs.builder("imp.rows@v1").payload({
    "chunk_size": 1000,
    "atomic": "row",
    # "archive" (default) | "keep" | "delete"
    "row_disposition": "archive",
}).enqueue(cur)
```

- `archive` (default) — done rows move to `keelflow_row_archive` in the
  same TX as the fan-in. The archive has no FK to live jobs, so rows
  stay inspectable after job cleanup. Failed rows always stay live.
- `keep` — done rows stay in `keelflow_row_status` (debug / strict
  per-row audit).
- `delete` — done rows are dropped; choose only when your app already
  has a durable source copy.

Read archived rows with `monitoring.rows_list_archived(conn, job_id,
limit=50, after_id=last_id)` (keyset pagination). `bulk.progress()`
keeps reporting correct totals after cleanup — once a job is terminal
it reads the fan-in summary, not the live table.

Measured: ~100k rows partition+complete in ~10s locally
(`.spikes/bulk_bench.py`).

---

## 11. Outbox events — publish-time fan-out

```python
# reactions are ordinary job types declared once at startup
registry.register_event_fanout(
    "order.shipped",
    ["orders.notify_customer@v1", "orders.update_projection@v1"])

async with conn.transaction(), conn.cursor() as cur:
    await bus.publish(DomainEvent(type="order.shipped",
                                  payload={"id": "O-1"}), cur)
    # fact + one job row per reaction commit with the domain write —
    # neither phantom events nor phantom reactions
```

There is no callback dispatcher: each reaction executes as its own job
with independent retry, timeout, and DLQ. See "Event fan-out" below.

## 11b. Cross-database integration — the framework relay

When the application cannot share a database with the engine, write an
intent inside your own transaction and let the relay carry it:

```python
from keelflow.postgres.relay import APP_OUTBOX_DDL, Relay, write_intent

# apply APP_OUTBOX_DDL in the application database once, then:
async with app_conn.transaction(), app_conn.cursor() as cur:
    await cur.execute("INSERT INTO orders ...")
    await write_intent(cur, "order.shipped", {"id": "O-1"})
    # intent commits atomically with the business write

# relay process (framework-owned, supervisable):
relay = Relay(app_dsn, storage, registry, jobs)
await relay.relay_once()   # or run_relay(...) supervised loop
```

The engine transaction (durable dedup record + fact + fan-out jobs)
commits before the ack; a crash in between redelivers and
`keelflow_intent_dedup` absorbs it. Relay failure is visible backlog —
`relay.outbox_lag()` is the primary health signal.

## 12. Scheduling

```python
JobTypeSpec(type="nightly.recon@v1", ..., 
            schedule=CronSpec(cron="0 2 * * *", timezone="UTC",
                              window="02:00-06:00", overlap="skip"))
```

```python
from keelflow.engine.scheduler import run_scheduler
await run_scheduler(dsn, registry, kernel, interval=30)
```

`overlap`: `skip` (default), `queue`, `kill_previous`. Each slot enqueues
at most one job (`unique_key` dedup) — run the scheduler in exactly one
process.

## 13. YAML definitions

`compiler.load_definitions(dir, registry)` loads `dir/workflows/*.yaml`
and `dir/state_machines/*.yaml` — validated at load (unknown types,
cycles, bad guards fail immediately):

```yaml
# definitions/workflows/order.yaml
workflow: order.fulfill@v1
steps:
  - id: pick
    type: wms.pick@v1
  - id: pack
    type: wms.pack@v1
    needs: [pick]
  - id: inspect
    type: human.qa@v1
    needs: [pack]
    if: "${{ steps.pack.outputs.fragile }} == True"
```

```yaml
# definitions/state_machines/invoice.yaml
name: invoice@v1
entity: invoice
states: [draft, in_review, posting, posted, needs_fix]
initial: draft
transitions:
  - from: draft
    to: in_review
    action: submit
    creates_job: human.review@v1
    guard: {permission: inv.submit, assignee_role: finance,
            sm_actions: {approve: approve, reject: reject}}
  - from: in_review
    to: posting
    action: approve
    triggers_workflow:
      workflow: post.wf@v1
      on_succeeded: posted
      on_rejected: posting_rejected
      on_failed: posting_failed
      failure_job: human.posting_fix@v1
```

## 14. Ops: monitoring, admin, MCP

```python
mon = MonitoringService(storage=PostgresStorage(DSN))
session = await storage.connect()
async with session.begin() as uow:
    await mon.metrics_snapshot(uow)      # queue depth, running, failed_24h
    await mon.list_jobs(uow, statuses=["failed"])
    await mon.get_run(uow, run_id)       # run + step details
    await mon.rows_list_failed(uow, job_id)
    await mon.retry_job(uow, job_id)     # ops retry

    # retention — caller-invoked, batched, idempotent; repeat until 0
    await mon.purge_expired_records(uow, jobs_days=30, outbox_days=7,
                                    archive_days=90, dlq_days=90, batch=500)
```

`purge_expired_records` deletes, oldest-first and `batch` per table per
call: terminal
`workflow_runs` + `jobs` (their `chunks`/`row_status`/`step_runs`
cascade — a job still linked to a live run or child job is skipped),
`published` outbox rows, `row_archive`, and `keelflow_dlq`. In-flight
work, pending/failed outbox, `keelflow_audit`, and `entity_state` are
never touched; `None` disables a category.

- **SuperAdmin** (no auth — loopback or an authenticating proxy with
  write protection only): `keelflow admin` → http://127.0.0.1:8410
- **MCP read-only tools** for agents: `keelflow mcp`

## 15. CLI

```bash
keelflow init-db --dsn $KEELFLOW_DSN        # fresh DB only (tables
                                          # exist → use upgrade-db)
keelflow upgrade-db --dsn $KEELFLOW_DSN     # Alembic versioned upgrade
keelflow worker --registry myapp.registry:build_registry \
                --kernel chancy --dsn $KEELFLOW_DSN
keelflow scheduler --registry myapp.registry:build_registry
keelflow admin    --dsn $KEELFLOW_DSN      # no auth — see security.md
keelflow mcp      --dsn $KEELFLOW_DSN
```

`init-db` and `upgrade-db` are deliberately separate: `init-db` refuses
a database that already has `keelflow_jobs`; `upgrade-db` refuses a
database with tables but no `alembic_version` until you baseline it
(`alembic stamp …`) — a plain schema apply is never reported as a
versioned upgrade. `--kernel sqlite` is local/proof-only.

## 16. Testing

Integration tests use a dedicated database — fixtures truncate
`keelflow_*` tables. The suite defaults to
`postgresql://…/keelflow_test` (auto-created); `KEELFLOW_TEST_DSN`
overrides and must point at a test-named database or carry
`KEELFLOW_TEST_ALLOW_DESTRUCTIVE=1`. `keelflow.testing.postgres_env()`
wires registry + storage + kernel + services for app tests; migration
rehearsals use `temp_test_db()` for throwaway databases. See
`docs/reliability.md` for what each recovery test proves.

## 17. Observability

Engine logs carry structured `extra` fields (`job_id`, `job_type`,
`run_id`, `step_id`, `correlation_id`, `tenant_id`, `worker_id`,
`attempt`) — never payload/context. `traceparent` propagates through
`JobContext.extra` across enqueue → dispatch → retry; spans activate
when `keelflow[otel]` is installed (`tracer()` is a no-op otherwise).

`format_metrics_prometheus(await mon.metrics_snapshot(uow))` renders
queue depth, pending_due (pending rows already claimable — the
consumption signal: fresh heartbeat + rising `pending_due` means a
worker is alive-but-not-consuming), claimed, running, waiting
human/wait steps — separate from stuck work), failed_24h, oldest
queued backlog, done duration, DLQ depth, worker liveness and scheduler
heartbeat age as Prometheus text. Workers and schedulers upsert
`keelflow_process_health` rows and monitoring treats a row as alive
while `last_seen` is fresher than its `stale_after_s` window.
`run_worker` starts a worker heartbeat every 10s (`stale_after_s=30`)
and runs the kernel worker under supervision — a worker that dies
(transient DB loss, plugin crash) is replaced automatically; a
scheduler's heartbeat is its tick, declared at `max(interval*3, 30)`
so a healthy idle scheduler is not reported stale. Mount the text on
your own /metrics endpoint — no built-in listener.

Running a caller-owned kernel worker instead of `run_worker`?
`configure()` only wires dispatch — start the heartbeat yourself so an
idle worker still shows alive:

```python
from keelflow.engine.worker import configure, worker_heartbeat_loop

configure(registry=reg, dsn=DSN, kernel=kernel, storage=storage)
heartbeat = asyncio.create_task(
    worker_heartbeat_loop(storage))          # 10s cadence, 30s window
# ... start your kernel worker; cancel heartbeat on shutdown.
```

- **Audit**: pass `PostgresAuditService` to `EngineStateMachineService`;
  every transition (including workflow-trigger callbacks) lands in
  `keelflow_audit`. `audit.trace(conn, entity)` returns the chain.

## 15. Cooperative cancellation

Cancellation is **pre-start by default**. `JobService.cancel(job_id, ctx)`
(requires the `job.cancel` permission) records a durable request:

- `queued`/`waiting` → `cancelled` immediately (the worker's terminal skip advances
  any owning workflow step when the kernel job is delivered).
- `claimed`/`running` → `cancel_requested=true`, status kept —
  the job drains to `done`/`failed` unless it opted into checkpoints.
- Terminal jobs and repeated requests are idempotent no-ops.

Long-running job types may opt in to **cooperative checkpoints**:

```python
JobTypeSpec(type="etl.load@v1", input_schema=In, handler=LoadH,
            cooperative_cancel=True)

class LoadH(JobHandler):
    async def run(self, ctx, payload):
        for batch in batches:
            await ctx.execution.checkpoint()   # raises JobCancelled
            await ctx.uow.execute("INSERT ... ", (batch,))
```

- `checkpoint()` reads the durable flag inside the handler transaction
  (READ COMMITTED) — a request committed after the last checkpoint can
  still lose to normal completion; place checkpoints between units of
  work.
- `JobCancelled` is a `BaseException` subclass: `except Exception`
  cannot swallow it; if you catch `BaseException`, re-raise it.
- When observed, the handler transaction rolls back and the job is
  terminalized `cancelled` in a new transaction — never retried, never
  DLQ'd.
- External side effects (HTTP, email, filesystem) are **not** rolled
  back — make them idempotent or checkpoint before issuing them.
- `JobHandler.on_cancel` is an unused experimental placeholder. Worker
  liveness and recovery are managed by the selected kernel worker; they are
  distinct from application-reported job progress.

## 16. Dispatch backends

Engine dispatch goes through a kernel port (`keelflow.engine.kernel`):

| Backend | Class | Status | Notes |
|---|---|---|---|
| native | `NativeKernel` | current default | Claims `keelflow_jobs`; claim-token fencing and bounded pre-handler attempt accounting are tested. No rate limits, pause/resume, worker tags, priority ordering, or Chancy metrics plugins. |
| chancy | `ChancyKernel` (wraps `chancy.Chancy`) | supported, opt-in with accepted limits | Warns when selected. No proven claim-to-dispatch fencing or bounded engine attempt accounting before `mark_running`; do not assume Native-equivalent reliability. |
| sqlite | `SQLiteKernel` (`pip install keelflow[sqlite]`) | local/proof only | Separate table, in-process wakeup, single-writer; engine services remain Postgres-bound. Not a production durability target. |

Kernel contract tests run per backend:

```bash
uv run pytest tests/test_kernel_contract.py --kernel=all   # all three
uv run pytest tests/test_kernel_contract.py --kernel=sqlite # no Postgres needed
```

`--kernel=both` = chancy+native; `all` adds sqlite. `test_worker.py` is
parameterized for chancy/native; files touching chancy internals gate on
`require_chancy`.

Standalone worker bootstrap accepts the backend explicitly:

```python
run_worker(registry=reg)                      # Native default (owned by helper)
run_worker(registry=reg, kernel=NativeKernel(dsn))  # caller-owned adapter
run_worker(registry=reg, kernel=ChancyKernel(client))  # explicit Chancy opt-in
```

A supplied kernel is caller-owned — `run_worker` migrates, starts, and stops
its worker through the port, but does not close the kernel. A Native kernel
created by the helper is owned and cleaned up by the helper. `queues=` is
Chancy-specific and raises `ValueError` on other backends. SQLite is a
portability proof, not a production engine backend. Chancy does not guarantee
claim fencing or bounded attempt accounting for crashes before engine dispatch.

## 17. Environment variables

| Var | Default | Purpose |
|---|---|---|
| `KEELFLOW_DSN` | — | Postgres DSN (worker + handlers) |
| `KEELFLOW_REGISTRY` | — | dotted path `pkg.mod:registry` for dispatch |
| `KEELFLOW_TEST_DSN` | `...:5544/keelflow_test` | test DB (auto-created; fixtures truncate) |

## 18. Production checklist

- [ ] Handlers idempotent (upserts / natural keys / dedupe).
- [ ] Workers under a restart supervisor.
- [ ] One scheduler process per deployment.
- [ ] Kernel prefix ≠ `keelflow_`.
- [ ] `payload_max_bytes` reviewed for large payloads.
- [ ] SuperAdmin bound to localhost or behind a proxy — it has **no auth**.
- [ ] Permissions populated in `JobContext.permissions`; guards rely on it.
- [ ] `idle_in_transaction_session_timeout` set on the database (e.g.
  `ALTER ROLE … SET idle_in_transaction_session_timeout = '5min'`). A
  worker process wedged mid-dispatch (loop stall, unhandled cancellation,
  orphaned executor child) otherwise leaves its open transaction — and
  its row locks — in place indefinitely, and because schema/index DDL
  queues `ACCESS EXCLUSIVE` behind the zombie's share locks, the jam
  snowballs across `keelflow_jobs` readers. Observed in stress soaks.
  The server-side timeout is the reliable safety net; engine code
  cannot fix a frozen client.

## Cross-database integration with protection keys

When the application cannot share a database transaction with Keelflow
(different database, or a non-PostgreSQL application store), use the
job-first path from decision 0004:

1. **Create a shell run first** — `wf.start(name, inputs, ctx, uow,
   shell=True, protection_key=key)`. The run exists in a `dormant`
   state and dispatches no jobs.
2. **Commit the application transaction second** — the business record
   must carry the same protection key.
3. **Activate explicitly** — `wf.activate(uow, run_id)` after commit.
   Activation is idempotent; calling it twice is a no-op.
4. **Implement the validation hook** on the workflow definition —
   `(protection_key, inputs) -> bool` answering whether the key exists
   in the application's database. The hook must be fast, read-only,
   and idempotent: workers and the reconciliation sweep call it.
5. **Let the sweep heal crashes** — if the application dies before
   activating, the worker-side reconciliation sweep validates the key
   and activates the run itself.

Failure semantics to design around:

- If the application transaction never commits, validation negatives
  defer the job inside the grace window
  (`validation_grace_seconds` on the workflow definition, default one
  hour), then the job settles terminal **`stalled`** — visible and
  countable, distinct from `failed`, needing no action. Revival is
  manual, never automatic.
- If the validation hook errors (application unreachable), nothing
  ever settles: errors are not negative answers. The job defers and
  recovers when the application returns.
- `MonitoringService.protection_overview` exposes dormant-run counts
  and age plus stalled counts. Dormant age growing without activation
  is the primary health signal for this integration.

Same-database applications never need any of this — `start()` without
`shell` commits the run in the caller's transaction as before.

## Event fan-out: reactions are jobs

Events published through the `EventBus` are facts written into
`keelflow_outbox` inside your transaction. Since decision 0002 there is
no callback dispatcher — every reaction is a real job created in the
same transaction:

```python
registry.register_event_fanout(
    "order.paid@v1",
    ["orders.notify_customer@v1", "orders.update_projection@v1"],
)

# inside your business transaction:
await bus.publish(DomainEvent("order.paid@v1", {"order_id": oid}), cur)
```

What you get:

- The outbox fact row plus one job row per declared type commit or roll
  back together — a missing reaction is impossible by construction.
- Each reaction has its own retry policy, timeout, and DLQ. A failing
  reaction cannot kill its siblings, and its failure is visible in the
  DLQ instead of disappearing.
- Dedup keys are framework-derived (`ev:{type}:{outbox_id}:{job_type}`):
  republishing the same event fact cannot duplicate a non-terminal
  reaction.
- The static mapping must be registered before publishing — unknown job
  types fail at registration time, not silently at runtime.
- Reaction payloads carry `event_type`, `outbox_id`, and the event
  payload under `event`.

