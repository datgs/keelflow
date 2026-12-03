# Adoption reference — exact surfaces you will use

Compact reference for the documented adoption surface. For anything
deeper, follow the pointers instead of reading engine internals.

## CLI

```bash
keelflow worker    --registry module:factory --dsn $KEELFLOW_DSN \
                   [--kernel native|chancy] [--prefix PREFIX] [--queue default]
keelflow scheduler --registry module:factory --dsn $KEELFLOW_DSN  # ONE process only
keelflow serve     --registry module:factory --dsn $KEELFLOW_DSN \
                   [--kernel native|chancy] [--prefix PREFIX] \
                   [--definitions-dir DIR] [--port 8420] [--host 127.0.0.1]
keelflow admin     # legacy SuperAdmin — no auth, localhost only
keelflow init-db / upgrade-db   # schema management (alembic-versioned)
```

- `--registry` resolves `module:attribute` to a zero-arg factory that
  returns the registry.
- **Kernel alignment rule**: worker, scheduler, serve, and the
  application must agree on kernel + prefix. NativeKernel is the
  default everywhere; Chancy is opt-in. When using Chancy, pass
  `--kernel chancy` AND the same `--prefix` to every process. In code,
  construct the kernel explicitly (`ChancyKernel(client)`); the
  historical `prefix=` argument on `run_worker` was removed in 0.1.0a4
  (it never did anything — passing it now errors loudly).
- `serve` runs the operator console: runs, graph overlays, step series,
  resume actions, entity views. No auth — localhost/ops-network only.

## Core service constructors (app side)

```python
from keelflow.postgres.storage import PostgresStorage
from keelflow.engine.native_kernel import NativeKernel
from keelflow.engine.enqueue import JobService
from keelflow.engine.workflow import WorkflowService
from keelflow.engine.human import HumanTaskService
from keelflow.engine.statemachine import EngineStateMachineService
from keelflow.engine.audit import PostgresAuditService

storage = PostgresStorage(DSN)
kernel  = NativeKernel(DSN)          # or ChancyKernel(chancy_client)
await kernel.migrate()               # once per database
await kernel.declare_queue("default", upsert=True)

jobs  = JobService(registry, kernel, storage)
wf    = WorkflowService(registry, jobs)
human = HumanTaskService(registry, kernel)   # kernel REQUIRED — see warning
audit = PostgresAuditService(storage)
```

**Wiring warnings — real integration bugs, check first:**

1. `HumanTaskService(registry)` without kernel: human completion never
   advances the workflow — the step stays `waiting` forever with no
   error. Always pass the kernel.
2. Scripting interactions with psycopg: use
   `connect(dsn, autocommit=True)` and wrap write groups in
   `conn.transaction()`. In the default mode, any leading SELECT opens
   an implicit transaction that turns later transaction blocks into
   nested savepoints — nothing ever commits, silently.

## Transaction contract

Every write API takes your transaction (`tx`/`conn`/`cur`) and commits
with it: `jobs.enqueue`, `wf.start`, `sm.transition`, `human.complete`,
`jobs.signal`. If your transaction rolls back, no keelflow state
leaked. Never let keelflow open its own transaction for caller-intent
writes. `tx` in this documentation means whatever unit-of-work handle
the API accepts for your connection style — a psycopg cursor, the
connection itself, or a `UnitOfWork` scope; the demos pass cursors,
the engine accepts any of them because execution is duck-typed on
`execute`. All write APIs are `async`.

## Job type registration — complete valid shape

```python
JobTypeSpec(
    type="domain.action@v1",        # versioned name; human./wait. prefixes are semantic
    input_schema=PayloadModel,      # pydantic — validated at enqueue AND dispatch
    output_schema=None,             # optional — when present, completion outputs are
                                    # validated AT every completion boundary: machine
                                    # dispatch (mismatch fails the job like a handler
                                    # error), human complete and wait signal (raise
                                    # before anything is written). Strictness is the
                                    # schema author's choice: extra="forbid" for strict
    handler=HandlerClass,           # subclass of JobHandler; omit for wait.*
    retry=RetryPolicy(max_attempts=3, backoff="exponential"|"fixed",
                      base_seconds=30.0, jitter=True),
    concurrency=ConcurrencySpec(key="payload.some_field"),  # advisory-lock serialization
    schedule=None,                  # CronSpec for recurring execution
    human_task=HumanTaskOptions(    # human.* only
        assignee_role="role",
        due_in_seconds=None,        # sets due_at; escalate_overdue() reassigns
        display_fields=(),          # inbox summary card fields
        route=None, quick_actions=(), form_schema=None),
    is_human=False,                 # human.* step: parks run, no worker claim
    is_external_wait=False,         # wait.* step: parks run, resolved by signal()
    timeout_seconds=None,
    progress_report_timeout_seconds=None,  # opt-in heartbeat for long handlers
)
```

## Workflow definition — complete valid shape

```python
WorkflowDefinition(
    name="domain.flow@v1",
    steps=(
        StepSpec(
            id="step_id",
            type="domain.action@v1",
            input={"key": "${{ inputs.x }}",
                   "other": "${{ steps.prior.outputs.y }}"},
            needs=("prior",),       # dependency set; same-needs steps parallel
            if_expr="${{ steps.check.outputs.risk }} == 'low'",  # optional guard
        ),
    ),
)
```

Guard grammar is whitelisted — interpolation + comparison only, no
arbitrary expressions. Bare attribute access is rejected at compile
time; use the `${{ }}` form everywhere.

## Runtime APIs you will actually call

| Need | Call | Notes |
|---|---|---|
| Start a workflow | `wf.start(name, inputs, ctx, tx)` | inside YOUR transaction |
| Inspect a run | `wf.get_run(conn, run_id)` | status + step details + series |
| Resume failed run | `wf.resume_run(conn, run_id, ctx)` | done steps never re-execute |
| Resume one step | `wf.resume_step(conn, run_id, step_id, ctx)` | |
| List my tasks | `human.my_tasks(conn, actor, roles=...)` | app owns role mapping |
| Reassign stale tasks | `human.escalate_overdue(conn, older_than_days=N, to_role="lead")` | built-in escalation — run from your scheduler/sweep |
| Complete human task | `human.claim` then `human.complete(conn, job_id, actor, result, roles=...)` | strict: completing unclaimed raises |
| Resolve external wait | `jobs.signal(conn, job_id, result)` / `jobs.signal_failure(conn, job_id, error)` | inside YOUR transaction, with your domain writes |
| Replay DLQ entry | `MonitoringService(storage).dlq_replay(uow, dlq_id, ctx)` (`keelflow.engine.monitoring`) | resumes the owning run when the job belongs to a workflow step |
| Enqueue standalone job | `jobs.builder(type).payload({...}).context(ctx).enqueue(tx)` | |
| Publish domain event | `EventBus.publish` | one job per declared reaction, atomically |

## Operator console — reading what you see

- **Run list**: server-filtered by status/workflow/outcome.
- **Run detail**: the definition graph with per-step status overlay +
  side panel. Step input/output render as a typed series: pinned
  entries first, then alphabetical. Type rendering (currency, badge,
  table…) is driven by display config — see below.
- **Resume buttons** appear on failed runs/steps.
- **Entity pages** appear only when the app registers state machines.

## Display configs (optional, per application)

Place YAML under `definitions/display/` and pass `--definitions-dir`
to `keelflow serve`. File name = subject: `domain.action@v1.yaml` for
job types, or the entity type for entities.

```yaml
# definitions/display/doc.extract@v1.yaml
output:
  entries:
    pages: {type: number, label: Pages, pinned: true}
    title: {type: text}
```

Rules that bite:

- **Unknown keys are silent no-ops** — a config key that matches no
  payload key renders nothing. Verify against real outputs (console
  API shows the raw series).
- The type vocabulary is closed (17 types: text, number, currency,
  datetime, duration, boolean, status, badge, link, list, table, json,
  error, run-link, job-link, entity-link, code). No html, no markdown,
  no charts — by design, and validation rejects anything else.
- Money may be decimal strings — `currency`/`number` parse them
  (JSON floats are lossy; decimal-as-string is the correct financial
  representation).
- Series order is alphabetical baseline + pinned-first. You cannot
  configure arbitrary ordering — pinned is the ordering mechanism.
- Well-known key names auto-type without config: `*_at` → datetime,
  `error` → error, `run_id`/`job_id`/`entity_id` → links,
  `*_url` → link, `correlation_id` → code.

## Where the deeper truth lives

| Question | Authority |
|---|---|
| Exact table schemas, status enums | `spec/01-schema.md` |
| Job lifecycle, delivery semantics | `spec/02-job-lifecycle.md` |
| DAG semantics, guard grammar, drift | `spec/03-workflow.md` |
| Bulk processing | `spec/04-bulk.md` |
| Human/SM/events contracts | `spec/05-human-sm-events.md` |
| Durability guarantees, what is NOT guaranteed | `docs/reliability.md` |
| Full feature walkthrough | `docs/guide.md` (numbered sections) |
| Cross-database patterns | `docs/use-cases.md` cases 4–5 |
