# Recovery decision tree — when something is not running

Work through this top-down. Every step is observable through the
operator console (`keelflow serve`) or the API it exposes; no database
spelunking is needed for the common cases.

## 1. Identify what kind of "stuck" you have

| Symptom | Meaning | Go to |
|---|---|---|
| Run status `failed` | A step terminally failed — retries exhausted or declared failure | §2 |
| Run `running`, one step `waiting` | Healthy wait: human step or external wait pending input | §3 |
| Run `failed`, reason mentions definition | Definition drift — the workflow definition changed mid-run | §4 |
| Job in DLQ | Retry exhaustion copied it to the dead-letter queue | §5 |
| Nothing dispatching at all | Infrastructure: worker down, kernel mismatch, DB unreachable | §6 |

## 2. Failed step or run — the canonical operator loop

1. Open the run in the console. The graph overlay marks the failed
   step; the side panel shows its error series (`error` key renders as
   the error type).
2. Read the error. Classify: **business** (bad data, validation —
   fix the data) or **technical** (provider outage, timeout — fix the
   cause or just retry).
3. Fix the cause OUTSIDE the engine first (correct the row, restore
   the provider, clear the chaos flag). Resuming without fixing
   re-fails deterministically.
Note on parallel branches: steps are independent — when one branch
fails terminally, siblings that already succeeded stay `done`; the run
itself terminalizes `failed` once no progress is possible, and resume
re-executes only the failed lineage. A perpetually failing branch
blocks the RUN's terminal success but never undoes its siblings.

4. Resume:
   - whole run: `wf.resume_run(conn, run_id, ctx)` — failed/rejected
     step resets to `queued`, successful steps stay `done`, same run id.
   - one step: `wf.resume_step(conn, run_id, step_id, ctx)`.
   - console: the resume button on the run detail view does the same
     through the operator API with the console-operator actor.
5. Watch the run overlay: the step re-executes; downstream steps light
   up. `resume` is safe to repeat — successful work never re-executes.

## 3. Step parked in `waiting` — usually healthy

A `human.*` step waits for a person; a `wait.*` step waits for your
application's `signal`. Neither consumes worker capacity.

- Human: someone must claim + complete the task through YOUR app
  surface. Check assignee role mapping — the task may be invisible to
  everyone if roles are misconfigured in your app.
- Wait: check whether the external system actually called back. The
  correlation from provider reference → wait job_id is YOUR table —
  verify your callback route ran and wrote its domain record. Then
  confirm `signal` was called in a COMMITTED transaction.
- If a wait is stuck because the provider never calls: currently no
  built-in wait timeout — design an application-level sweep if the
  business requires one. This is a documented V1 boundary, not a bug.

## 4. Definition drift — run failed because the definition changed

Symptom: run `failed` with `failure_reason` mentioning the workflow
definition; structure source says `snapshot`.

Rules:

- Any edit to the definition document (steps, guards, wiring, `needs`)
  terminalizes in-flight runs. Handler code changes do NOT.
- Recovery: revert the definition to the exact version the run
  started with, then `resume_run`. Or accept the failure and start a
  new run with the new definition.
- Prevention: treat definitions as immutable versioned artifacts —
  ship changes as `name@v2` instead of editing `@v1` in place.

## 5. DLQ — jobs that exhausted retries

- DLQ rows are a visible queue, not a graveyard: inspect via the
  console or `MonitoringService`.
- `dlq_replay` re-enqueues the job — if it belongs to a workflow step,
  replaying resumes the owning run. Fix the root cause first.
- Retention: `purge_expired_records` is caller-invoked; DLQ rows are
  kept until purged.

## 6. Nothing dispatches — infrastructure checklist

1. Is the worker process running and connected to the SAME database?
2. Kernel alignment: the worker and the app must use the same kernel
   backend and prefix. A worker defaulting to NativeKernel cannot see
   jobs pushed through a Chancy kernel — and a bare `prefix=` argument
   to `run_worker` is silently ignored without an explicit kernel
   (a known footgun; always construct the kernel explicitly).
3. `keelflow serve` and `keelflow worker` need `--kernel chancy` (and
   matching `--prefix`) when the app pushes through Chancy.
4. HumanTaskService constructed without the kernel → human completions
   never advance runs. Wire `HumanTaskService(registry, kernel)`.

## What never to do

- Do not UPDATE engine tables directly to "fix" state — every
  transition goes through the service layer or it corrupts invariants
  (leases, fan-in counting, audit).
- Do not delete rows as cleanup — retention is sweep-based and
  operator-invoked.
- Do not restart a run by starting a second copy when the first is
  recoverable — duplicates double side effects.
