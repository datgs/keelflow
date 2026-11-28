# Execution Plan: Cross-database protection-key validation

Date: 2026-11-29

## Status

Completed

## Outcome

Cross-database integrations can create workflows/jobs before the application
transaction commits (job-first ordering) without corruption risk:

- Orphan jobs/runs (application transaction never committed) are detected,
  stalled into a visible terminal state, and never execute.
- Valid runs whose application forgot or failed to activate them self-heal
  through a reconciliation sweep.
- Fast workers racing the application commit never false-positive, because
  validation negatives are never final inside the grace window.
- Every failure mode is queryable and countable (no silent loss): dormant runs
  past threshold, stalled jobs, validation-hook error rates.

## Context

- Accepted decisions: [0002 publish-time fan-out](../../decisions/0002-publish-time-fanout.md),
  [0003 framework-owned relay](../../decisions/0003-framework-owned-relay.md),
  [0004 protection key](../../decisions/0004-cross-db-protection-key.md).
- Workflow linkage today: `start()` inserts run + step_runs in the caller's UoW
  and immediately `advance()`s (`src/keelflow/engine/workflow.py:58-71`); step
  jobs carry `step_run_id` and `on_job_finished` advances the run in the same
  transaction as job completion.
- Job dispatch UoW: handler writes + job finish + advance commit together
  (`src/keelflow/engine/worker.py:325-345`).
- `enqueue` already supports delayed execution via `run_at`
  (`src/keelflow/engine/enqueue.py:72-73`).
- Validation hook errors must never count as a negative answer (decision 0004,
  item 2) — this is the central correctness rule of the whole design.

## Scope

In scope:

- Schema/storage: protection key on runs (and jobs where needed), dormant run
  state, `stalled` terminal state for jobs/step_runs/runs.
- Validation hook contract: registration, outcome semantics
  (valid / negative / error), grace-window machinery.
- Shell runs + idempotent `activate` API.
- Dispatch-time validation in the worker (pre-handler).
- Reconciliation sweep for dormant runs (framework-owned).
- Observability: stalled counts, dormant age threshold metric, hook error
  visibility; docs updates (use-cases, reliability, guide).

Out of scope:

- Publish-time fan-out implementation (decision 0002) — separate plan; this
  plan's validation hook mechanism is designed to be reused by it.
- Framework-owned relay (decision 0003) — separate plan; the relay will reuse
  the same hook registration when fan-out jobs validate.
- Durable idempotency retention for dedup keys (part of decision 0003's plan).
- Manual revive/revalidate operator API beyond a minimal documented path.

## Approach

Smallest coherent sequence, ordered by dependency:

### T1 — Schema and status model

Add to Postgres schema + alembic migration + storage layer:

- `keelflow_workflow_runs`: `protection_key` (nullable text), `activation`
  state (`dormant`/`active` — or folded into status), dormant timestamp.
- `stalled` added to the terminal status family for jobs, step_runs, and run
  terminal outcomes. Verify every `status IN (...)` terminal/non-terminal
  predicate across storage/kernel/monitoring treats `stalled` correctly
  (terminal, not resumable by accident, excluded from dedup-active set as
  appropriate — audit needed).
- `protection_key` propagation fields as required by the validation path
  (run-level is mandatory; job-level denormalization only if dispatch lookup
  cost justifies it).

Acceptance: migration up/down clean on a disposable database; status predicates
covered by storage contract tests.

### T2 — Validation hook contract and registry

- Hook registration API: per integration/workflow, an application-provided
  callable or endpoint descriptor `(run/protection_key) → valid | negative`.
- Execution wrapper classifying outcomes into three kinds: **valid**,
  **negative** (hook succeeded, key absent), **error** (hook raised/unreachable).
- Error outcomes must be distinguishable everywhere downstream; they pause the
  grace clock and feed hook-error metrics.
- Contract documentation: hooks must be idempotent, read-only, fast; the
  framework may call them from workers and from the sweep.

Output contract: hook registry + outcome taxonomy used by T4 and T5.

### T3 — Shell runs and activate API

- `start(..., shell=True)` (or equivalent) creates run + step_runs but skips
  `advance()`; run state is dormant, no jobs exist.
- `activate(run_id)`: idempotent (activating an active run is a no-op);
  performs the first `advance()` in its own UoW.
- Record activation time / dormant duration for observability.

Constraint: activation never validates K itself — validation belongs to the
dispatch/sweep layers so all entry paths converge on one correctness rule.

### T4 — Dispatch-time validation with grace window

- Worker dispatch path: before executing the handler for a job that carries a
  protection key, invoke the hook.
  - valid → proceed.
  - error → release job for normal retry/backoff; do not count attempts toward
    stall deadline decisions; surface hook-error telemetry.
  - negative within grace window → re-schedule the job (`run_at` backoff)
    without consuming retry budget semantics that would send it to DLQ; the
    exact requeue mechanism is a task-local choice as long as the job remains
    visible and non-terminal.
  - negative past deadline → terminal `stalled`: settle job, propagate
    step_run → run outcome `stalled` in the same dispatch UoW; downstream
    steps never enqueue.
- Grace window config: framework default, overridable per job-type and per
  workflow.

Acceptance: fault-injection tests on disposable databases — fast-worker race
(valid commit arrives mid-window → job proceeds), true orphan (never commits →
stalls after deadline), hook outage (no stall, retries, metrics move).

### T5 — Reconciliation sweep for dormant runs

- Framework-owned periodic sweep: find dormant runs older than a short
  threshold; validate K via hook.
  - valid → activate run (idempotent — application activate may race, both are
    no-ops for each other).
  - negative within dormant grace window → leave for next sweep.
  - negative past dormant deadline → stall the run (no jobs exist yet; settle
    run outcome only).
  - hook error → backoff; error telemetry; never stall on error.
- Sweep interval, batching, and concurrency follow existing dispatcher/kernel
  patterns (`FOR UPDATE SKIP LOCKED` claiming where applicable).

Acceptance: fault-injection — application crash after commit before activate
→ sweep activates within bounded time; never-committed orphan shell → stalled
after deadline; hook down → nothing stalls.

### T6 — Observability, CLI, and documentation

- Monitoring/CLI surfaces: counts and ages of dormant runs, stalled
  jobs/runs, hook error rates per integration.
- Docs: update `docs/use-cases.md` (new protection-key path, where it sits vs
  direct path and relay path), `docs/reliability.md` (stalled semantics,
  grace-window truthfulness), `docs/guide.md` (how applications implement the
  hook, activate fast path, operational meanings of dormant/stalled).
- `docs/principles.md` inventory entries updated if principles wording is
  affected (no new policy creation).

## Risks And Recovery

- **Status predicate drift:** adding `stalled` can silently change behavior of
  existing `status IN` queries (dedup-active sets, monitoring counts, reaping).
  Mitigation: T1 includes a grep-level audit plus contract tests for each
  predicate family. Recovery: migration is additive; worst case is a follow-up
  predicate fix, no data corruption.
- **False-positive stalls** if hook errors are misclassified as negatives.
  Mitigation: three-way outcome taxonomy enforced in T2 and tested in T4/T5;
  hook errors can never settle anything terminal.
- **Hook performance** on the hot dispatch path. Mitigation: contract requires
  fast read-only lookups; timeout on hook invocation; errors from timeouts are
  errors, not negatives.
- **Sweep cost** at scale: bounded by batching and short dormant population;
  if dormant runs accumulate, that is itself the alertable symptom.
- **Rollback:** schema migration down; validation/sweep are additive behavior —
  disabling them returns the system to pre-existing (unprotected) semantics
  without data loss, since stalled rows are terminal-but-queryable.

## Progress

- [x] Design discussion and accepted decision 0004
- [x] Decision record written (`docs/decisions/0004-cross-db-protection-key.md`)
- [x] T1 Schema and status model — alembic 0011, `stalled`/`dormant`
  states, purge predicates audited; found and fixed a pre-existing
  pre-start-cancel bug (`job_claim_cancel`)
- [x] T2 Validation hook contract — on `JobTypeSpec`/`WorkflowDefinition`;
  three outcome kinds enforced in dispatch and sweep
- [x] T3 Shell runs and activate API — dormant creation, idempotent
  activate, first advance inside caller UoW
- [x] T4 Dispatch-time validation — deferral inside grace, stall past
  deadline with propagation, hook errors never settle;
  `tests/test_protection_key.py` 13 passed
- [x] T5 Reconciliation sweep — `engine/reconcile.py`, wired into worker
  supervision; sweep acceptance tests passed
- [x] T6 Observability, CLI, documentation — `ops_protection_overview`,
  reliability/spec/guide/use-cases updated; cross-database demo
  (`examples/protection_key_crossdb.py`) verified end-to-end

## Decisions

- 2026-11-29: Activation never validates K itself; all validation converges on
  the dispatch/sweep path so there is exactly one correctness rule.
- 2026-11-29: Hook errors never count as negative validation anywhere; they
  pause clocks and surface as infrastructure telemetry.
- 2026-11-29: Scope limited to decision 0004; fan-out (0002) and relay (0003)
  are separate plans that will reuse the hook mechanism.

## Validation

- Focused proof: per-task fault-injection tests (DONE: 13/13 passed) (crash windows, hook outage,
  race timing) on disposable databases — never test-owned shared state.
- Integration or end-to-end proof: cross-database scenario — job-first creation,
  application commit delayed/never happens/rollback — observed through the
  public API and monitoring surfaces.
- Repository-required checks: `ruff`, `mypy`, `compileall`, `git diff --check`,
  focused pytest suites per touched area; full-suite run attempted with
  timeouts reported honestly.

## Result

Completed 2026-11-29. Verified outcomes:

- 16/16 protection-key acceptance tests pass (shell lifecycle,
  fast-worker race deferral, orphan stall with propagation, hook-error
  resilience, standalone keys, cancellation propagation mid-workflow).
- Cross-database demo (`examples/protection_key_crossdb.py`) verified
  end-to-end across four scenarios against two real databases.
- Full repository suite green for the first time: 287 passed,
  1 skipped, 0 failed (~5 min, `--kernel=native`).
- Bonus finding fixed along the way: pre-start cancel could never
  terminalize (`job_claim_cancel` inverse-conditioned claim) — a
  pre-existing reliability bug invisible because the full suite had
  never completed before.

Limitations: validation requeue consumes kernel attempt slots (bounded
by grace deadline, documented); manual revive path documented but not
implemented as an API; Chancy backend dispatch semantics unchanged
(accepted limitations).
