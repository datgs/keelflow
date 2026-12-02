# keelflow spec — workflow DAG

## Definition

```yaml
workflow: name@vN
steps:
  - id: a
    type: type@vN
    needs: [x, y]          # optional
    if: "steps.x.outputs.flag == true"   # optional guard
    input: {k: "${{ steps.x.outputs.v }}"}   # optional refs
    retry: {max_attempts: 3}
```

Load-time validation MUST reject: unknown `needs`, unknown types,
dependency cycles, and guards outside the grammar below.

## Guard grammar (whitelisted, no eval)

`${{ }}` refs · `== != > < >= <= in` · `and or not` · literals only.
Anything else → `DefinitionError` at load.

## Runtime semantics

- `start(name, inputs, ctx, tx)` creates run + all step_runs `queued`,
  in `tx`.
- `advance_run` (called on each step completion): for every `queued`
  step whose `needs` are all `done` and whose `if:` is true, enqueue its
  job — machine steps attach as `claimed` (dispatched); for human and
  `is_external_wait` types, insert the job row `waiting` only (no kernel
  claim) and attach the step as `waiting`; wait steps additionally emit a
  metadata-only `wait.opened` outbox event (`job_id`, `type`, `step_id`,
  `run_id`).
- A step whose `if:` is false → `done` with skipped marker.
- Child job context: `actor = job:<job_id> via <parent ctx actor>`;
  `correlation_id` inherited.
- A graph MUST be able to show **multiple active nodes** — `status` per
  step_run is the source of truth; runs are not a single-cursor FSM.
  A run stays `running` while any step is non-terminal — including
  steps parked `waiting` on humans or external callbacks.

## Terminal outcome

When no step is `queued|waiting|claimed|running` the run terminalizes:

| Condition | run.status | terminal_outcome |
|---|---|---|
| all steps done, none `decision="reject"` | `done` | `succeeded` |
| a human step done with `outputs.decision == "reject"` | `done` | `rejected` |
| any step `failed` | `failed` | `failed` |
| any step `cancelled` (none failed) | `cancelled` | `cancelled` |
| any step `stalled` | `stalled` | `stalled` |

`terminal_outcome` is written in the **same transaction** that sets the
run's terminal status, together with the trigger callback below.
`rejected` is business rejection — a deliberate human verdict, not a
technical failure; it does not consume retries. `cancelled` maps to the
trigger's `on_failed` action (it is a terminal failure from the
entity's perspective). `stalled` (decision 0004) means the run's
protection key never materialized in the application — the workflow
is invalid, not erroneous; it propagates one-way (job → step → run),
downstream steps never dispatch, revival is manual, and like
`cancelled` it maps to `on_failed` for trigger purposes.

## Advance safety rules

- **Definition drift**: every run stores its definition document
  snapshot plus a canonical semantic hash at `start()` (on EVERY
  run-creation path: direct `start()`, SM `triggers_workflow`,
  protection-key shells). On every advance the live registry definition
  is re-hashed; ANY divergence in the authored document — guard text,
  input wiring, needs edges, step set/type, grace seconds — MUST
  terminalize the run `failed` in that transaction with a durable
  `failure_reason` on the run record. A run must never silently
  execute hybrid old/new logic. A definition missing from the registry
  is the extreme form of drift and terminalizes the same way rather
  than propagating into endless redelivery. Recovery is
  revert-then-resume: restore the original definition, then
  `resume_run` — completed steps are never re-enqueued, and the resume
  accepts a `failed` run with zero resumable steps (a state only drift
  produces). Runs started before snapshots existed (NULL hash) fall
  back to the legacy step-set comparison. Handler code, retry config,
  and validation-hook behavior are runtime bindings and do NOT
  drift-fail. The snapshot is the operator-facing structure authority:
  `MonitoringService.get_run` derives step structure from it
  (`structure_source` ∈ `as-run` / `current-fallback` / `unavailable`).
- **Poisoned steps**: guard evaluation and enqueue inside a finish TX
  run under their own savepoint; an exception marks that step `failed`
  (which fails the run) instead of rolling the advance back into an
  infinite re-delivery loop.

## Workflow triggers (SM → run → SM)

A state-machine transition MAY declare a typed trigger:

```yaml
triggers_workflow:
  workflow: post.wf@v1
  on_succeeded: posted            # SM action on terminal_outcome=succeeded
  on_rejected: posting_rejected
  on_failed: posting_failed  # technical failure (retry exhausted)
  failure_job: human.fix@v1  # optional human task spawned on failed
```

The run MUST record `triggered_by_entity_type/_id`, the trigger config,
and the initiating `JobContext`. On terminalization the engine applies
the matching SM action to that entity **inside the run's terminal
transaction**, then flips `callback_state` `pending → done` — the
callback is exactly-once (a rolled-back TX leaves it `pending` and
replays on next advance). Callback transitions skip the permission
guard (the initiating actor was authorized at trigger time) but still
validate the transition.

`resume_run(conn, run_id, ctx)` reopens a run whose outcome is
`rejected` or `failed`: the offending step resets to `queued`
(successful siblings stay `done`), the entity's failure-exit transition
(`repost`/`retry_post` style) applies, and the run re-executes in place.
Exactly-once: resuming a non-terminal run raises.

## Dispatch transaction

A conforming dispatcher runs `handler.run`, the job finish write, and
`advance_run` in **one transaction**; the handler's domain writes
(`ctx.uow` — never serialized into context) commit or roll back
with the job outcome. An exception → rollback; while kernel retries
remain the job stays `running`; at exhaustion it is terminalized
`failed` and the step fails (→ `on_failed`).

- Retry policy is per job type (`max_attempts`, backoff+jitter); kernel
  owns attempt counter.
- `cancel_requested` is cooperative and pre-start by default: queued
  machine jobs finish `cancelled`, running jobs drain unless their type
  opted into `cooperative_cancel` checkpoints; human/wait jobs follow
  the ownership-boundary policy (`spec/02`). The worker never
  invokes `on_cancel`; kernel must not force-kill mid-transaction.

## Resume-from-failed-step

Re-running a failed step job must not re-enqueue already-done siblings
(idempotent via step status checks).
