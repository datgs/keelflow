# keelflow spec — human tasks, state machines, events

## Human tasks

`human.*` job types reuse `keelflow_jobs`. Semantics:

- `assignee` = `user:<id>` or `role:<name>`; unassigned rows are
  visible to anyone (per `my_tasks` filter).
- `my_tasks(conn, actor, roles)` → open tasks for actor + roles —
  statuses `waiting|claimed` plus the per-task `cancel_requested`
  flag so applications can display pending cancellations.
  Tasks claimed by the actor are always included, even when the
  assignee is a role the actor lacks (a claimer must see what they
  claimed in order to complete it).
- `claim(conn, job_id, actor, roles)` — accepts `waiting` → `claimed`;
  first claim wins (`FOR UPDATE` + null check); second claimant gets
  `PermissionError`. Re-claiming a task you already own is an
  idempotent no-op (the one-click client pattern re-claims inside the
  Complete action). Claimed-by recorded as `user:<id>` in
  `claimed_by`. The assignee is enforced: `user:<id>` tasks only
  claimable by that user; `role:<name>` tasks only by an actor holding
  that role (via `roles`); unassigned tasks by anyone.
- `complete(conn, job_id, actor, result, roles)` — accepts ONLY
  `claimed` **by the completing user** (`claimed_by == user:<id>`).
  Completing a task nobody claimed (`waiting`) raises even when the
  actor is the correct assignee — this is deliberate: ownership is
  only ever established by a claim action, `claimed_by` is the audit
  record of who did the work, and first-claim-wins is the contention
  gate. The task assignee is always enforced. `complete` never checks
  `cancel_requested`: once claimed, completion wins unconditionally
  (see `02-job-lifecycle.md` — the human work happened in the real
  world). Sets `done` + `result`, then unblocks the owning step via
  `on_job_finished`, **inside the caller's TX**.
- `complete_and_transition(conn, job_id, actor, decision, ctx, roles)` — for
  SM-created tasks whose payload carries `sm_actions`; completes the
  task AND applies the mapped SM action in one TX (a rejected decision
  can't leave the task done while the entity stays put). Same strict
  acceptance rule as `complete` — `claimed` by that owner only.
- **Client interaction contract**: the engine contract is strict and
  uniform, but the client MAY perform the claim as part of the same
  user-facing Complete action (one click → claim + complete, as the
  invoice_flow demo does in its decision handler). Host applications
  must not build awkward two-step UIs out of a misreading of the
  strict contract. Transaction guidance: each verb is independently
  atomic in its caller UoW; one-click completion SHOULD run
  claim + complete in the same caller UoW (no parallelism benefit in
  splitting, and a crash between separate commits leaves a committed
  intermediate claim); multi-interaction claim-at-open /
  complete-at-submit flows are a sanctioned use of separate commits —
  `complete` re-locks and re-validates, so any interleaving (reassign,
  release, cancel) surfaces as a loud, correct failure.
- `decision: "reject"` in a workflow-step result makes the run
  `terminal_outcome=rejected` (business rejection, `03-workflow.md`).
- `release(conn, job_id, actor)` — claim owner returns a claimed task
  to `waiting`/`claimed_by=NULL` (e.g. the claimer went away).
  Loss-of-ownership boundary: when `cancel_requested` is set, the
  task terminalizes `cancelled` (advancing the owning step in the
  same TX) instead of returning to the pool.
- `release_as_admin(conn, job_id, ctx)` / `reassign(conn, job_id, ctx,
  assignee)` — operator intervention primitive for manual single-task
  actions. Requires the `human.release` permission: `require` first,
  then scope resolution — `:all` unrestricted; `:own` requires a
  direct ownership link (`claimed_by` or `assignee` equals
  `user:<actor.id>`; role-assignees never satisfy `own`). Admin
  release moves the task back to `waiting` with `claimed_by` cleared.
  Reassign moves it back to `waiting` with the NEW assignee
  (`user:` or `role:`) and `claimed_by` cleared — direct ownership
  transfer is rejected because ownership only ever comes from a claim
  action. Both are loss-of-ownership boundaries: a set
  `cancel_requested` terminalizes `cancelled` (advancing the owning
  step in the same TX) instead.
- `due_at`: `ui.due_in_seconds` on the task spec sets an SLA deadline
  at insert; `escalate_overdue` treats any task past `due_at` as
  overdue regardless of `older_than_days`.
- Escalation: `escalate_overdue(conn, older_than_days, to_role)`
  reassigns stale open tasks (`waiting|claimed`) to `role:<to_role>` —
  `due_at`-overdue tasks, or tasks older than `older_than_days` when
  `due_at` is unset. Loss-of-ownership boundary: tasks carrying
  `cancel_requested` terminalize `cancelled` (each advancing its
  owning step in the same TX) instead of being reassigned.

## Entity state machine

`transition(entity, action, ctx, tx)` MUST, in `tx`:

1. `INSERT … ON CONFLICT DO NOTHING` then `SELECT … FOR UPDATE` — two
   concurrent first transitions serialize on the row lock; default
   state = definition's `initial`.
2. Find transition `(from=current, action)` — missing → `ValueError`.
3. If `guard.permission` — `ctx.require(perm)` → `PermissionError`.
   The string MUST be registered via `Registry.register_permission`
   before `register_state_machine`; an unknown permission fails at
   load time, not as a silent 403 (`06-context.md`).
4. Upsert `keelflow_entity_state` (state=to, version+1).
5. `creates_job` → insert job row (+ kernel job unless `human.*`),
   `assignee` from `guard.assignee_role`, payload carries
   `sm_actions` from `guard.sm_actions` when present.
6. `triggers_workflow` → create run + step_runs + `advance_run`,
   persisting trigger metadata for the terminal callback
   (`03-workflow.md`).

An internal variant skips step 3 (permission guard) — used by
workflow-trigger callbacks and `resume_run`, where the initiating
actor was already authorized. Transition validity still applies.

`allowed_actions(entity, actor)` returns actions the actor may take
from current state (guard-filtered).

## Events (transactional outbox + publish-time fan-out)

- `EventBus.publish(tx, event_type, payload)` — INSERT the outbox fact
  row AND one job row per declared subscriber in the caller's TX
  (decision 0002). Rollback → neither fact nor jobs exist
  (invariant #1). There is no dispatcher: reactions are jobs with
  their own retry/timeout/DLQ.
- Subscriber mapping is static: `register_event_fanout(event_type,
  [job_types])` with registration-time validation; wildcard `"*"` merges
  into every event. Reaction payload = `{event_type, outbox_id, event}`;
  dedup key = `ev:{event_type}:{outbox_id}:{job_type}` — republishing
  the same fact cannot duplicate a non-terminal reaction.
- Engine-emitted events (`job.enqueued`, `job.scheduled`, `wait.opened`)
  insert facts directly and do not fan out; applications publish domain
  events for reactions.

## Cross-database relay (decision 0003)

For applications that cannot share a transaction with the engine
database, Keelflow owns the application outbox contract and the relay:

- Contract: `keelflow_app_outbox(intent_id pk, type, payload,
  created_at, acked_at)` in the APPLICATION database;
  `write_intent(cursor, type, payload)` inside the business
  transaction.
- Relay ordering: engine transaction (dedup record + fact + fan-out
  jobs, all-or-nothing) commits FIRST, ack second. Crash in between
  redelivers; `keelflow_intent_dedup` (engine database) absorbs it even
  after jobs turn terminal — durable idempotency beyond the
  non-terminal dedup window.
- Failure mode is visible backlog, never loss: outbox lag (unacked
  count, oldest age) is the primary health signal. Prune only acked
  rows past a horizon, on every pass including empty ones.
