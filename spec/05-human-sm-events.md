# keelflow spec — human tasks, state machines, events

## Human tasks

`human.*` job types reuse `keelflow_jobs`. Semantics:

- `assignee` = `user:<id>` or `role:<name>`; unassigned rows are
  visible to anyone (per `my_tasks` filter).
- `my_tasks(conn, actor, roles)` → open tasks for actor + roles.
  Tasks claimed by the actor are always included, even when the
  assignee is a role the actor lacks (a claimer must see what they
  claimed in order to complete it).
- `claim(conn, job_id, actor, roles)` — first claim wins (`FOR
  UPDATE` + null check); second claimant gets `PermissionError`.
  Claimed-by recorded as `user:<id>` in `claimed_by`. The assignee is
  enforced: `user:<id>` tasks only claimable by that user; `role:<name>`
  tasks only by an actor holding that role (via `roles`); unassigned
  tasks by anyone.
- `complete(conn, job_id, actor, result, roles)` — only claimant (or
  unclaimed) may complete; the task assignee is always enforced, so
  `role:<name>` requires a matching trusted role even when unclaimed.
  Only `pending`/`claimed` tasks may be completed. Sets `done` + `result`, then unblocks the
  owning step via `on_job_finished`, **inside the caller's TX**.
- `complete_and_transition(conn, job_id, actor, decision, ctx, roles)` — for
  SM-created tasks whose payload carries `sm_actions`; completes the
  task AND applies the mapped SM action in one TX (a rejected decision
  can't leave the task done while the entity stays put).
- `decision: "reject"` in a workflow-step result makes the run
  `terminal_outcome=rejected` (business rejection, `03-workflow.md`).
- `release(conn, job_id, actor)` — claim owner returns a claimed task
  to `pending`/`claimed_by=NULL` (e.g. the claimer went away).
- `due_at`: `ui.due_in_seconds` on the task spec sets an SLA deadline
  at insert; `escalate_overdue` treats any task past `due_at` as
  overdue regardless of `older_than_days`.
- Escalation: `escalate_overdue(conn, older_than_days, to_role)`
  reassigns stale open tasks to `role:<to_role>` — `due_at`-overdue
  tasks, or tasks older than `older_than_days` when `due_at` is unset.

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
