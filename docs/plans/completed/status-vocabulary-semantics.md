# Execution Plan: Status vocabulary semantics — engine-level rename

Date: 2026-11-30

## Status

Active — ready for implementation. Written to be self-contained: an
implementer must not need the conversation that produced it.

## Outcome

Every engine status value tells exactly one truth, and every enum value is
actually reachable. For the waiting states specifically, an observer can
tell "will progress by itself" from "stuck until an outside event" by
reading the status alone — in SQL, in specs, and in any UI built on the
data. The active states carry their own single meaning: `claimed` = owned
but not finished, `running` = executing.

This plan DOES include behavior changes beyond renaming, all pinned below:
(1) human/wait jobs are inserted as `waiting` instead of `pending`;
(2) human-task cancellation follows the pinned ownership-boundary policy
(see below) — this fixes a real deadlock gap in the current engine;
(3) a new admin release/reassign primitive for human tasks is added;
(4) phantom enum values are removed — `blocked` from jobs and
workflow_runs enums (step-level `blocked` is genuinely used but is
renamed to `waiting` like everything else, so the word `blocked`
disappears from the vocabulary entirely), `claimed` from chunks;
(5) human task completion becomes strict: `complete` and
`complete_and_transition` accept only `claimed` by that owner — the
current direct-complete-from-open path (`human.py` accepts both `pending`
and `claimed` today) is closed. This is a deliberate behavior change,
not a rename consequence: today an assignee can complete a task nobody
claimed, which bypasses first-claim-wins and leaves `claimed_by` empty
in the audit record. Clients/UI MAY perform the claim as part of the
same user-facing Complete action (the invoice_flow demo already does
exactly this — `examples/invoice_flow/src/invoice_flow/app.py` claims
inside the decision handler before completing) — that is a client
interaction pattern and does NOT weaken the engine state contract.
Anything beyond that list is out of scope.

Non-goal: this plan does not build the UI or the UI-state format. It fixes
the vocabulary those will rely on (a prerequisite identified during FlowUI
design).

## The core problem (verified against engine code)

One word, `pending`, currently carries four different meanings:

| Context | Actual meaning | Self-progressing? |
|---|---|---|
| machine job `pending` | waiting for a worker to pick up | YES — kernel claims it |
| human job `pending` | waiting for a person in the Inbox | NO — nothing automatic |
| wait job `pending` | waiting for an external callback | NO — waits for webhook |
| step `pending` | waiting for upstream steps | YES — engine advances |

Additionally, verified facts:

- Step-level `blocked` IS real and correctly used: human/wait steps are set
  `blocked` when their job is attached (`src/keelflow/engine/workflow.py:541`
  and `:565`).
- Job-level `blocked` is a phantom: the schema CHECK allows it, spec
  mentions it, defensive queries filter it — but no code path ever sets a
  job to `blocked`. Human/wait jobs are inserted as `pending` (default).
- Steps use two words for waiting (`pending` for upstream deps, `blocked`
  for human/wait) while jobs use one word (`pending`) for both — the
  layering is inverted.
- Rows use `processing` while jobs use `running` for the same concept.
- Run-level `blocked` in the schema CHECK is also unreachable; runs stay
  `running` while any step is active (see comment in workflow.py ~line 286).
- `dormant` (shell runs, decision 0004) and `skipped` (guard-false steps)
  exist in the DB schema but are missing from `spec/01-schema.md` enums.
- `terminal_outcome` in spec 01 lists only `succeeded|rejected|failed`
  while schema/spec-03 include `cancelled|stalled`.

## Target vocabulary (normative after this plan)

Non-terminal statuses split into two groups:

- **Waiting states** answer the question "will it progress by itself?":
  `queued` (yes — internal condition) vs `waiting` (no — needs an outside
  event).
- **Active states** answer "who is working on it?": `claimed` (owned, not
  finished) vs `running` (executing).

The semantics goal is precise: **each (entity, status) pair has exactly
one meaning** — not that each status word has exactly one meaning across
all entities. `claimed` carries different meanings at job level vs step
level (see the per-entity section); that is accepted and documented, not
a violation. What is forbidden is one (entity, status) pair meaning two
things — e.g. job-level `pending` meaning both "will be picked up
automatically" and "stuck until a person acts", which is the original
defect this plan removes.

| Status | Meaning — per entity where they differ |
|---|---|
| `queued` | **Will progress automatically** — waiting for turn/resource/an internal condition (worker pickup, upstream steps completing). Same meaning at every entity. |
| `waiting` | **Will NOT progress by itself** — requires an event from outside the engine (a person, an external callback, activation). Same meaning at every entity. |
| `claimed` | Job level: has an owner, not yet finished (human assignee; kernel claim fencing). Step level: dispatched (see per-entity note). Not used on chunks/runs/rows. |
| `running` | Job/chunk/row level: currently executing — a handler is actively processing it. **Run level: active, not terminal** — the run has live steps; it says nothing about whether any step is executing right now (a run whose steps all wait on humans is still `running`). These are related but distinct meanings and must be documented per-entity in spec 01 — consistent with the "(entity, status) pair" goal. |

Terminal (unchanged semantics): `done | failed | cancelled | stalled`.
`skipped` remains a step-only final status (evaluated, deliberately not
executed). `dormant` remains a run-only status for shell runs — explicitly
NOT merged into `waiting` because dormancy is a structural state (never
activated), not waiting for a business event.

### Mapping per entity

| Entity | Old → New |
|---|---|
| jobs | machine `pending` → `queued`; human/wait `pending` → **`waiting` (NEW insertion behavior)**; phantom `blocked` removed; rest unchanged |
| step_runs | `pending` → `queued`; `blocked` → `waiting`; rest unchanged (`skipped` kept) |
| workflow_runs | unreachable `blocked` removed from enum; `running`/`dormant`/terminal unchanged |
| chunks | `pending` → `queued`; **`claimed` REMOVED** — verified phantom: `chunk_claim` sets `running` directly (`storage.py` ~line 1015), no transition ever produces a `claimed` chunk; implementer must confirm no new path introduces it |
| row_status | `pending` → `queued`; **`processing` → `running`**; rest unchanged |
| outbox | unchanged (`pending`/`published`/`failed` — separate lifecycle, out of scope for rename; document as its own enum) |

### Semantic behavior changes (beyond pure rename)

1. Human-step and wait-step jobs are INSERTED with status `waiting` instead
   of default `pending` (`_enqueue_human_step`, `_enqueue_wait_step` in
   `src/keelflow/engine/workflow.py`).
2. Human task transitions are per-verb, not a blanket query update:
   - `claim`: accepts `waiting` → becomes `claimed`.
   - `complete`: accepts `claimed` (by the owner) → terminal. A task in
     `waiting` cannot be completed directly — deliberate behavior change;
     see the per-verb completion section below.
   - `complete_and_transition`: same acceptance rule as `complete` —
     `claimed` by the owner only. It shares the same status check in
     `human.py` today and must not silently diverge.
   - `release`: accepts `claimed` (by the owner) → back to `waiting`,
     or `cancelled` when the cancel flag is set (pinned policy).
   - `my_tasks` inbox listing and `tasks_escalate_overdue` WHERE clauses
     select `waiting|claimed` (was `pending|claimed`).
3. `JobService.signal`/`signal_failure` acceptance set becomes `waiting`
   ONLY (was `pending|claimed`). Rationale: a wait job has no owner and
   no claim path exists anywhere in the engine — it can never legitimately
   be `claimed`. Accepting `claimed` would bless a state that can only
   arise from corruption; the old acceptance was defensive inheritance,
   not a real case. A wait job observed in any non-terminal state other
   than `waiting` indicates a bug and should surface loudly, not be
   silently resolved.
4. Cancellation paths: statuses that transition or get flagged must use the
   new names; `JobService.cancel` queued→cancelled replaces the old
   pending→cancelled fast path. Human-task cancellation follows the pinned
   ownership-boundary policy — see "Cancellation of human tasks — PINNED
   policy" below; do not infer it from machine-job policy. External-wait
   job cancellation is pinned separately in the wait-job section below.
5. The dedup partial unique index on `(type, unique_key)` over non-terminal
   statuses must use the new non-terminal set `(queued, claimed, running,
   waiting)` — including `waiting` is critical: a human/wait job holding a
   dedup key must still dedupe.
6. `waiting_kind` is NOT a new column: kind is derivable from job/step type
   (`human.*` prefix, `is_external_wait` registration). Consumers derive;
   the engine does not duplicate it.

### Per-entity `claimed` semantics — different meanings, must not blur

Verified: `_enqueue_step` attaches a machine job to its step with step
status `claimed` immediately at enqueue time (`workflow.py` ~line 518),
BEFORE any worker claims the job. So:

- **job-level `claimed`** = an owner exists (worker/kernel claim fencing,
  or a human assignee picked up the task).
- **step-level `claimed`** = the step has been dispatched (a job exists
  and the machine is expected to produce an outcome) — it says nothing
  about whether anyone owns the job yet.

These are two different meanings of one word. The plan keeps both usages
(both are load-bearing in their own layer), but `spec/01` MUST document
them per-entity rather than presenting one shared definition — otherwise
the "one value, one truth" goal is violated inside the spec itself. When
writing the per-status semantics table in S1, give `claimed` two rows
(job-level, step-level) with distinct definitions, or rename one of them
if a clearly better word emerges during S1 — the implementer may propose
the rename there, since spec is written before code changes.

### Human task transitions — pinned targets (verified in current code)

- `release()` currently resets to `status="pending"`
  (`human.py` ~line 214) → MUST become `waiting` (the task returns to
  waiting for a person, not to an automatic queue).
- `tasks_escalate_overdue` currently resets to `status='pending'`
  (`storage.py` ~line 647) → MUST become `waiting` for the same reason;
  its WHERE clause must match `waiting|claimed` instead of
  `pending|claimed`.
- Inbox listing (`my_tasks` — `storage.py` ~line 647 region, `type LIKE
  'human.%'` queries) must select `waiting|claimed`, not `pending|claimed`.

### Strict completion — claim is mandatory, pinned rationale

**Decision (pinned 2026-11-30): completion requires claimed-by-owner.**

Rationale, in order of weight:

1. **Accountability is the deciding factor.** `claimed_by` is only ever
   written in `claim` (`human.py` ~lines 90-91); `task_update` in
   `complete` writes status and result but never ownership. Completing
   from an unclaimed task therefore leaves an audit record that cannot
   answer "who did this?" — unacceptable in an engine whose audit trail
   is a headline feature.
2. **First-claim-wins is silently nullified otherwise.** Claim exists to
   resolve contention between same-role users at task-open time.
   Completing from `waiting` bypasses that gate entirely: two users can
   both complete without knowing the other exists, and the loser only
   finds out after submitting a business decision — the worst possible
   UX. With claim-first, contention surfaces when the task is opened,
   before any work is invested.
3. **Race behavior is correct only through ownership.** The
   `claimed_by == who` check in complete is the serialized conditional
   update that makes completion safe; skipping claim means that check
   never engages (claimed_by is null and passes vacuously).
4. **Consistency with pinned ownership rules.** The reassign policy
   already pins "ownership only ever comes from a claim action" —
   direct completion would be an undocumented exception to that
   invariant.
5. **Evidence of zero cost.** The only existing consumer
   (examples/invoice_flow) already calls `claim` inside the same
   request handler before every completion path — the strict contract
   breaks no real usage; the permissive path is unused.

User-task vs role-task is NOT grounds for two semantics: for tasks
assigned to a single user, claim feels redundant because there is no
contention — but the correct place to hide that step is the client
interaction layer, not the state machine. Contract for clients/UIs:
**the client may perform claim as part of the same user-facing Complete
action** (one click → claim + complete, as the demo app does). The
engine state contract stays strict and uniform; the user experience
stays one-step. Spec and guide documentation must state this pattern
explicitly so host apps do not build awkward two-step UIs out of a
misreading of the contract.

Transaction boundary for that client pattern, pinned:

- **Each verb is independently atomic inside its caller UoW** — both
  `claim` and `complete` lock the job row and write within the caller's
  unit of work; `complete` additionally advances the owning run in the
  same UoW. This per-verb atomicity is the engine guarantee and does not
  depend on how the client composes the verbs.
- **One-click completion SHOULD execute claim + complete in the same
  caller UoW.** Splitting them into separate commits for a single user
  action buys nothing — both calls lock the same row, there is no
  parallelism benefit — and it leaves a committed intermediate `claimed`
  state if the process dies between the two commits. That state is not
  corrupt, but it is operational noise created for no reason.
- **Separate commits remain valid** — specifically for multi-interaction
  flows where the user claims when opening the task and completes in a
  later submit request. This is a sanctioned pattern, not a contract
  violation: `complete` re-locks and re-validates status and ownership,
  so any interleaving (reassign, release, cancel) surfaces as a loud,
  correct failure rather than corruption. Host apps must not read
  "SHOULD share a UoW" as forbidding claim-at-open / complete-at-submit
  flows.

### Cancellation of human tasks — PINNED policy

**Decision (pinned 2026-11-30): cancel follows ownership boundaries.**

Rationale: keelflow is a library embedded in host applications, not an
operating platform. Detecting and acting on abandoned claims is the
application's operational responsibility (leaders monitor, question,
reassign) using framework primitives. The framework's obligation is
narrower: the state machine must never deadlock and the cancel flag must
be honored at every loss-of-ownership boundary. This matches the engine's
existing machine-job philosophy ("pre-start by default; never steal work
in progress").

Rules:

1. Cancel while the human job is unclaimed (`waiting`) → terminalize
   `cancelled` immediately and advance the owning step in the same
   transaction (same pattern as the existing pending→cancelled fast path
   for machine jobs).
2. Cancel while claimed → set `cancel_requested=true` only. Never steal
   work in progress. The flag MUST be surfaced in read paths (job load,
   inbox items) so applications can display it.
3. Every loss-of-ownership path — `release()`, `tasks_escalate_overdue`,
   AND the new admin release/reassign primitive — MUST check
   `cancel_requested`: when set, the job terminalizes `cancelled` (and
   the owning step advances in the same transaction) instead of
   resetting to `waiting`.
4. Race semantics, pinned exactly (no inference needed):

   The meaning of cancel on a claimed human task is **"the task must not
   return to the pool or restart"** — it does NOT invalidate human work
   already in progress. Linearization point: the job row lock; every
   contender (cancel, complete, release, escalate, reassign) is a
   conditional update serialized on it. Outcome matrix:

   - cancel commits while unclaimed → `cancelled` immediately; any later
     complete/release is a no-op because the job is terminal.
   - cancel commits while claimed, then the claimer COMPLETES (before any
     release/escalate/reassign) → **completion wins unconditionally** —
     complete() does not check the flag at all. The human work happened in
     the real world; whether its outputs count is domain logic in
     `outputs`, not engine status. The flag becomes moot on completion.
   - cancel commits while claimed, then ANY loss-of-ownership action
     (owner release, escalate, admin release, or reassign) lands first →
     **cancel wins**: the job terminalizes `cancelled` instead of
     returning to the pool; a completion attempted afterwards
     fails/no-ops because the job is terminal.
   - no cancel flag, then reassign → `waiting` with the new assignee and
     `claimed_by` cleared (see pinned reassign semantics below).

   This mirrors machine-job philosophy (cancel is pre-start; a running
   job's completion beats the flag) with the human-task adaptation: for
   human work, "started" means claimed, so once claimed, completion
   always wins over the flag.

5. Abandoned claims (claimer never returns) are NOT a cancel concern and
   NOT an engine concern: they are resolved by application-invoked
   escalation/monitoring, exactly as before. The spec MUST state this
   boundary explicitly so future implementers do not add automatic
   timeouts or force-kill semantics for human tasks.

Required new primitive (S3): an admin release/reassign verb for human
tasks — today only the claim owner can release and leaders' only
intervention path is batch escalation, which does not cover manual
single-task intervention. This is the verb host applications need for
their manual ops menu actions. It is a loss-of-ownership path and MUST
follow rule 3 above (check the flag; terminalize + advance step when
set).

Permission, pinned: **`human.release`** — a new catalog permission in the
existing flat dotted namespace (alongside `job.cancel`/`job.signal`),
pre-registered by `InMemoryRegistry` like the other engine permissions
(`registry.py` currently pre-registers `{"job.cancel", "job.signal"}`).
The implementer does NOT invent a second permission model: no new service,
no new actor shape. The spec MUST register this permission in the catalog
section alongside the other engine permissions so unknown-permission
load-time validation covers it.

Scope enforcement, pinned exactly — because `require()` alone passes
`:own` grants WITHOUT checking the row (verified in
`src/keelflow/engine/permissions.py`: `scope_filter` only RETURNS the
scope; callers must apply it):

1. The primitive calls `require(ctx, "human.release")` first (grants:
   bare, `:all`, or `:own` all pass this gate).
2. It then resolves `scope_filter(ctx, "human.release")`:
   - scope `all` → proceed.
   - scope `own` → proceed only if the actor has a direct ownership link
     to the task: `claimed_by == user:<actor.id>` (they are the claimer)
     or `assignee == user:<actor.id>` (the task is assigned to them
     personally). Role-assignee rows (`role:*`) never satisfy `own`.
   - otherwise → PermissionError naming the permission and scope.
3. **Named scopes are not valid for single-object mutating actions — this
   is the contract for the whole engine, made explicit here.** Verified:
   `require()` accepts only `*`, bare permission, `:all`, `:own` — a
   grant like `human.release:teamlead` does not even pass the require
   gate, and the same is true of the existing `job.cancel`/`job.signal`
   actions. Named scopes have only ever been a read/list-filtering
   concept (scope_filter applied to queries), never an action
   authorization concept. S1 spec work MUST state this rule explicitly
   in spec 06 rather than leaving it implicit.

   The delegation path that already exists and MUST be documented:
   the host app owns permission issuance — it decides what goes into
   `ctx.permissions` when building the context. If a host wants
   role/team-based administration ("finance teamleads may release their
   team's tasks"), its permission-issuance layer resolves that policy
   and mints `human.release` or `human.release:all` into the ctx of
   qualifying actors. The engine never needs to know the named scope
   exists. No new delegation mechanism is designed or implied.

Note: `human.release` is deliberately distinct from task completion
permissions — completing a task remains owner-scoped behavior, while this
permission governs intervention into other people's claims.

### Cancellation of external-wait jobs — PINNED policy

Wait jobs (`wait.*`, `is_external_wait`) never have an owner at all: no
worker claims them, no human claims them. Under the rename they sit in
`waiting` from insertion until `signal`/`signal_failure` or cancel. The
pinned rule follows the same ownership-boundary logic as human tasks,
with an empty ownership set:

- A wait job is ALWAYS unowned, therefore cancel terminalizes it
  `cancelled` immediately regardless of state, and the owning step
  advances in the same transaction — consistent with the existing spec
  behavior ("cancelling an open wait terminalizes the step cancelled",
  spec/02). There is no claimed case to preserve because no claim concept
  exists for wait jobs.
- A late `signal`/`signal_failure` after cancellation is a no-op/raises
  per the existing first-signal-wins rule (terminal rows reject further
  signals), unchanged.

Test scope implication: migration test and cancellation tests must cover
the wait-job fast path (`waiting` → `cancelled` + step advance in one
TX), since — like human tasks — wait jobs have no worker delivery that
could honor a flag later.

Reassign semantics, pinned: reassigning a claimed task moves it back to
`waiting` with the new assignee (`role:` or `user:`) and clears
`claimed_by` — the new assignee must claim it like any pooled task.
Direct transfer of ownership (staying `claimed` under a new owner) is
rejected because ownership is only ever established by a claim action;
skipping the claim would break first-claim-wins accountability and the
owner-only release rule. This matches the existing escalation behavior
(assignee set, `claimed_by` cleared) — reassign is the single-task,
operator-invoked form of the same transition.

### Engine statuses vs kernel/transport statuses — do not confuse them

The rename targets ENGINE lifecycle literals in `keelflow_jobs`,
`keelflow_step_runs`, `keelflow_workflow_runs`, `keelflow_chunks`,
`keelflow_row_status`. The kernel/transport layer has its own lifecycle:

- Chancy queue states live in chancy's own tables (`keelflow_kernel_*`) —
  do not rename anything there.
- Native kernel claim logic uses engine rows but its literals are part of
  the engine lifecycle (they DO change with the rename) — inspect
  case-by-case rather than applying a blanket rule.
- `dispatch_queued` is a boolean flag, not a status — untouched.
- Outbox statuses (`pending|published|failed`) are a separate lifecycle —
  explicitly out of scope, already noted.

During the S3 grep pass, classify every matched literal before editing:
engine-lifecycle (rename) / transport-internal (leave) / unrelated word
(leave). Record the classification rule in the commit or PR description so
the reviewer can check it.

## Scope

In scope:
- `spec/00`–`spec/07` — reconcile all enums per-table; document per-status
  semantics table; fix `terminal_outcome`; document `dormant`, `skipped`.
  In `spec/01`, make the five entity status-enum tables individually
  addressable (stable headings or identifiers) so the schema/spec guard
  can map each database constraint to exactly one normative entry without
  relying on prose parsing.
- `src/keelflow/postgres/schema.sql` — CHECK constraints per table.
- `alembic/` — one migration: constraints + data rewrites (see below).
- `src/keelflow/sdk/specs.py` `JobStatus` — rename members (python enum
  renames are compile-breaking; let the compiler find all call sites).
- All engine code: `workflow.py`, `human.py`, `enqueue.py`, `bulk.py`,
  `worker.py`, kernels (`native_kernel.py`, `sqlite_kernel.py`,
  `chancy_kernel.py`), `reconcile.py`, `monitoring.py`, `diagram.py`,
  `statemachine.py` where statuses appear.
- `src/keelflow/postgres/storage.py` — every status literal in queries.
- `src/keelflow/admin/app.py`, `src/keelflow/mcp/` — read paths.
- `tests/`, `examples/` — full update.
- `docs/guide.md`, `README.md` — user-facing docs.

Out of scope: FlowUI implementation; the UI-state format spec (a later
document will map these enums into the universal presentation vocabulary —
with correct engine semantics that mapping becomes mechanical); any change
to outbox lifecycle; business outcome vocabulary (`outputs.decision`).

## Data migration requirements (alembic revision)

Existing databases are disposable/unreleased at this stage — the migration
does NOT need to preserve arbitrary existing rows. For each table the
revision states explicitly which operation it performs (rewrite in place,
truncate, or purge). Where rows are rewritten in place, the target mapping
is:

1. `keelflow_jobs`: `pending` → `waiting` WHERE type LIKE 'human.%' OR type
   LIKE 'wait.%'; remaining `pending` → `queued`. `processing` n/a.
2. `keelflow_step_runs`: `blocked` → `waiting`; `pending` → `queued`.
3. `keelflow_chunks`: `pending` → `queued`; `claimed` removed from the
   CHECK constraint (no data rewrite needed — no row can hold it).
4. `keelflow_row_status`: `pending` → `queued`; `processing` → `running`.
5. CHECK constraints are replaced per table with the exact target enums.
   Drop the old status CHECK constraints before any rewrite/purge that would
   violate them; install the new constraints after data handling. The
   chosen operation per table (rewrite/truncate/purge) MUST be stated
   explicitly in the revision and exercised in the migration test. Fresh
   `init-db` and `upgrade-db` must converge on the same schema. Do not add
   a compatibility path for mixed-version workers.
6. Partial unique index on dedup keys: drop + recreate with the new
   non-terminal set `(queued, claimed, running, waiting)`.
7. Recreate each affected partial index explicitly; `CREATE INDEX IF NOT
   EXISTS` does not update an existing index definition:
   - `ix_jobs_claim`: predicate `status = 'queued'` (was `pending`).
   - `ix_jobs_native_claim`: predicate `status = 'queued' AND
     dispatch_queued` (was `pending AND dispatch_queued`).
   - `ux_jobs_unique_key`: non-terminal set includes `waiting`; `queued`
     replaces `pending`, and the phantom `blocked` member is removed.
   - `ix_jobs_assignee`: predicate `status IN ('waiting','claimed')` —
     human Inbox work is not part of the automatic `queued` dispatch path.
   `ix_jobs_key` (`running`) and `ix_runs_dormant` (`dormant`) are
   unaffected. The callback/outbox `pending` status is a separate
   lifecycle and remains unchanged.

Implementation detail: `init-db` (fresh) and `upgrade-db` (existing) must
both produce the identical final state — the schema.sql file gets the new
enums directly, the alembic revision carries the migration for existing
databases.

## Approach — task order

### S1. Spec reconciliation first (document authority before code)

Rewrite per-table enums in `spec/01-schema.md`, add a per-status semantics
table (meaning, who sets it, terminal?, self-progressing?) — with separate
rows for job-level vs step-level `claimed` per the per-entity note above.
Update `spec/02` and `spec/03` lifecycle text, fix `terminal_outcome`,
document `dormant`/`skipped`, and write the pinned human-task cancellation
policy (ownership boundaries; abandoned claims are application-owned) into
the lifecycle spec. Update `spec/07` conformance wording. This is the
authority the code changes follow.

### S2. SDK enum + schema + migration

Rename `JobStatus` members; rewrite schema.sql; write the alembic revision
with data rewrites. Positive proof: fresh `init-db` and `upgrade-db` from a
pre-change database converge to identical schema; negative proof: inserting
an invalid status fails.

### S3. Engine semantics

Insertion behavior for human/wait jobs (`waiting`); all lifecycle
transitions; every query literal; kernel adapters; reconcile sweep. Update
`diagram.py` color mapping (it already keys on status names).

### S4. Tests + examples + docs

Full grep-driven update of tests and examples; verify the entire suite.
Update `docs/guide.md` and `README.md` status references. Guide updates
must include the client-side completion pattern: claim may be performed
inside the same user-facing Complete action (cite the invoice_flow
decision handler as the reference implementation) so host apps do not
build two-step UIs out of a misreading of the strict contract.

**Example audit for contract bypass (explicit requirement, not covered
by the grep pass):** examples must not complete human tasks through
direct engine-table writes. Verified violation: the `human.posting_fix`
branch in `examples/invoice_flow/src/invoice_flow/app.py` (~lines
336-341) issues a raw `UPDATE keelflow_jobs SET status='done'` — no
status check, no ownership check, no claim requirement, `claimed_by`
never written. This bypasses exactly what strict completion exists to
enforce, and it sits in the example host apps copy. The grep-driven
pass will NOT catch it (the literals are valid status names), so the
audit must look for raw `UPDATE keelflow_jobs` / `keelflow_step_runs`
statements in examples.

That branch exists because the demo needs "complete the task AND resume
the failed run atomically" — a real need. The sanctioned composition,
requiring no new engine verb: both `human.complete` and
`wf.resume_run`/`resume_step` accept the caller's UoW, so the example
must claim + complete + resume within one caller transaction — service
calls in sequence, same UoW, commit once. The example must be rewritten
to that composition. If the implementer finds a technical reason the
composition cannot achieve the atomicity the branch needs (e.g. resume
rejects the run state reachable at that point), the alternative is a
**documented sanctioned exception**: the raw path stays only with a
written rationale in the example README and a comment at the write site
naming why the service layer cannot express it — plus a plan-linked
follow-up. Silent bypass is not an acceptable third option.

## Risks and recovery

- **Whack-a-mole literals.** Statuses are string literals scattered in SQL,
  not just the enum. Mitigation: rename the Python enum FIRST so mypy/
  compile errors enumerate most call sites, then grep `pending`/`blocked`/
  `processing` exhaustively as a separate pass — both passes are required,
  neither suffices alone.
- **Chancy kernel mirroring.** Chancy has its own job states; the engine
  mirrors them. Verify no chancy-side filtering depends on engine literals.
- **In-flight data semantic flip.** Existing rows need not be preserved:
  the library is not yet in use, so the migration may force-rewrite or
  purge legacy data as needed. Mixed-version deployments (old worker + new
  code) are NOT supported during migration; document that workers must be
  stopped during the upgrade.
- **Spec/schema divergence recurring.** The root cause of the original
  drift is enums living in multiple places. Mitigation: spec 01 gains an
  authoritative status-enum table per entity, and an S2 guard reads the
  actual PostgreSQL CHECK constraints for `keelflow_jobs`,
  `keelflow_workflow_runs`, `keelflow_step_runs`, `keelflow_chunks`, and
  `keelflow_row_status`, then compares each exact allowed-value set with
  its corresponding spec table entry. A shared `JobStatus` enum is not an
  acceptable substitute because the per-table enums differ. Positive proof:
  all five live constraints match. Negative proof: mutate/remove one
  expected enum member in a temporary schema and assert the guard fails
  with the table and expected/actual values.
- **Rollback:** alembic downgrade restores constraints and applies
  reverse rewrites **per entity** — the mappings differ and must not be
  merged:
  - `keelflow_jobs`: `waiting` → `pending` for `human.*`/`wait.*` types;
    `queued` → `pending` for everything else.
  - `keelflow_step_runs`: `waiting` → `blocked` (only human/wait steps
    ever hold `waiting`, since machine steps progress queued→claimed);
    `queued` → `pending`.
  - `keelflow_chunks` / `keelflow_row_status`: `queued` → `pending`;
    rows `running` that originated as `processing` cannot be
    distinguished from genuinely-started rows — accepted as lossy.
  Rows already terminalized through the new cancellation paths cannot be
  un-terminalized — downgrade is best-effort, consistent with alpha-stage
  expectations and the disposable-data posture above.

## Progress

- [x] S1 spec reconciliation
- [x] S2 SDK enum + schema + migration
- [x] S3 engine semantics
- [x] S4 tests + examples + docs

## Decisions

- 2026-11-30: Engine-level rename chosen over contract-layer-only
  normalization (user decision). Project is alpha — breaking change is
  acceptable and cheapest now.
- 2026-11-30: `dormant` stays a distinct run status; `skipped` stays a
  distinct step status (recommended in analysis, not objected).
- 2026-11-30: `waiting_kind` derived from type, not stored.
- 2026-11-30: `claimed` documented per-entity (job-level owner-exists vs
  step-level dispatched) rather than unified; implementer may propose a
  rename of one usage during S1 if clearly better.
- 2026-11-30: release/escalate reset human tasks to `waiting`.
- 2026-11-30: human-task cancellation follows ownership boundaries
  (pinned): unclaimed → terminalize immediately; claimed → flag only,
  honored at every loss-of-ownership boundary (owner release, escalation,
  admin release, reassign); abandoned claims are application-owned
  operations, not an engine concern.
- 2026-11-30: S3 includes an admin release/reassign primitive for human
  tasks so applications can build manual intervention actions. Reassign
  moves the task back to `waiting` with the new assignee and clears
  `claimed_by` (no direct ownership transfer; ownership only comes from
  a claim). Permission: `human.release` in the existing flat catalog,
  enforced via `DefaultPermissionService`; `:own` = direct ownership link
  (claimed_by or user-assignee). Named scopes are not valid for
  single-object mutating actions anywhere in the engine — the host
  resolves such policy at permission-issuance time and mints
  bare/`:all` grants into `ctx.permissions` (spec 06 to state this rule
  explicitly).
- 2026-11-30: wait-job cancellation pinned: wait jobs are always unowned,
  so cancel terminalizes them immediately regardless of state, with the
  owning step advanced in the same transaction — consistent with existing
  spec behavior; late signals on terminal jobs are rejected as before.
  Signal acceptance is `waiting` only — no claim path exists for wait
  jobs, so `claimed` is impossible in a correct engine and must not be
  silently accepted.
- 2026-11-30: strict completion pinned: `complete` and
  `complete_and_transition` accept only `claimed` by that owner — the
  direct-complete-from-open path is closed deliberately (audit
  accountability, first-claim-wins, race correctness, consistency with
  ownership invariants). Clients/UI may claim inside the same user-facing
  Complete action; the engine state contract stays strict and uniform.
- 2026-11-30: client transaction guidance pinned: each verb independently
  atomic in its caller UoW; one-click claim+complete SHOULD share one
  UoW; multi-interaction claim-at-open/complete-at-submit flows are
  sanctioned separate commits.
- 2026-11-30: examples must not bypass strict completion via direct
  engine-table writes; the invoice_flow posting-fix branch is rewritten
  to the service composition (claim + complete + resume in one caller
  UoW) or documented as a sanctioned exception with written rationale —
  silent bypass is not acceptable.

## Validation

- Compile/mypy clean after enum rename — first sweep completeness proof.
- Grep proof: zero remaining `pending`/`blocked`/`processing` literals
  **in the renamed engine lifecycle columns** (jobs/step_runs/runs/chunks
  status, row_status status) outside migration files and spec history
  notes. The following are intentional exceptions that must remain
  unchanged and are excluded from the proof: the outbox lifecycle
  (`pending|published|failed`), `callback_state` values (its `pending`
  is a callback lifecycle, not a work-item status), kernel/transport
  internals per the classification rule, and `dispatch_queued` (a
  boolean, not a status).
- Fresh init-db == upgraded schema (dump comparison or constraint query).
- Full pytest suite passes; specifically human-task, wait-step,
  cancellation, dedup, and resume test files.
- Strict completion proofs: negative — `complete` on a `waiting` task
  raises even when the actor is the correct assignee (both `complete`
  and `complete_and_transition`); positive — claim then complete by the
  same owner succeeds; negative — complete by a non-owner after another
  user claimed raises PermissionError.
- Example contract proofs: positive — every example task-completion
  path routes through `HumanTaskService` (claim + complete through the
  service layer, complete+resume composed in one caller UoW for the
  fix-up flow); negative — no raw `UPDATE keelflow_jobs` or
  `keelflow_step_runs` completion writes remain in `examples/` except
  inside a documented sanctioned exception with written rationale (zero
  such exceptions expected at completion time).
- Migration test: exercise the revision's stated operation per table
  (rewrite/truncate/purge) on a pre-change database; for rewritten rows,
  verify the target mapping lands correctly; prove the post-upgrade schema
  converges with fresh init-db. Per-row preservation of arbitrary legacy
  data is NOT required — data is disposable at this stage.
- Per-table schema/spec enum guard from S2 queries all five PostgreSQL
  CHECK constraints and compares exact sets against the corresponding
  normative entries in spec 01. Positive proof: all match. Negative proof:
  a temporary schema with one missing/extra status is rejected with a
  diagnostic naming the table and expected/actual values; comparing only
  the shared SDK `JobStatus` enum does not satisfy this gate.

## Result

(to fill after implementation)

## Result

Completed 2026-12-02. Full test suite green (359 passed, 1 skipped,
`--kernel=native`) after implementation and two soak-driven hardening
follow-ups. Evidence:

- `tests/test_schema_spec_guard.py` — per-table live-CHECK-vs-spec-01
  enum guard (positive + negative proof) plus init-db/upgrade-db
  convergence.
- `tests/test_alembic_upgrade.py` — upgrade rehearsal from revision
  0006 with per-entity rewrite probes (human/wait jobs → waiting,
  machine jobs → queued, step blocked → waiting, chunk/row pending →
  queued, row processing → running) and legacy-status rejection
  negative proofs. Revision 0001 frozen at the pre-rename DDL so
  rehearsal exercises tightening migrations for real.
- `tests/test_human_sm.py` — strict completion contract
  negative/positive proofs + human cancel ownership boundaries.
- Examples migrated to the sanctioned claim+complete composition;
  invoice_flow posting_fix rewritten off raw engine-table writes.
- Soak validation (multi-hour, all 5 apps + 3-flow stress driver +
  chaos): invoice oracle 100% clean in the final run; remaining
  violations traced to a pre-existing rescue-cancel step-advancement
  bug (fixed in 03ef4ce) and soak-infra artifacts (cross-kernel
  registries, startup connection flood), both documented in
  docs/reliability.md deployment contracts.
- Incidental reliability findings fixed along the way: schema-migration
  lock pileup (advisory-lock serialization in schema.py) and
  idle-in-transaction zombie hazard (documented server-side
  mitigation).

