# Execution Plan: Definition snapshot + semantic drift hash

Date: 2026-12-01

## Status

Completed 2026-12-02. Self-contained: no conversation context
required. The status vocabulary rename plan
(`status-vocabulary-semantics.md`) is COMPLETED — status names in this
document use the new canonical vocabulary where relevant.

## Outcome

Every workflow run carries an immutable snapshot of the workflow
definition it was started with, plus a hash of that definition's canonical
serialization. As a result:

1. An operator (or any UI) can reconstruct the exact structure a run was
   started with — steps, types, `needs`, `if:` guards, input templates —
   even after the registry definition has been edited or removed.
2. Definition drift detection is semantic, not structural-only: today
   `advance_run` fails the run only when the *step set* diverges; after
   this plan, any change to the workflow definition document (guard
   edits, input rewiring, needs rewiring) also terminalizes the run
   `failed` for drift instead of silently executing hybrid logic.
   Scope is deliberately limited to what `WorkflowDefinition` owns —
   see design decision 2.

Non-goals: definition versioning (immutable versioned definitions with a
version store) — this plan is the cheap, correct subset; versioning may
replace it later without data migration pain since snapshots are
self-contained. UI implementation — this plan ships the data; FlowUI
consumes it.

## Context (verified facts)

- `keelflow_step_runs` snapshots only `step_id` and `type` at `start()`
  (`src/keelflow/postgres/storage.py` `step_runs_insert`) — no `needs`,
  no guards, no input templates. The as-run structure is not
  reconstructible from the database alone.
- Definitions are re-read from the registry on every advance; drift
  detection compares only step sets (`spec/03-workflow.md` advance
  safety rules). Non-structural edits (guard/input/retry changes with the
  same step ids) execute hybrid old/new logic undetected.
- Definitions may be YAML-loaded or code-built; both are Python dataclass
  objects in the registry (`src/keelflow/sdk/specs.py`,
  `src/keelflow/compiler/loader.py`).

## Design (pinned decisions)

1. **New columns on `keelflow_workflow_runs`:**
   - `definition_snapshot JSONB` — the definition as-loaded at
     `start()` time, projected from the registry spec object (NOT copied
     from YAML source files — code-built definitions must produce the
     identical canonical form).
   - `definition_hash TEXT` — hash of the canonical serialization.
   - `failure_reason TEXT` — durable diagnostic written at
     terminalization when the failure cause is not already recorded
     on a step row. REQUIRED for drift failures (both hash-mismatch
     and definition-removed), which fail no step and would otherwise
     surface as a bare unexplained `failed` to operators. Log output
     alone is insufficient — the reason must live in the run record
     and be readable through the run-detail API. `terminal_outcome`
     stays `failed` for drift: a distinct `drifted` outcome was
     considered and rejected — enum changes are breaking for trigger
     mapping and consumers, while the semantic need (explaining why)
     is fully served by the text field. Lifecycle: `run_reopen`
     clears `failure_reason` to NULL in the same write that flips
     the run back to running — a stale drift diagnostic must not
     survive a successful resume into a running or completed run;
     if the advance re-drifts, the terminalization writes a fresh
     reason in that same transaction.
   - Snapshot payload includes `format_version` as envelope metadata
     (NOT part of the hashed input — see decision 4 below).
2. **Snapshot scope is exactly what `WorkflowDefinition` owns.**
   The snapshot covers `name` and `steps` (id, type, input, needs,
   if_expr) plus plain-data workflow fields. It does NOT cover retry
   policies or other job-type configuration, and does NOT cover state
   machine triggers. Rationale: the unit of drift is the unit of
   authorship — editing a workflow YAML is one act; changing a job
   type's retry is a code deploy affecting every workflow that uses it.
   The critical drift cases (guard edits, input rewiring) live inside
   `WorkflowDefinition` and are fully covered. Consequence, stated in
   the spec: job-type configuration is outside the hash, so changes
   apply to in-flight runs — but HOW they apply is per-field, not
   wholesale: retry resolution is split between enqueue-frozen budget
   and live-registry backoff (decision 15), and timeout applies from
   the job-type spec current at dispatch time (read per-execution in
   the worker). None of this is frozen by the snapshot — which is
   usually desirable (a policy fix reaches in-flight work).
3. **Snapshot is a document projection, not a Python-object
   serialization.** Two fields are excluded because they are runtime
   objects, not portable data: `inputs_schema` (a Pydantic class) and
   `validation_hook` (a callable). These are code — changing them is a
   deploy — and are documented as outside drift detection.
   `validation_grace_seconds` is plain data and is included when set.
   The round-trip gate is therefore: project(spec object) → canonical
   JSON → reparse → equality over data fields — not equality of the
   original Python object.
4. **Canonical serialization is a first-class artifact.** One serializer
   module (e.g. `src/keelflow/engine/defn_snapshot.py` or compiler-side —
   implementer chooses the better home) produces canonical JSON: stable
   key ordering, no whitespace dependence. The hash input is the
   canonical serialization of the definition DATA ONLY — envelope
   metadata (`format_version`) is excluded, so future envelope changes
   never invalidate in-flight hashes. Rule pinned for future format
   changes: any change to the canonical serialization is a breaking
   change that must be handled explicitly in that release (re-hash
   policy or accepted in-flight failure with clear diagnostic) — no
   silent automatic migration. Today there is only format v1.
   Boundary stated in the spec: the snapshot does not freeze handler
   code — drift detection covers definition data, not the behavior of
   the Python handler behind a job type.
5. **Drift detection upgrade:** on every advance, compute the current
   registry definition's hash and compare with the run's stored hash.
   Mismatch → terminalize run `failed` with a drift diagnostic naming
   the run and workflow — replacing the current step-set comparison
   (redundant once the hash covers step ids). Runs started before this
   change (NULL hash) keep the legacy step-set behavior — see migration
   note.
6. **Missing definition is drift (bug fix bundled):** if
   `registry.workflow()` raises because the definition was removed from
   the registry, `advance_run` must treat this as drift — terminalize
   the run `failed` with a "definition no longer registered" diagnostic
   instead of propagating the exception. Today this exception propagates
   out of the finish transaction, redelivery replays it forever, and the
   run is stuck `running` permanently — a pre-existing bug this plan
   fixes on the same path.
7. **NULL fallback for pre-existing runs:** runs with NULL snapshot use
   the registry definition for display with an explicit
   "structure is current-definition, not as-run" flag in any consumer.
8. **Visibility note (documented decision, not a side effect):** reading
   a run detail now exposes the workflow's structure — guard logic and
   input wiring — to whoever can read runs. Accepted for the operator
   console posture; must be stated in spec/docs.
9. **Behavior change acknowledgment:** upgrading drift detection to
   semantic level means definition edits that are currently "safe"
   (guard tweaks on in-flight runs) will fail those runs after this
   change. This is intentional — hybrid execution is worse than a loud
   failure — and matches the spec's existing fail-fast drift philosophy.
   Alpha-stage acceptable.
10. **Drift failure keeps the normal trigger-callback contract.**
    Drift terminalization goes through `_finish_run` like any other
    failure: the run's configured `on_failed` transition fires on the
    triggering entity in the same transaction. Callbacks resolve
    through the *state machine* registry, not the workflow registry,
    so a missing/edited workflow definition does not by itself break
    the callback. (A missing state machine or failure-job type making
    the callback raise is a pre-existing edge, out of scope.)
    Validation must prove: drift-failed run with a trigger configured
    → entity receives the `on_failed` transition.
11. **Jobs already dispatched are not cancelled on drift.** Drift
    terminalizes the run *record* — machine jobs already dispatched
    (whether still `queued`, `claimed`, or `running`) complete or fail
    naturally, and their completion settles the step row but cannot
    advance the run further (`advance_run` no-ops on a non-running
    run). Human/wait tasks parked in assignees' queues are NOT
    recalled: they become orphaned completions visible in ops views.
    No external effect is rolled back. Rationale: cancellation is
    ownership- and side-effect-sensitive; silently killing in-flight
    work is worse than a terminal run with completed leaf work. This
    must be stated in the spec so operators understand what a
    drift-failed run does and does not stop.
12. **Drift recovery is revert-then-resume — and `resume_run` is
    loosened for exactly this case (user decision).** Verified
    contradiction in current code: `resume_run` requires
    `steps_resumable` to return at least one failed/rejected step
    (`workflow.py:179-183`), but pure drift failure marks no step
    failed — a drift-only run today could never resume. Key fact that
    makes the loosening safe: `terminal_outcome='failed'` with zero
    resumable steps can ONLY arise from drift failure (every other
    failure path marks its step failed). Therefore: when the run is
    resumable-failed and no resumable steps exist, `resume_run` no
    longer raises — the reset loop is a no-op, `run_reopen` flips the
    run back to running, and `advance_run` re-compares hashes. Hash
    matches (operator reverted the definition) → the run proceeds
    with all completed work intact — no replay of successful
    machine steps, which is the whole point of durable execution.
    Hash still differs → the run fails again on the same diagnostic.
    This must be tested both ways.
13. **Run-detail API exposes the snapshot — `MonitoringService` is
    the operator-facing contract.** `MonitoringService.get_run` is
    the read surface ops UIs and FlowUI consume; it MUST implement
    the full contract, not merely pass columns through:
    - step structure (`needs`, and future guard/input display
      fields) sourced from the snapshot when present, falling back
      to the live registry only for NULL-snapshot legacy runs;
    - `structure_source` — `"as-run"` | `"current-fallback"` |
      `"unavailable"` (NULL snapshot AND the registry definition
      missing);
    - `definition_snapshot` and `failure_reason` present in the
      response.
    `WorkflowService.get_run` is updated to the same structure
    sourcing (it is the SDK-facing variant), but the contract is
    pinned and tested on `MonitoringService`. Consumers never
    reconstruct structure by joining step_runs with the live
    registry themselves.
14. **Protection-key validation resolves at dispatch from the live
    registry — with per-element precision.** Per-dispatch validation
    reads the hook and grace from the current registry definition
    (`worker.py:771-775`). Consequences, stated exactly in the spec:
    - `validation_hook` is a callable — code, outside the hash
      (decision 3). Deploying a hook change affects in-flight runs
      WITHOUT triggering drift. This is consistent with handler code
      being outside drift coverage.
    - `validation_grace_seconds` IS plain data inside the snapshot
      and hash (decision 3) — changing it in the definition document
      drifts the run at the next advance, even though already-
      dispatched jobs continue under whichever grace was live when
      they validated. These two facts coexist deliberately: the hash
      guards the authored document; dispatch behavior uses the live
      registry. The spec must state both so neither is a surprise.
15. **Retry resolution is per-field, not wholesale current-registry —
    wording correction.** Decision 2's consequence is stated too
    broadly. Verified: `max_attempts` is frozen onto the job row at
    enqueue (`workflow.py:515` etc.) and the claim-budget check reads
    the row (`worker.py:319-335`), while the backoff delay
    (base/backoff/jitter) is computed per-retry from the live registry
    spec (`worker.py:839-847`). The spec must say per-field: attempt
    budget is fixed at enqueue; retry timing follows the current
    registry. Neither is covered by the hash — consistent with
    decision 2 — but the documentation must be accurate about which
    is which.
16. **Protected job dispatching with a missing workflow definition
    defers — never terminalizes, never runs.** Verified edge: for a
    protection-key workflow step, validation looks up the workflow
    definition in the registry at dispatch time (`worker.py:771`); a
    missing definition raises before validation can run. Pinned
    behavior: this is treated under the existing decision-0004 rule
    for hook errors — defer the job without deadline pressure (no
    stall, no failure, handler never runs). Rationale: validation
    cannot be honestly performed without the hook, and any terminal
    outcome would be false evidence in either direction. Operator
    recovery: restore the definition (job proceeds on next dispatch),
    or cancel/rescue the orphaned job manually. This edge is
    pre-existing and independent of drift, but decision 11's promise
    ("dispatched jobs complete or fail naturally") is narrowed
    accordingly: jobs dispatched from a since-deleted protection-key
    workflow defer rather than complete naturally. The deferral path
    must log loudly so the orphan is discoverable in ops views.
17. **Resume ordering: entity back-transition BEFORE advance (bug fix
    bundled).** Verified defect in current ordering: `resume_run`
    calls `advance_run` at `workflow.py:186` BEFORE the entity
    back-transition at `workflow.py:194-198`. Since `run_reopen`
    resets `callback_state` to pending, any terminalization inside
    that advance fires the trigger callback while the entity is
    still in its failure state — and the failure-state→failure-state
    transition does not exist in the state machine (e.g. `on_failed`
    maps posting→posting_failed, but the entity already IS
    posting_failed), so `_internal_transition` raises
    (`statemachine.py:106-109`) and the whole resume UoW rolls back.
    The same inversion hits the success path when a reverted run can
    terminalize synchronously inside the resume's advance. Pinned
    fix: inside the resume UoW, apply the entity back-transition
    FIRST (failure state → in-progress state, e.g.
    posting_failed→posting), THEN `run_reopen` + `advance_run`.
    Consequences, both correct: if drift persists, the re-failure
    fires `on_failed` from a valid posting state and the entity
    returns to posting_failed coherently; if the run completes,
    `on_succeeded` fires from posting as the SM defines. If no
    back-action exists for the entity's actual state, resume fails
    loudly before reopening anything — never silently skipping the
    entity. This ordering fix is not drift-specific: it repairs the
    same inversion for ordinary failure resumes and must be tested
    for both. Scope clarification: the back-transition applies ONLY
    when the run carries a trigger entity (`triggered_by_entity_type`
    set); standalone runs have no entity to move and resume normally
    — the missing-back-action guard must not fire for them.
18. **Failure-job spawn is deduplicated per run (bug fix bundled).**
    Verified defect amplified by revert-then-resume: `run_reopen`
    resets `callback_state` to pending, so every re-failure re-fires
    the callback and `_spawn_failure_task` inserts ANOTHER human fix
    task (workflow.py:466-468) — each failed resume attempt against
    a still-diverged definition spams a new task for the same
    incident, and ordinary repeated failures have the same property.
    Pinned rule, revised after review of the per-entity alternative:
    - Dedup key is (failure type, **run id**), not entity. Rationale:
      the incident IS the run. Per-entity dedup has two verified
      failure modes: (a) a still-open fix task from a recovered
      incident would falsely suppress the task of a genuinely NEW
      incident on the same entity — nothing in the recovery path
      auto-closes the old task; (b) two distinct runs failing the
      same entity are distinct incidents and both deserve
      visibility. Per-run dedup has neither problem and still
      solves the original spam: the same run re-failing after
      resume never duplicates its fix task.
    - The failure task payload gains `run_id` (alongside
      entity_type/entity_id). This is required for the dedup check
      and independently valuable: today the human receiving the fix
      task has no durable link back to the run they must resume.
    - Payload-schema compatibility is part of the contract. Verified
      behavior: the worker validates every job payload against the
      type's `input_schema` before invoking the handler
      (`worker.py:233-251`), and Pydantic's default IGNORES undeclared
      extra fields — so with the permissive schemas used in the test
      suite (`class P(BaseModel): pass`), `run_id` would be silently
      stripped at validation and never reach the handler even though
      nothing errors. With a strict schema (`extra="forbid"`), the
      task would fail outright. Rule: failure-task job types must
      declare the payload fields they consume (`entity_type`,
      `entity_id`, `run_id`) in their input schema; tests in this
      plan must prove the handler actually RECEIVES `run_id`, not
      merely that the job row carries it.
    - Atomicity needs no new mechanism: same-run terminalizations
      are serialized by the existing `FOR UPDATE` run-row lock in
      `advance_run`, so two transactions cannot concurrently spawn
      for the same run. Distinct runs spawning concurrently is
      correct behavior, not a race.
    - Recurrence after resolution: once the task terminalizes, a
      re-failure of the same run spawns a fresh task — a recurrence
      after resolution is operationally new and must be visible.
    - Explicit non-goal: auto-cancelling the fix task when the run
      later succeeds. The natural operator flow already closes the
      loop (human claims the fix task, repairs, completes it, then
      resumes the run); auto-cancelling human-owned work is
      ownership-sensitive and would fight that flow.
    - Accepted race, documented: a re-failure landing exactly as the
      fix task completes may produce no new task (the dedup check
      saw it open, or saw it terminal — either branch is
      transaction-dependent). Accepted because the RUN ITSELF is the
      primary failure record — it stays visibly `failed` in run
      lists regardless; the fix task is a convenience pointer, not
      the source of truth. No locking complexity is added for this
      collision.

## Scope

In scope:
- `src/keelflow/postgres/schema.sql` — new columns on
  `keelflow_workflow_runs` (additivity: nullable columns, no rewrite of
  existing rows).
- `alembic/` — additive migration only.
- Canonical serializer + hash — new module, plus round-trip tests.
- `src/keelflow/engine/workflow.py` — snapshot capture in `start()`;
  hash comparison in `advance_run` replacing/extending step-set drift
  detection; shell-run `activate()` path consistency; `resume_run`
  loosened for the empty-resumable drift case (decision 12) AND
  reordered so the entity back-transition precedes `advance_run`
  (decision 17); `get_run` structure sourcing from the snapshot
  (decision 13).
- `spec/03-workflow.md` — update advance safety rules: semantic drift
  definition, hash comparison, NULL-legacy behavior; visibility note.
- `spec/01-schema.md` — new columns documentation.
- Tests + docs (`docs/guide.md` drift section).

Out of scope: FlowUI consumption (reads the snapshot later; a contract
detail), definition versioning, state machine definition snapshots
(state machines do not have runs — entities are long-lived; separate
concern, not needed for FlowUI execution graphs of workflows).

## Risks and recovery

- **Round-trip fidelity failure** — serializer misses fields → drift
  hash false positives or UI renders wrong structure. Mitigation is
  mandatory: round-trip test (project spec object → canonical JSON →
  reparse → equality over data fields) covering both YAML-loaded and
  code-built definitions, including guards, input templates with
  `${{ }}` refs, and needs wiring. This test is the gate for the whole
  plan.
- **Hash instability** — non-canonical serialization (dict ordering,
  float formatting) causes false drift positives on identical
  definitions. Canonicalization test: same definition serialized twice
  must produce byte-identical output and identical hash.
- **In-flight behavior change** — runs in progress when this ships use
  NULL hash → legacy step-set comparison only; they do not gain semantic
  drift protection retroactively (impossible — no snapshot exists).
  Accepted, documented.
- **Rollback:** columns are additive; downgrade drops them, and
  that drop is DESTRUCTIVE to the new data — snapshots of completed
  runs, hashes, and drift diagnostics are not re-derivable once
  dropped (the whole point of the snapshot is that the registry no
  longer holds that structure). Honest characterization: rollback
  restores the pre-change engine behavior (step-set-only drift
  comparison) but loses everything recorded under the new columns.
  Acceptable under the alpha disposable-data posture, but any
  deployment that cares about its run history must export or
  back up the new columns BEFORE downgrading. The word "lossless"
  must not appear in release notes for this change.

## Progress

- [x] D1 canonical serializer + round-trip tests
  (`src/keelflow/engine/defn_snapshot.py`,
  `tests/test_defn_snapshot.py` — 14 tests)
- [x] D2 schema columns + additive migration
  (`src/keelflow/postgres/schema.sql`, `alembic/versions/0015_definition_snapshot.py`)
- [x] D3 start() capture + advance() hash drift detection
  (`engine/workflow.py`, `engine/statemachine.py` `_trigger_workflow`
  — implementation found the trigger path bypassed `WorkflowService.start`
  and would have left trigger-started runs unsnapshotted; fixed),
  `engine/worker.py` protection defer, `engine/monitoring.py` +
  `workflow.py` get_run structure sourcing, failure-job dedup +
  `run_id` payload (`tests/test_workflow_drift.py` — 9 tests)
- [x] D4 spec + docs + full test suite
  (spec/01, spec/03, docs/guide.md §6 drift recovery section;
  example schema declares `run_id`; full suite **317 passed, 15 skipped**)

## Decisions

- 2026-12-01: direction A (per-run snapshot) chosen over read-time merge
  and over full definition versioning (user decision).
- 2026-12-01: snapshot = data projection of `WorkflowDefinition`
  fields as-loaded, not a curated visualization-only subset
  (wording corrected after the scope decision below).
- 2026-12-01: companion semantic drift hash implemented together with
  the snapshot (shares one serializer — splitting would write it twice).
- 2026-12-01: run-detail visibility of definition structure accepted and
  documented as a decision.
- 2026-12-01 (user-confirmed): snapshot scope = exactly what
  `WorkflowDefinition` owns; job-type retry/trigger config excluded;
  unit of drift = unit of authorship.
- 2026-12-01 (user-confirmed): snapshot is a data projection;
  `inputs_schema`/`validation_hook` excluded as runtime objects; round
  trip defined over data fields.
- 2026-12-01 (user-confirmed): missing registry definition treated as
  drift — bundles the pre-existing stuck-forever redelivery bug fix.
- 2026-12-01 (user-confirmed): hash input excludes envelope metadata;
  canonical format changes are explicit breaking changes, no silent
  migration; handler code is outside drift coverage.
- 2026-12-01: drift failure keeps the normal trigger-callback path —
  no special casing; missing state machine is a pre-existing edge.
- 2026-12-01: in-flight jobs are not cancelled on drift; parked
  human/wait tasks become orphaned completions; stated in spec.
- 2026-12-01 (user-confirmed): drift recovery is revert-then-resume;
  `resume_run` loosened for the empty-resumable case, which can only
  arise from drift — no replay of completed work, no new-run
  side-effect duplication.
- 2026-12-01: run-detail API owns structure sourcing
  (`structure_source` as-run/current-fallback/unavailable); consumers
  never merge step_runs with the live registry themselves.
- 2026-12-01: retry resolution documented per-field (budget frozen at
  enqueue, backoff live) after verifying the mixed behavior in code.
- 2026-12-01: grace is hash-covered data (drifts); hook is uncovered
  code (no drift) — the spec states both explicitly.
- 2026-12-01: protected job with missing workflow definition defers
  under the existing hook-error rule — no new terminal semantics;
  decision 11's natural-completion promise narrowed accordingly.
- 2026-12-01: resume ordering inverted — entity back-transition
  before advance; verified defect affecting both drift re-fail and
  synchronous completion paths, bundled as a bug fix with regression
  coverage. Applies only to entity-triggered runs.
- 2026-12-01: failure_job spawn deduplicated per (type, run id)
  after review rejected per-entity dedup — same-run re-failures
  never spam; distinct incidents stay visible; payload gains
  run_id; atomicity rides the existing run-row lock; auto-close
  on success is a documented non-goal. Failure-task schemas must
  declare run_id — Pydantic's default strips undeclared fields
  silently, so delivery to the handler must be tested end-to-end.
  The exact-collision race (re-failure vs task completion) is
  accepted: the run record is the primary failure evidence.
- 2026-12-01: `failure_reason` column added — drift diagnostics
  are durable run data, not logs; distinct terminal outcome
  rejected as breaking for no semantic gain.
- 2026-12-01: `MonitoringService.get_run` pinned as the
  operator-facing contract owner; `WorkflowService.get_run`
  follows as the SDK variant.

## Validation

- Round-trip equality test over the data projection: YAML-loaded and
  code-built definitions, full field coverage of steps/input/needs/
  if_expr — the gate for the plan. Explicitly verifies that runtime
  objects (`inputs_schema`, `validation_hook`) are excluded without
  error rather than serialized.
- Canonicalization stability test: identical input → byte-identical
  serialization, stable hash.
- Positive: run started, definition guard edited afterwards, next
  advance terminalizes the run failed with drift diagnostic.
- Positive (bug fix): definition removed from the registry entirely →
  next advance terminalizes the run failed with "definition no longer
  registered" diagnostic instead of redelivering forever.
- Positive (callback contract): drift-failed run with a workflow
  trigger configured → the entity receives the `on_failed` transition
  in the same terminalization.
- Positive (triggered recovery end-to-end): triggered run drifts →
  entity receives `on_failed`; operator reverts the definition →
  `resume_run` reopens and advances; run completes → entity receives
  the final outcome transition exactly once, with no double
  transition and no rollback of the intermediate failure state.
  Includes the synchronous-completion variant: the reverted run
  terminalizes inside the resume's own `advance_run` call, proving
  the back-transition-before-advance ordering.
- Positive (triggered re-fail coherence): triggered run drifts →
  `on_failed` fires; definition still diverged → `resume_run`
  re-fails the run AND the entity returns to its failure state
  coherently (the re-fired `on_failed` succeeds because the
  back-transition already moved the entity back to the in-progress
  state); the resume UoW commits rather than rolling back on the
  missing-transition error.
- Positive (ordering regression, non-drift): ordinary step-failure
  resume on a triggered run whose retry completes synchronously →
  entity ends in the success state, no missing-transition rollback.
- Positive (failure-job dedup): triggered run drifts with
  `failure_job` configured → exactly one fix task exists, its
  payload carries the run id; resume against the still-diverged
  definition → run re-fails, entity coherent, and the fix-task
  count is STILL one. After the task is completed, a re-failure
  spawns a new task (recurrence visible).
- Positive (run_id reaches the handler): the failure-task handler
  of a conforming type receives `run_id` in its validated payload
  (guards against Pydantic silently stripping undeclared extras);
  a strict-schema type missing the declaration fails loudly at
  validation rather than silently losing the link.
- Positive (incident separation): two DIFFERENT runs of the same
  entity both fail → two fix tasks exist (distinct incidents stay
  visible). A recovered run followed by a NEW failure on the same
  entity also yields a new task — no false suppression by the old
  incident's open task.
- Positive (standalone resume): a run without a trigger entity,
  pure drift failure, definition reverted → `resume_run` succeeds
  without any back-action lookup.
- Positive (resume recovery): pure drift-failed run (no failed
  steps), definition reverted to the original document (hash matches
  again) → `resume_run` no longer raises "no resumable step", the
  run reopens, advances, and completed steps are NOT replayed.
- Positive (failure_reason lifecycle): drift-failed run reverted
  and resumed to completion → `failure_reason` is NULL in the
  running and completed states. Resume against a still-diverged
  definition → the re-failure writes a fresh `failure_reason` in
  the terminalizing transaction.
- Negative (resume re-fail): drift-failed run, definition still
  diverged → `resume_run` re-fails with the drift diagnostic, no
  silent loop.
- Negative (dispatch containment): drift detected with a machine job
  in flight → the job completes naturally, its step settles, but no
  further step is dispatched. Also covers a step whose job was
  enqueued but not yet claimed when drift was detected: the job
  still runs (it was already dispatched); nothing downstream
  dispatches.
- Negative: unrelated registry additions (new workflow definitions)
  do not affect in-flight runs; unedited definitions never false-positive.
- Negative: a job-type retry-policy change does NOT drift-fail
  in-flight runs (out of snapshot scope — documented behavior).
  Per-field assertions: a max_attempts change does NOT retroactively
  alter a dispatched job's budget; a backoff change DOES alter the
  next retry delay (both documented, neither drift).
- Positive (grace is data): editing `validation_grace_seconds` in
  the definition document drift-fails the run at next advance.
- Negative (hook is code): redeploying a changed `validation_hook`
  with an unchanged definition document does NOT drift-fail the run.
- Positive (protected-job edge): workflow definition deleted while
  its protection-key job is dispatched-but-not-yet-run → the job
  defers with a loud log; it neither runs the handler nor settles
  terminally; restoring the definition lets it proceed.
- NULL-legacy: a run row with NULL snapshot/hash uses step-set comparison
  and displays with `structure_source = "current-fallback"`; when the
  registry definition is also missing the response reports
  `"unavailable"` instead of raising.
- API contract: `MonitoringService.get_run` for a snapshotted run
  returns step `needs` from the snapshot even after the registry
  definition is edited, exposes `structure_source`, and includes
  `failure_reason` for drift-failed runs (assert the text
  distinguishes hash-mismatch from definition-removed).
- Positive (diagnostic durability): drift-failed run read back
  through the API carries its failure reason — no log scraping
  needed to learn why the run died.
- Full pytest suite passes.

## Implementation outcome (2026-12-02)

All validation items above met except where deviations recorded below.
Full suite: **317 passed, 15 skipped** — no regression in the
pre-existing workflow/trigger/human/protection suites from the
resume-ordering fix or the strict resume contract.

### Deviations recorded during implementation

1. **Decision 17 "fail loudly" softened**: `_resume_action` answers
   None both when no back-action exists AND when the entity is already
   in a healthy in-progress state — raising on the latter would break
   legitimate resumes. Implemented: back-transition applied when
   found, skipped when absent (pre-existing leniency), but the
   ORDERING fix (entity transition before reopen/advance) is in place
   and covered by the triggered-resume tests. Residual pre-existing
   edge (entity never entered failure state → arbitrary forward
   action lookup) flagged for the hardening milestone, not introduced
   here.
2. **Dedup second-incident determinism**: after revert+resume the run
   usually completes before a second edit can land (the wait-step
   signal was already consumed in the pre-drift transaction). The test
   asserts the fix-task count never exceeds 1 across the full
   drift → revert → resume → re-edit sequence rather than forcing a
   second terminalization mid-flight.
3. **Guard grammar**: guards must use the `${{ inputs.x }}`
   interpolation form — bare attribute access is rejected by the
   compiler. Serializer fixtures use the interpolated form.
4. **Operator cookbook does not exist** in this repo; the drift
   recovery procedure was documented in `docs/guide.md` §6 instead.
5. **Job-level protection-defer test deferred**: the defer logic is
   implemented in `worker.py` and `test_protection_key.py` passes
   unchanged, but a dedicated "definition deleted while protection job
   dispatched" test was not written — accepted residual gap, low risk
   (the defer path shares machinery with the no-hook defer already
   covered).
