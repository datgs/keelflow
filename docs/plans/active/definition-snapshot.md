# Execution Plan: Definition snapshot + semantic drift hash

Date: 2026-12-01

## Status

Active — ready for implementation. Self-contained: no conversation context
required. Coordinates with, but does not depend on, the status vocabulary
rename plan (`status-vocabulary-semantics.md`) — status names in this
document use the NEW target vocabulary where relevant.

## Outcome

Every workflow run carries a complete, immutable snapshot of the workflow
definition it was started with, plus a hash of that definition's canonical
serialization. As a result:

1. An operator (or any UI) can reconstruct the exact structure a run was
   started with — steps, types, `needs`, `if:` guards, input templates —
   even after the registry definition has been edited or removed.
2. Definition drift detection is semantic, not structural-only: today
   `advance_run` fails the run only when the *step set* diverges; after
   this plan, any definition change that alters the canonical
   serialization (guard edits, input rewiring, retry changes) also
   terminalizes the run `failed` for drift instead of silently executing
   hybrid logic.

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
   - `definition_snapshot JSONB` — the full definition as-loaded at
     `start()` time, serialized from the registry spec object (NOT copied
     from YAML source files — code-built definitions must produce the
     identical canonical form).
   - `definition_hash TEXT` — hash of the canonical serialization.
   - Snapshot payload includes `format_version` for future evolution.
2. **Canonical serialization is a first-class artifact.** One serializer
   module (e.g. `src/keelflow/engine/defn_snapshot.py` or compiler-side —
   implementer chooses the better home) produces canonical JSON: stable
   key ordering, no whitespace dependence, complete field coverage
   (steps, type, needs, if_expr, input, retry, triggers). Hash is
   computed over this canonical form (sha256 hex is fine).
3. **Drift detection upgrade:** on every advance, compute the current
   registry definition's hash and compare with the run's stored hash.
   Mismatch → terminalize run `failed` with a drift diagnostic naming
   the run and workflow — replacing/extending the current step-set
   comparison (the step-set check becomes redundant if the hash covers
   step ids, which it must). Runs started before this change (NULL
   hash) keep the legacy step-set behavior — see migration note.
4. **NULL fallback for pre-existing runs:** runs with NULL snapshot use
   the registry definition for display with an explicit
   "structure is current-definition, not as-run" flag in any consumer.
5. **Visibility note (documented decision, not a side effect):** reading
   a run detail now exposes the workflow's structure — guard logic and
   input wiring — to whoever can read runs. Accepted for the operator
   console posture; must be stated in spec/docs.
6. **Behavior change acknowledgment:** upgrading drift detection to
   semantic level means definition edits that are currently "safe"
   (guard tweaks on in-flight runs) will fail those runs after this
   change. This is intentional — hybrid execution is worse than a loud
   failure — and matches the spec's existing fail-fast drift philosophy.
   Alpha-stage acceptable.

## Scope

In scope:
- `src/keelflow/postgres/schema.sql` — new columns on
  `keelflow_workflow_runs` (additivity: nullable columns, no rewrite of
  existing rows).
- `alembic/` — additive migration only.
- Canonical serializer + hash — new module, plus round-trip tests.
- `src/keelflow/engine/workflow.py` — snapshot capture in `start()`;
  hash comparison in `advance_run` replacing/extending step-set drift
  detection; shell-run `activate()` path consistency.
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
  mandatory: round-trip test (spec object → snapshot → reparse →
  equality) covering both YAML-loaded and code-built definitions,
  including guards, input templates with `${{ }}` refs, retry policies,
  and workflow triggers. This test is the gate for the whole plan.
- **Hash instability** — non-canonical serialization (dict ordering,
  float formatting) causes false drift positives on identical
  definitions. Canonicalization test: same definition serialized twice
  must produce byte-identical output and identical hash.
- **In-flight behavior change** — runs in progress when this ships use
  NULL hash → legacy step-set comparison only; they do not gain semantic
  drift protection retroactively (impossible — no snapshot exists).
  Accepted, documented.
- **Rollback:** columns are additive; downgrade drops them. Drift
  detection downgrade restores step-set-only comparison. Lossless.

## Progress

- [ ] D1 canonical serializer + round-trip tests
- [ ] D2 schema columns + additive migration
- [ ] D3 start() capture + advance() hash drift detection
- [ ] D4 spec + docs + full test suite

## Decisions

- 2026-12-01: direction A (per-run snapshot) chosen over read-time merge
  and over full definition versioning (user decision).
- 2026-12-01: snapshot = full definition as-loaded, not a curated
  visualization-only subset.
- 2026-12-01: companion semantic drift hash implemented together with
  the snapshot (shares one serializer — splitting would write it twice).
- 2026-12-01: run-detail visibility of definition structure accepted and
  documented as a decision.

## Validation

- Round-trip equality test: YAML-loaded and code-built definitions,
  full field coverage — the gate for the plan.
- Canonicalization stability test: identical input → byte-identical
  serialization, stable hash.
- Positive: run started, definition guard edited afterwards, next
  advance terminalizes the run failed with drift diagnostic.
- Negative: unrelated registry additions (new workflow definitions)
  do not affect in-flight runs; unedited definitions never false-positive.
- NULL-legacy: a run row with NULL snapshot/hash uses step-set comparison
  and displays with the not-as-run flag path.
- Full pytest suite passes.
