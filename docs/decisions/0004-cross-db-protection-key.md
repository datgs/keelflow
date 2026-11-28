# 0004 Cross-database protection key: validation hook, shell runs, stall semantics

Date: 2026-11-29

## Status

Accepted

## Context

When a workflow or job cannot be created in the same transaction as the
application's business record (cross-database integrations), creation order can
be inverted: the job/run is created in Keelflow first, and the application
transaction — carrying the linkage key — commits second. This ordering makes
missing jobs impossible by construction, but it produces a new failure mode:
**orphan jobs** (the job exists, the application transaction never committed).

A second, subtler race follows: workers are fast enough to claim a job within
milliseconds, potentially *before* the application transaction commits. At that
moment a valid job is indistinguishable from an orphan — absence of the key in
the application is not proof of invalidity.

Design discussion established the invariant: loss must never be silent;
anything that can go wrong must be visible in a queryable, countable place,
even when no human action is required.

## Decision

1. **Protection key (K):** the linkage key between a workflow/state-machine
   instance and its application record is attached at the instance level
   (workflow run), not per job. Step jobs inherit K through the
   job → step_run → run chain. K also appears inside the application's own
   record, so its presence there is proof the business transaction committed.
2. **Validation hook:** an application-level function/endpoint, registered per
   integration, that answers "does K exist in the application?" Handlers (or
   the dispatch path) validate before executing. Hook *errors* (application
   unreachable) are never treated as a negative answer — they back off and
   retry; persistent hook failure is an infrastructure alert, not an orphan
   verdict.
3. **Shell runs + explicit activate:** a workflow run can be created in a
   dormant state — it exists, holds K, but dispatches no jobs. Activation is an
   idempotent API the application calls after its commit (the fast path).
   Activation is an optimization, not a single point of failure.
4. **Active reconciliation sweep (layer 3):** dormant runs are revalidated
   periodically. If K exists in the application, the run is activated
   automatically — activation is always safe because it is idempotent. If K is
   absent past a grace window, the run is stalled.
5. **`stalled` is a distinct terminal state**, separate from `failed`: the job
   did not error; it is invalid. Stalled rows remain visible and countable
   (no-silent-loss) but need no action. Stall propagates one-way: job stalled →
   step_run stalled → run terminal outcome `stalled`; downstream steps never
   run. No automatic retry; a manual revalidate/revive path exists for rare
   false positives, but revival is never automatic.
6. **Grace window semantics:** configurable (framework-wide default,
   overridable per job-type/workflow). A validation negative only counts
   toward the deadline when the hook itself succeeds; hook errors pause the
   clock.
7. Direct-path integrations (same-database transaction) do not need any of
   this — run and business record commit atomically, no orphan window exists.
   Protection-key validation is defense-in-depth there, not a requirement.

## Alternatives Considered

1. Validate-and-stall immediately on first negative — rejected: false-positives
   every time a fast worker beats the application commit (the common case).
2. Shell+activate alone, without reconciliation — rejected: an application crash
   between its commit and the activate call leaves a valid workflow dormant
   forever, an invisible loss.
3. Delayed first job (`run_at` offset) instead of shell — viable simplification
   but does not give the application explicit control; kept as a possible
   implementation detail of the grace window, not the primary mechanism.
4. Application-owned reconciliation — rejected: same contract-drift argument as
   decision 0003; the sweep must be framework-owned to be verifiable.

## Consequences

Positive:

- Cross-database job-first integration becomes safe: orphans are neutralized
  and visible; valid-but-unactivated workflows self-heal.
- Fast-path/safe-path structure mirrors decision 0003's relay design — one
  recurring architectural pattern (fast path for latency, sweep for
  correctness).
- K validation doubles as cancellation propagation: if the application record
  is deleted/cancelled mid-workflow, later steps stall instead of executing
  against a dead record.

Tradeoffs:

- New public surface: validation hook contract, shell/activate API, `stalled`
  state across schema, monitoring, and CLI.
- Reconciliation sweep is another framework component to operate.
- False-positive resurrection is manual by design; operators need the revive
  path documented.

## Follow-Up

- Design/implementation plan: `docs/plans/active/protection-key-validation.md`.
- Fan-out jobs (decision 0002) and relayed intents (decision 0003) reuse the
  same validation hook mechanism; integration ordering defined in the plan.
