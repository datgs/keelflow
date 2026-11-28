# 0002 Publish-time fan-out: event subscribers become real jobs

Date: 2026-11-29

## Status

Accepted

## Context

`EventBus` subscribers were in-process callbacks invoked by the outbox
dispatcher. A subscriber exception settled the whole event as `failed`, and the
poller only claimed `pending` rows — so a failed subscriber was never retried
and the loss was effectively invisible in the job system's standard views
(DLQ, monitoring). Discussion established the product rule: **silent loss is
not acceptable; if loss can happen, there must be an easy way to see it**
("no silent loss").

This forced a choice between keeping lightweight callbacks (with documented
loss) or making every event reaction a first-class job.

## Decision

1. Every subscriber reaction becomes a real job: full retry policy, timeout,
   DLQ, and lifecycle isolation per subscriber.
2. Fan-out happens at **publish time**: the job rows for all declared
   subscribers are inserted in the same transaction as the event publish (and
   the caller's business writes). Missing job creation is impossible by
   construction — a crash rolls back both.
3. Subscriber mapping is **declared statically** (`event_type → [job types]`),
   not an in-memory runtime registry, so any process can compute the expected
   fan-out set deterministically.
4. Fan-out job dedup keys are derived by the framework from
   `(event_id, job_type)`, making re-publish or reconcile-heal safe; this is a
   framework rule, not an application option.
5. `keelflow_outbox` remains as the atomic event record (the event fact),
   referenced by its fan-out jobs. Together, one event row plus its linked job
   rows make "expected vs actual" auditable.
6. The in-process callback subscriber API (`EventBus.subscribe` as a direct
   callback) is retired in favor of the single declared-mapping mechanism.

## Alternatives Considered

1. Keep callbacks with documented loss — rejected: violates no-silent-loss.
2. Dispatch-time fan-out (a relay/fanout job reads the outbox row and creates
   subscriber jobs later) — rejected: introduces a window where partial
   fan-out can occur, which then requires reconciliation to heal; publish-time
   removes that failure class by construction.
3. Runtime in-memory subscriber registry — rejected: the publishing process
   cannot know subscribers registered only in worker processes, so publish-time
   fan-out would compute incomplete or inconsistent sets.

## Consequences

Positive:

- A subscriber failure can no longer kill the whole event or disappear: each
  reaction retries independently and exhausts into the DLQ, visible through
  existing job monitoring.
- Event rows plus deterministic fan-out jobs give a complete audit/reconcile
  surface: expected set is computable, actual set is queryable.
- One mechanism replaces two mental models (jobs vs callbacks).

Tradeoffs:

- Publish UoW grows by one insert per subscriber.
- Subscribers must be declared statically; runtime-dynamic subscription is no
  longer supported.
- The transactional fan-out invariant requires the event/job store to share
  the application's transaction — same-database PostgreSQL for the direct
  path; the application-outbox relay pattern remains the answer for
  cross-database or non-PostgreSQL applications (see use case 4).

## Follow-Up

- Implement declared mapping + publish-time fan-out (implementation plan
  needed; breaking change to `EventBus` API).
- Update `docs/use-cases.md` use cases 3, 5, 6 and the intro statement that
  "the event dispatcher does not copy events into jobs".
- Define the reconciliation/audit surface for "expected vs actual" fan-out
  sets.
