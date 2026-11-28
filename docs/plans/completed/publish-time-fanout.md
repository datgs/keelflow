# Execution Plan: Publish-time fan-out for event subscribers

Date: 2026-11-29

## Status

Completed

## Outcome

Event delivery loses its silent-loss class: every subscriber reaction is a
real job with independent retry/DLQ, created atomically in the publishing
transaction. The in-process callback dispatcher is retired. `keelflow_outbox`
remains as the atomic event record that fan-out jobs reference.

Observable end state:

- Publishing an event with declared subscribers inserts one outbox row plus
  one job row per subscriber in the same UoW — crash rolls back both,
  commit exposes both.
- A failing subscriber job retries per its own policy and exhausts into the
  DLQ, visible through existing monitoring; it can neither kill sibling
  reactions nor disappear silently.
- Re-publishing the same event or reconcile-healing is safe: framework-derived
  dedup keys `(event_id, job_type)` collapse duplicates while the job is
  non-terminal.

## Context

- Accepted decision: [0002 publish-time fan-out](../../decisions/0002-publish-time-fanout.md).
- Silent loss today: subscriber exception → outbox row `failed` → poller only
  claims `pending` → never retried (`src/keelflow/engine/events.py:85-98`,
  `src/keelflow/postgres/storage.py` `outbox_claim_next`).
- Dedup mechanics available: partial unique index on
  `(type, unique_key)` over non-terminal jobs returns the existing job on
  conflict (`src/keelflow/engine/enqueue.py:80-85`).
- Protection-key validation (decision 0004) is implemented and reusable:
  fan-out jobs of protected integrations validate through the same hooks.
- Breaking surface: `OutboxEventBus(storage)` constructor, `subscribe`,
  `dispatch_once`/`dispatch_events`; tests `test_events.py` and
  `test_engine_hardening.py::test_outbox_bad_subscriber_does_not_block_others`
  encode callback semantics and must be rewritten.

## Scope

In scope:

- Static subscriber mapping: registry-level declared mapping
  `event_type → tuple[job types]` with a wildcard entry, mirroring current
  `subscribe` capabilities.
- Publish-time fan-out inside `OutboxEventBus.publish`: outbox row insert
  returns its id; one job insert + kernel push per mapped job type in the
  same UoW; dedup key `ev:{event_type}:{outbox_id}:{job_type}`.
- Retirement of the callback dispatcher: remove `dispatch_once`/
  `dispatch_events` wiring from worker supervision, `delivery_seen`/
  `delivery_mark` usage; keep `keelflow_outbox_deliveries` table for schema
  compatibility or drop it in the same migration — decision needed at
  implementation time.
- Outbox row semantics: rows become pure event facts (audit/reconcile
  surface); status semantics simplified (no pending→published lifecycle) or
  kept as insert-time `published` — implementation decision with migration.
- Rewritten acceptance tests for the new semantics; updates to
  `test_events.py`, the hardening isolation test, guide/use-cases docs.

Out of scope:

- Framework-owned relay (decision 0003) — its intake will reuse fan-out but
  is a separate plan.
- Durable idempotency retention beyond the non-terminal window.
- Fan-out for state-machine-emitted internal events beyond what already
  flows through `outbox_insert` — engine-emitted events (`job.enqueued`,
  `job.scheduled`, `wait.opened`) fan out through the same publish path only
  if applications declare mappings for them; no engine behavior change.

## Approach

### F1 — Static mapping registration

- `Registry` protocol gains `event_fanout(event_type) -> tuple[str, ...]`
  (default empty); `InMemoryRegistry` gains
  `register_event_fanout(event_type, job_types)` with load-time validation
  that every referenced job type is registered — unknown references must
  fail at registration, not at publish.
- Wildcard `"*"` entry preserved for parity with current subscribe semantics.

Acceptance: registry unit tests — unknown type rejected, mapping returns
tuple, wildcard merges.

### F2 — Outbox insert returns its id

- `outbox_insert` gains a `RETURNING id` and the protocol/docs updated.
  This is additive for existing engine call sites.

### F3 — Publish-time fan-out in OutboxEventBus

- Constructor takes `(storage, registry, job_service)`; publish flow inside
  the caller's UoW:
  1. insert outbox row (the event fact) — get id;
  2. resolve mapping (+ wildcard);
  3. for each job type: insert job row via the JobService builder with
     payload `{"event_type", "outbox_id", "event"}` and dedup key
     `ev:{type}:{id}:{job_type}`; kernel push in the same UoW (same pattern
     as enqueue).
- `subscribe` and the dispatcher are removed in the same change — no
  transition period with two delivery mechanisms (they would double-deliver).

Constraint: `run_worker` supervision stops wiring `dispatch_events`; the bus
no longer needs a background loop.

Acceptance: fault-injection — commit publishes N jobs atomically; rollback
leaves nothing; duplicate publish of the same outbox row cannot duplicate
non-terminal jobs; subscriber failure exhausts into DLQ without affecting
siblings (rewrite of the old isolation test into the new semantics).

### F4 — Schema and lifecycle cleanup

- Decide and implement: outbox status lifecycle simplification + optional
  drop of `keelflow_outbox_deliveries` (alembic migration + schema.sql).
- Audit `outbox_claim_next`/`outbox_settle` removal; purge rules unaffected.

### F5 — Docs and examples

- `docs/use-cases.md` use cases 3 and 6 flip from "target design" to
  implemented; intro line updated (dispatcher no longer exists).
- `docs/guide.md` event section rewritten around declared fan-out.
- `docs/reliability.md` matrix gains the fan-out guarantee row.
- `spec` event-delivery sections updated in the same pass.

## Risks And Recovery

- **Breaking API change**: any application code calling `subscribe` breaks at
  import/registration time — visible immediately, never silently. Migration
  note required in the changelog/docs: mappings move to static registration.
- **Publish UoW growth**: one insert per subscriber; unbounded wildcard
  mappings could make hot transactions wide. Mitigation: registration-time
  review guidance; document the cost in the guide.
- **Engine-emitted events**: `job.enqueued` volume is high; mapping a job
  type to it multiplies job rows. Document that engine event fan-out is
  opt-in and operational cost is linear.
- **Rollback**: revert restores the callback dispatcher code; outbox rows
  written as facts remain compatible (status column semantics are additive).

## Progress

- [x] Design discussion and accepted decision 0002
- [x] Execution plan written
- [x] F1 Static mapping registration — `register_event_fanout` with
  registration-time validation and wildcard merging
- [x] F2 Outbox insert returns id
- [x] F3 Publish-time fan-out — atomic fact+jobs, framework dedup keys,
  callback dispatcher retired; `test_events` rewritten (6 passed),
  DLQ isolation test rewritten
- [x] F4 Schema/lifecycle cleanup — alembic 0012 drops delivery
  tracking, rows born published
- [x] F5 Docs and examples — use-cases/guide/reliability updated;
  `examples/event_fanout.py` verified end-to-end with a failing
  reaction landing in the DLQ while siblings complete

## Decisions

- 2026-11-29: No transition period with parallel callback+job delivery —
  double delivery is worse than a clean break; the change lands atomically.
- 2026-11-29: Dedup key format `ev:{event_type}:{outbox_id}:{job_type}`
  derived by the framework; applications never see or choose it.

## Validation

- Focused proof: atomicity fault injection (crash between outbox insert and
  fan-out inserts is impossible by construction — prove rollback/commit
  boundaries instead), dedup collapse, DLQ isolation per subscriber.
- Integration proof: end-to-end event → N independent job lifecycles with
  mixed success/failure, observed through monitoring.
- Repository-required checks: ruff, mypy, compileall, git diff --check,
  focused pytest suites; kernel-parameterized where the kernel is involved.

## Result

Completed 2026-11-29. Verified outcomes:

- `test_events` rewritten and green (6 tests): atomic fan-out,
  rollback leaves nothing, unmapped events are fact-only, wildcard
  merging, registration-time validation, dedup collapse on republish.
- DLQ isolation proven: a permanently failing reaction lands in the
  DLQ while siblings complete (`test_engine_hardening` rewrite).
- `examples/event_fanout.py` verified end-to-end: projection and
  email complete; the CRM failure is visible in the DLQ.
- alembic 0012 retires delivery tracking; rows are born published.
- Full repository suite green: 287 passed, 1 skipped, 0 failed.

Limitations: engine-emitted events (`job.enqueued`, `job.scheduled`,
`wait.opened`) insert facts directly and do not fan out — by design,
documented in the plan; applications publish domain events for
reactions. Durable idempotency retention beyond the non-terminal
window remains deferred with decision 0003.
