---
purpose: Implement the framework-owned relay and application outbox contract
  accepted in decision 0003 — closing the cross-database integration gap that
  the verified boundary fact documented in use case 4 makes unavoidable.
created: 2026-11-29
---

# Framework relay implementation

## Status

Completed

## Context and verified evidence

- Decision 0003 (accepted): Keelflow owns the application outbox contract
  (schema, ack semantics, dedup derivation) and provides the relay
  implementation; fan-out inside the relay's engine transaction; durable
  idempotency beyond the non-terminal dedup window; outbox lag as the
  primary health metric; prune after ack.
- Verified boundary fact (this session): fan-out jobs cannot be written in
  the application's transaction and dispatched directly — the kernel tables
  live in the engine database, and the attempt fails loudly. Cross-database
  integration needs this relay or the protection-key path.

## Tasks

- [x] R1 Contract DDL + write helper
  - `keelflow_app_outbox(intent_id text pk, type text, payload jsonb,
    created_at, acked_at)` DDL shipped as a documented SQL template
    (applications apply it in their own database).
  - `write_intent(cursor, type, payload, intent_id=None)` helper —
    insert inside the application's own transaction.
  - Two intent shapes: domain events (`type` = event type, fan-out via
    decision 0002) and explicit job intents (`job.<job-type>`, payload
    carried directly). This first implementation covers domain events;
    explicit intents may follow.
- [x] R2 Durable idempotency table (engine database)
  - `keelflow_intent_dedup(intent_id text pk, type text, relayed_at)` —
    alembic migration + schema.sql.
  - Insert is the same engine transaction as the fact + fan-out jobs;
    ON CONFLICT hit = already relayed → skip enqueue, still ack.
- [x] R3 Relay component
  - Two sessions: app-database polling (`FOR UPDATE SKIP LOCKED` where
    the app database is PostgreSQL; the contract does not require it)
    and engine transactions.
  - Ordering: engine commit first, then ack — crash in between is a
    redelivery absorbed by the dedup table.
  - Batch claiming, self-healing sessions (scheduler/reconcile pattern).
  - Prune acked rows older than a horizon.
  - Poison handling: a payload that cannot fan out (unmapped type)
    still acks — the fact itself is the durable record; relay failure
    degrades to backlog, never loss.
- [x] R4 Observability
  - Outbox lag exposed (unacked count + oldest unacked age) — the
    primary health signal per decision 0003.
- [x] R5 Proof and docs
  - Fault-injection tests on disposable databases: relay crash between
    engine commit and ack; duplicate delivery; restart continuity.
  - Two-database example; use case 4 flips from target to implemented;
    spec section for the contract.

## Guardrails

- Relay failure mode is visible backlog (lag metric), never silent loss.
- Ack only after engine commit — never before (loss window).
- Prune acked rows only — unacked rows are never pruned.

## Validation

- Contract tests pass for relay behavior; two-database example verified
  end-to-end; full suite stays green.

## Result

Completed 2026-11-29 (compressed scope: domain-event intents; explicit
job intents deferred as a contract extension). Verified outcomes:

- 6/6 relay acceptance tests pass including the fault-injected crash
  window: engine commit succeeded, ack lost, jobs turned terminal —
  redelivery created nothing (durable idempotency beyond the
  non-terminal dedup window, decision 0003 requirement 4).
- `examples/relay_crossdb.py` verified end-to-end across two real
  databases with live workers: intent atomic with the order, fan-out
  in one engine transaction, redelivery absorbed, 4/4 reactions done.
- Outbox lag observable (`outbox_lag`: count + oldest age); prune
  covers empty passes; unacked rows never pruned.

Limitations: relay polling is PostgreSQL-idiomatic (`FOR UPDATE SKIP
LOCKED`); non-PostgreSQL application stores need their own poller or
CDC — the contract and dedup are portable, the claim dialect is not.
Explicit `job.<type>` intents implemented in a follow-up the same
night (8/8 relay tests pass).
