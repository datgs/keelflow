# 0003 Framework-owned relay and application outbox contract

Date: 2026-11-29

## Status

Accepted

## Context

The transactional-enqueue principle requires job rows to commit atomically
with business data. For applications that cannot share a database transaction
with Keelflow (separate database, non-PostgreSQL application store), the only
correct topology is two-step: a lightweight intent written inside the
application's own transaction, then an intermediary service that collects
intents into `keelflow_jobs` on the Keelflow database (use case 4 in
`docs/use-cases.md`).

Until now this relay was documented as application-owned. But the correctness
of the whole path depends on both ends following one contract: intent identity,
dedup key derivation, acknowledgement semantics. If every application invents
its own relay, the framework cannot guarantee end-to-end dedup behavior, and
the "no silent loss" rule from decision 0002 cannot be verified across the
database boundary.

## Decision

1. Keelflow defines the **application outbox contract**: table schema (narrow:
   intent id, type, payload, created_at), acknowledgement semantics, and dedup
   key derivation. Applications implement the write side inside their own
   transactions.
2. Keelflow provides the **relay implementation**: polling (`FOR UPDATE SKIP
   LOCKED` where available), batched, horizontally scalable. CDC or push-hybrid
   transports are later optimizations, not required for correctness.
3. Fan-out (decision 0002) happens inside the relay's transaction on the
   Keelflow database: all fan-out job rows for one intent commit
   all-or-nothing with each other. Atomicity is displaced across the database
   boundary, not lost.
4. **Durable idempotency**: dedup keys derived from `(intent_id, job_type)`
   are retained beyond the job's non-terminal window (with a defined retention
   policy), closing the relay crash window where a job turns terminal before
   the relay acknowledges the intent. The current non-terminal-only dedup is
   insufficient for this path.
5. Operational rules are part of the contract: prune outbox rows after ack so
   polling stays cheap; monitor **outbox lag** (unacked count / oldest unacked
   age) as the primary relay health signal — relay failure degrades to backlog,
   never to loss.

## Alternatives Considered

1. Application-owned relays — rejected: contract drift makes end-to-end dedup
   and loss visibility unverifiable.
2. CDC/WAL-based collection as the primary mechanism — deferred: operationally
   heavier; polling is correct first, CDC is a latency/throughput optimization.
3. Push-hybrid (application pushes after commit, relay as backstop) — deferred:
   same correctness basis, added complexity; dedup keys already make the two
   paths compatible later.

## Consequences

Positive:

- One verifiable contract across the database boundary; relay failure mode is
  visible backlog (lag metric), satisfying no-silent-loss.
- Applications on non-PostgreSQL stores get a clean integration path without
  weakening the transactional-enqueue principle.
- Publish-time fan-out semantics extend naturally to relayed intents.

Tradeoffs:

- Framework scope grows: schema contract, relay component, retention policy.
- Relay becomes a piece of infrastructure to operate and monitor.
- Durable dedup retention adds storage cost and requires a pruning policy.

## Follow-Up

- Specify the outbox contract (schema + ack + dedup derivation) in the spec.
- Design durable idempotency retention/pruning for dedup keys.
- Update `docs/use-cases.md` use case 4 (done in the same change).
- Relay implementation plan (with decision 0002 implementation).
