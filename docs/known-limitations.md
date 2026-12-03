# Known limitations

The honest list of what keelflow does not do, or does with caveats, as
of the 0.1.0 alpha line. Items are organized by whether they are
**by design** (won't change — don't wait for it), **accepted gaps**
(known and consciously deferred), or **beta-blocking** (must be
resolved or explicitly re-classified before 1.0).

## By design — unsupported primitives

These are deliberate non-features. The adoption decision-guide lists
them as the NOT-supported set; do not build plans around them
appearing.

- **No run-level idempotency keys.** WorkflowService.start has no
  idempotency key. The correct pattern is a business-state gate in the
  same transaction (see examples: double-submit protection).
- **No wait or human-task timeouts.** There is no `wait.timeout` or
  human deadline enforcement primitive. `escalate_overdue` is a manual
  operator action. Deadline enforcement is application-owned (a timer
  job type is the documented workaround).
- **No automatic revival of dead jobs.** Recovery is operator
  decision + explicit `retry`/`dlq_replay` — see adoption recovery
  guide. The engine deliberately does not silently resurrect work.
- **No dynamic runtime subscription / event bus.** External events
  enter through `jobs.signal` on registered wait job types only.
- **No multi-tenancy isolation.** `tenant_id` is context metadata, not
  an enforced isolation boundary.
- **No broker delivery** (Kafka/SQS/webhook push). Integration is
  in-process handlers + app-owned outbound calls.

## Accepted gaps — documented, consciously deferred

- **Chancy backend fencing.** ChancyKernel does not guarantee
  pre-dispatch claim fencing or bounded-attempt accounting for crashes
  before engine dispatch. NativeKernel does. Chancy remains supported
  for production feature needs; the gap is documented in guide.md §16.
- **Cancellation is cooperative.** `jobs.cancel` records a durable
  cancel request; already-running handlers drain unless they
  checkpoint (`ctx.execution.check_cancel`). There is no forced kill —
  a non-cooperative handler runs to completion.
- **Cross-database `protection_key` partitions are enforced, but the
  database handles the coordination** — see relay_crossdb example; no
  engine-level distributed lock exists beyond Postgres row locking.

## Beta-blocking or recently resolved

- ~~`run_worker(prefix=)` silently dead~~ — **resolved 0.1.0a4**:
  parameter removed entirely; passing it raises TypeError.
- ~~`output_schema` declared but never enforced~~ — **resolved**: validated
  at all three completion boundaries (machine dispatch, human complete,
  wait signal); malformed human/wait results raise before anything is
  written, machine mismatches fail the job like a handler error.
- ~~direct-enqueue `human.*` bypassed the inbox lifecycle~~ — **resolved**:
  rejected at enqueue like wait types (kernel claim would have
  auto-completed tasks no human saw).
- **Console is no-auth by design for V1** — localhost/ops-network
  deployment posture is a requirement, not a convenience. Auth for the
  console is planned post-beta (see use-cases.md operator surfaces).
  Do not expose the console to untrusted networks.
- **Entity metadata contract** is informal (entity_type/entity_id
  strings; no schema). Adequate for current demos; needs a decision
  before 1.0 if adopters start keying entities across applications.

## Test-suite caveats (for contributors)

- `tests/test_bulk.py` is slow (~3 min) and timing-sensitive: it
  exercises real claim loops against real Postgres with wall-clock
  waits. It passes consistently in current evidence (two consecutive
  local runs, CI) but a heavily loaded shared CI runner could in
  principle flake it. If you see a bulk failure, re-run once before
  assuming regression, and report repeat failures with the runner
  environment.
- The full engine suite takes ~5 minutes; rag demo tests take ~90 s
  (real phased execution). These are integration tests by design.

## Reporting

If a limitation blocks your use case, say so in an issue with the use
case — several current non-features are non-features only because no
adopter has needed them yet.
