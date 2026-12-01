# Reliability guarantees

What keelflow guarantees, what it does not, and what the application
must own. Proofs referenced are executable tests — see
`tests/test_recovery.py`, `tests/test_e2e.py`, `tests/test_events.py`,
`tests/test_engine_hardening.py`, `tests/test_alembic_upgrade.py`.

## Guarantee matrix

| Guarantee | Scope | Proof / mechanism |
|---|---|---|
| **Atomic intent** — a job, event, or workflow step intent either commits with your data or does not exist | UoW participants on one Postgres transaction (`Session.begin()`) | `test_uow_contract.py` |
| **Exactly-once state change** — writes inside `ctx.uow` commit once and roll back on failure | The dispatch unit of work only | `test_e2e`, `test_recovery::test_db_disconnect_…` |
| **At-least-once execution** — a job may run more than once after crashes or kernel redelivery | All machine jobs | kernel recovery + `test_e2e` kill-resume |
| **At-least-once reaction execution** — reaction jobs may re-execute after worker crash mid-handler | all fan-out reactions | handlers must be idempotent (`test_events`) |
| **Idempotent enqueue** — same `(type, deduplication_key)` lands at most one live job | non-terminal jobs | partial unique index |
| **No lost intent** — enqueue inside a committed TX is durably claimable | transactional outbox model | `test_recovery` |
| **Cancel is cooperative** — `cancel()` terminalizes queued/waiting jobs and flags running ones; only `cooperative_cancel` types stop mid-run | job lifecycle | `test_engine_hardening` |
| **Bounded crash recovery** — every Native claim consumes one `attempts` slot, including claims abandoned before handler start; claims beyond `max_attempts` settle `failed` + DLQ | Native only; not guaranteed for Chancy before engine dispatch starts | `test_reliability::test_repeated_crash_abandoned_claims_exhaust_to_dlq` |
| **Lease-safe drain** — `stop(timeout)` keeps renewing in-flight leases through the drain window; a sibling worker cannot steal a draining job | native kernel | `test_reliability::test_graceful_stop_renews_lease_through_drain` |
| **Worker survives DB loss** — Native claim/maintenance loops reconnect; `run_worker` supervises backend workers | tested paths only; not proof of claim/attempt parity | `test_reliability::test_native_worker_recovers_after_connection_drop`, `test_chancy_pipeline_recovers_after_connection_drop` |
| **Pre-start cancel terminalizes** — a job carrying `cancel_requested` finishes `cancelled` at claim time through the inverse-conditioned cancel claim, and its owning step advances | job lifecycle | `job_claim_cancel`; `test_engine_hardening::test_cancel_request_honored_at_claim` |
| **Orphan jobs never execute** — protection-key validation stalls jobs whose key never materializes in the application; negatives inside the grace window defer, hook errors never settle | cross-database job-first integrations (decision 0004) | `test_protection_key` (13 tests) |
| **Dormant runs self-heal** — the reconciliation sweep activates validated shell runs the application failed to activate | cross-database integrations | `test_protection_key::test_sweep_activates_validated_dormant_run` |
| **Zombie jobs rescue** — engine rows wedged in claimed/running with no forward progress past the threshold return to pending and re-dispatch; cancel-requested zombies settle cancelled | all kernels (proven needed on Chancy: kernel retries abandon `running` rows and exhaust vacuously) | `test_protection_key::test_zombie_rescue_*` |
| **No silent event loss** — publish-time fan-out creates one job per declared subscriber in the publishing transaction; reactions retry independently and exhaust into the DLQ | declared event mappings (decision 0002) | `test_events`, `test_engine_hardening::test_failing_reaction_cannot_kill_sibling` |
| **Exactly-once relay effect** — redelivery after a lost ack creates nothing; durable idempotency survives the jobs' terminal transition | cross-database relay path (decision 0003) | `test_relay::test_redelivery_after_crash_window_is_absorbed` |
| **Relay failure is visible backlog** — unacked intents accumulate and outbox lag exposes count/age; unacked rows are never pruned | cross-database relay path | `test_relay::test_outbox_lag_reports_backlog`, `test_prune_only_acked_rows` |

## What is NOT guaranteed

- **Progress is not proof of work.** Opt-in job progress is an application-reported snapshot visible independently of the handler transaction. A report is not proof that the corresponding business work committed. No-progress timeouts cancel the local attempt and use normal retries; they cannot cancel an external request already in flight. Configure automatic retry only with a stable provider idempotency key, a transactional outbox plus receiver deduplication, or an explicit reconciliation strategy. If an external outcome is ambiguous and cannot be deduplicated or reconciled, do not configure blind automatic retry; use alerting/manual reconciliation.
- **Native claim fencing.** Native claims mint a non-reusable `execution_token`; stale dispatch status writes carrying an outdated token are rejected. This does not undo external side effects. Chancy does not currently expose a proven supported claim-to-dispatch fencing seam, so equivalent fencing is not guaranteed there.
- **Exactly-once external effects.** Email, payment calls, webhooks,
  and any write outside the UoW are **not rolled back** and may repeat
  on redelivery. Applications must use idempotency keys, dedup
  endpoints, or exactly-once APIs at the provider. The engine's
  idempotent patterns (natural keys, upserts, `ON CONFLICT`) are the
  model to copy — see `examples/` handlers.
- **Cross-database atomicity.** A UoW spans one backend transaction.
  Domain data in a different database commits independently.
  Protection-key validation neutralizes orphan jobs but cannot make
  the two commits atomic: a crash window always exists between them,
  closed by validation, stall, and reconciliation instead of by
  transaction. False-positive stalls (application commit delayed past
  the deadline) are rare but possible — revival is manual by design.
- **Permission revocation on queued work.** Permissions are snapshotted
  into `jobs.context` at enqueue; a queued job keeps the permissions it
  was authorized with (`spec/06-context.md`). Design rule, not a bug —
  audit must match the authorizing context. Apps needing revocation
  must cancel and re-enqueue.
- **Tenant isolation.** `tenant_id` is routing/reporting context, not a
  security boundary — shared tables are visible to every query. Use
  separate deployments or databases where isolation is required.
- **`ConcurrencySpec.max_workers`** is declared but not enforced;
  registration rejects it until consistent enforcement exists.
- **Kernel `priority` and rate `limits`** are Chancy-only. Native
  claims are FIFO by `run_at`; pushing a spec carrying either
  capability raises immediately instead of being silently ignored.

## Backend operation

NativeKernel is the current default and has tested pre-dispatch claim-token
fencing and attempt accounting. Chancy remains a supported, explicitly usable
adapter with weaker pre-dispatch guarantees: equivalent fencing and bounded
attempt accounting have not been proven. This limitation is accepted for
release; do not claim Native/Chancy reliability parity. SQLite is a local/proof
backend, not a production durability target.

Mixed Chancy/Native fleets are unsupported. Stop schedulers and workers, drain
in-flight work, and inspect/reconcile outstanding jobs before changing every
worker and scheduler together. Preserve old backend rows. This operation has
not been rehearsed end-to-end; treat it as a conservative procedure, not a
verified migration guarantee.

## Recovery behavior

| Scenario | What happens | Operator action |
|---|---|---|
| Worker dies mid-handler | UoW rolls back; kernel lease expires; job redelivered | none (at-least-once) |
| Worker dies before its dispatch starts (Native) | claim token retires on reclaim; stale dispatch cannot start | none |
| Repeated crash-before-handler (Native) | each claim counts an attempt; `attempts > max_attempts` → `failed` + DLQ | `dlq_replay` after fixing |
| Chancy worker dies before engine dispatch starts | Chancy may redeliver, but bounded engine attempts and claim fencing are unproven | monitor and reconcile stuck or repeated work |
| Worker dies after commit | job is terminal; dispatch may see a stale claim and skip | none |
| DB disconnect mid-handler | TX aborts; job redelivered; idempotent write lands once | none |
| DB connectivity lost (worker idle) | claim/maintenance loops drop the dead conn and reconnect; `run_worker` supervision replaces a dead chancy worker | none |
| Native `stop()` during a long handler | claiming stops; leases renew while draining. If the handler remains after timeout plus cancellation grace, `stop()` returns `False` and retains worker ownership and resources; retry stop later | keep the worker alive while it owns handlers |
| Chancy worker loses a connection or abandons a pre-dispatch claim | behavior depends on Chancy recovery; no bounded engine claim accounting or stale-claim fence is promised | supervise/restart and inspect job state |


### Deployment contracts proven in soak testing

- **One kernel fleet, one registry.** Every worker in a kernel fleet
  must register every machine job type in play. Zombie rescue and
  re-dispatch are kernel-local: a fleet missing a type fails it
  permanently (`unregistered job type`) and the rescue loop revives it
  noisily every `KEELFLOW_RESCUE_AFTER_SECONDS` — bounded, visible, but
  wasteful. Demo setups with per-app kernel prefixes are exempt only
  because each app owns its types end-to-end.
- **Run schema migration before workers at scale.** `init-db` /
  `upgrade-db` is serialized internally (advisory lock), but DDL still
  takes exclusive table locks on live tables. Booting many workers
  against an unmigrated hot database serializes their startups behind
  index builds and starves traffic behind the lock queue. Migrate
  first, then scale workers — same rule as any DDL in production.
- **Set `idle_in_transaction_session_timeout`** on the database
  (production checklist §18). A wedged client holds row locks
  indefinitely otherwise.

| Kernel job dies past retry while its engine row sits claimed/running | the rescue sweep returns the row to queued and re-dispatches after the threshold (`KEELFLOW_RESCUE_AFTER_SECONDS`, default 600s); at-least-once duplicate execution is possible in the adoption race — handlers must stay idempotent | none (automatic); the threshold is the liveness assumption |
| Database fully down (container stopped) then back | every supervised loop drops its dead session and reconnects (scheduler, reconcile sweep, rescue); kernel queues recover in-flight jobs; drivers of a real application reconnect | none — verified in the resilience drill: 75min run, multiple full outages, work resumed with zero stuck rows |
| Entire worker fleet down for minutes, then back | queued work waits visibly in the backlog; zombie jobs are rescued automatically; in-flight work re-executes (at-least-once — handlers idempotent) | none |
| Scheduler restart | ticks replay; `cron:<type>:<slot>` unique keys dedup | none |
| Relay restart/crash | intents redeliver; `keelflow_intent_dedup` absorbs duplicates | none |
| Job exhausts attempts | `failed` + DLQ row | `dlq_replay` after fixing |
| `pg_terminate_backend` on worker conn | same as disconnect | none |

## Upgrade policy

- Schema changes ship as **Alembic revisions** (`alembic upgrade head`).
  `postgres/schema.py::apply_async` is for **fresh** databases only —
  `CREATE IF NOT EXISTS` is not a versioned upgrade and must not be
  reported as one.
- Upgrades run forward-only against a copied/restored database first;
  schema `downgrade` does not restore data.
- **Persisted keys are not API names.** A rename in code does not rewrite
  stored data — persisted payloads (`trigger_config`, `jobs.context`)
  need an explicit data migration or a reader fallback.
- **Live runs pin behavior.** An in-flight run resolves the workflow
  definition and job types registered under its recorded names —
  upgrade means deploying compatible registrations, not renaming types
  mid-flight.
- Backup/restore rehearsal: `CREATE DATABASE <snap> TEMPLATE <db>` (or
  `pg_dump`/restore) — proven in
  `tests/test_recovery.py::test_database_snapshot_restore_path`.

## Unsupported / experimental surface

- Chancy is supported with accepted limits: pre-dispatch claim fencing and
  bounded attempt accounting before `mark_running` are unproven. This is not a
  release blocker, but do not claim Native/Chancy reliability parity or
  equivalent crash guarantees.
- NativeKernel is the current default Postgres backend. It does not support rate
  limits, queue pause/resume, worker tags, priority ordering, or Chancy plugin
  metrics (`engine/native_kernel.py` header).
- `SQLiteKernel` is local/proof-level: single-writer, no cross-process
  notify, no advisory locks — not a production durability target.
