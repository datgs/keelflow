"""Reconciliation sweeps: dormant runs (decision 0004) and zombie
job rescue.

Zombie rescue: an engine row can wedge in `claimed`/`running` when the
kernel job carrying its dispatch dies beyond retry (kernel attempts
exhausted, kernel rows pruned, or — proven in resilience testing —
kernel retries that abandon a `running` row because dispatch refuses
to adopt it, then succeed vacuously). Without rescue the row is stuck
forever AND invisible to retry: the exact no-silent-loss violation.
The rescue pass returns rows with no forward progress past a generous
threshold to `queued` and re-pushes them — the same lease-expiry
semantics as the native reaper, generalized across kernels. Cancelled
rows settle as cancelled instead of redispatching.

Shell runs are created dormant: they hold a protection key but dispatch
no jobs. The application activates them explicitly after its own commit
(the fast path — latency). This sweep is the correctness backstop: it
revalidates dormant runs and either activates them (safe — activation
is idempotent) or stalls them once the grace deadline passes.

Outcome kinds mirror the dispatch path: a hook negative only counts
toward the deadline; hook errors never settle anything — the run stays
dormant and the error surfaces in logs/metrics. A dormant run is not a
failure by itself: young dormancy is normal, old dormancy is the
health signal operators watch.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime, timedelta

from ..sdk import (
    DEFAULT_VALIDATION_GRACE_SECONDS,
    Actor,
    JobContext,
    Registry,
    Storage,
)

log = logging.getLogger("keelflow.reconcile")

#: Sweep cadence. Env-tunable so integration tests can compress time.
SWEEP_INTERVAL_SECONDS = float(
    os.environ.get("KEELFLOW_RECONCILE_INTERVAL_SECONDS", "10"))


async def reconcile_dormant_once(
    session, storage: Storage, registry: Registry, kernel, *,
    limit: int = 50,
) -> dict[str, int]:
    """One sweep pass over dormant runs. Returns outcome counts."""
    counts = {"examined": 0, "activated": 0, "stalled": 0,
              "deferred": 0, "hook_errors": 0, "unkeyed": 0}
    async with session.begin() as uow:
        rows = await storage.runs_dormant_batch(uow, limit=limit)
    for row in rows:
        counts["examined"] += 1
        key = row.get("protection_key")
        if not key:
            # Unkeyed shells cannot be validated: the application must
            # activate them explicitly. They stay dormant — visible in
            # the dormant-age metric, never auto-stalled (absence of a
            # key is a configuration state, not evidence of an orphan).
            counts["unkeyed"] += 1
            continue
        try:
            defn = registry.workflow(row["workflow"])
        except KeyError:
            log.error("dormant run %s has unknown workflow %s",
                      row["id"], row["workflow"])
            counts["hook_errors"] += 1
            continue
        hook = getattr(defn, "validation_hook", None)
        if hook is None:
            log.error(
                "dormant run %s carries protection key but workflow %s "
                "has no validation hook — deployment error, deferring",
                row["id"], row["workflow"])
            counts["hook_errors"] += 1
            continue
        try:
            valid = await hook(key, row.get("inputs") or {})
        except Exception as exc:  # noqa: BLE001 - errors never settle
            # Infrastructure error: never a negative. The run stays
            # dormant for the next pass; persistent errors are the
            # operator-facing signal, not a stall verdict.
            log.warning("validation hook error for run %s (%s)",
                        row["id"], exc)
            counts["hook_errors"] += 1
            continue
        if valid:
            async with session.begin() as uow:
                from .workflow import advance_run

                flipped = await storage.run_activate(uow, row["id"])
                if flipped:
                    await advance_run(
                        uow, storage, row["id"], registry, kernel,
                        JobContext(actor=Actor.system()))
                    counts["activated"] += 1
            continue
        # Negative: key absent in the application. Only the deadline
        # decides between waiting and stalling.
        grace = getattr(defn, "validation_grace_seconds", None)
        grace_s = (grace if grace is not None
                   else DEFAULT_VALIDATION_GRACE_SECONDS)
        since = row.get("dormant_since")
        if since is not None and getattr(since, "tzinfo", None) is None:
            since = since.replace(tzinfo=UTC)
        deadline = since + timedelta(seconds=grace_s) if since else None
        if deadline is None or datetime.now(UTC) < deadline:
            counts["deferred"] += 1
            continue
        async with session.begin() as uow:
            await storage.run_stall(uow, row["id"])
        log.warning(
            "dormant run %s stalled: protection key %r absent in "
            "application past deadline (%.0fs grace)",
            row["id"], key, grace_s)
        counts["stalled"] += 1
    return counts




# ── zombie rescue ─────────────────────────────────────────────────────
# Threshold must exceed the longest legitimately-silent handler window:
# progress heartbeats and lease renewals advance `updated_at`, so a row
# untouched for RESCUE_AFTER_SECONDS has no live owner. Default 10min —
# conservative on purpose: a false rescue costs at-most-once duplicate
# execution (handlers are idempotent; the token fence prevents double
# settlement), a missed rescue costs a permanently stuck job.
#
# Interaction with the native reaper: both return lease-dead rows to
# queued. They cannot fight — both writes are conditional on the
# non-terminal status, whoever commits first wins, the loser's UPDATE
# matches nothing. Native leases usually expire long before this
# threshold, so the reaper handles native rows and this sweep is the
# backstop for kernel-death shapes the reaper cannot see (chancy rows
# never carry leases at all).
RESCUE_AFTER_SECONDS = float(
    os.environ.get("KEELFLOW_RESCUE_AFTER_SECONDS", "600"))


async def rescue_zombies_once(session, storage: Storage, kernel, *,
                              registry=None,
                              after_s: float | None = None,
                              limit: int = 50) -> dict[str, int]:
    # accept either the raw client or the port adapter — supervision
    # passes whatever the worker was configured with
    from .kernel import as_kernel

    kernel = as_kernel(kernel)
    """Return progress-stalled machine jobs to the live dispatch path.

    Covers two wedge shapes:
    - `claimed`/`running` rows whose kernel job died past retry — the
      classic zombie (proven in the database-outage drill: kernel
      retries abandon running rows and succeed vacuously);
    - `queued` rows due for dispatch whose kernel row is gone —
      they sit visible but nothing will ever claim them.

    Human/wait rows never carry dispatch pushes and are excluded —
    they are externally-driven work by design, not zombies. Cancelled
    rows settle as cancelled instead of redispatching. Queued rows with
    a future `run_at` are deliberate delays and left alone.
    """
    after = RESCUE_AFTER_SECONDS if after_s is None else after_s
    counts = {"rescued": 0, "cancelled": 0, "examined": 0}
    async with session.begin() as uow:
        cur = uow.native.cursor()
        await cur.execute(
            """
            SELECT id, type, cancel_requested
              FROM keelflow_jobs
             WHERE ((status IN ('claimed','running'))
                    OR (status = 'queued' AND run_at < now()))
               AND updated_at < now() - interval '1 second' * %s
               AND type NOT LIKE 'human.%%'
               AND type NOT LIKE 'wait.%%'
             ORDER BY updated_at
             LIMIT %s
             FOR UPDATE SKIP LOCKED
            """,
            (after, limit),
        )
        rows = await cur.fetchall()
    for row in rows:
        counts["examined"] += 1
        rid = str(row[0])
        async with session.begin() as uow:
            cur = uow.native.cursor()
            if row[2]:
                # honor the cancel instead of reviving the work — and
                # settle the owning step in the same transaction, or the
                # run wedges in `running` with a `claimed` step forever
                await cur.execute(
                    """
                    UPDATE keelflow_jobs
                       SET status='cancelled', claimed_by=NULL,
                           lease_until=NULL, execution_token=NULL,
                           error='cancelled (rescued from zombie)',
                           updated_at=now()
                     WHERE id=%s AND status IN ('claimed','running')
                    """,
                    (rid,))
                if cur.rowcount:
                    await cur.execute(
                        "SELECT id FROM keelflow_step_runs"
                        " WHERE job_id=%s LIMIT 1", (rid,))
                    sr = await cur.fetchone()
                    if sr and registry is not None:
                        from .workflow import on_job_finished
                        from ..sdk.specs import JobStatus
                        await on_job_finished(
                            uow, storage, kernel, registry, rid,
                            str(sr[0]), JobStatus.CANCELLED, {})
                counts["cancelled"] += cur.rowcount or 0
                log.warning("zombie job %s settled cancelled", rid)
                continue
            await cur.execute(
                """
                UPDATE keelflow_jobs
                   SET status='queued', claimed_by=NULL, lease_until=NULL,
                       execution_token=NULL, run_at=now(), updated_at=now(),
                       error=coalesce(error, '') ||
                             ' | rescued from zombie state'
                 WHERE id=%s AND status IN ('claimed','running','queued')
                """,
                (rid,))
            if not cur.rowcount:
                continue  # somebody else settled it — fine
            step_run_id = None
            await cur.execute(
                "SELECT id FROM keelflow_step_runs WHERE job_id=%s LIMIT 1",
                (rid,))
            sr = await cur.fetchone()
            if sr:
                step_run_id = str(sr[0])
            spec = kernel.job(
                func="keelflow.engine.worker.dispatch",
                queue="default",
                kwargs={"job_id": str(rid), "step_run_id": step_run_id},
                max_attempts=1,
                scheduled_at=None,
                unique_key=f"rescue:{rid}",
                meta={"job_id": str(rid)},
            )
            await kernel.push_ex(uow, spec)
        log.warning(
            "zombie job %s (%s) rescued to queued after %.0fs without "
            "progress — re-dispatched", rid, row[1], after)
        counts["rescued"] += 1
    return counts



async def reconcile_dormant(
    storage: Storage, registry: Registry, kernel, *,
    interval: float | None = None, stop=None,
) -> None:
    """Reconcile forever: dormant shell runs plus zombie job rescue.

    Runs inside the worker process alongside the event dispatcher —
    same supervision model, same failure containment: a crashed pass
    logs and retries next interval, never kills the worker.
    """
    interval = SWEEP_INTERVAL_SECONDS if interval is None else interval
    # Connection failures must never kill the worker: without shell
    # workflows there is nothing to reconcile, and with them the pass
    # simply retries next interval — same containment as the event
    # dispatcher and maintenance loops.
    session = None
    try:
        while not (stop and stop.is_set()):
            busy = False
            try:
                if session is None:
                    session = await storage.connect()
                counts = await reconcile_dormant_once(
                    session, storage, registry, kernel)
                zombies = await rescue_zombies_once(
                    session, storage, kernel, registry=registry)
                if zombies["rescued"] or zombies["cancelled"]:
                    log.warning("zombie rescue: %s", zombies)
                busy = any(counts[k] for k in
                           ("activated", "stalled", "deferred")) or \
                    bool(zombies["rescued"])
            except Exception:
                log.exception("dormant reconciliation pass failed")
                if session is not None:
                    try:
                        await session.close()
                    except Exception:  # noqa: BLE001 - cleanup best effort
                        log.debug("session close after failure raised")
                    session = None
            await asyncio.sleep(interval if not busy else 0)
    finally:
        if session is not None:
            await session.close()
