"""Dormant-run reconciliation sweep (decision 0004).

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


async def reconcile_dormant(
    storage: Storage, registry: Registry, kernel, *,
    interval: float | None = None, stop=None,
) -> None:
    """Poll dormant runs forever; stop via asyncio.Event or cancellation.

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
                busy = any(counts[k] for k in
                           ("activated", "stalled", "deferred"))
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
