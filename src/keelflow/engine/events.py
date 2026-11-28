"""EventBus with publish-time fan-out (decision 0002).

`EventBus.publish` writes the event fact into `keelflow_outbox` AND one
job row per declared subscriber — inside the caller's unit of work.
Missing reactions are impossible by construction: a crash rolls back
the event and its jobs together; a commit exposes both.

Subscribers are not callbacks. Every reaction is a real job with its
own retry policy, timeout, and DLQ — a failing reaction can neither
kill siblings nor disappear silently (no-silent-loss). The mapping is
declared statically on the registry (`register_event_fanout`) so any
process can compute the expected fan-out set, which makes the
expected-vs-actual surface auditable.

Dedup keys are framework-derived — `ev:{event_type}:{outbox_id}:{job_type}`
— so republishing the same committed event or reconcile-healing cannot
duplicate a non-terminal reaction job.

The old in-process callback dispatcher is retired: there is no
`dispatch_once`/`dispatch_events` anymore, and outbox rows are pure
event facts (audit/reconcile surface), not work items.
"""
from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime

from ..sdk import DomainEvent, EventBus, JobInsert
from .context import ctx_to_dict
from .kernel import dispatch_spec

log = logging.getLogger("keelflow.events")


class OutboxEventBus(EventBus):
    """Transactional event bus with publish-time fan-out.

    Requires the registry (static fan-out mapping) and the job service
    (kernel + storage) — a bus that cannot create reaction jobs would
    silently lose reactions, violating no-silent-loss.
    """

    def __init__(self, storage, registry, jobs) -> None:
        self._storage = storage
        self._registry = registry
        self._jobs = jobs

    @property
    def storage(self):
        return self._storage

    async def publish(self, event: DomainEvent, uow, ctx=None) -> None:
        """Write the event fact and fan out reaction jobs atomically.

        Caller owns the UoW — all inserts commit or roll back with the
        publisher's transaction. `ctx` is the publishing context; when
        omitted a system context is used for the fan-out jobs.
        """
        from ..sdk import Actor, JobContext

        outbox_id = await self._storage.outbox_insert(uow, event.type, {
            "payload": event.payload,
            "occurred_at": (
                event.occurred_at.isoformat() if event.occurred_at else None
            ),
        })
        job_types = self._fanout(event.type)
        if not job_types:
            return
        parent_ctx = ctx or JobContext(actor=Actor.system())
        for job_type in job_types:
            spec = self._registry.job_type(job_type)
            job_id = uuid.uuid4()
            payload = {
                "event_type": event.type,
                "outbox_id": outbox_id,
                "event": event.payload,
            }
            child_ctx = JobContext(
                actor=Actor.job(str(job_id), via=parent_ctx.actor),
                tenant_id=parent_ctx.tenant_id,
                correlation_id=parent_ctx.correlation_id,
                permissions=parent_ctx.permissions,
                extra={"job_id": str(job_id)},
            )
            now = datetime.now(UTC)
            dedup_key = f"ev:{event.type}:{outbox_id}:{job_type}"
            landed = await self._storage.job_insert(uow, JobInsert(
                id=str(job_id),
                type=job_type,
                payload=payload,
                context=ctx_to_dict(child_ctx),
                max_attempts=spec.retry.max_attempts,
                run_at=now,
                unique_key=dedup_key,
            ))
            if landed != str(job_id):
                # dedup collision — a non-terminal reaction already
                # exists (republish or reconcile-heal); never duplicate.
                log.info("fan-out dedup: %s already exists for %s",
                         job_type, dedup_key)
                continue
            await self._jobs.kernel.push_ex(
                uow,
                dispatch_spec(
                    job_id=job_id,
                    max_attempts=spec.retry.max_attempts,
                    scheduled_at=now,
                    meta={"job_id": str(job_id), "type": job_type},
                ),
            )

    def _fanout(self, event_type: str) -> tuple[str, ...]:
        fanout = getattr(self._registry, "event_fanout", None)
        if fanout is None:
            return ()
        return fanout(event_type)

