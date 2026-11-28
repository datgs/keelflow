"""Framework-owned relay (decision 0003): cross-database integration.

The application writes intents into `keelflow_app_outbox` inside its
own business transaction (schema template below, `write_intent`
helper). The relay polls the outbox, and for each unacked intent —
inside ONE engine-database transaction — records durable idempotency,
inserts the event fact, and creates the publish-time fan-out jobs
(decision 0002). Only after the engine commit does it acknowledge the
outbox row. A crash between commit and ack re-delivers the intent and
the dedup table absorbs it: exactly-once effect, at-least-once
delivery.

Failure mode is visible backlog, never silent loss: if the relay
stops, intents accumulate unacked and `outbox lag` (count + age) is
the primary health signal.

Contract shapes:
- domain events — `type` is the event type and fans out into one job
  per declared reaction (decision 0002);
- explicit job intents — `type` is `job.<job-type>`, enqueued directly
  with the payload as-is (no fan-out); use for point-to-point work that
  has no event semantics.
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid

import psycopg
from psycopg.rows import dict_row

log = logging.getLogger("keelflow.relay")

# ── application outbox contract (write side) ────────────────────────────
# Applications apply this DDL in THEIR database and insert intents inside
# their business transactions. Narrow by design — the fact and the work
# records live on the Keelflow side.

APP_OUTBOX_DDL = """\
CREATE TABLE IF NOT EXISTS keelflow_app_outbox (
    intent_id  TEXT PRIMARY KEY,
    type       TEXT NOT NULL,
    payload    JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    acked_at   TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_keelflow_app_outbox_unacked
    ON keelflow_app_outbox (created_at) WHERE acked_at IS NULL;
"""


async def write_intent(cursor, type: str, payload: dict,
                       intent_id: str | None = None) -> str:
    """Write an intent into the application outbox inside the caller's
    transaction. Returns the intent id (generated when omitted) — the
    application should record it alongside its business row when it
    wants end-to-end correlation (and it doubles as the protection key
    under decision 0004)."""
    iid = intent_id or str(uuid.uuid4())
    await cursor.execute(
        "INSERT INTO keelflow_app_outbox (intent_id, type, payload)"
        " VALUES (%s, %s, %s)",
        (iid, type, json.dumps(payload)),
    )
    return iid


# ── relay loop ──────────────────────────────────────────────────────────


class Relay:
    """Polls the application outbox and relays intents into Keelflow.

    Owns both connections and heals them after failure (same principle
    as the scheduler/reconcile supervision loops)."""

    def __init__(self, app_dsn: str, storage, registry, jobs, *,
                 batch_size: int = 100,
                 prune_after_s: float = 86400.0) -> None:
        self.app_dsn = app_dsn
        self.storage = storage
        self.registry = registry
        self.jobs = jobs
        self.batch_size = batch_size
        self.prune_after_s = prune_after_s

    async def _connect_app(self):
        conn = await psycopg.AsyncConnection.connect(
            self.app_dsn, autocommit=False, row_factory=dict_row)
        return conn

    async def relay_once(self) -> int:
        """One relay pass. Returns the number of intents relayed.

        Ordering: engine transaction commits first, ack second — the
        crash window between them redelivers, and the intent dedup
        table absorbs the duplicate."""
        app = await self._connect_app()
        try:
            async with app.transaction(), app.cursor() as cur:
                await cur.execute(
                    "SELECT intent_id, type, payload"
                    " FROM keelflow_app_outbox"
                    " WHERE acked_at IS NULL"
                    " ORDER BY created_at"
                    " LIMIT %s"
                    " FOR UPDATE SKIP LOCKED",
                    (self.batch_size,))
                rows = await cur.fetchall()
            ids = [r["intent_id"] for r in rows]
            n = 0
            for row in rows:
                payload = row["payload"]
                if isinstance(payload, str):
                    payload = json.loads(payload)
                await self._relay_one(row["intent_id"], row["type"],
                                      payload)
                n += 1
            # ack after all engine commits — visible backlog, never loss;
            # pruning runs on every pass (even empty ones) so acked rows
            # do not accumulate forever while the outbox stays idle
            async with app.transaction(), app.cursor() as cur:
                if ids:
                    await cur.execute(
                        "UPDATE keelflow_app_outbox SET acked_at = now()"
                        " WHERE intent_id = ANY(%s)", (ids,))
                if self.prune_after_s:
                    await cur.execute(
                        "DELETE FROM keelflow_app_outbox"
                        " WHERE acked_at < now()"
                        "       - interval '1 second' * %s",
                        (self.prune_after_s,))
            await app.commit()
            return n
        finally:
            await app.close()

    async def _relay_one(self, intent_id: str, type: str,
                         payload: dict) -> None:
        """Relay one intent inside a single engine transaction:
        dedup record + event fact + fan-out jobs — all-or-nothing."""
        from ..engine.events import OutboxEventBus
        from ..sdk import Actor, DomainEvent, JobContext

        session = await self.storage.connect()
        try:
            async with session.begin() as uow:
                cur = uow.native.cursor()
                await cur.execute(
                    "INSERT INTO keelflow_intent_dedup (intent_id, type)"
                    " VALUES (%s, %s) ON CONFLICT (intent_id) DO NOTHING",
                    (intent_id, type))
                if cur.rowcount == 0:
                    # already relayed (crash-window redelivery) — nothing
                    # to enqueue; the ack still proceeds so the backlog
                    # drains
                    return
                ctx = JobContext(actor=Actor.system("relay"),
                                 correlation_id=intent_id)
                if type.startswith("job."):
                    # explicit job intent: one job, no event fact —
                    # dedup key derived from the intent id so the crash
                    # window cannot duplicate a non-terminal job either
                    await (self.jobs.builder(type[4:])
                           .context(ctx)
                           .payload(payload)
                           .deduplication_key(f"intent:{intent_id}")
                           .enqueue(cur))
                    return
                bus = OutboxEventBus(self.storage, self.registry,
                                     self.jobs)
                await bus.publish(DomainEvent(type, payload), cur, ctx)
        finally:
            await session.close()

    async def outbox_lag(self) -> dict:
        """Primary relay health signal: unacked count + oldest age."""
        app = await self._connect_app()
        try:
            async with app.transaction(), app.cursor() as cur:
                await cur.execute(
                    "SELECT count(*) AS unacked,"
                    " EXTRACT(EPOCH FROM (now() - min(created_at)))"
                    " AS oldest_age_s"
                    " FROM keelflow_app_outbox WHERE acked_at IS NULL")
                row = await cur.fetchone()
            await app.rollback()
            return {"unacked": row["unacked"],
                    "oldest_age_s": row["oldest_age_s"]}
        finally:
            await app.close()


async def run_relay(app_dsn: str, storage, registry, jobs, *,
                    interval: float = 1.0, stop=None,
                    batch_size: int = 100) -> None:
    """Supervised relay loop: self-healing sessions, visible backlog on
    failure — the loop must never die silently while intents wait."""
    relay = Relay(app_dsn, storage, registry, jobs, batch_size=batch_size)
    while not (stop and stop.is_set()):
        try:
            n = await relay.relay_once()
        except Exception:
            log.exception("relay pass failed — intents back up in the "
                          "application outbox (visible as lag)")
            n = 0
        await asyncio.sleep(interval if n == 0 else 0.05)
