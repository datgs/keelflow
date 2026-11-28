"""Publish-time fan-out contract tests (decision 0002).

Events are facts; reactions are jobs. Publishing inside the caller's
UoW inserts the outbox row plus one job per declared subscriber — all
or nothing. There is no dispatcher anymore.

Requires Postgres at KEELFLOW_TEST_DSN.
"""
from __future__ import annotations

import os

import psycopg
import pytest
import pytest_asyncio
from pydantic import BaseModel

from keelflow.engine.enqueue import JobService
from keelflow.engine.events import OutboxEventBus
from keelflow.engine.registry import InMemoryRegistry
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    Actor,
    DomainEvent,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
)

DSN = os.environ.get(
    "KEELFLOW_TEST_DSN", "postgresql://postgres:postgres@localhost:5544/keelflow_test"
)
CHANCY_PREFIX = "keelflow_test_"

STORAGE = PostgresStorage(DSN)

HANDLED: list[dict] = []


class In(BaseModel):
    event_type: str = ""
    outbox_id: int = 0
    event: dict = {}


class ReactionH(JobHandler):
    async def run(self, ctx, payload: In):
        HANDLED.append(payload.event)
        return JobResult(status="done", outputs={"seen": True})


async def _conn(autocommit: bool = True):
    return await psycopg.AsyncConnection.connect(DSN, autocommit=autocommit)


@pytest_asyncio.fixture
async def db():
    try:
        conn = await _conn()
    except Exception as exc:  # noqa: BLE001 - env-dependent skip
        pytest.skip(f"postgres unavailable: {exc}")
    async with conn:
        await apply_async(conn)
        await conn.execute(
            "TRUNCATE keelflow_jobs, keelflow_outbox,"
            " keelflow_outbox_deliveries CASCADE"
        )
        HANDLED.clear()
        yield conn


@pytest_asyncio.fixture
async def env(db):
    from chancy import Chancy

    async with Chancy(DSN, prefix=CHANCY_PREFIX) as kernel:
        await kernel.migrate()
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="react.notify@v1", input_schema=In, handler=ReactionH))
        reg.register_job_type(JobTypeSpec(
            type="react.projection@v1", input_schema=In, handler=ReactionH))
        reg.register_event_fanout(
            "order.paid@v1", ["react.notify@v1", "react.projection@v1"])
        jobs = JobService(reg, kernel, STORAGE)
        bus = OutboxEventBus(STORAGE, reg, jobs)
        yield {"reg": reg, "jobs": jobs, "bus": bus, "kernel": kernel}


async def _publish(bus, event_type, payload):
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        await bus.publish(DomainEvent(type=event_type, payload=payload), cur)


@pytest.mark.asyncio
async def test_publish_fans_out_jobs_atomically(env, db):
    await _publish(env["bus"], "order.paid@v1", {"order_id": "o-1"})
    jobs = await (await db.execute(
        "SELECT type, unique_key, payload FROM keelflow_jobs"
        " ORDER BY type")).fetchall()
    assert len(jobs) == 2
    types = sorted(j[0] for j in jobs)
    assert types == ["react.notify@v1", "react.projection@v1"]
    # framework-derived dedup key links the job to its event fact
    outbox = await (await db.execute(
        "SELECT id, status FROM keelflow_outbox")).fetchone()
    assert outbox[1] == "published"
    for j in jobs:
        assert j[1] == f"ev:order.paid@v1:{outbox[0]}:{j[0]}"
        assert j[2]["outbox_id"] == outbox[0]
        assert j[2]["event"] == {"order_id": "o-1"}


@pytest.mark.asyncio
async def test_rollback_produces_no_event_no_jobs(env, db):
    with pytest.raises(RuntimeError):
        async with await _conn(autocommit=False) as conn:
            async with conn.transaction(), conn.cursor() as cur:
                await env["bus"].publish(
                    DomainEvent(type="order.paid@v1", payload={"x": 1}), cur)
                raise RuntimeError("abort")
    counts = await (await db.execute(
        "SELECT (SELECT count(*) FROM keelflow_outbox),"
        " (SELECT count(*) FROM keelflow_jobs)")).fetchone()
    assert counts == (0, 0)


@pytest.mark.asyncio
async def test_unmapped_event_records_fact_only(env, db):
    await _publish(env["bus"], "order.shipped@v1", {"order_id": "o-2"})
    counts = await (await db.execute(
        "SELECT (SELECT count(*) FROM keelflow_outbox),"
        " (SELECT count(*) FROM keelflow_jobs)")).fetchone()
    assert counts == (1, 0)


@pytest.mark.asyncio
async def test_unknown_fanout_type_fails_at_registration(db):
    reg = InMemoryRegistry()
    reg.register_job_type(JobTypeSpec(
        type="react.notify@v1", input_schema=In, handler=ReactionH))
    with pytest.raises(ValueError, match="unregistered job type"):
        reg.register_event_fanout("e@v1", ["react.ghost@v1"])


@pytest.mark.asyncio
async def test_wildcard_fanout_merges(env, db):
    env["reg"].register_event_fanout("*", [])
    # wildcard with specific: both apply
    env["reg"].register_job_type(JobTypeSpec(
        type="react.audit@v1", input_schema=In, handler=ReactionH))
    env["reg"].register_event_fanout("*", ["react.audit@v1"])
    await _publish(env["bus"], "order.paid@v1", {"order_id": "o-3"})
    jobs = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 3  # notify + projection + audit(wildcard)


@pytest.mark.asyncio
async def test_republishes_cannot_duplicate_nonterminal_reactions(env, db):
    """Reconcile-heal / double publish of the SAME event row: the
    framework-derived dedup key collapses duplicates while the reaction
    is non-terminal."""
    await _publish(env["bus"], "order.paid@v1", {"order_id": "o-4"})
    outbox = await (await db.execute(
        "SELECT id FROM keelflow_outbox")).fetchone()
    # simulate a relay/reconciler re-deriving jobs for the same fact:
    # insert again with the same dedup key through job_insert
    from keelflow.sdk import JobInsert
    import uuid as _uuid
    from datetime import UTC, datetime

    async with await _conn(autocommit=False) as conn:
        async with conn.transaction(), conn.cursor() as cur:
            dup_id = str(_uuid.uuid4())
            landed = await STORAGE.job_insert(cur, JobInsert(
                id=dup_id, type="react.notify@v1",
                payload={"event": {}}, context={},
                max_attempts=3, run_at=datetime.now(UTC),
                unique_key=f"ev:order.paid@v1:{outbox[0]}:react.notify@v1"))
    assert landed != dup_id  # existing non-terminal job returned instead
    jobs = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 2  # still exactly one per subscriber
