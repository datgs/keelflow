"""Framework relay acceptance tests (decision 0003).

Two databases: `keelflow_test` is the engine store (jobs/facts/dedup),
`keelflow_test_app` is the application database (outbox + business
rows). Fault injection covers the crash window between engine commit
and outbox ack, duplicate delivery, and redelivery after restart.
"""
from __future__ import annotations

import uuid

import psycopg
import pytest
import pytest_asyncio
from chancy import Chancy
from pydantic import BaseModel

from conftest import CHANCY_PREFIX, DSN
from keelflow.engine.enqueue import JobService
from keelflow.engine.registry import InMemoryRegistry
from keelflow.postgres.relay import APP_OUTBOX_DDL, Relay, write_intent
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import JobHandler, JobResult, JobTypeSpec

APP_DSN = DSN.rsplit("/", 1)[0] + "/keelflow_test_app"
HITS: list[str] = []


class In(BaseModel):
    order_id: str = ""


class Notify(JobHandler):
    async def run(self, ctx, payload):
        HITS.append(payload.event.get("order_id") if hasattr(
            payload, "event") else "direct")
        return JobResult(status="done", outputs={})


async def _conn(dsn, autocommit=True):
    return await psycopg.AsyncConnection.connect(dsn, autocommit=autocommit)


@pytest_asyncio.fixture
async def app_conn():
    try:
        conn = await _conn(APP_DSN)
    except Exception as exc:  # noqa: BLE001 - env-dependent skip
        pytest.skip(f"app database unavailable: {exc}")
    async with conn:
        await apply_async(conn)
        await conn.execute(APP_OUTBOX_DDL)
        await conn.execute("TRUNCATE keelflow_app_outbox")
        yield conn


@pytest_asyncio.fixture
async def engine():
    try:
        conn = await _conn(DSN)
    except Exception as exc:  # noqa: BLE001 - env-dependent skip
        pytest.skip(f"engine database unavailable: {exc}")
    async with conn:
        await apply_async(conn)
        await conn.execute(
            "TRUNCATE keelflow_jobs, keelflow_outbox,"
            " keelflow_intent_dedup, keelflow_dlq CASCADE")
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="react.notify@v1", input_schema=In, handler=Notify))
        reg.register_event_fanout("order.paid@v1", ["react.notify@v1"])
        reg.register_job_type(JobTypeSpec(
            type="invoice.issue@v1", input_schema=In, handler=Notify))
        storage = PostgresStorage(DSN)
        async with Chancy(DSN, prefix=CHANCY_PREFIX) as kernel:
            await kernel.migrate()
            jobs = JobService(reg, kernel, storage)
            HITS.clear()
            yield {"conn": conn, "reg": reg, "storage": storage,
                   "jobs": jobs}


async def _write_intent(app_conn, type, payload):
    async with app_conn.transaction(), app_conn.cursor() as cur:
        return await write_intent(cur, type, payload)


# ── happy path ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_relay_creates_fact_and_fanout_jobs(app_conn, engine):
    iid = await _write_intent(app_conn, "order.paid@v1",
                              {"order_id": "SO-1"})
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])
    n = await relay.relay_once()
    assert n == 1
    rows = await (await engine["conn"].execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert rows[0] == 1  # one reaction job
    fact = await (await engine["conn"].execute(
        "SELECT event_type, status FROM keelflow_outbox")).fetchone()
    assert fact[0] == "order.paid@v1" and fact[1] == "published"
    dedup = await (await engine["conn"].execute(
        "SELECT intent_id FROM keelflow_intent_dedup")).fetchone()
    assert dedup[0] == iid
    ack = await (await app_conn.execute(
        "SELECT acked_at IS NOT NULL FROM keelflow_app_outbox"
        " WHERE intent_id=%s", (iid,))).fetchone()
    assert ack[0] is True


@pytest.mark.asyncio
async def test_relay_empty_outbox_is_noop(app_conn, engine):
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])
    assert await relay.relay_once() == 0


# ── crash window: engine commit succeeded, ack lost ───────────────────────


@pytest.mark.asyncio
async def test_redelivery_after_crash_window_is_absorbed(app_conn, engine):
    """Engine commit succeeds but the ack is lost (relay crash between
    the two) — the redelivery must NOT duplicate the fact or the
    reaction jobs; the dedup table absorbs it and the backlog drains."""
    iid = await _write_intent(app_conn, "order.paid@v1",
                              {"order_id": "SO-9"})
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])

    # first pass relays but we simulate the lost ack by resetting it
    await relay.relay_once()
    await app_conn.execute(
        "UPDATE keelflow_app_outbox SET acked_at = NULL"
        " WHERE intent_id=%s", (iid,))

    # jobs now terminate (simulating time passing — a worker completes)
    await engine["conn"].execute(
        "UPDATE keelflow_jobs SET status='done' WHERE status='pending'")

    # redelivery: must not duplicate even though the job is terminal —
    # THIS is why the non-terminal dedup window was insufficient
    n = await relay.relay_once()
    assert n == 1  # pass processes it (and acks)
    jobs = await (await engine["conn"].execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 1  # still exactly one reaction job
    facts = await (await engine["conn"].execute(
        "SELECT count(*) FROM keelflow_outbox")).fetchone()
    assert facts[0] == 1  # and exactly one fact
    ack = await (await app_conn.execute(
        "SELECT acked_at IS NOT NULL FROM keelflow_app_outbox"
        " WHERE intent_id=%s", (iid,))).fetchone()
    assert ack[0] is True  # backlog drained


# ── concurrent delivery of the same intent id ─────────────────────────────


@pytest.mark.asyncio
async def test_same_intent_written_twice_relays_once(app_conn, engine):
    """The application retried its insert path after a crash and the
    same intent id lands twice (or the writer replays). Whatever the
    cause, the engine keeps exactly one fact and one reaction."""
    iid = str(uuid.uuid4())
    assert iid
    async with app_conn.transaction(), app_conn.cursor() as cur:
        await write_intent(cur, "order.paid@v1", {"order_id": "SO-7"},
                           intent_id=iid)
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])
    await relay.relay_once()
    # writer replays the same intent id (new row cannot share the pk —
    # but the dedup table is the guard across re-inserts after pruning;
    # simulate by direct re-relay of the same id)
    await relay._relay_one(iid, "order.paid@v1", {"order_id": "SO-7"})
    jobs = await (await engine["conn"].execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 1


# ── prune: acked rows age out, unacked never ──────────────────────────────


@pytest.mark.asyncio
async def test_prune_only_acked_rows(app_conn, engine):
    await _write_intent(app_conn, "order.paid@v1",
                        {"order_id": "SO-5"})
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"], prune_after_s=1.0)
    async with app_conn.transaction(), app_conn.cursor() as cur:
        await write_intent(cur, "order.paid@v1", {"order_id": "SO-6"})
    await relay.relay_once()
    # age the acks past the horizon, then a no-op pass prunes them
    await app_conn.execute(
        "UPDATE keelflow_app_outbox SET acked_at = now() - interval '1 hour'")
    n = await relay.relay_once()
    assert n == 0
    rows = await (await app_conn.execute(
        "SELECT count(*) FROM keelflow_app_outbox")).fetchone()
    assert rows[0] == 0  # acked + aged rows pruned
    # unacked rows are never pruned even past the horizon
    async with app_conn.transaction(), app_conn.cursor() as cur:
        await write_intent(cur, "order.paid@v1", {"order_id": "SO-8"})
    await app_conn.execute(
        "UPDATE keelflow_app_outbox SET created_at = now()"
        " - interval '2 days' WHERE acked_at IS NULL")
    await relay.relay_once()  # relays it — unacked rows are never lost
    lag = await relay.outbox_lag()
    assert lag["unacked"] == 0


# ── outbox lag observability ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_outbox_lag_reports_backlog(app_conn, engine):
    await _write_intent(app_conn, "order.paid@v1", {"order_id": "SO-3"})
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])
    lag = await relay.outbox_lag()
    assert lag["unacked"] == 1
    assert lag["oldest_age_s"] is not None and lag["oldest_age_s"] >= 0
    await relay.relay_once()
    lag = await relay.outbox_lag()
    assert lag["unacked"] == 0


@pytest.mark.asyncio
async def test_engine_failure_leaves_intent_unacked(app_conn, engine):
    """Negative proof for the ack ordering: if the engine transaction
    fails, nothing is acked — the intent remains visible backlog."""
    iid = await _write_intent(app_conn, "order.paid@v1",
                              {"order_id": "SO-X"})
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])

    async def boom(*a, **k):
        raise RuntimeError("engine database down")

    relay._relay_one = boom  # simulate engine-side failure
    try:
        await relay.relay_once()
        raise AssertionError("relay should have failed")
    except RuntimeError:
        pass
    ack = await (await app_conn.execute(
        "SELECT acked_at IS NOT NULL FROM keelflow_app_outbox"
        " WHERE intent_id=%s", (iid,))).fetchone()
    assert ack[0] is False  # never acked — visible backlog, no loss
    lag = await relay.outbox_lag()
    assert lag["unacked"] == 1  # and the lag metric sees it


@pytest.mark.asyncio
async def test_explicit_job_intent_enqueues_one_job(app_conn, engine):
    """Explicit intents (`job.<type>`) carry work directly — no event
    fact, one job whose dedup key derives from the intent id."""
    iid = await _write_intent(app_conn, "job.invoice.issue@v1",
                              {"order_id": "SO-11"})
    relay = Relay(APP_DSN, engine["storage"], engine["reg"],
                  engine["jobs"])
    await relay.relay_once()
    rows = await (await engine["conn"].execute(
        "SELECT type, unique_key FROM keelflow_jobs")).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "invoice.issue@v1"
    assert rows[0][1] == f"intent:{iid}"
    facts = await (await engine["conn"].execute(
        "SELECT event_type FROM keelflow_outbox")).fetchall()
    # explicit work has no DOMAIN fact; the engine's own job.enqueued
    # lifecycle fact is emitted as always (facts do not fan out)
    assert [f[0] for f in facts] == ["job.enqueued"]
    # redelivery after lost ack still creates nothing
    await app_conn.execute(
        "UPDATE keelflow_app_outbox SET acked_at=NULL WHERE intent_id=%s",
        (iid,))
    await relay.relay_once()
    rows = await (await engine["conn"].execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert rows[0] == 1


@pytest.mark.asyncio
async def test_concurrent_relays_do_not_double_relay(app_conn, engine):
    """Two relay instances racing over the same batch: SKIP LOCKED
    partitioning plus the durable dedup table mean exactly-once effect
    even when both see overlapping rows."""
    import asyncio

    for i in range(6):
        await _write_intent(app_conn, "order.paid@v1",
                            {"order_id": f"SO-C{i}"})
    r1 = Relay(APP_DSN, engine["storage"], engine["reg"], engine["jobs"])
    r2 = Relay(APP_DSN, engine["storage"], engine["reg"], engine["jobs"])
    await asyncio.gather(r1.relay_once(), r2.relay_once())
    # drain whatever the loser skipped
    await r1.relay_once()
    await r2.relay_once()
    rows = await (await engine["conn"].execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert rows[0] == 6  # exactly one reaction per intent
    lag = await r1.outbox_lag()
    assert lag["unacked"] == 0

