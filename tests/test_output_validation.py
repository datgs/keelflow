"""output_schema enforcement at the three completion boundaries.

`JobTypeSpec.output_schema` existed as a declared-but-unenforced field;
docs claimed validation. These tests pin the contract: a malformed
result fails AT the boundary — machine dispatch treats it like a
handler failure (rollback, retry, error message); human completion and
wait signals raise before anything is written.

Requires Postgres at KEELFLOW_TEST_DSN.
"""
from __future__ import annotations

import asyncio
import os
import time

import psycopg
import pytest
import pytest_asyncio
from chancy import Chancy, Queue, Worker
from pydantic import BaseModel

from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
from keelflow.engine.human import HumanTaskService
from keelflow.engine.registry import InMemoryRegistry
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    Actor,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
    RetryPolicy,
    validate_outputs,
)

DSN = os.environ.get(
    "KEELFLOW_TEST_DSN", "postgresql://postgres:postgres@localhost:5544/keelflow_test"
)
CHANCY_PREFIX = "keelflow_test_"


class In(BaseModel):
    x: int = 0


class Out(BaseModel):
    total: int


class StrictOut(BaseModel):
    total: int
    model_config = {"extra": "forbid"}


class BadOutH(JobHandler):
    """Returns outputs that violate the declared output_schema."""

    async def run(self, ctx, payload: In):
        return JobResult(status="done", outputs={"wrong": "shape"})


class GoodOutH(JobHandler):
    async def run(self, ctx, payload: In):
        return JobResult(status="done", outputs={"total": payload.x + 1})


class NoopH(JobHandler):
    async def run(self, ctx, payload: In):
        return JobResult(status="done", outputs={})


async def _conn(autocommit: bool = True):
    return await psycopg.AsyncConnection.connect(DSN, autocommit=autocommit)


@pytest_asyncio.fixture
async def db():
    try:
        conn = await _conn()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"postgres unavailable: {exc}")
    async with conn:
        await apply_async(conn)
        await conn.execute(
            "TRUNCATE keelflow_jobs, keelflow_outbox, keelflow_audit,"
            " keelflow_step_runs, keelflow_workflow_runs, keelflow_chunks,"
            " keelflow_row_status, keelflow_row_archive, keelflow_dlq CASCADE"
        )
        await conn.execute(
            f"TRUNCATE {CHANCY_PREFIX}jobs, {CHANCY_PREFIX}workers,"
            f" {CHANCY_PREFIX}queues CASCADE"
        )
        yield conn


@pytest_asyncio.fixture
async def env(db):
    async with Chancy(DSN, prefix=CHANCY_PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=4, executor=Chancy.Executor.Async,
                  eager_polling=True),
            upsert=True,
        )
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="t.badout@v1", input_schema=In, output_schema=Out,
            handler=BadOutH,
            retry=RetryPolicy(max_attempts=1)))
        reg.register_job_type(JobTypeSpec(
            type="t.goodout@v1", input_schema=In, output_schema=Out,
            handler=GoodOutH))
        reg.register_job_type(JobTypeSpec(
            type="wait.ext@v1", input_schema=In, output_schema=Out,
            is_external_wait=True))
        reg.register_job_type(JobTypeSpec(
            type="human.review@v1", input_schema=In, output_schema=StrictOut,
            handler=NoopH, is_human=True))
        jobs = JobService(reg, kernel, PostgresStorage(DSN))
        worker_mod.configure(registry=reg, dsn=DSN, kernel=kernel)
        yield {"reg": reg, "jobs": jobs, "kernel": kernel}


def _ctx() -> JobContext:
    return JobContext(actor=Actor.user("u1"))


async def _wait_for(db, sql, params, want, timeout=10):
    t0 = time.monotonic()
    row = None
    while time.monotonic() - t0 < timeout:
        row = await (await db.execute(sql, params)).fetchone()
        if row and row[0] == want:
            return row[0]
        await asyncio.sleep(0.1)
    raise AssertionError(f"{sql} not {want} after {timeout}s (last={row!r})")


# ── pure unit-level ─────────────────────────────────────────────────────


def test_validate_outputs_noop_without_schema():
    reg = InMemoryRegistry()
    reg.register_job_type(JobTypeSpec(type="t.x@v1", input_schema=In,
                                      handler=NoopH))
    spec = reg.job_type("t.x@v1")
    validate_outputs(spec, {"anything": "goes"})  # no raise


def test_validate_outputs_raises_on_mismatch():
    reg = InMemoryRegistry()
    reg.register_job_type(JobTypeSpec(type="t.y@v1", input_schema=In,
                                      output_schema=Out, handler=NoopH))
    spec = reg.job_type("t.y@v1")
    with pytest.raises(Exception, match="total"):
        validate_outputs(spec, {"wrong": 1})
    validate_outputs(spec, {"total": 5})  # passes


# ── machine dispatch boundary ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_machine_output_mismatch_fails_job_at_boundary(env, db):
    """Handler returning shape-violating outputs → job FAILED, error
    names the validation, and the write rolled back with the dispatch
    transaction (no partial done state)."""
    ctx = _ctx()
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        ref = await env["jobs"].builder("t.badout@v1").payload({"x": 1}).context(ctx).enqueue(cur)
    worker = Worker(env["kernel"], shutdown_timeout=5)
    await worker.start()
    try:
        await _wait_for(db, "SELECT status FROM keelflow_jobs WHERE id=%s",
                        (str(ref.id),), "failed")
    finally:
        await worker.stop(timeout=5)
    err = await (await db.execute(
        "SELECT error FROM keelflow_jobs WHERE id=%s",
        (str(ref.id),))).fetchone()
    assert err and err[0] and "total" in err[0]


@pytest.mark.asyncio
async def test_machine_output_match_passes(env, db):
    ctx = _ctx()
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        ref = await env["jobs"].builder("t.goodout@v1").payload({"x": 1}).context(ctx).enqueue(cur)
    worker = Worker(env["kernel"], shutdown_timeout=5)
    await worker.start()
    try:
        await _wait_for(db, "SELECT status FROM keelflow_jobs WHERE id=%s",
                        (str(ref.id),), "done")
    finally:
        await worker.stop(timeout=5)


# ── wait signal boundary ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_wait_signal_mismatch_raises_nothing_written(env, db):
    # waits materialize only as workflow steps — start a one-step run
    from keelflow.sdk import StepSpec, WorkflowDefinition
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.outv@v1",
        steps=(StepSpec(id="w", type="wait.ext@v1"),)))
    ctx = _ctx()
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        run = await __import__("keelflow.engine.workflow", fromlist=["WorkflowService"]).WorkflowService(env["reg"], env["jobs"]).start("wf.outv@v1", {}, ctx, cur)
    row = await (await db.execute(
        "SELECT job_id FROM keelflow_step_runs WHERE run_id=%s",
        (str(run.id),))).fetchone()
    job_id = str(row[0])
    sig_ctx = JobContext(actor=Actor.service("vendor"),
                         permissions=frozenset({"job.signal"}))
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
    ):
        with pytest.raises(Exception, match="total"):
            await env["jobs"].signal(conn, job_id, {"wrong": 1}, sig_ctx)
    # nothing written: the wait is still open
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "waiting"
    # a correct signal then resolves it fine
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
    ):
        await env["jobs"].signal(conn, job_id, {"total": 42}, sig_ctx)
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "done"


# ── human completion boundary ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_human_complete_mismatch_raises_nothing_written(env, db):
    # human jobs materialize as workflow steps (the canonical path —
    # direct enqueue does not put them in the human lifecycle)
    from keelflow.engine.workflow import WorkflowService
    from keelflow.sdk import StepSpec, WorkflowDefinition
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.hv@v1",
        steps=(StepSpec(id="h", type="human.review@v1"),)))
    ctx = _ctx()
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        run = await WorkflowService(env["reg"], env["jobs"]).start(
            "wf.hv@v1", {}, ctx, cur)
    row = await (await db.execute(
        "SELECT job_id FROM keelflow_step_runs WHERE run_id=%s",
        (str(run.id),))).fetchone()
    job_id = str(row[0])
    human = HumanTaskService(env["reg"], kernel=env["kernel"])
    who = Actor.user("u-reviewer")
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
    ):
        await human.claim(conn, job_id, who, roles=[])
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
    ):
        # StrictOut forbids the extra key AND requires total — this
        # payload violates both
        with pytest.raises(Exception, match="total"):
            await human.complete(conn, job_id, who,
                                 {"decision": "approve"}, roles=[])
    # still claimed, not done — the human can fix the form and retry
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "claimed"
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
    ):
        await human.complete(conn, job_id, who, {"total": 7}, roles=[])
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "done"


@pytest.mark.asyncio
async def test_direct_human_enqueue_rejected(env, db):
    """Regression: a direct-enqueued human job would be kernel-claimed
    and auto-completed without any human seeing it — the lifecycle
    invariant violation this guard prevents."""
    from keelflow.engine.enqueue import EnqueueError
    ctx = _ctx()
    with pytest.raises(EnqueueError, match="human"):
        async with (
            await _conn(autocommit=False) as conn,
            conn.transaction(),
            conn.cursor() as cur,
        ):
            await env["jobs"].builder("human.review@v1") \
                .payload({"x": 1}).context(ctx).enqueue(cur)
