"""T11 + T12 contract tests: human task inbox + entity state machine."""
from __future__ import annotations

import os

import psycopg
import pytest
import pytest_asyncio
from chancy import Chancy, Queue, Worker
from pydantic import BaseModel

from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
from keelflow.engine.human import HumanTaskService
from keelflow.engine.registry import InMemoryRegistry
from keelflow.engine.statemachine import EngineStateMachineService
from keelflow.engine.workflow import WorkflowService
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    Actor,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
    StateMachineDefinition,
    StepSpec,
    TransitionSpec,
    WorkflowDefinition,
)

DSN = os.environ.get(
    "KEELFLOW_TEST_DSN", "postgresql://postgres:postgres@localhost:5544/keelflow_test"
)
CHANCY_PREFIX = "keelflow_test_"


class P(BaseModel):
    pass


class H(JobHandler):
    async def run(self, ctx, payload):
        return JobResult(status="done", outputs={"ok": True})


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
            "TRUNCATE keelflow_jobs, keelflow_outbox, keelflow_audit,"
            " keelflow_step_runs, keelflow_workflow_runs, keelflow_chunks,"
            " keelflow_row_status, keelflow_row_archive, keelflow_dlq, keelflow_entity_state CASCADE"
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
        reg.register_job_type(JobTypeSpec(type="wf.step@v1", input_schema=P, handler=H))
        reg.register_job_type(JobTypeSpec(
            type="human.review@v1", input_schema=P, handler=H, is_human=True))
        jobs = JobService(reg, kernel, PostgresStorage(DSN))
        worker_mod.configure(registry=reg, dsn=DSN, kernel=kernel)
        sm = EngineStateMachineService(reg, kernel)
        await sm.ensure_schema(db)
        human = HumanTaskService(reg, kernel)
        wf = WorkflowService(reg, jobs)
        yield {"reg": reg, "jobs": jobs, "sm": sm, "human": human, "wf": wf,
               "kernel": kernel}


@pytest.mark.asyncio
async def test_transition_valid_and_guard(env, db):
    env["reg"].register_permission("inv.submit")
    env["reg"].register_permission("inv.approve")
    env["reg"].register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "in_review", "approved"),
        transitions=(
            TransitionSpec("draft", "in_review", "submit",
                           guard={"permission": "inv.submit"}),
            TransitionSpec("in_review", "approved", "approve",
                           guard={"permission": "inv.approve"}),
        ),
        initial="draft",
    ))
    ctx = JobContext(actor=Actor.user("u1"),
                     permissions=frozenset({"inv.submit"}))
    entity = type("E", (), {"type": "invoice", "id": "inv-1"})()
    from keelflow.sdk import EntityRef
    entity = EntityRef(type="invoice", id="inv-1")

    async with await _conn(autocommit=False) as conn:
        # missing permission → rejected
        with pytest.raises(PermissionError):
            async with conn.transaction(), conn.cursor() as cur:
                await env["sm"].transition(entity, "submit",
                                           JobContext(actor=Actor.user("u2")), cur)
        await conn.rollback()
        # invalid action → rejected
        with pytest.raises(ValueError, match="cannot approve"):
            async with conn.transaction(), conn.cursor() as cur:
                await env["sm"].transition(entity, "approve", ctx, cur)
        await conn.rollback()
        # valid
        async with conn.transaction(), conn.cursor() as cur:
            await env["sm"].transition(entity, "submit", ctx, cur)
        assert await env["sm"].current(entity, conn) == "in_review"
        actions = await env["sm"].allowed_actions(entity, ctx.actor, conn)
        # u1 lacks inv.approve → filtered out
        assert actions == []


@pytest.mark.asyncio
async def test_creates_job_and_workflow(env, db):
    env["reg"].register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "in_review", "approved"),
        transitions=(
            TransitionSpec("draft", "in_review", "submit",
                           creates_job="human.review@v1",
                           guard={"assignee_role": "finance"}),
            TransitionSpec("in_review", "approved", "approve",
                           triggers_workflow="post.wf@v1"),
        ),
        initial="draft",
    ))
    env["reg"].register_workflow(WorkflowDefinition(
        name="post.wf@v1",
        steps=(StepSpec(id="s1", type="wf.step@v1"),),
    ))
    ctx = JobContext(actor=Actor.user("u1"), permissions=frozenset({"*"}))
    from keelflow.sdk import EntityRef
    entity = EntityRef(type="invoice", id="inv-2")

    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            await env["sm"].transition(entity, "submit", ctx, cur)
    # human task created, assigned to finance role
    tasks = await env["human"].my_tasks(db, Actor.user("anyone"),
                                        roles=["finance"])
    assert len(tasks) == 1
    assert tasks[0]["type"] == "human.review@v1"
    assert tasks[0]["assignee"] == "role:finance"

    # claim as a finance user then complete → approve transition + workflow
    job_id = str(tasks[0]["id"])
    await env["human"].claim(db, job_id, Actor.user("u_fin"),
                             roles=["finance"])
    with pytest.raises(PermissionError):
        await env["human"].claim(db, job_id, Actor.user("other"),
                                 roles=["finance"])
    await env["human"].complete(db, job_id, Actor.user("u_fin"),
                                {"decision": "ok"}, roles=["finance"])
    job = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,)
    )).fetchone()
    assert job[0] == "done"

    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            await env["sm"].transition(entity, "approve", ctx, cur)
    # workflow run started + step job enqueued
    run = await (await db.execute(
        "SELECT status FROM keelflow_workflow_runs"
    )).fetchone()
    assert run[0] in ("running", "done")
    step_job = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs WHERE type='wf.step@v1'"
    )).fetchone()
    assert step_job[0] == 1


@pytest.mark.asyncio
async def test_escalate_overdue(env, db):
    """escalate_overdue reassigns stale tasks to a role (and the
    interval parameterization actually executes)."""
    from datetime import UTC, datetime, timedelta

    async with (await _conn(False)) as conn:
        await conn.execute(
            "INSERT INTO keelflow_jobs (id, type, status, payload, context,"
            " run_at, assignee, created_at, updated_at)"
            " VALUES (gen_random_uuid(), 'human.review@v1', 'waiting', "
            " '{}', '{}', %s, 'role:finance', %s, %s)",
            (datetime.now(UTC),
             datetime.now(UTC) - timedelta(days=10),
             datetime.now(UTC) - timedelta(days=10)),
        )
        await conn.commit()
    n = await env["human"].escalate_overdue(
        db, older_than_days=5, to_role="lead")
    assert n == 1
    row = await (await db.execute(
        "SELECT assignee, status FROM keelflow_jobs"
        " WHERE type='human.review@v1'"
    )).fetchone()
    assert row == ("role:lead", "waiting")
    # fresh task is not escalated
    n2 = await env["human"].escalate_overdue(
        db, older_than_days=30, to_role="lead")
    assert n2 == 0


@pytest.mark.asyncio
async def test_human_step_parks_then_unblocks_run(env, db):
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.human@v1",
        steps=(
            StepSpec(id="a", type="wf.step@v1"),
            StepSpec(id="review", type="human.review@v1", needs=("a",)),
            StepSpec(id="b", type="wf.step@v1", needs=("review",)),
        ),
    ))
    ctx = JobContext(actor=Actor.user("u1"))
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            ref = await env["wf"].start("wf.human@v1", {}, ctx, cur)

    w = Worker(env["kernel"], shutdown_timeout=5)
    await w.start()
    try:
        # wait for 'a' to finish and human job to appear
        human_job_id = None
        for _ in range(150):
            row = await (await db.execute(
                "SELECT id FROM keelflow_jobs WHERE type='human.review@v1'"
            )).fetchone()
            if row:
                human_job_id = str(row[0])
                break
            import asyncio
            await asyncio.sleep(0.1)
        assert human_job_id
        # run is still active (human step pending)
        status = await (await db.execute(
            "SELECT status FROM keelflow_workflow_runs WHERE id=%s", (ref.id,)
        )).fetchone()
        assert status[0] == "running"

        # human claims then completes the task (strict ownership —
        # completion requires claimed-by-owner) → workflow unblocks
        await env["human"].claim(db, human_job_id, Actor.user("u1"),
                                 roles=["finance"])
        await env["human"].complete(db, human_job_id, Actor.user("u1"),
                                    roles=["finance"])
        for _ in range(150):
            row = await (await db.execute(
                "SELECT status FROM keelflow_workflow_runs WHERE id=%s", (ref.id,)
            )).fetchone()
            if row[0] == "done":
                break
            import asyncio
            await asyncio.sleep(0.1)
        assert row[0] == "done"
    finally:
        await w.stop(timeout=5)


@pytest.mark.asyncio
async def test_strict_completion_contract(env, db):
    """Strict completion proofs (status-vocabulary plan):

    - negative: completing a `waiting` task raises even when the actor
      is the correct assignee (complete AND complete_and_transition);
    - negative: completing as a non-owner after another user claimed
      raises PermissionError;
    - positive: claim then complete by the same owner succeeds;
    - idempotent re-claim by the owner is a no-op (one-click pattern).
    """
    env["reg"].register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "in_review", "approved", "rejected"),
        transitions=(
            TransitionSpec("draft", "in_review", "submit",
                           creates_job="human.review@v1",
                           guard={"assignee_role": "finance",
                                  "sm_actions": {"approve": "approve",
                                                 "reject": "reject"}}),
            TransitionSpec("in_review", "approved", "approve"),
            TransitionSpec("in_review", "rejected", "reject"),
        ),
        initial="draft",
    ))
    from keelflow.sdk import EntityRef
    entity = EntityRef(type="invoice", id="inv-strict")
    ctx = JobContext(actor=Actor.user("u1"), permissions=frozenset({"*"}))
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            await env["sm"].transition(entity, "submit", ctx, cur)
    tasks = await env["human"].my_tasks(db, Actor.user("u_fin"),
                                        roles=["finance"])
    assert len(tasks) == 1
    job_id = str(tasks[0]["id"])
    assert tasks[0]["status"] == "waiting"

    # negative: complete from waiting — correct assignee, no claim
    with pytest.raises(ValueError, match="not claimed"):
        await env["human"].complete(db, job_id, Actor.user("u_fin"),
                                    {"decision": "approve"},
                                    roles=["finance"])
    with pytest.raises(ValueError, match="not claimed"):
        await env["human"].complete_and_transition(
            db, job_id, Actor.user("u_fin"), "approve", ctx,
            roles=["finance"])

    # someone else claims first → non-owner complete raises PermissionError
    await env["human"].claim(db, job_id, Actor.user("u_other"),
                             roles=["finance"])
    with pytest.raises(PermissionError):
        await env["human"].complete(db, job_id, Actor.user("u_fin"),
                                    {"decision": "approve"},
                                    roles=["finance"])
    # owner releases, correct assignee claims + completes — positive path
    await env["human"].release(db, job_id, Actor.user("u_other"),
                               roles=["finance"])
    job = await (await db.execute(
        "SELECT status, claimed_by FROM keelflow_jobs WHERE id=%s", (job_id,)
    )).fetchone()
    assert job[0] == "waiting" and job[1] is None
    await env["human"].claim(db, job_id, Actor.user("u_fin"),
                             roles=["finance"])
    # idempotent re-claim inside the same user-facing action — no-op
    await env["human"].claim(db, job_id, Actor.user("u_fin"),
                             roles=["finance"])
    await env["human"].complete_and_transition(
        db, job_id, Actor.user("u_fin"), "approve", ctx,
        roles=["finance"])
    job = await (await db.execute(
        "SELECT status, claimed_by FROM keelflow_jobs WHERE id=%s", (job_id,)
    )).fetchone()
    assert job[0] == "done" and job[1] == "user:u_fin"


@pytest.mark.asyncio
async def test_human_cancel_ownership_boundaries(env, db):
    """Pinned cancellation policy:

    - cancel while `waiting` (unclaimed) → terminalized `cancelled`
      immediately, owning step advances in the same transaction;
    - cancel while claimed → flag only; owner release terminalizes
      `cancelled` instead of returning to the pool;
    - completion wins over the flag unconditionally once claimed.
    """
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.human@v1",
        steps=(StepSpec(id="review", type="human.review@v1"),),
    ))
    ctx = JobContext(actor=Actor.user("u1"))

    # ── case 1: unclaimed cancel terminalizes immediately + step advances
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            ref = await env["wf"].start("wf.human@v1", {}, ctx, cur)
    row = await (await db.execute(
        "SELECT id, status FROM keelflow_jobs WHERE type='human.review@v1'"
    )).fetchone()
    job_id, status = str(row[0]), row[1]
    assert status == "waiting"  # human jobs insert waiting, never queued
    cancel_ctx = JobContext(actor=Actor.user("u1"),
                            permissions=frozenset({"job.cancel"}))
    landed = await env["jobs"].cancel(job_id, cancel_ctx)
    assert landed is True
    job = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,)
    )).fetchone()
    assert job[0] == "cancelled"
    step = await (await db.execute(
        "SELECT status FROM keelflow_step_runs WHERE job_id=%s", (job_id,)
    )).fetchone()
    assert step[0] == "cancelled"  # advanced in the cancel transaction
    run = await (await db.execute(
        "SELECT status, terminal_outcome FROM keelflow_workflow_runs"
        " WHERE id=%s", (ref.id,)
    )).fetchone()
    assert run[0] == "cancelled" and run[1] == "cancelled"

    # ── case 2: cancel while claimed → flag only; completion wins
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            ref2 = await env["wf"].start("wf.human@v1", {}, ctx, cur)
    row = await (await db.execute(
        "SELECT id FROM keelflow_jobs WHERE type='human.review@v1'"
        " AND status='waiting'"
    )).fetchone()
    job2 = str(row[0])
    await env["human"].claim(db, job2, Actor.user("u_fin"),
                             roles=["finance"])
    landed = await env["jobs"].cancel(job2, cancel_ctx)
    assert landed is True
    job = await (await db.execute(
        "SELECT status, cancel_requested FROM keelflow_jobs WHERE id=%s",
        (job2,)
    )).fetchone()
    assert job[0] == "claimed" and job[1] is True  # flag only, not stolen
    # completion wins unconditionally — complete never checks the flag
    await env["human"].complete(db, job2, Actor.user("u_fin"),
                                {"decision": "ok"}, roles=["finance"])
    job = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job2,)
    )).fetchone()
    assert job[0] == "done"

    # ── case 3: cancel while claimed → owner release terminalizes
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            ref3 = await env["wf"].start("wf.human@v1", {}, ctx, cur)
    row = await (await db.execute(
        "SELECT id FROM keelflow_jobs WHERE type='human.review@v1'"
        " AND status='waiting'"
    )).fetchone()
    job3 = str(row[0])
    await env["human"].claim(db, job3, Actor.user("u_fin"),
                             roles=["finance"])
    await env["jobs"].cancel(job3, cancel_ctx)
    await env["human"].release(db, job3, Actor.user("u_fin"),
                               roles=["finance"])
    job = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job3,)
    )).fetchone()
    assert job[0] == "cancelled"  # not back to the pool
    step = await (await db.execute(
        "SELECT status FROM keelflow_step_runs WHERE job_id=%s", (job3,)
    )).fetchone()
    assert step[0] == "cancelled"

    # ── case 4: admin release/reassign honors the flag + permissions
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
            await env["wf"].start("wf.human@v1", {}, ctx, cur)
    row = await (await db.execute(
        "SELECT id FROM keelflow_jobs WHERE type='human.review@v1'"
        " AND status='waiting'"
    )).fetchone()
    job4 = str(row[0])
    await env["human"].claim(db, job4, Actor.user("u_fin"),
                             roles=["finance"])
    # no permission → PermissionError
    no_perm = JobContext(actor=Actor.user("u_lead"), permissions=frozenset())
    with pytest.raises(PermissionError):
        await env["human"].release_as_admin(db, job4, no_perm)
    # admin release (no cancel flag) → back to waiting, claim cleared
    admin = JobContext(actor=Actor.user("u_lead"),
                       permissions=frozenset({"human.release"}))
    await env["human"].release_as_admin(db, job4, admin)
    job = await (await db.execute(
        "SELECT status, claimed_by FROM keelflow_jobs WHERE id=%s", (job4,)
    )).fetchone()
    assert job[0] == "waiting" and job[1] is None
    # reassign with cancel flag set → terminalizes cancelled, never pooled
    await env["human"].claim(db, job4, Actor.user("u_fin"),
                             roles=["finance"])
    await env["jobs"].cancel(job4, cancel_ctx)
    await env["human"].reassign(db, job4, admin, assignee="role:lead")
    job = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job4,)
    )).fetchone()
    assert job[0] == "cancelled"
