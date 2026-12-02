"""Order → review → approve → post: the keelflow story in one file.

This is the canonical first-read example. Everything in it exists to
teach ONE core idea — transactional intent — plus the three primitives
an adopter composes first:

1. THE BUSINESS WRITE AND THE JOB COMMIT TOGETHER. The `UPDATE orders`
   and the human-task creation are in one transaction: commit → both
   exist, rollback → neither does. No phantom work, no lost intent.
   That single property is the reason keelflow exists.
2. Handlers write domain effects through `ctx.uow` — inside the
   dispatch transaction — so a failed attempt rolls the effects back
   and a retry is safe. PostingStepH demonstrates this with a real
   write; most demos' handlers should look like it.
3. Human tasks (`human.*` prefix) are parked intents, not executing
   code: their handler never runs — a person completes the task through
   your app's surface, and THAT completion drives the workflow forward.

Run against scratch Postgres (docker run -e POSTGRES_PASSWORD=postgres
-p 5544:5432 postgres:16-alpine):

    docker exec <pg> createdb -U postgres keelflow
    KEELFLOW_DSN=postgresql://postgres:postgres@localhost:5544/keelflow \\
        python examples/order_flow.py

ISOLATION WARNING: this demo uses the default database and the default
kernel prefix for brevity. Real deployments and parallel demos need
distinct databases or prefixes — a worker claims ANY pending job in
keelflow_jobs, including other demos'. See resilience_drill or
progress_heartbeat for the disciplined isolation pattern.
"""
from __future__ import annotations

import asyncio
import os

import psycopg
from chancy import Chancy, Queue, Worker
from pydantic import BaseModel

from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
from keelflow.engine.human import HumanTaskService
from keelflow.engine.registry import InMemoryRegistry
from keelflow.engine.statemachine import EngineStateMachineService
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    Actor,
    EntityRef,
    HumanTaskOptions,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
    RetryPolicy,
    StateMachineDefinition,
    StepSpec,
    TransitionSpec,
    WorkflowDefinition,
)

DSN = os.environ.get(
    "KEELFLOW_DSN", "postgresql://postgres:postgres@localhost:5544/keelflow"
)


# ── payloads — declare what the step actually carries ────────────────
# creates_job injects entity_type/entity_id/sm_actions into the payload;
# anything NOT declared here is silently stripped by input validation.
class ReviewPayload(BaseModel):
    entity_type: str
    entity_id: str
    sm_actions: dict[str, str] = {}


class PostPayload(BaseModel):
    entity_type: str
    entity_id: str


# ── handlers ─────────────────────────────────────────────────────────
class PostingStepH(JobHandler):
    """Machine step: write the posting INSIDE ctx.uow — the dispatch
    transaction. If this attempt fails after the write, everything
    rolls back together; a retry re-executes cleanly. This shape is
    the reliability contract adopters must copy."""

    async def run(self, ctx, payload: PostPayload) -> JobResult:
        await ctx.uow.execute(
            "UPDATE orders SET posted_at=now(), posted_by=%s"
            " WHERE id=%s",
            (ctx.actor.id, payload.entity_id))
        return JobResult(status="done",
                         outputs={"posted": ctx.actor.id})


class _NoopH(JobHandler):
    """Human tasks never execute a handler — they park as intents
    until a person completes them. Registering a real handler on a
    human.* type is dead code that misleads readers."""

    async def run(self, ctx, payload):  # pragma: no cover - never runs
        return JobResult(status="done")


async def main() -> None:
    conn = await psycopg.AsyncConnection.connect(DSN, autocommit=True)
    await apply_async(conn)
    # demo business table — the point of this file is that ORDERS EXIST
    await conn.execute(
        "CREATE TABLE IF NOT EXISTS orders"
        " (id text PRIMARY KEY, amount numeric,"
        "  posted_at timestamptz, posted_by text)")
    await conn.execute(
        "INSERT INTO orders (id, amount) VALUES ('SO-1', 420.00)"
        " ON CONFLICT (id) DO NOTHING")

    async with Chancy(DSN, prefix="keelflow_kernel_") as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=8, executor=Chancy.Executor.Async,
                  eager_polling=True),
            upsert=True,
        )

        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="post.step@v1", input_schema=PostPayload,
            handler=PostingStepH, retry=RetryPolicy(max_attempts=3)))
        reg.register_job_type(JobTypeSpec(
            type="human.review@v1", input_schema=ReviewPayload,
            handler=_NoopH, is_human=True,
            human_task=HumanTaskOptions(assignee_role="finance")))
        reg.register_workflow(WorkflowDefinition(
            name="post.wf@v1",
            steps=(StepSpec(id="p1", type="post.step@v1",
                            input={"entity_type": "order",
                                   "entity_id": "SO-1"}),
                   StepSpec(id="p2", type="post.step@v1",
                            input={"entity_type": "order",
                                   "entity_id": "SO-1"},
                            needs=("p1",))),
        ))
        reg.register_state_machine(StateMachineDefinition(
            name="order@v1", entity="order",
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

        jobs = JobService(reg, kernel, PostgresStorage(DSN))
        worker_mod.configure(registry=reg, dsn=DSN, kernel=kernel)
        sm = EngineStateMachineService(reg, kernel)
        human = HumanTaskService(reg, kernel)

        ctx = JobContext(actor=Actor.user("u1"),
                         permissions=frozenset({"*"}))

        w = Worker(kernel, shutdown_timeout=5)
        await w.start()
        try:
            # ── THE teaching moment: business write + intent, one TX ──
            # The order amount update and the state machine transition
            # (which creates the human review job) commit atomically.
            # Kill the process mid-way: both or neither — never one.
            order = EntityRef(type="order", id="SO-1")
            async with conn.transaction(), conn.cursor() as cur:
                await cur.execute(
                    "UPDATE orders SET amount=430.00 WHERE id='SO-1'")
                await sm.transition(order, "submit", ctx, cur)

            # ── human review through the app surface ─────────────────
            fin = Actor.user("fin")
            tasks = await human.my_tasks(conn, fin, roles=["finance"])
            print("inbox:", [t["type"] for t in tasks])
            tid = str(tasks[0]["id"])
            async with conn.transaction():
                await human.claim(conn, tid, fin, roles=["finance"])
                # the decision vocabulary drives run outcomes:
                # 'approve' → success path, 'reject' → business rejection
                await human.complete(conn, tid, fin,
                                     {"decision": "approve"},
                                     roles=["finance"])
            async with conn.transaction(), conn.cursor() as cur:
                await sm.transition(order, "approve", ctx, cur)
            print("order state:", await sm.current(order, conn))

            # workflow triggered by the transition runs in the worker
            for _ in range(50):
                run = await (await conn.execute(
                    "SELECT status FROM keelflow_workflow_runs"
                    " ORDER BY created_at DESC LIMIT 1")).fetchone()
                if run and run[0] in ("done", "failed"):
                    break
                await asyncio.sleep(0.2)
            print("workflow:", run[0] if run else "none")

            # the proof: the handler's ctx.uow write actually landed
            posted = await (await conn.execute(
                "SELECT posted_by FROM orders WHERE id='SO-1'")).fetchone()
            print("order posted_by:", posted[0] if posted else None)
        finally:
            await w.stop(timeout=5)
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
