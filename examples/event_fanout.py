"""Publish-time fan-out demo (decision 0002): one business event,
multiple independent reactions.

`order.shipped` fans out into three reaction jobs inside the publish
transaction: a projection update (database effect), a customer email
(external effect), and a CRM sync (external effect, wired to fail so
you can watch it land in the DLQ while its siblings succeed — the
no-silent-loss guarantee in action).

Run against the local test Postgres (docker, port 5544):

    KEELFLOW_DEMO_DSN=postgresql://postgres:postgres@localhost:5544/keelflow_test \\
        python examples/event_fanout.py
"""
from __future__ import annotations

import asyncio
import os
import sys

import psycopg
from chancy import Chancy, Queue, Worker
from pydantic import BaseModel

from keelflow.engine import worker as worker_mod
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
    RetryPolicy,
)

DEMO_KERNEL_PREFIX = "keelflow_demo_kernel_"


def _base_dsn() -> str:
    base = os.environ.get("KEELFLOW_DEMO_DSN")
    if not base:
        raise SystemExit(
            "KEELFLOW_DEMO_DSN is required — point it at a disposable "
            "test database, e.g. "
            "postgresql://postgres:postgres@localhost:5544/keelflow_test")
    return base


class ReactionPayload(BaseModel):
    event_type: str = ""
    outbox_id: int = 0
    event: dict = {}


class UpdateProjection(JobHandler):
    async def run(self, ctx, payload: ReactionPayload):
        order = payload.event.get("order_id")
        # idempotent database effect: natural key upsert inside ctx.uow
        await ctx.uow.execute(
            "INSERT INTO demo_projection (order_id, state) VALUES (%s, %s)"
            " ON CONFLICT (order_id) DO UPDATE SET state = EXCLUDED.state",
            (order, "shipped"))
        print(f"  [projection] order {order} → shipped")
        return JobResult(status="done", outputs={"projected": order})


class SendCustomerEmail(JobHandler):
    async def run(self, ctx, payload: ReactionPayload):
        order = payload.event.get("order_id")
        # external effect: a real implementation passes a stable
        # provider idempotency key derived from the business intent —
        # never a fresh uuid per retry (docs/use-cases.md, use case 2)
        print(f"  [email] shipped-notification for {order} "
              f"(idempotency-key: order-shipped-email:{order})")
        return JobResult(status="done", outputs={"emailed": order})


class SyncCrm(JobHandler):
    async def run(self, ctx, payload: ReactionPayload):
        # wired to fail: demonstrates independent retry/DLQ — the
        # siblings complete while this reaction exhausts visibly
        raise RuntimeError("CRM endpoint unreachable")


async def main() -> None:
    dsn = _base_dsn()
    conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    await apply_async(conn)
    await conn.execute(
        "TRUNCATE keelflow_jobs, keelflow_outbox, keelflow_dlq CASCADE")
    await conn.execute(
        "CREATE TABLE IF NOT EXISTS demo_projection"
        " (order_id TEXT PRIMARY KEY, state TEXT NOT NULL)")

    async with Chancy(dsn, prefix=DEMO_KERNEL_PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=8, executor=Chancy.Executor.Async,
                  eager_polling=True),
            upsert=True,
        )
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="react.projection@v1", input_schema=ReactionPayload,
            handler=UpdateProjection))
        reg.register_job_type(JobTypeSpec(
            type="react.email@v1", input_schema=ReactionPayload,
            handler=SendCustomerEmail))
        reg.register_job_type(JobTypeSpec(
            type="react.crm@v1", input_schema=ReactionPayload,
            handler=SyncCrm,
            retry=RetryPolicy(max_attempts=2, base_seconds=0.1,
                              jitter=False)))
        reg.register_event_fanout(
            "order.shipped@v1",
            ["react.projection@v1", "react.email@v1", "react.crm@v1"])
        storage = PostgresStorage(dsn)
        jobs = JobService(reg, kernel, storage)
        bus = OutboxEventBus(storage, reg, jobs)
        worker_mod.configure(registry=reg, dsn=dsn, kernel=kernel,
                             storage=storage)
        ctx = JobContext(actor=Actor.user("demo"))

        print("=== Publishing order.shipped inside one transaction ===")
        async with conn.transaction(), conn.cursor() as cur:
            # business write + event publish commit together — and the
            # three reaction jobs are inserted in the same transaction
            await cur.execute(
                "INSERT INTO demo_projection (order_id, state)"
                " VALUES (%s, %s) ON CONFLICT (order_id)"
                " DO UPDATE SET state = EXCLUDED.state",
                ("SO-100", "paid"))
            await bus.publish(
                DomainEvent("order.shipped@v1", {"order_id": "SO-100"}),
                cur, ctx)
        row = await (await conn.execute(
            "SELECT count(*) FROM keelflow_jobs")).fetchone()
        print(f"  jobs created atomically: {row[0]} "
              "(one fact + one job per reaction, same commit)")

        print("\n=== Workers execute reactions independently ===")
        w = Worker(kernel, shutdown_timeout=5)
        await w.start()
        try:
            for _ in range(150):
                rows = await (await conn.execute(
                    "SELECT status, count(*) FROM keelflow_jobs"
                    " GROUP BY status")).fetchall()
                states = dict(rows)
                if states.get("failed") and states.get("done", 0) >= 2:
                    break
                await asyncio.sleep(0.2)
            print(f"  job outcomes: {states}")
            dlq = await (await conn.execute(
                "SELECT type, error FROM keelflow_dlq")).fetchall()
            for d in dlq:
                print(f"  DLQ: {d[0]} — {d[1][:60]}")
            proj = await (await conn.execute(
                "SELECT state FROM demo_projection WHERE order_id='SO-100'")
            ).fetchone()
            print(f"  projection final state: {proj[0]}")
            print("\n  the CRM failure is visible in the DLQ — retriable by")
            print("  operators — instead of silently lost; projection and")
            print("  email completed unaffected.")
        finally:
            await w.stop()

    await conn.close()
    print("\ndemo complete")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
