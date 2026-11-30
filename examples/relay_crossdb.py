"""Framework relay demo (decisions 0002 + 0003): cross-database
integration through the application outbox.

Topology: the order application has its own database
(`keelflow_test_app`); Keelflow's engine store is another database
(`keelflow_test`). The application cannot enqueue directly — the
verified boundary fact — so it writes an intent inside its business
transaction, and the framework relay carries it across:

1. Order commits + intent insert — one local transaction, atomic.
2. Relay picks the intent: dedup record + event fact + fan-out jobs,
   one engine transaction, all-or-nothing.
3. Ack after the engine commit; a relay crash in between redelivers
   and the dedup table absorbs it.
4. Workers execute reactions; outbox lag stays visible throughout.

Run (docker Postgres on port 5544, both databases must exist):

    KEELFLOW_DEMO_DSN=postgresql://postgres:postgres@localhost:5544/keelflow_test \\
    KEELFLOW_DEMO_APP_DSN=postgresql://postgres:postgres@localhost:5544/keelflow_test_app \\
        python examples/relay_crossdb.py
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
from keelflow.engine.registry import InMemoryRegistry
from keelflow.postgres.relay import APP_OUTBOX_DDL, Relay, write_intent
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    JobHandler,
    JobResult,
    JobTypeSpec,
)

DEMO_KERNEL_PREFIX = "keelflow_demo_kernel_"


def _dsns() -> tuple[str, str]:
    eng = os.environ.get("KEELFLOW_DEMO_DSN")
    app = os.environ.get("KEELFLOW_DEMO_APP_DSN")
    if not eng or not app or eng == app:
        raise SystemExit(
            "KEELFLOW_DEMO_DSN (engine) and KEELFLOW_DEMO_APP_DSN "
            "(application) are required and must differ — e.g. "
            ".../keelflow_test and .../keelflow_test_app")
    return eng, app


class ReactionPayload(BaseModel):
    event_type: str = ""
    outbox_id: int = 0
    event: dict = {}


class CreateInvoice(JobHandler):
    async def run(self, ctx, payload: ReactionPayload):
        order = payload.event.get("order_id")
        await ctx.uow.execute(
            "INSERT INTO demo_order_states (order_id, state) VALUES (%s, %s)"
            " ON CONFLICT (order_id) DO NOTHING",
            (order, "issued"))
        print(f"  [invoice] issued for order {order}")
        return JobResult(status="done", outputs={"order_id": order})


class NotifyWarehouse(JobHandler):
    async def run(self, ctx, payload: ReactionPayload):
        print(f"  [warehouse] picking list for {payload.event.get('order_id')}")
        return JobResult(status="done", outputs={})


async def main() -> None:
    eng_dsn, app_dsn = _dsns()
    eng = await psycopg.AsyncConnection.connect(eng_dsn, autocommit=True)
    await apply_async(eng)
    await eng.execute(
        "TRUNCATE keelflow_jobs, keelflow_outbox, keelflow_intent_dedup,"
        " keelflow_dlq CASCADE")
    await eng.execute(
        "CREATE TABLE IF NOT EXISTS demo_order_states"
        " (order_id TEXT PRIMARY KEY, state TEXT NOT NULL)")
    app = await psycopg.AsyncConnection.connect(app_dsn, autocommit=True)
    await apply_async(app)
    await app.execute(APP_OUTBOX_DDL)
    await app.execute("TRUNCATE keelflow_app_outbox")
    await app.execute(
        "CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, state TEXT)")

    async with Chancy(eng_dsn, prefix=DEMO_KERNEL_PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=8, executor=Chancy.Executor.Async,
                  eager_polling=True),
            upsert=True,
        )
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="react.invoice@v1", input_schema=ReactionPayload,
            handler=CreateInvoice))
        reg.register_job_type(JobTypeSpec(
            type="react.warehouse@v1", input_schema=ReactionPayload,
            handler=NotifyWarehouse))
        reg.register_event_fanout(
            "order.confirmed@v1",
            ["react.invoice@v1", "react.warehouse@v1"])
        storage = PostgresStorage(eng_dsn)
        jobs = JobService(reg, kernel, storage)
        worker_mod.configure(registry=reg, dsn=eng_dsn, kernel=kernel,
                             storage=storage)
        relay = Relay(app_dsn, storage, reg, jobs, prune_after_s=3600)

        print("=== 1. Application commit: order + intent, one transaction ===")
        async with app.transaction(), app.cursor() as cur:
            await cur.execute(
                "INSERT INTO orders (id, state) VALUES ('SO-1', 'confirmed')"
                " ON CONFLICT (id) DO UPDATE SET state='confirmed'")
            iid = await write_intent(cur, "order.confirmed@v1",
                                     {"order_id": "SO-1"})
        print(f"  intent {iid[:8]}… committed atomically with the order")
        lag = await relay.outbox_lag()
        print(f"  outbox lag: {lag['unacked']} unacked "
              f"(visible backlog — the no-silent-loss signal)")

        print("\n=== 2. Relay carries the intent across the boundary ===")
        n = await relay.relay_once()
        row = await (await eng.execute(
            "SELECT count(*) FROM keelflow_jobs")).fetchone()
        print(f"  relayed {n} intent → {row[0]} reaction jobs "
              "(dedup + fact + jobs, one engine transaction)")
        lag = await relay.outbox_lag()
        print(f"  outbox lag after ack: {lag['unacked']} unacked")

        print("\n=== 3. Crash window: ack lost, redelivery absorbed ===")
        async with app.transaction(), app.cursor() as cur:
            await cur.execute(
                "INSERT INTO orders (id, state) VALUES ('SO-2', 'confirmed')"
                " ON CONFLICT (id) DO UPDATE SET state='confirmed'")
            iid2 = await write_intent(cur, "order.confirmed@v1",
                                      {"order_id": "SO-2"})
        await relay.relay_once()
        await app.execute(
            "UPDATE keelflow_app_outbox SET acked_at = NULL"
            " WHERE intent_id=%s", (iid2,))
        await relay.relay_once()  # redelivery
        row = await (await eng.execute(
            "SELECT count(*) FROM keelflow_jobs j"
            " WHERE payload->'event'->>'order_id' = 'SO-2'")).fetchone()
        print(f"  SO-2 reaction jobs after redelivery: {row[0]} "
              "(exactly-once effect despite at-least-once delivery)")

        print("\n=== 4. Workers execute reactions ===")
        w = Worker(kernel, shutdown_timeout=5)
        await w.start()
        try:
            for _ in range(150):
                rows = await (await eng.execute(
                    "SELECT count(*) FILTER (WHERE status='done'), count(*)"
                    " FROM keelflow_jobs")).fetchone()
                if rows[0] == rows[1] and rows[1] >= 4:
                    break
                await asyncio.sleep(0.2)
            print(f"  jobs done: {rows[0]}/{rows[1]}")
            inv = await (await eng.execute(
                "SELECT order_id, state FROM demo_order_states ORDER BY order_id")
            ).fetchall()
            print(f"  invoices: {inv}")
        finally:
            await w.stop()

    await eng.close()
    await app.close()
    print("\ndemo complete")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
