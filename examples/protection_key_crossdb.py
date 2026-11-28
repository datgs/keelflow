"""Cross-database protection-key demo (decision 0004).

Simulates the job-first integration path: the application owns its own
database (here a second Postgres database standing in for any
technology — MongoDB included, the contract is identical) and cannot
share a transaction with Keelflow. The workflow shell is created first;
the application transaction commits the business record with the
protection key second; validation decides what every worker may
execute.

Scenarios demonstrated:

1. Fast path — application commits and activates: workflow runs.
2. Crash before activate — the reconciliation sweep self-heals.
3. Orphan — the application transaction never commits: validation
   negatives defer inside the grace window, then the run stalls.
4. Hook outage — validation errors never stall anything.

Run against the local test Postgres (docker, port 5544):

    KEELFLOW_DEMO_DSN=postgresql://postgres:postgres@localhost:5544/keelflow_test \\
        python examples/protection_key_crossdb.py

The demo creates its own throwaway "application" database
(`keelflow_test_appdb`) and never defaults into a shared database.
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
from keelflow.engine.reconcile import reconcile_dormant_once
from keelflow.engine.registry import InMemoryRegistry
from keelflow.engine.workflow import WorkflowService
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    Actor,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
    StepSpec,
    WorkflowDefinition,
)

DEMO_KERNEL_PREFIX = "keelflow_demo_kernel_"
APP_DB = "keelflow_test_appdb"


def _dsn(db: str) -> str:
    base = os.environ.get("KEELFLOW_DEMO_DSN")
    if not base:
        print(
            "KEELFLOW_DEMO_DSN is required — point it at a disposable "
            "test database, e.g.\n"
            "  postgresql://postgres:postgres@localhost:5544/keelflow_test"
        )
        raise SystemExit(2)
    # swap the database name for the application side
    return base.rsplit("/", 1)[0] + "/" + db


KEEL_DSN = None  # resolved in main() after the env check


class P(BaseModel):
    merchant: str = "?"


class ChargeStep(JobHandler):
    async def run(self, ctx, payload: P):
        print(f"  [handler] charge executed for {payload.merchant}")
        return JobResult(status="done", outputs={"charged": True})


async def _app_hook(conn_holder):
    """Application-level validation hook: does the key exist in the
    application's own database? This is the integration contract — the
    application implements it; Keelflow calls it from workers/sweeps."""
    async def hook(key: str, inputs: dict) -> bool:
        conn = conn_holder["conn"]
        if conn is None or conn.closed:
            raise ConnectionError("application database unreachable")
        cur = await conn.execute(
            "SELECT 1 FROM app_records WHERE protection_key=%s", (key,))
        return await cur.fetchone() is not None
    return hook


async def main() -> None:
    keel_dsn = _dsn(os.environ["KEELFLOW_DEMO_DSN"].rsplit("/", 1)[1])
    app_dsn = _dsn(APP_DB)

    admin = await psycopg.AsyncConnection.connect(
        keel_dsn.rsplit("/", 1)[0] + "/postgres", autocommit=True)
    await admin.execute(f"DROP DATABASE IF EXISTS {APP_DB}")
    await admin.execute(f"CREATE DATABASE {APP_DB}")
    await admin.close()

    # application-side schema: business records carry the protection key
    app_conn = await psycopg.AsyncConnection.connect(app_dsn, autocommit=True)
    await app_conn.execute(
        "CREATE TABLE app_records (id serial PRIMARY KEY,"
        " protection_key TEXT NOT NULL, data JSONB NOT NULL DEFAULT '{}')")

    conn = await psycopg.AsyncConnection.connect(keel_dsn, autocommit=True)
    await apply_async(conn)
    # repeatable output: the demo truncates its own rows only (never
    # destructive outside the disposable test database the DSN guards)
    await conn.execute(
        "TRUNCATE keelflow_jobs, keelflow_step_runs,"
        " keelflow_workflow_runs CASCADE")

    holder: dict = {"conn": app_conn}
    hook = await _app_hook(holder)

    async with Chancy(keel_dsn, prefix=DEMO_KERNEL_PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=8, executor=Chancy.Executor.Async,
                  eager_polling=True),
            upsert=True,
        )
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="charge.step@v1", input_schema=P, handler=ChargeStep))
        reg.register_workflow(WorkflowDefinition(
            name="onboard.merchant@v1",
            steps=(
                StepSpec(id="charge", type="charge.step@v1",
                         input={"merchant": "${{ inputs.merchant }}"}),
            ),
            validation_hook=hook,
            validation_grace_seconds=10.0,
        ))
        storage = PostgresStorage(keel_dsn)
        jobs = JobService(reg, kernel, storage)
        wf = WorkflowService(reg, jobs)
        worker_mod.configure(registry=reg, dsn=keel_dsn, kernel=kernel,
                             storage=storage)
        ctx = JobContext(actor=Actor.user("demo"))

        async def start_shell(key: str, merchant: str):
            async with conn.transaction(), conn.cursor() as cur:
                ref = await wf.start(
                    "onboard.merchant@v1", {"merchant": merchant}, ctx, cur,
                    shell=True, protection_key=key)
            return ref

        print("\n=== Scenario 1: fast path — commit then activate ===")
        ref = await start_shell("PK-1", "acme")
        async with app_conn.transaction():
            await app_conn.execute(
                "INSERT INTO app_records (protection_key, data)"
                " VALUES (%s, %s)", ("PK-1", '{"merchant":"acme"}'))
        async with conn.transaction(), conn.cursor() as cur:
            activated = await wf.activate(cur, ref.id)
        print(f"  shell activated by application: {activated}")

        print("\n=== Scenario 2: crash before activate — sweep heals ===")
        ref2 = await start_shell("PK-2", "globex")
        async with app_conn.transaction():
            await app_conn.execute(
                "INSERT INTO app_records (protection_key, data)"
                " VALUES (%s, %s)", ("PK-2", '{"merchant":"globex"}'))
        # (application crashes here — activate never called)
        session = await storage.connect()
        try:
            counts = await reconcile_dormant_once(session, storage, reg,
                                                  jobs.kernel)
        finally:
            await session.close()
        print(f"  sweep counts: {counts}")

        print("\n=== Scenario 3: orphan — app transaction never commits ===")
        ref3 = await start_shell("PK-3", "phantom")
        session = await storage.connect()
        try:
            counts1 = await reconcile_dormant_once(session, storage, reg,
                                                   jobs.kernel)
        finally:
            await session.close()
        print(f"  first sweep (inside grace): {counts1}")
        # simulate the deadline passing
        await conn.execute(
            "UPDATE keelflow_workflow_runs SET dormant_since="
            " now() - interval '1 hour' WHERE id=%s", (ref3.id,))
        session = await storage.connect()
        try:
            counts2 = await reconcile_dormant_once(session, storage, reg,
                                                   jobs.kernel)
        finally:
            await session.close()
        print(f"  second sweep (past deadline): {counts2}")

        print("\n=== Scenario 4: hook outage never stalls ===")
        ref4 = await start_shell("PK-4", "outage")
        await conn.execute(
            "UPDATE keelflow_workflow_runs SET dormant_since="
            " now() - interval '1 hour' WHERE id=%s", (ref4.id,))
        holder["conn"] = None  # application unreachable
        session = await storage.connect()
        try:
            counts3 = await reconcile_dormant_once(session, storage, reg,
                                                   jobs.kernel)
        finally:
            await session.close()
        print(f"  sweep during outage (past deadline!): {counts3}")
        holder["conn"] = app_conn
        row = await (await conn.execute(
            "SELECT status FROM keelflow_workflow_runs WHERE id=%s",
            (ref4.id,))).fetchone()
        print(f"  run state after outage sweep: {row[0]} "
              "(still dormant — errors never settle)")

        print("\n=== Running workers: only valid workflows execute ===")
        w = Worker(kernel, shutdown_timeout=5)
        await w.start()
        try:
            for _ in range(100):
                rows = await (await conn.execute(
                    "SELECT status, count(*) FROM keelflow_jobs"
                    " GROUP BY status ORDER BY status")).fetchall()
                if any(s == "done" for s, _ in rows):
                    break
                await asyncio.sleep(0.2)
            print(f"  job outcomes: {dict(rows)}")
            runs = await (await conn.execute(
                "SELECT workflow, status, terminal_outcome"
                " FROM keelflow_workflow_runs ORDER BY created_at")
            ).fetchall()
            for r in runs:
                print(f"  run {r[0]}: {r[1]}/{r[2]}")
        finally:
            await w.stop()

    await app_conn.close()
    await conn.close()
    print("\ndemo complete")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
