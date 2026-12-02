"""Resilience drill — a fire drill for your job system.

Stop the workers. Kill the database (with ``--docker``). Bring them
back — and watch every job survive and resume. Nothing is lost:
in-flight work re-executes, wedged jobs are rescued automatically,
and the final oracle proves the business table is exactly consistent.

This is the distilled, readable drill. The full chaos laboratory —
soak-sized load, overlapping blackout and outage windows, fault
injection across hours — lives in ``.spikes/stress_demo/stress.py``.

Run it::

    uv run python examples/resilience_drill/drill.py            # core drill
    uv run python examples/resilience_drill/drill.py --docker   # + real DB outage

Requires Postgres reachable at KEELFLOW_DEMO_DSN (default
postgresql://postgres:postgres@localhost:5544/keelflow_drill). The
``--docker`` variant stops and starts the ``keelflow-pg`` container —
never point it at a database you care about.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import time

import psycopg
from chancy import Chancy, Queue, Worker
from pydantic import BaseModel

from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
from keelflow.engine.kernel import as_kernel
from keelflow.engine.reconcile import reconcile_dormant
from keelflow.engine.registry import InMemoryRegistry
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    Actor,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
)

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5544/keelflow_drill"
KERNEL_PREFIX = "keelflow_drill_"

# Every item the drill processes is one row here. At the end the oracle
# compares three counts: items created, rows written, jobs done. Equal
# counts mean the chaos cost the system nothing.
DRILL_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS drill_results"
    " (item INT PRIMARY KEY, written_at TIMESTAMPTZ NOT NULL DEFAULT now())"
)


class Payload(BaseModel):
    item: int


# set by drill() before workers start — handlers run inside the kernel
# process and receive no constructor arguments
_RUNTIME_DSN: list[str] = [DEFAULT_DSN]


class WriteRow(JobHandler):
    """The business effect: one row per item, idempotent by primary key.
    The short sleep is the work itself — without it the drill items
    finish before the blackout starts and act 2 proves nothing."""

    async def run(self, ctx, payload: Payload):
        await asyncio.sleep(0.8)
        # business effect through ctx.uow — the dispatch transaction —
        # like every well-formed handler. The drill exists to prove the
        # engine's reliability contract; writing here through a side
        # connection would bypass the very contract under test: a
        # rescued re-execution must find either the row committed with
        # its attempt or nothing at all. Idempotent-by-PK makes the
        # at-least-once re-execution safe in the one case the UoW can't
        # cover (crash after commit but before job-finish bookkeeping).
        await ctx.uow.execute(
            "INSERT INTO drill_results (item) VALUES (%s)"
            " ON CONFLICT (item) DO NOTHING", (payload.item,))
        return JobResult(status="done", outputs={"item": payload.item})


def make_registry() -> InMemoryRegistry:
    reg = InMemoryRegistry()
    reg.register_job_type(
        JobTypeSpec(type="drill.write@v1", input_schema=Payload,
                    handler=WriteRow))
    return reg


async def _jobs_by_status(conn) -> dict:
    cur = await conn.execute(
        "SELECT status, count(*) FROM keelflow_jobs GROUP BY status")
    return dict(await cur.fetchall())


async def _wait_for(conn, predicate, timeout_s: float,
                    label: str) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.5)
    raise SystemExit(f"drill failed: timed out waiting for {label}")


async def oracle(conn, n_items: int) -> bool:
    """The business invariant: rows written == items enqueued == jobs done,
    and nothing machine-owned is stuck."""
    rows = (await (await conn.execute(
        "SELECT count(*) FROM drill_results")).fetchone())[0]
    jobs = await _jobs_by_status(conn)
    done = jobs.get("done", 0)
    live_machine = sum(
        jobs.get(s, 0) for s in ("queued", "claimed", "running"))
    print(f"  oracle: items={n_items} rows={rows} jobs done={done} "
          f"live machine jobs={live_machine}")
    ok = rows == n_items and done >= n_items and live_machine == 0
    print("  ORACLE:", "CONSISTENT — nothing lost" if ok
          else "VIOLATION — investigate")
    return ok


async def drill(dsn: str, n_items: int, docker: bool,
                pg_container: str, *, blackout_s: float = 8.0,
                zombie_dispatch_s: float = 3.0) -> int:
    _RUNTIME_DSN[0] = dsn
    conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    await apply_async(conn)
    await conn.execute(DRILL_SCHEMA)
    await conn.execute(
        "TRUNCATE drill_results, keelflow_jobs, keelflow_audit,"
        " keelflow_dlq CASCADE")
    storage = PostgresStorage(dsn)
    reg = make_registry()

    async with Chancy(dsn, prefix=KERNEL_PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=4,
                  executor=Chancy.Executor.Async, eager_polling=True),
            upsert=True)
        worker_mod.configure(registry=reg, dsn=dsn, kernel=kernel)
        jobs = JobService(reg, kernel, storage)
        worker = Worker(kernel, shutdown_timeout=5)
        await worker.start()
        stop = asyncio.Event()
        # Production wiring: the supervision loop that rescues wedged
        # jobs runs inside the worker process.
        recon = asyncio.create_task(
            reconcile_dormant(storage, reg, as_kernel(kernel),
                              interval=5, stop=stop))

        # ── act 1: enqueue business work ─────────────────────────────
        print(f"[1] enqueue {n_items} items inside business transactions")
        for item in range(n_items):
            async with conn.transaction():
                cur = conn.cursor()
                await jobs.builder("drill.write@v1") \
                    .context(JobContext(actor=Actor.user("drill"))) \
                    .payload({"item": item}) \
                    .enqueue(cur)
                await cur.close()

        # ── act 2: worker blackout mid-processing ────────────────────
        print(f"[2] WORKER BLACKOUT — stopping the entire fleet for "
              f"{blackout_s:.0f}s while jobs are in flight")
        await asyncio.sleep(1.5)          # let some jobs start
        await worker.stop()               # the fleet is gone
        await asyncio.sleep(blackout_s)   # jobs wait, visible as backlog
        before = await _jobs_by_status(conn)
        print(f"    while dark: {before}")

        print("[3] workers return — processing must resume by itself")
        worker = Worker(kernel, shutdown_timeout=5)
        await worker.start()

        async def first_batch_done() -> bool:
            rows = (await (await conn.execute(
                "SELECT count(*) FROM drill_results")).fetchone())[0]
            return rows == n_items

        await _wait_for(conn, first_batch_done, 60,
                        "first batch to finish after the blackout")

        # ── act 4: database outage (optional, destructive) ───────────
        if docker:
            print(f"[4] DATABASE OUTAGE — docker stop {pg_container} "
                  "for 10s, mid-flight")
            for item in range(n_items, n_items + 6):
                async with conn.transaction():
                    cur = conn.cursor()
                    await jobs.builder("drill.write@v1") \
                        .context(JobContext(actor=Actor.user("drill"))) \
                        .payload({"item": item}) \
                        .enqueue(cur)
                    await cur.close()
            proc = await asyncio.create_subprocess_exec(
                "docker", "stop", pg_container,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL)
            await proc.wait()
            await asyncio.sleep(10)
            proc = await asyncio.create_subprocess_exec(
                "docker", "start", pg_container,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL)
            await proc.wait()
            print("    database container restarted — every supervised "
                  "loop must reconnect by itself")
            n_items += 6

            async def post_outage_done() -> bool:
                nonlocal conn
                try:
                    rows = (await (await conn.execute(
                        "SELECT count(*) FROM drill_results")
                    ).fetchone())[0]
                    return rows == n_items
                except Exception:  # noqa: BLE001 - conn may still be dead
                    try:
                        await conn.close()
                    except Exception as close_exc:  # noqa: BLE001
                        print(f"    oracle connection cleanup: {close_exc!r}")
                    conn = await psycopg.AsyncConnection.connect(
                        dsn, autocommit=True)
                    return False

            await _wait_for(conn, post_outage_done, 90,
                            "work to resume after the outage")

        # ── act 5: zombie rescue ─────────────────────────────────────
        # The failure kernel recovery cannot see: the kernel's own row
        # died permanently (crashed past retry, purged, operationally
        # lost) while the engine row sits in `running`. Invisible to
        # stuck-job queries because it looks healthy. The rescue sweep
        # returns it to pending and re-dispatches.
        print("[5] ZOMBIE — a running job whose dispatch is dead "
              "(the production failure kernel retries cannot fix)")
        # real production shape: the kernel-side dispatch is dead
        # beyond retry (crashed worker + database outage wedged the
        # kernel row past its attempt budget, or recovery lost it) —
        # the kernel believes there is nothing left to deliver while
        # the engine row sits in `running` forever. Rewind the engine
        # row and settle the kernel row the same way operational loss
        # does, then restart the consumer: from here on, ONLY the
        # rescue sweep can finish this job.
        await worker.stop()
        async with conn.transaction():
            cur = conn.cursor()
            ref = await jobs.builder("drill.write@v1") \
                .context(JobContext(actor=Actor.user("drill"))) \
                .payload({"item": n_items}) \
                .enqueue(cur)
            await cur.close()
        n_items += 1
        cur2 = await conn.execute(
            "UPDATE keelflow_jobs SET status='running',"
            " updated_at = now() - interval '20 minutes'"
            " WHERE id=%s AND status='queued'", (ref.id,))
        assert cur2.rowcount == 1, "zombie setup: row must be queued"
        kcur = await conn.execute(
            f"UPDATE {KERNEL_PREFIX}jobs SET state='succeeded',"
            " completed_at=now() WHERE meta->>'job_id' = %s"
            "   AND state = 'pending'", (str(ref.id),))
        assert kcur.rowcount == 1, "zombie setup: kernel row must die"
        print("    engine row running for 20min, kernel dispatch gone —"
              " invisible to stuck-job queries, unfixable by kernel"
              " recovery")
        worker = Worker(kernel, shutdown_timeout=5)
        await worker.start()
        await asyncio.sleep(zombie_dispatch_s)

        async def zombie_completed() -> bool:
            cur = await conn.execute(
                "SELECT status FROM keelflow_jobs WHERE id=%s", (ref.id,))
            row = await cur.fetchone()
            return row and row[0] == "done"

        print("    rescue sweep is running inside the worker — watching "
              "the zombie come back to life (threshold is 600s in "
              "production; the drill rewinds the clock instead)")
        await _wait_for(conn, zombie_completed, 120,
                        "zombie rescue to complete the job")

        # ── final oracle ─────────────────────────────────────────────
        print("[6] final consistency oracle")
        stop.set()
        recon.cancel()
        ok = await oracle(conn, n_items)
        await worker.stop()
    await conn.close()
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--items", type=int, default=12,
                        help="business items to process")
    parser.add_argument("--docker", action="store_true",
                        help="include a real database outage via docker"
                             " stop/start (destructive — drill db only)")
    parser.add_argument("--pg-container", default="keelflow-pg")
    args = parser.parse_args(argv)
    dsn = os.environ.get("KEELFLOW_DEMO_DSN", DEFAULT_DSN)
    if "drill" not in dsn and "test" not in dsn:
        raise SystemExit(
            "refusing: point KEELFLOW_DEMO_DSN at a disposable drill"
            " database — this demo truncates tables")
    return asyncio.run(drill(dsn, args.items, args.docker,
                             args.pg_container))


async def run_drill(dsn: str, **kwargs) -> int:
    """Programmatic entry — tests call this against their own database."""
    return await drill(dsn, kwargs.pop("n_items", 8),
                       kwargs.pop("docker", False),
                       kwargs.pop("pg_container", "keelflow-pg"),
                       **kwargs)


if __name__ == "__main__":
    raise SystemExit(main())
