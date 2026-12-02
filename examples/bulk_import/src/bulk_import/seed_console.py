"""Seed operator-interesting states for the console demo.

    uv run python -m bulk_import.seed_console

Extends the base seed (run it first — it only applies schema). Stages
synthetic CSVs and drives real workflows through WorkflowService +
HumanTaskService — exactly what the app UI does, no raw engine writes:

- import A — started, then LEFT PARKED at human.map: the console shows
  a waiting human step whose inputs pin the import id;
- import B — driven end-to-end: mapped → validated (~8% rows bad —
  the validate/process aggregates show failed_rows) → approved →
  process runs in bulk → finalized. A completed run with rich series.

Waits: the process pass is bulk (chunked, atomic=row) — the worker must
be running for the seed to finish import B; the script waits for it.
"""
from __future__ import annotations

import asyncio
import io
import json
import os
import random

import psycopg

import chancy

from keelflow.engine.enqueue import JobService
from keelflow.engine.workflow import WorkflowService
from keelflow.engine.human import HumanTaskService
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import Actor, JobContext
from keelflow.engine.audit import PostgresAuditService
from keelflow.sdk.services import AuditEvent
from keelflow.sdk import EntityRef

from .registry import DSN_ENV, build_registry


def _csv(n_rows: int = 400, bad_frac: float = 0.08) -> str:
    """Small deterministic synthetic CSV — same shape as the UI's
    sample_csv but fast enough for a seed."""
    rnd = random.Random(42)
    out = io.StringIO()
    w = __import__("csv").writer(out)
    w.writerow(["item_code", "title", "unit_price", "qty"])
    for i in range(n_rows):
        row = [f"SKU-{1000 + i}", f"sample item {i}",
               f"{rnd.uniform(1, 99):.2f}", str(rnd.randint(0, 50))]
        if rnd.random() < bad_frac:
            which = rnd.randint(0, 3)
            row[which] = "" if which < 3 else "-5"
        w.writerow(row)
    return out.getvalue()


async def _stage(conn, filename: str, text: str) -> int:
    import csv as csvmod

    reader = csvmod.DictReader(io.StringIO(text))
    rows = list(reader)
    cur = await conn.execute(
        "INSERT INTO demo_imports (filename, status, rows_total)"
        " VALUES (%s,'uploaded',%s) RETURNING id",
        (filename, len(rows)))
    rid = (await cur.fetchone())[0]
    for i, r in enumerate(rows):
        await conn.execute(
            "INSERT INTO demo_import_raw (import_id, row_no, data)"
            " VALUES (%s,%s,%s)",
            (rid, i + 1, json.dumps(r)))
    return rid


async def _open_task(conn, job_type: str) -> str | None:
    row = await (await conn.execute(
        "SELECT id FROM keelflow_jobs WHERE type=%s"
        " AND status IN ('waiting','queued') ORDER BY created_at LIMIT 1",
        (job_type,))).fetchone()
    return row[0] if row else None


async def main() -> None:
    dsn = os.environ[DSN_ENV]
    registry = build_registry()
    storage = PostgresStorage(dsn)
    kernel = chancy.Chancy(dsn, prefix=os.environ.get(
        "KEELFLOW_KERNEL_PREFIX", "keelflow_kernel_imp_"))
    await kernel.migrate()
    jobs = JobService(registry, kernel, storage)
    wf = WorkflowService(registry, jobs)
    human = HumanTaskService(registry, kernel)
    ctx = JobContext(actor=Actor.user("u-ops1"),
                     permissions=frozenset({"imp.create"}))
    reviewer = Actor.user("u-mgr")
    audit = PostgresAuditService()

    # autocommit=True so conn.transaction() blocks are REAL transactions —
    # with the default, the pre-check SELECT opens an implicit transaction
    # that makes every later block a nested savepoint, and nothing ever
    # commits (found the hard way: TimeoutError rollback wiped the seed).
    async with await psycopg.AsyncConnection.connect(
            dsn, autocommit=True) as conn:
        # skip if already seeded
        done = await (await conn.execute(
            "SELECT count(*) FROM demo_imports")).fetchone()
        if done[0] > 0:
            print(f"  already seeded ({done[0]} imports) — skipping")
            return

        # ── import A: park at human.map ────────────────────────────────
        async with conn.transaction():
            aid = await _stage(conn, "console-parked.csv", _csv(120))
        async with conn.transaction():
            await conn.execute(
                "UPDATE demo_imports SET status='importing' WHERE id=%s",
                (aid,))
            await wf.start("imp.import@v1", {"import_id": aid}, ctx, conn)
        print(f"  import {aid}: started — will park at human.map")

        # ── import B: drive end-to-end ─────────────────────────────────
        async with conn.transaction():
            bid = await _stage(conn, "console-complete.csv", _csv(400))
        async with conn.transaction():
            await conn.execute(
                "UPDATE demo_imports SET status='importing' WHERE id=%s",
                (bid,))
            await wf.start("imp.import@v1", {"import_id": bid}, ctx, conn)
        print(f"  import {bid}: started — driving through human steps…")

        async def complete_open(job_type: str, outputs: dict) -> None:
            for _ in range(120):  # worker-dependent; wait up to ~2 min
                async with conn.transaction():
                    tid = await _open_task(conn, job_type)
                    if tid:
                        await human.claim(conn, tid, reviewer,
                                          roles=["operations", "reviewer"])
                        await human.complete(conn, tid, reviewer, outputs,
                                             roles=["operations", "reviewer"])
                        await audit.record(AuditEvent(
                            actor=reviewer,
                            action=f"console_seed.{job_type}",
                            entity=EntityRef(type="import", id=str(bid)),
                            changes={}, source="bulk.console-seed"), conn)
                        return
                await asyncio.sleep(1)
            raise TimeoutError(f"no open {job_type} task appeared — is the"
                               " worker running?")

        await complete_open("human.map@v1", {
            "decision": "approve",
            "mapping": {"sku": "item_code", "name": "title",
                        "price": "unit_price", "stock": "qty"},
        })
        print(f"  import {bid}: mapped — validate pass running")
        await complete_open("human.approve@v1", {"decision": "approve"})
        print(f"  import {bid}: approved — process pass running in bulk."
              " finalize completes when chunks drain.")

    print(
        "done. open the console:\n"
        "  keelflow serve --registry bulk_import.registry:build_registry"
        " --definitions-dir examples/bulk_import/definitions"
    )


if __name__ == "__main__":
    asyncio.run(main())
