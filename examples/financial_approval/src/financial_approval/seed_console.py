"""Seed operator-interesting states for the console demo.

    uv run python -m financial_approval.seed_console

Extends the base seed (run it first — it creates vendors/requests).
Starts real `fin.pay_run@v1` runs through WorkflowService so the console
has live material:

- PAY-0001 — normal run: machine steps dispatch, parks at the parallel
  waits (fx/bank_pre) and later the approval chain — the 24-node DAG
  lights up progressively;
- PAY-0003 — big amount → high risk path: when approvals eventually
  clear, the CFO+compliance conditional chain activates (visible as
  skipped/active nodes on the graph);
- PAY-0004 — chaos flag ON (fail_sanction): the sanction step raises,
  burns retries, run terminalizes FAILED — operator-loop material.

Waits (fx_quote/bank_preverify/bank_execute) resolve through the demo
UI's provider-callback routes; approvals through its inbox. The console
observes all of it.
"""
from __future__ import annotations

import asyncio
import os

import psycopg

from keelflow.engine.enqueue import JobService
from keelflow.engine.workflow import WorkflowService
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import Actor, JobContext

from .registry import DSN_ENV, build_registry

SUBMIT = [
    # (ref, chaos) — the base seed creates these requests in 'draft'
    ("PAY-0001", False),
    ("PAY-0003", False),
    ("PAY-0004", True),
]


async def main() -> None:
    dsn = os.environ[DSN_ENV]
    registry = build_registry()
    storage = PostgresStorage(dsn)
    import chancy

    kernel = chancy.Chancy(dsn, prefix=os.environ.get(
        "KEELFLOW_KERNEL_PREFIX", "keelflow_kernel_fin_"))
    jobs = JobService(registry, kernel, storage)
    wf = WorkflowService(registry, jobs)
    ctx = JobContext(actor=Actor.user("u-clerk"),
                     permissions=frozenset({"pay.submit"}))

    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        for ref, chaos in SUBMIT:
            row = await (await conn.execute(
                "SELECT id, status FROM demo_pay_requests WHERE ref=%s",
                (ref,))).fetchone()
            if row is None:
                print(f"  {ref}: missing — run the base seed first")
                continue
            rid, status = row
            if chaos:
                await conn.execute(
                    "UPDATE demo_pay_requests SET fail_sanction=TRUE"
                    " WHERE id=%s", (rid,))
            if status != "draft":
                print(f"  {ref}: already {status} — skipping")
                continue
            async with conn.transaction(), conn.cursor() as cur:
                await wf.start(
                    "fin.pay_run@v1", {"request_id": rid}, ctx, cur)
            print(f"  {ref}: run started"
                  + (" (chaos ON — sanction step will fail)" if chaos else ""))
    print(
        "done. start the worker, then open the console:\n"
        "  uv run python -m financial_approval.worker\n"
        "  keelflow serve --registry financial_approval.registry:build_registry"
        " --definitions-dir examples/financial_approval/definitions"
    )


if __name__ == "__main__":
    asyncio.run(main())
