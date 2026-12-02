"""Seed operator-interesting states for the console demo.

    uv run --package keelflow-demo-supplier \
        python -m supplier_onboarding.seed_console

Extends the base seed (run it first — it creates suppliers). Starts
real `sup.onboard@v1` runs through WorkflowService so the console has
live material:

- acme parts gmbh — normal run: the parallel check fan-out lights up
  (sanction/media/credit run concurrently), then the run parks on the
  `bank` external wait — the blocked-node state the console exists to
  explain;
- blackstone surplus llc — chaos flag ON (fail_sanction): the sanction
  adapter raises a simulated API outage, burns retries, run
  terminalizes FAILED — operator-loop material (clear the flag in the
  demo UI, then resume from the console);
- golden lotus trading co — left unstarted: a supplier with no run, for
  contrast in the runs list.

The bank wait resolves through the demo UI's provider-callback buttons;
human gates through its inbox. The console observes all of it.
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
    # (name fragment, chaos) — the base seed creates these suppliers
    # in 'requested' status
    ("acme parts", False),
    ("blackstone surplus", True),
]


async def main() -> None:
    dsn = os.environ[DSN_ENV]
    registry = build_registry()
    storage = PostgresStorage(dsn)
    import chancy

    kernel = chancy.Chancy(dsn, prefix=os.environ.get(
        "KEELFLOW_KERNEL_PREFIX", "keelflow_kernel_sup_"))
    await kernel.migrate()  # wf.start enqueues — kernel tables must exist
    jobs = JobService(registry, kernel, storage)
    wf = WorkflowService(registry, jobs)
    ctx = JobContext(actor=Actor.user("u-proc1"),
                     permissions=frozenset({"sup.create"}))

    # autocommit=True so conn.transaction() blocks are REAL transactions —
    # the pre-check SELECTs below would otherwise open an implicit
    # transaction, turning every block into a nested savepoint that never
    # commits (see adoption reference.md wiring warnings).
    async with await psycopg.AsyncConnection.connect(
            dsn, autocommit=True) as conn:
        for frag, chaos in SUBMIT:
            row = await (await conn.execute(
                "SELECT id, name, status FROM demo_suppliers"
                " WHERE name LIKE %s ORDER BY id LIMIT 1",
                (frag + "%",))).fetchone()
            if row is None:
                print(f"  {frag}: missing — run the base seed first")
                continue
            sid, name, status = row
            if chaos:
                await conn.execute(
                    "UPDATE demo_suppliers SET fail_sanction=TRUE"
                    " WHERE id=%s", (sid,))
            if status != "requested":
                print(f"  {name}: already {status} — skipping")
                continue
            async with conn.transaction(), conn.cursor() as cur:
                await wf.start(
                    "sup.onboard@v1", {"supplier_id": sid}, ctx, cur)
            print(f"  {name}: run started"
                  + (" (chaos ON — sanction step will fail)" if chaos else ""))
    print(
        "done. start the worker, then open the console:\n"
        "  uv run --package keelflow-demo-supplier"
        " python -m supplier_onboarding.worker\n"
        "  keelflow serve"
        " --registry supplier_onboarding.registry:build_registry"
        " --definitions-dir examples/supplier_onboarding/definitions"
    )


if __name__ == "__main__":
    asyncio.run(main())
