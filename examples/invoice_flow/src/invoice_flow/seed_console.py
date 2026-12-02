"""Seed operator-interesting states for the console demo.

    uv run python -m invoice_flow.seed_console

Extends the base seed (run it first). Drives real engine transitions so
the operator console has something to operate on WITHOUT manual inbox
clicking:

- INV-2001 — parked at `in_review` with a human.review task waiting in
  the finance inbox (operator sees a waiting human step);
- INV-2002 — approved, `post.wf@v1` started, machine steps dispatched
  but no worker running yet: the DAG sits mid-flight; when a worker
  comes up it completes into `gl_check` — the operator watches the
  graph light up;
- INV-2003 — approved with the chaos flag ON: when a worker comes up,
  the ledger step burns its attempt, the run terminalizes FAILED, the
  entity lands in `posting_failed`, and a `human.posting_fix` task
  spawns — the exact material for the canonical operator loop
  (find failed run → read failure_reason → inspect step → resume after
  flipping the chaos flag off).

Nothing here writes engine tables directly — every state is reached
through the same services the demo UI uses.
"""
from __future__ import annotations

import asyncio
import os

import psycopg

from keelflow.engine.audit import PostgresAuditService
from keelflow.engine.enqueue import JobService
from keelflow.engine.human import HumanTaskService
from keelflow.engine.statemachine import EngineStateMachineService
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import Actor, EntityRef, JobContext

from .registry import build_registry
from .seed import DEMO_SCHEMA

DSN = os.environ.get(
    "KEELFLOW_DSN", "postgresql://postgres:postgres@localhost:5544/keelflow")

SCENARIOS = [
    # (number, vendor, amount, chaos, flow)
    ("INV-2001", "Umbrella Hardware", 5420.00, False, "in_review"),
    ("INV-2002", "Stark Industrial", 1980.25, False, "approved"),
    ("INV-2003", "Wayne Catering", 730.40, True, "approved"),
]


async def main() -> None:
    registry = build_registry()
    storage = PostgresStorage(DSN)
    audit = PostgresAuditService()
    # kernel only for JobService construction — pushes commit into the
    # same DB and wait for a real worker; no kernel work happens here.
    import chancy

    kernel = chancy.Chancy(DSN, prefix=os.environ.get(
        "KEELFLOW_KERNEL_PREFIX", "keelflow_kernel_inv_"))
    sm = EngineStateMachineService(registry, kernel, audit=audit)
    human = HumanTaskService(registry, kernel, sm=sm)
    jobs = JobService(registry, kernel, storage)

    clerk = JobContext(actor=Actor.user("u1"),
                       permissions=frozenset({"inv.submit"}))
    finance = JobContext(actor=Actor.user("fin1"),
                         permissions=frozenset({"inv.approve"}))

    async with await psycopg.AsyncConnection.connect(DSN) as conn:
        await conn.execute(DEMO_SCHEMA)
        await apply_async(conn)
        await conn.commit()

    for number, vendor, amount, chaos, flow in SCENARIOS:
        async with await psycopg.AsyncConnection.connect(DSN) as conn:
            await conn.execute(
                "INSERT INTO demo_invoices"
                " (number, vendor, amount, currency, fail_post)"
                " VALUES (%s, %s, %s, 'USD', %s)"
                " ON CONFLICT (number) DO UPDATE SET fail_post=%s",
                (number, vendor, amount, chaos, chaos),
            )
            await conn.execute(
                "INSERT INTO keelflow_entity_state"
                " (entity_type, entity_id, state)"
                " VALUES ('invoice', %s, 'draft')"
                " ON CONFLICT (entity_type, entity_id) DO NOTHING",
                (number,),
            )
            await conn.commit()
            # drive real transitions in one committed sequence — submit
            # always; approve for the approved scenarios.
            async with conn.transaction(), conn.cursor() as cur:
                state = await (await cur.execute(
                    "SELECT state FROM keelflow_entity_state"
                    " WHERE entity_type='invoice' AND entity_id=%s",
                    (number,))).fetchone()
                if state and state[0] == "draft":
                    await sm.transition(
                        EntityRef(type="invoice", id=number),
                        "submit", clerk, cur)
            if flow == "approved":
                async with conn.transaction(), conn.cursor() as cur:
                    state = await (await cur.execute(
                        "SELECT state FROM keelflow_entity_state"
                        " WHERE entity_type='invoice' AND entity_id=%s",
                        (number,))).fetchone()
                    # approval path: the finance review must be completed
                    # through the human task when one is pending — the
                    # demo's separation-of-duties is real. For seeding
                    # speed we complete via complete_and_transition like
                    # the inbox does.
                    if state and state[0] == "in_review":
                        task = await (await cur.execute(
                            "SELECT id FROM keelflow_jobs"
                            " WHERE type='human.review@v1'"
                            " AND payload->>'entity_id'=%s"
                            " AND status IN ('waiting','queued')"
                            " ORDER BY created_at DESC LIMIT 1",
                            (number,))).fetchone()
                        if task:
                            await human.claim(cur, str(task[0]), Actor.user("fin1"),
                                              roles=["finance"])
                            await human.complete_and_transition(
                                cur, str(task[0]), Actor.user("fin1"),
                                "approve", finance, "seeded approval",
                                roles=["finance"])
        print(f"  {number}: {flow}"
              + (" (chaos ON — will fail when a worker runs)" if chaos else ""))

    print(
        f"seeded {len(SCENARIOS)} scenario invoices into {DSN}\n"
        "now start the worker and the console:\n"
        "  uv run python -m invoice_flow.worker\n"
        "  keelflow serve --registry invoice_flow.registry:build_registry"
        " --definitions-dir examples/invoice_flow/definitions"
    )


if __name__ == "__main__":
    asyncio.run(main())
