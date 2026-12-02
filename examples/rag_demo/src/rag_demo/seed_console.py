"""Seed operator-interesting states for the console demo.

    uv run --package keelflow-demo-rag python -m rag_demo.seed_console

Extends the base seed (run it first — it creates the docs). Drives real
engine execution so the operator console has live material:

- a COMPLETED `rag.index@v1` run — all 16 docs split + bulk-embedded;
- a COMPLETED `rag.answer@v1` run that auto-published (confidence high);
- a `rag.answer@v1` run PARKED at human.review — `weak_retrieval`
  chaos knob ON → zero retrieval hits, confidence 0.2, review task
  waiting in the reviewer inbox with due_at set (knob reset after,
  so completing the review finishes the run normally);

  NOTE: an off-topic question is NOT a deterministic zero-hit path —
  dim-16 hash embeddings collide stopwords into positive cosines, so
  the parked state goes through the demo's own chaos knob.
- a FAILED `rag.answer@v1` run — `slow_llm` chaos knob ON: generate
  times out (10s × 4 attempts), retries exhaust, the job lands in the
  DLQ and the run terminalizes failed. The knob is turned OFF after
  seeding, so the canonical operator loop works: find the failed run,
  read the timeout error, replay the DLQ entry, watch the run recover.

Unlike invoice/financial seeds this one boots a TEMPORARY in-process
kernel worker: rag_demo's outcome paths are time-ordered through the
global chaos knobs, so the seed must execute the engine itself rather
than only enqueue work for a later worker. No engine tables are
written directly — every state is reached through the same services
the demo UI uses.

Takes ~60s (the slow_llm failure phase dominates: 4 timeout attempts).
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

import chancy
import psycopg

from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
from keelflow.engine.workflow import WorkflowService
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import Actor, JobContext

from .registry import DSN_ENV, build_registry

PREFIX = os.environ.get("KEELFLOW_KERNEL_PREFIX", "keelflow_kernel_rag_")

REVIEW_Q = "How many days of annual leave do I get?"


async def _set_knob(conn, key: str, on: bool) -> None:
    await conn.execute(
        "INSERT INTO demo_rag_settings (key, value) VALUES (%s, %s)"
        " ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
        (key, "true" if on else "false"))


async def _wait_run(conn, run_id, want, timeout=120.0):
    for _ in range(int(timeout * 10)):
        row = await (await conn.execute(
            "SELECT status FROM keelflow_workflow_runs WHERE id=%s",
            (run_id,))).fetchone()
        if row and row[0] == want:
            return row
        await asyncio.sleep(0.1)
    raise TimeoutError(f"run {run_id} never reached {want!r}")


async def main() -> None:
    dsn = os.environ.get(
        DSN_ENV, "postgresql://postgres:postgres@localhost:5544/keelflow")
    registry = build_registry()
    storage = PostgresStorage(dsn)
    ctx = JobContext(actor=Actor.user("u-ops"), tenant_id="demo",
                     permissions=frozenset({"question:ask", "doc:index"}))

    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        await conn.execute(Path(__file__).with_name("schema.sql").read_text())
        await apply_async(conn)
        await conn.commit()

    async with chancy.Chancy(dsn, prefix=PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            chancy.Queue("default", concurrency=8,
                         executor=chancy.Chancy.Executor.Async,
                         eager_polling=True),
            upsert=True)
        jobs = JobService(registry, kernel, storage)
        wf = WorkflowService(registry, jobs)
        worker_mod.configure(registry=registry, dsn=dsn,
                             kernel=kernel, storage=storage)

        worker = chancy.Worker(kernel, shutdown_timeout=5)
        await worker.start()
        try:
            async with await psycopg.AsyncConnection.connect(
                    dsn, autocommit=True) as conn:
                # ── knobs off — deterministic execution for the good paths
                for key in ("flaky_embed", "flaky_llm",
                            "slow_llm", "weak_retrieval"):
                    await _set_knob(conn, key, False)

                # ── 1. completed index run (idempotent base-seed docs)
                async with conn.transaction(), conn.cursor() as cur:
                    ref = await wf.start(
                        "rag.index@v1", {"doc_id": None}, ctx, cur)
                await _wait_run(conn, str(ref.id), "done", timeout=60)
                print(f"  index run {ref.id}: done — docs split + embedded")

                async def ask(q: str):
                    async with conn.transaction(), conn.cursor() as cur:
                        await cur.execute(
                            "INSERT INTO demo_rag_questions (q) VALUES (%s)"
                            " RETURNING id", (q,))
                        qid = (await cur.fetchone())[0]
                        r = await wf.start(
                            "rag.answer@v1", {"question_id": qid}, ctx, cur)
                    return qid, r

                # ── 2. happy path — auto-publish
                _qid, ref = await ask("How do I reset my password?")
                await _wait_run(conn, str(ref.id), "done", timeout=60)
                print(f"  answer run {ref.id}: done — auto-published")

                # ── 3. weak_retrieval ON → zero hits → parked at review
                await _set_knob(conn, "weak_retrieval", True)
                _qid, ref = await ask(REVIEW_Q)
                row = None
                for _ in range(300):
                    row = await (await conn.execute(
                        "SELECT id FROM keelflow_jobs"
                        " WHERE type='human.review@v1'"
                        " AND payload->>'question_id'=%s"
                        " AND status IN ('waiting','claimed')",
                        (str(_qid),))).fetchone()
                    if row:
                        break
                    await asyncio.sleep(0.1)
                await _set_knob(conn, "weak_retrieval", False)
                if row is None:
                    raise TimeoutError("review task never appeared")
                print(f"  answer run {ref.id}: parked at human.review"
                      " (operator can claim/complete from the console"
                      " or the demo inbox)")

                # ── 4. slow_llm ON → generate times out → run fails + DLQ
                await _set_knob(conn, "slow_llm", True)
                _qid, ref = await ask("When is payday?")
                await _wait_run(conn, str(ref.id), "failed", timeout=180)
                await _set_knob(conn, "slow_llm", False)   # root cause fixed
                print(f"  answer run {ref.id}: FAILED — generate timeouts"
                      " exhausted, DLQ row present; slow_llm knob reset"
                      " OFF so the operator loop (inspect → replay)"
                      " works")
        finally:
            await worker.stop(timeout=5)

    print(
        "done. start the worker and the console:\n"
        "  uv run --package keelflow-demo-rag python -m rag_demo.worker\n"
        "  keelflow serve --registry rag_demo.registry:build_registry"
        " --definitions-dir examples/rag_demo/definitions"
    )


if __name__ == "__main__":
    asyncio.run(main())
