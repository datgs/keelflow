# Quickstart — first workflow in a separate application

Goal: in a fresh environment, install keelflow, define one workflow
with a machine step and a human step, run it, inspect it in the
operator console, and complete the human step. Every command is
copy-paste executable. Tested assumption: Python ≥3.11, Docker
available for Postgres.

## 1. Database (one time)

```bash
docker run -d --name kf-pg -e POSTGRES_PASSWORD=postgres \
  -p 5544:5432 postgres:16-alpine
docker exec kf-pg createdb -U postgres keelflow
export KEELFLOW_DSN=postgresql://postgres:postgres@localhost:5544/keelflow
```

## 2. Install

```bash
pip install keelflow
```

## 3. Define the application module — `myflow.py`

```python
"""Minimal keelflow adoption: one machine step, one human step."""
import asyncio
import os

import psycopg
from pydantic import BaseModel

from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (Actor, JobContext, JobHandler, JobResult,
                          JobTypeSpec, RetryPolicy, WorkflowDefinition,
                          StepSpec, HumanTaskOptions)
from keelflow.engine.registry import InMemoryRegistry
from keelflow.engine.enqueue import JobService
from keelflow.engine.workflow import WorkflowService
from keelflow.engine.native_kernel import NativeKernel

DSN = os.environ["KEELFLOW_DSN"]


# ── payloads ─────────────────────────────────────────────────────────
class DocInput(BaseModel):
    doc_id: int


class ExtractH(JobHandler):
    """Machine step: extract metadata. In a real app this is where the
    domain write happens — inside ctx.uow so it commits or rolls back
    with the job outcome."""

    async def run(self, ctx, payload: DocInput) -> JobResult:
        # simulate extraction
        return JobResult(status="done",
                         outputs={"title": f"doc-{payload.doc_id}",
                                  "pages": 3})


class _NoopH(JobHandler):
    async def run(self, ctx, payload):  # never executes for human steps
        return JobResult(status="done")


def build_registry() -> InMemoryRegistry:
    r = InMemoryRegistry()
    r.register_job_type(JobTypeSpec(
        type="doc.extract@v1", input_schema=DocInput, handler=ExtractH,
        retry=RetryPolicy(max_attempts=3)))
    r.register_job_type(JobTypeSpec(
        type="human.review@v1", input_schema=DocInput, handler=_NoopH,
        is_human=True, human_task=HumanTaskOptions(assignee_role="reviewer")))
    r.register_workflow(WorkflowDefinition(
        name="doc.publish@v1",
        steps=(
            StepSpec(id="extract", type="doc.extract@v1",
                     input={"doc_id": "${{ inputs.doc_id }}"}),
            StepSpec(id="review", type="human.review@v1",
                     input={"doc_id": "${{ inputs.doc_id }}"},
                     needs=("extract",)),
        )))
    return r


async def main() -> None:
    async with await psycopg.AsyncConnection.connect(DSN) as conn:
        await apply_async(conn)   # engine schema, idempotent

    kernel = NativeKernel(DSN)
    await kernel.migrate()
    await kernel.declare_queue("default", upsert=True)

    storage = PostgresStorage(DSN)
    registry = build_registry()
    jobs = JobService(registry, kernel, storage)
    wf = WorkflowService(registry, jobs)

    ctx = JobContext(actor=Actor.user("you"), permissions=frozenset())
    async with await psycopg.AsyncConnection.connect(DSN) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await wf.start("doc.publish@v1", {"doc_id": 1}, ctx, cur)
    print("run started:", ref.id)
    print("next: start the worker, then inspect the console")


if __name__ == "__main__":
    asyncio.run(main())
```

Run it:

```bash
python myflow.py
```

## 4. Start the worker (second terminal)

```bash
keelflow worker --registry myflow:build_registry --dsn "$KEELFLOW_DSN"
```

The extract step dispatches and completes. The review step parks the
run in `waiting` — no worker capacity is consumed while it waits.

## 5. Inspect in the operator console (third terminal)

```bash
keelflow serve --registry myflow:build_registry \
  --dsn "$KEELFLOW_DSN" --port 8420
```

Open http://127.0.0.1:8420 — no auth, localhost only. You should see
the run: `extract` done with its outputs in the step series, `review`
waiting.

## 6. Complete the human step

Human tasks are completed by YOUR application surface (your inbox UI,
admin action, or script). The mechanics:

```python
"""complete_review.py — run once the run is parked at the review step."""
import asyncio
import os

import psycopg

from keelflow.engine.native_kernel import NativeKernel
from keelflow.engine.human import HumanTaskService
from keelflow.sdk import Actor

from myflow import build_registry

DSN = os.environ["KEELFLOW_DSN"]


async def main() -> None:
    registry = build_registry()
    kernel = NativeKernel(DSN)
    human = HumanTaskService(registry, kernel)
    reviewer = Actor.user("reviewer1")
    # autocommit=True: a stray SELECT in the default mode opens an
    # implicit transaction and turns conn.transaction() into a nested
    # savepoint — nothing would ever commit. See reference.md warnings.
    async with await psycopg.AsyncConnection.connect(
            DSN, autocommit=True) as conn:
        async with conn.transaction():
            row = await (await conn.execute(
                "SELECT id FROM keelflow_jobs WHERE type='human.review@v1'"
                " AND status IN ('waiting','queued') LIMIT 1")).fetchone()
            if row is None:
                print("no open review task — is the run parked?")
                return
            await human.claim(conn, row[0], reviewer, roles=["reviewer"])
            await human.complete(conn, row[0], reviewer,
                                 {"decision": "approve"}, roles=["reviewer"])
    print("review completed — run should finish")


if __name__ == "__main__":
    asyncio.run(main())
```

Two wiring details matter here — both are real integration bug
patterns documented in `reference.md`: `HumanTaskService` needs the
kernel or completion never advances the run, and scripts need
`autocommit=True` or nothing commits.

After completion, the run reaches terminal status — verify in the
console.

## 7. What you just proved

- Job + workflow committed atomically with your transaction (nothing
  executes before commit).
- Machine steps retry automatically on technical failure
  (`max_attempts`); declared failures terminalize immediately.
- Human steps park the run with zero worker cost until YOUR app
  completes them.
- The operator console renders runs, steps, and series without any UI
  code in your app.

## Next steps

- Choose primitives for your real flow: `decision-guide.md`.
- Add display configs so step data renders richly: `reference.md` §display.
- Failure recovery paths: `recovery.md`.
- Full feature guide: `docs/guide.md` (repository) — read only the
  numbered sections the decision guide pointed you to.
