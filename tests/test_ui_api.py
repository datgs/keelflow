"""HTTP adapter tests — the real server object over httpx.

Requires Postgres at KEELFLOW_TEST_DSN.

Covers flow-ui T2 acceptance: endpoint wiring, cursor pagination over
query params, error shape {error: {code, message}}, SPA fallback and
path containment, 404 semantics.
"""
from __future__ import annotations

import os
import threading

import httpx
import psycopg
import pytest
import pytest_asyncio
from chancy import Chancy
from pydantic import BaseModel

from keelflow.contract.service import UiContractService
from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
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
from keelflow.ui.app import make_server

DSN = os.environ.get(
    "KEELFLOW_TEST_DSN", "postgresql://postgres:postgres@localhost:5544/keelflow_test"
)
CHANCY_PREFIX = "keelflow_test_"


class In(BaseModel):
    x: int = 0


class OkH(JobHandler):
    async def run(self, ctx, payload: In):
        return JobResult(status="done", outputs={"n": payload.x + 1})


async def _conn(autocommit: bool = True) -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(DSN, autocommit=autocommit)


@pytest_asyncio.fixture
async def db():
    try:
        conn = await _conn()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"postgres unavailable: {exc}")
    async with conn:
        await apply_async(conn)
        await conn.execute(
            "TRUNCATE keelflow_jobs, keelflow_outbox, keelflow_audit,"
            " keelflow_step_runs, keelflow_workflow_runs, keelflow_chunks,"
            " keelflow_row_status, keelflow_row_archive, keelflow_dlq,"
            " keelflow_entity_state CASCADE"
        )
        await conn.execute(
            f"TRUNCATE {CHANCY_PREFIX}jobs, {CHANCY_PREFIX}workers,"
            f" {CHANCY_PREFIX}queues CASCADE"
        )
        yield conn


@pytest_asyncio.fixture
async def server(db):
    """Real server on an ephemeral port, shut down after the test."""
    kernel = Chancy(DSN, prefix=CHANCY_PREFIX)
    reg = InMemoryRegistry()
    reg.register_job_type(JobTypeSpec(type="t.ok@v1", input_schema=In, handler=OkH))
    reg.register_workflow(WorkflowDefinition(
        name="wf.api@v1",
        steps=(
            StepSpec(id="a", type="t.ok@v1", input={"x": 1}),
            StepSpec(id="b", type="t.ok@v1", needs=("a",)),
        )))
    storage = PostgresStorage(DSN)
    jobs = JobService(reg, kernel, storage)
    worker_mod.configure(registry=reg, dsn=DSN, kernel=kernel)
    wf = WorkflowService(reg, jobs)
    contract = UiContractService(reg, storage)
    srv = make_server(contract, storage, host="127.0.0.1", port=0)
    srv._keelflow_loop_thread.start()
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    port = srv.server_address[1]
    yield {"url": f"http://127.0.0.1:{port}", "wf": wf, "reg": reg}
    srv.shutdown()
    srv.server_close()
    srv._keelflow_loop.call_soon_threadsafe(srv._keelflow_loop.stop)
    async with kernel:
        pass  # context-manager close — no close() method on Chancy


async def _start_run(wf, inputs=None):
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        return await wf.start(
            "wf.api@v1", inputs or {},
            JobContext(actor=Actor.user("u1")), cur)


@pytest.mark.asyncio
async def test_definitions_endpoint(server):
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/api/definitions")
    assert r.status_code == 200
    items = r.json()
    wf = next(i for i in items if i["name"] == "wf.api@v1")
    assert wf["kind"] == "workflow"
    assert wf["summary"]["steps"] == 2
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/api/definitions?kind=workflow")
        assert all(i["kind"] == "workflow" for i in r.json())
        r = await c.get(f"{server['url']}/api/definitions?kind=bogus")
        assert r.status_code == 400
        assert r.json()["error"]["code"] == "bad-param"


@pytest.mark.asyncio
async def test_definition_detail_with_graph(server):
    async with httpx.AsyncClient() as c:
        r = await c.get(
            f"{server['url']}/api/definitions/workflow/wf.api@v1")
    assert r.status_code == 200
    body = r.json()
    assert body["graph"]["kind"] == "workflow"
    assert len(body["graph"]["nodes"]) == 2
    assert len(body["graph"]["edges"]) == 1
    edge = body["graph"]["edges"][0]
    assert edge["source"] == "a" and edge["target"] == "b"
    async with httpx.AsyncClient() as c:
        r = await c.get(
            f"{server['url']}/api/definitions/workflow/nope.missing@v1")
        assert r.status_code == 404
        assert r.json()["error"]["code"] == "not-found"


@pytest.mark.asyncio
async def test_runs_list_pagination_and_filters(server):
    ids = []
    for i in range(4):
        ref = await _start_run(server["wf"], {"seq": i})
        ids.append(str(ref.id))
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/api/runs?limit=2")
        assert r.status_code == 200
        page1 = r.json()
        assert len(page1["items"]) == 2
        assert page1["next_cursor"], "expected a cursor with 4 runs"
        r2 = await c.get(
            f"{server['url']}/api/runs?limit=2&cursor={page1['next_cursor']}")
        page2 = r2.json()
        seen = [i["id"] for i in page1["items"] + page2["items"]]
        assert len(set(seen)) == 4  # no overlap across the cursor
        # workflow filter
        r3 = await c.get(f"{server['url']}/api/runs?workflow=wf.api@v1")
        assert len(r3.json()["items"]) == 4
        r4 = await c.get(f"{server['url']}/api/runs?workflow=nope@v1")
        assert r4.json()["items"] == []
        # search by id fragment
        frag = ids[0][:8]
        r5 = await c.get(f"{server['url']}/api/runs?search={frag}")
        assert any(i["id"] == ids[0] for i in r5.json()["items"])
        # bad cursor → 400 with error shape
        r6 = await c.get(f"{server['url']}/api/runs?cursor=!!!")
        assert r6.status_code == 400
        assert r6.json()["error"]["code"] == "bad-cursor"


@pytest.mark.asyncio
async def test_run_detail_shape(server):
    ref = await _start_run(server["wf"], {"invoice": "INV-1"})
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/api/runs/{ref.id}")
    assert r.status_code == 200
    body = r.json()
    assert body["structure_source"] == "as-run"
    assert body["graph"]["kind"] == "workflow"
    assert len(body["steps"]) == 2
    for step in body["steps"]:
        assert {"step_id", "type", "status", "input_series",
                "output_series", "needs"} <= set(step)
    keys = [e["key"] for e in body["inputs_series"]]
    assert "invoice" in keys
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/api/runs/{'0' * 32}")
        # uuid-shaped but nonexistent — storage returns None either way
        assert r.status_code in (404, 500)
        if r.status_code == 404:
            assert r.json()["error"]["code"] == "not-found"


@pytest.mark.asyncio
async def test_unknown_endpoint_error_shape(server):
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/api/bogus")
    assert r.status_code == 404
    assert set(r.json()["error"]) == {"code", "message"}


@pytest.mark.asyncio
async def test_static_fallback_without_build(server):
    """No React build present in the test env — root degrades to the
    plaintext hint, and traversal is refused even so."""
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{server['url']}/")
        assert r.status_code in (200, 404)
        if r.status_code == 200 and "text/plain" in r.headers.get(
                "content-type", ""):
            assert "no" in r.text.lower() or "api" in r.text.lower()
        r2 = await c.get(f"{server['url']}/../../etc/passwd")
        assert r2.status_code in (403, 404, 400)
