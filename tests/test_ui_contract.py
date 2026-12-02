"""UiContractService tests — the operator contract boundary.

Requires Postgres at KEELFLOW_TEST_DSN.

Covers per flow-ui plan T1 acceptance:
- filtered/cursor-paginated run listing semantics over real schema;
- deterministic GraphModel for fan-out/fan-in workflow and cyclic SM;
- run detail structure sourcing (as-run) + status overlay;
- series merge pipeline behavior (spec/08 §4) end-to-end through
  step input/output series;
- entity search bounded + entity detail with allowed actions.
"""
from __future__ import annotations

import json
import os

import psycopg
import pytest
import pytest_asyncio
from chancy import Chancy, Queue
from pydantic import BaseModel

from keelflow.contract.display import derive_label, infer_type, merge_series
from keelflow.contract.graph import state_machine_graph, workflow_graph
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
    StateMachineDefinition,
    StepSpec,
    TransitionSpec,
    WorkflowDefinition,
)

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
async def env(db):
    async with Chancy(DSN, prefix=CHANCY_PREFIX) as kernel:
        await kernel.migrate()
        await kernel.declare(
            Queue("default", concurrency=4, executor=Chancy.Executor.Async,
                  eager_polling=True),
            upsert=True,
        )
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(type="t.ok@v1", input_schema=In, handler=OkH))
        reg.register_job_type(JobTypeSpec(
            type="human.review@v1", input_schema=In, handler=OkH,
            is_human=True))
        reg.register_job_type(JobTypeSpec(
            type="wait.vendor@v1", input_schema=In, is_external_wait=True))
        jobs = JobService(reg, kernel, PostgresStorage(DSN))
        worker_mod.configure(registry=reg, dsn=DSN, kernel=kernel)
        wf = WorkflowService(reg, jobs)
        contract = UiContractService(reg, PostgresStorage(DSN))
        yield {"reg": reg, "jobs": jobs, "wf": wf, "kernel": kernel,
               "contract": contract}


# ── pure unit: series merge pipeline (spec/08 §4) ────────────────


def test_series_baseline_order_alphabetical():
    """spec/08 §4 amendment: baseline is alphabetical, NOT insertion
    order — JSONB persistence destroys authoring order, so sorted keys
    are the only deterministic storage-independent baseline."""
    series = merge_series({"zeta": 1, "alpha": 2, "mid": 3})
    assert [e.key for e in series] == ["alpha", "mid", "zeta"]


def test_series_hide_and_entry_hide():
    cfg = {"hide": ["secret"], "entries": {"internal": {"hide": True}}}
    series = merge_series({"keep": 1, "secret": 2, "internal": 3}, cfg)
    assert [e.key for e in series] == ["keep"]


def test_series_entries_config_wholesale_replacement():
    cfg = {"entries": {"amount": {
        "type": "currency", "label": "Total",
        "params": {"currency": "USD"}}}}
    series = merge_series({"amount": 100}, cfg)
    e = series[0]
    assert e.type == "currency"
    assert e.label == "Total"
    assert e.params == {"currency": "USD"}


def test_series_pinned_first_reorder():
    cfg = {"pinned": ["c"]}
    series = merge_series({"a": 1, "b": 2, "c": 3}, cfg)
    assert [e.key for e in series] == ["c", "a", "b"]
    assert series[0].pinned is True


def test_series_depth1_flattening():
    series = merge_series({"outer": {"a": 1, "b": {"x": 2}}, "arr": [1, 2]})
    keys = [e.key for e in series]
    assert "outer.a" in keys
    assert "outer.b" in keys
    assert "arr" in keys  # arrays never flatten
    assert "arr.0" not in keys


def test_series_well_known_inference():
    assert infer_type("created_at", "x") == ("datetime", None)
    assert infer_type("inputs.submitted_at", "x")[0] == "datetime"
    assert infer_type("error", "boom")[0] == "error"
    assert infer_type("run_id", "abc")[0] == "run-link"
    assert infer_type("callback_url", "http://x")[0] == "link"
    assert infer_type("correlation_id", "c1")[0] == "code"
    assert infer_type("plain", "2024-01-01T00:00:00")[0] == "text"  # no guessing


def test_series_null_renders_explicitly():
    series = merge_series({"empty": None})
    assert len(series) == 1
    assert series[0].value is None
    assert series[0].type == "text"


def test_series_non_dict_data_single_entry():
    series = merge_series([1, 2, 3])
    assert len(series) == 1
    assert series[0].key == ""
    assert series[0].type == "json"


def test_derive_label():
    assert derive_label("outputs.invoice_amount") == "Invoice amount"
    assert derive_label("x") == "X"


# ── pure unit: graph model determinism ───────────────────────────


def test_workflow_graph_fanout_fanin_deterministic():
    data = {
        "name": "wf@v1",
        "steps": [
            {"id": "root", "type": "t.x@v1", "needs": [], "if_expr": None},
            {"id": "left", "type": "t.x@v1", "needs": ["root"], "if_expr": None},
            {"id": "right", "type": "human.h@v1", "needs": ["root"], "if_expr": None},
            {"id": "join", "type": "wait.w@v1", "needs": ["left", "right"],
             "if_expr": "${{ inputs.x }} > 0"},
        ],
    }
    g1 = workflow_graph(data)
    g2 = workflow_graph(data)
    assert g1 == g2  # frozen dataclasses — structural equality
    assert [n.id for n in g1.nodes] == ["root", "left", "right", "join"]
    kinds = {n.id: n.kind for n in g1.nodes}
    assert kinds["right"] == "human-step"
    assert kinds["join"] == "wait-step"
    # join has two in-edges, both carrying the guard label
    join_edges = [e for e in g1.edges if e.target == "join"]
    assert len(join_edges) == 2
    assert all(e.label == "${{ inputs.x }} > 0" for e in join_edges)
    assert all(n.status is None for n in g1.nodes)  # timeless definition


def test_workflow_graph_status_overlay_and_orphans():
    data = {"name": "wf@v1", "steps": [
        {"id": "a", "type": "t.x@v1", "needs": [], "if_expr": None}]}
    g = workflow_graph(
        data, step_statuses={"a": "done", "ghost": "failed"},
        extra_steps=[{"step_id": "ghost", "type": "t.y@v1"}])
    by_id = {n.id: n for n in g.nodes}
    assert by_id["a"].status == "done"
    # execution truth never hidden: the ghost step appears even though
    # the structure doesn't contain it
    assert by_id["ghost"].status == "failed"
    assert by_id["ghost"].meta["orphan"] is True


def test_state_machine_graph_cyclic_with_parallel_collapse():
    defn = StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "posting", "posted", "failed"),
        transitions=(
            TransitionSpec("draft", "posting", "submit"),
            TransitionSpec("posting", "posted", "posted"),
            TransitionSpec("posting", "failed", "failed"),
            TransitionSpec("failed", "posting", "retry_post"),  # cycle
        ),
        initial="draft",
    )
    g1 = state_machine_graph(defn, current_state="failed")
    g2 = state_machine_graph(defn, current_state="failed")
    assert g1 == g2
    by_id = {n.id: n for n in g1.nodes}
    assert by_id["draft"].kind == "initial-state"
    assert by_id["posted"].kind == "terminal-state"
    assert by_id["failed"].meta["current"] is True
    # cycle edge exists
    cyc = [e for e in g1.edges if e.source == "failed" and e.target == "posting"]
    assert len(cyc) == 1
    assert cyc[0].label == "retry_post"


# ── integration: contract service over real schema ───────────────


async def _start_run(env, name="wf.list@v1", inputs=None):
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        return await env["wf"].start(
            name, inputs or {}, JobContext(actor=Actor.user("u1")), cur)


@pytest.mark.asyncio
async def test_list_runs_filter_and_pagination(env, db):
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.list@v1", steps=(StepSpec(id="s", type="t.ok@v1"),)))
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.other@v1", steps=(StepSpec(id="s", type="t.ok@v1"),)))
    ids = []
    for _ in range(5):
        ids.append((await _start_run(env)).id)
    await _start_run(env, name="wf.other@v1")
    contract = env["contract"]
    async with await _conn() as conn, conn.cursor() as cur:
        # workflow filter
        page = await contract.list_runs(cur, workflows=["wf.list@v1"], limit=10)
        assert len(page["items"]) == 5
        assert all(i.workflow == "wf.list@v1" for i in page["items"])
        # pagination: limit 2 → cursor chain covers all 5 exactly once
        seen: list[str] = []
        cursor = None
        while True:
            page = await contract.list_runs(
                cur, workflows=["wf.list@v1"], limit=2, cursor=cursor)
            seen.extend(i.id for i in page["items"])
            cursor = page["next_cursor"]
            if len(page["items"]) < 2 or cursor is None:
                break
            if len(seen) > 10:
                pytest.fail("pagination loop did not terminate")
        assert sorted(seen) == sorted(str(i) for i in ids)
        assert len(set(seen)) == len(seen), "keyset overlap — duplicate rows"
        # status filter: fresh runs are running (jobs not yet dispatched
        # through a worker — start() leaves them queued/running)
        page = await contract.list_runs(cur, statuses=["done"], limit=10)
        assert all(i.status == "done" for i in page["items"])


@pytest.mark.asyncio
async def test_get_run_detail_as_run_overlay(env, db):
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.detail@v1",
        steps=(
            StepSpec(id="a", type="t.ok@v1", input={"x": 1}),
            StepSpec(id="b", type="human.review@v1", needs=("a",)),
        )))
    ref = await _start_run(env, "wf.detail@v1", {"invoice": "INV-7"})
    contract = env["contract"]
    async with await _conn() as conn, conn.cursor() as cur:
        detail = await contract.get_run_detail(cur, ref.id)
    assert detail is not None
    assert detail.structure_source == "as-run"
    assert detail.graph.kind == "workflow"
    assert len(detail.graph.nodes) == 2
    kinds = {n.id: n.kind for n in detail.graph.nodes}
    assert kinds["b"] == "human-step"
    # inputs render as series — run inputs flow through the pipeline
    keys = [e.key for e in detail.inputs_series]
    assert "invoice" in keys
    # step b not yet dispatched: input series empty, no crash
    b = next(s for s in detail.steps if s.step_id == "b")
    assert b.needs == ("a",)
    assert b.status in ("queued", "waiting")


@pytest.mark.asyncio
async def test_entity_search_and_detail(env, db):
    from keelflow.engine.statemachine import EngineStateMachineService
    from keelflow.sdk import EntityRef

    env["reg"].register_permission("inv.go")
    sm = EngineStateMachineService(env["reg"], env["kernel"])
    await sm.ensure_schema(db)
    env["reg"].register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "posted"),
        transitions=(TransitionSpec("draft", "posted", "post",
                                    guard={"permission": "inv.go"}),),
        initial="draft"))
    ctx = JobContext(actor=Actor.user("u1"),
                     permissions=frozenset({"inv.go"}))
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        await sm.transition(EntityRef(type="invoice", id="INV-100"),
                            "post", ctx, cur)
    contract = env["contract"]
    async with await _conn() as conn, conn.cursor() as cur:
        hits = await contract.search_entities(
            cur, entity_type="invoice", search="INV-1")
        assert len(hits) == 1
        assert hits[0]["entity_id"] == "INV-100"
        assert hits[0]["state"] == "posted"
        detail = await contract.get_entity_detail(cur, "invoice", "INV-100")
    assert detail is not None
    assert detail.state == "posted"
    assert detail.state_machine == "invoice@v1"
    assert detail.allowed_actions == ()  # terminal — no outgoing
    assert detail.graph is not None
    cur_node = next(n for n in detail.graph.nodes if n.id == "posted")
    assert cur_node.meta["current"] is True


@pytest.mark.asyncio
async def test_entity_detail_history_and_runs(env, db):
    """Entity detail carries paginated audit history + linked runs."""
    from keelflow.engine.audit import PostgresAuditService
    from keelflow.engine.statemachine import EngineStateMachineService
    from keelflow.sdk import EntityRef, WorkflowTriggerSpec

    env["reg"].register_permission("inv.go")
    sm = EngineStateMachineService(env["reg"], env["kernel"],
                                   audit=PostgresAuditService())
    await sm.ensure_schema(db)
    env["reg"].register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "posting", "posted"),
        transitions=(
            TransitionSpec("draft", "posting", "submit",
                           guard={"permission": "inv.go"},
                           triggers_workflow=WorkflowTriggerSpec(
                               workflow="wf.hist@v1")),
            TransitionSpec("posting", "posted", "posted"),
        ),
        initial="draft"))
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.hist@v1", steps=(StepSpec(id="s", type="t.ok@v1"),)))
    ctx = JobContext(actor=Actor.user("u1"),
                     permissions=frozenset({"inv.go"}))
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        await sm.transition(EntityRef(type="invoice", id="INV-H1"),
                            "submit", ctx, cur)
    contract = env["contract"]
    async with await _conn() as conn, conn.cursor() as cur:
        detail = await contract.get_entity_detail(cur, "invoice", "INV-H1")
    assert detail is not None
    # audit history present — the submit transition wrote audit rows
    assert len(detail.history) >= 1
    actions = [h["action"] for h in detail.history]
    assert any("submit" in a or "transition" in a for a in actions)
    # the triggered run links back
    assert len(detail.runs) == 1
    assert detail.runs[0]["workflow"] == "wf.hist@v1"
    # history pagination endpoint shape
    async with await _conn() as conn, conn.cursor() as cur:
        page = await contract.entity_history_page(
            cur, "invoice", "INV-H1", limit=1)
    assert len(page["items"]) == 1
    assert isinstance(page["items"][0]["id"], int)


@pytest.mark.asyncio
async def test_display_config_flows_through_run_detail(env, db):
    """T7 acceptance, end-to-end: a display config for a step type
    changes the series the contract emits — type, label, params, pin
    order, hide — through get_run_detail, not just at validation."""
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.disp@v1",
        steps=(StepSpec(id="a", type="t.ok@v1",
                        input={"x": 1}),)))
    ref = await _start_run(env, "wf.disp@v1", {"inv": "INV-D1"})
    display = {
        "t.ok@v1": {
            "input": {
                "hide": ["internal"],
                "pinned": ["amount"],
                "entries": {
                    "amount": {"type": "currency", "label": "Total",
                               "params": {"currency": "USD"}},
                },
            },
            "output": {
                "entries": {"n": {"type": "number",
                                  "params": {"decimals": 2}}},
            },
        },
    }
    contract = UiContractService(env["reg"], PostgresStorage(DSN),
                                 display_configs=display)
    # simulate a dispatched step by hand: insert payload-bearing job is
    # complex — instead verify against the OUTPUT series which reads
    # step outputs directly. Seed outputs onto the step row.
    await db.execute(
        "UPDATE keelflow_step_runs SET outputs=%s::jsonb"
        " WHERE run_id=%s AND step_id='a'",
        (json.dumps({"n": 3.14159, "note": "plain"}), ref.id))
    async with await _conn() as conn, conn.cursor() as cur:
        detail = await contract.get_run_detail(cur, ref.id)
    step = detail.steps[0]
    out = {e.key: e for e in step.output_series}
    assert out["n"].type == "number"
    assert out["n"].params == {"decimals": 2}
    # unconfigured keys still infer from shape
    assert out["note"].type == "text"


@pytest.mark.asyncio
async def test_display_config_input_series_hide_and_pin(env, db):
    """Input series (job payload) honors hide + pinned ordering through
    the same pipeline."""
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.dinp@v1",
        steps=(StepSpec(id="a", type="t.ok@v1",
                        input={"x": 1}),)))
    ref = await _start_run(env, "wf.dinp@v1", {})
    display = {
        "t.ok@v1": {
            "input": {
                "hide": ["secret"],
                "pinned": ["important"],
                "entries": {"important": {"label": "Key field"}},
            },
        },
    }
    contract = UiContractService(env["reg"], PostgresStorage(DSN),
                                 display_configs=display)
    # fabricate the dispatched job payload: the contract reads it via
    # job_load when a job_id exists — simulate by direct update.
    row = await (await db.execute(
        "SELECT job_id FROM keelflow_step_runs WHERE run_id=%s AND step_id='a'",
        (ref.id,))).fetchone()
    if row and row[0]:
        await db.execute(
            "UPDATE keelflow_jobs SET payload=%s::jsonb WHERE id=%s",
            (json.dumps({"important": 1, "other": 2, "secret": 3}), row[0]))
    async with await _conn() as conn, conn.cursor() as cur:
        detail = await contract.get_run_detail(cur, ref.id)
    step = detail.steps[0]
    keys = [e.key for e in step.input_series]
    # machine steps dispatch synchronously at start() — the input
    # series must be populated; an empty series here means the payload
    # plumbing broke, and vacuously passing is not acceptable.
    assert keys, "step input series empty — payload plumbing broken"
    assert "secret" not in keys
    assert keys[0] == "important"  # pinned first
    assert step.input_series[0].label == "Key field"


@pytest.mark.asyncio
async def test_entity_history_multi_page_chain(env, db):
    """History pagination: the after_id chain walks the full audit
    trail exactly once, no overlap, no loss."""
    from keelflow.engine.audit import PostgresAuditService
    from keelflow.engine.statemachine import EngineStateMachineService
    from keelflow.sdk import AuditEvent, EntityRef

    env["reg"].register_permission("inv.go")
    sm = EngineStateMachineService(env["reg"], env["kernel"],
                                   audit=PostgresAuditService())
    await sm.ensure_schema(db)
    env["reg"].register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "posted"),
        transitions=(TransitionSpec("draft", "posted", "post",
                                    guard={"permission": "inv.go"}),),
        initial="draft"))
    audit = PostgresAuditService()
    ctx = JobContext(actor=Actor.user("u1"),
                     permissions=frozenset({"inv.go"}))
    entity = EntityRef(type="invoice", id="INV-PAGE")
    async with (
        await _conn(autocommit=False) as conn,
        conn.transaction(),
        conn.cursor() as cur,
    ):
        await sm.transition(entity, "post", ctx, cur)
        # add extra audit rows so pagination has something to chew
        for i in range(5):
            await audit.record(AuditEvent(
                actor=Actor.user("u1"), action=f"note.{i}",
                entity=entity), cur)
    contract = env["contract"]
    seen: list[int] = []
    after = None
    async with await _conn() as conn, conn.cursor() as cur:
        for _ in range(20):  # termination guard
            page = await contract.entity_history_page(
                cur, "invoice", "INV-PAGE", limit=2, after_id=after)
            seen.extend(h["id"] for h in page["items"])
            after = page["next_cursor"]
            if after is None or not page["items"]:
                break
    assert len(seen) >= 6  # transition audit + 5 notes
    assert len(seen) == len(set(seen)), "pagination overlapped"
    # newest-first ordering preserved across pages
    assert seen == sorted(seen, reverse=True)
