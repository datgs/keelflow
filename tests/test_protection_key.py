"""Protection-key validation acceptance tests (decision 0004).

Covers the fault-injection matrix from the execution plan:

- fast-worker race: validation negative inside the grace window
  re-schedules the job without settling it — when the application
  commit lands, the same job proceeds (no stall, no duplicate).
- true orphan: the key never materializes; past the deadline the job
  settles terminal `stalled` and the run outcome is `stalled` —
  visible, countable, no handler execution.
- hook outage: hook errors never settle anything terminal — the job
  defers and recovers when the hook returns.
- shell lifecycle: dormant creation dispatches nothing, activate is
  idempotent, and the reconciliation sweep activates validated runs or
  stalls deadline-expired orphans.

Requires Postgres at KEELFLOW_TEST_DSN (skipped when unavailable).
"""
from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
import pytest_asyncio
from chancy import Chancy
from pydantic import BaseModel

from keelflow.engine import worker as worker_mod
from keelflow.engine.enqueue import JobService
from keelflow.engine.reconcile import reconcile_dormant_once
from keelflow.engine.registry import InMemoryRegistry
from keelflow.engine.workflow import WorkflowService
from keelflow.postgres.schema import apply_async
from keelflow.postgres.storage import PostgresStorage
from keelflow.sdk import (
    VALIDATION_DEFERRAL,
    Actor,
    JobContext,
    JobHandler,
    JobResult,
    JobTypeSpec,
    StepSpec,
    WorkflowDefinition,
)

DSN = os.environ.get(
    "KEELFLOW_TEST_DSN",
    "postgresql://postgres:postgres@localhost:5544/keelflow_test")
CHANCY_PREFIX = "keelflow_test_"

CALLS: list[str] = []


class In(BaseModel):
    x: int = 0
    protection_key: str | None = None


class OkH(JobHandler):
    async def run(self, ctx, payload: In):
        CALLS.append("ok")
        return JobResult(status="done", outputs={"n": 1})


async def _conn(autocommit: bool = True):
    return await psycopg.AsyncConnection.connect(DSN, autocommit=autocommit)


@pytest_asyncio.fixture
async def db():
    try:
        conn = await _conn()
    except Exception as exc:  # noqa: BLE001 - env-dependent skip
        pytest.skip(f"postgres unavailable: {exc}")
    async with conn:
        await apply_async(conn)
        async with Chancy(DSN, prefix=CHANCY_PREFIX) as _k:
            await _k.migrate()
        await conn.execute(
            "TRUNCATE keelflow_jobs, keelflow_outbox,"
            " keelflow_audit,"
            " keelflow_step_runs, keelflow_workflow_runs,"
            " keelflow_chunks, keelflow_row_status, keelflow_dlq,"
            " keelflow_entity_state CASCADE"
        )
        await conn.execute(
            f"TRUNCATE {CHANCY_PREFIX}jobs CASCADE")
        CALLS.clear()
        yield conn


class _Keys:
    """In-memory 'application database': a hook reads this set — exactly
    what a real hook does against the application's own store."""

    def __init__(self):
        self.present: set[str] = set()
        self.fail: bool = False

    async def hook(self, key: str, inputs: dict) -> bool:
        if self.fail:
            raise ConnectionError("application unreachable")
        return key in self.present


@pytest_asyncio.fixture
async def env(db):
    keys = _Keys()
    async with Chancy(DSN, prefix=CHANCY_PREFIX) as kernel:
        await kernel.migrate()
        reg = InMemoryRegistry()
        reg.register_job_type(JobTypeSpec(
            type="t.ok@v1", input_schema=In, handler=OkH))
        reg.register_workflow(WorkflowDefinition(
            name="wf.protected@v1",
            steps=(
                StepSpec(id="a", type="t.ok@v1"),
                StepSpec(id="b", type="t.ok@v1", needs=("a",)),
            ),
            validation_hook=keys.hook,
            validation_grace_seconds=0.5,
        ))
        storage = PostgresStorage(DSN)
        jobs = JobService(reg, kernel, storage)
        wf = WorkflowService(reg, jobs)
        worker_mod.configure(registry=reg, dsn=DSN, kernel=kernel,
                             storage=storage)
        yield {"reg": reg, "jobs": jobs, "wf": wf, "kernel": kernel,
               "keys": keys, "storage": storage}


async def _start_shell(env, key="K1", inputs=None):
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await env["wf"].start(
            "wf.protected@v1", inputs or {"order_id": "o1"},
            JobContext(actor=Actor.user("u1")), cur,
            shell=True, protection_key=key)
    return ref


async def _activate(env, run_id):
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        return await env["wf"].activate(cur, run_id)


async def _run_row(db, run_id):
    row = await (await db.execute(
        "SELECT status, terminal_outcome FROM keelflow_workflow_runs"
        " WHERE id=%s", (run_id,))).fetchone()
    return row


# ── shell lifecycle ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_shell_run_dispatches_nothing_until_activation(env, db):
    ref = await _start_shell(env)
    status, _ = await _run_row(db, ref.id)
    assert status == "dormant"
    jobs = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 0


@pytest.mark.asyncio
async def test_activate_is_idempotent(env, db):
    ref = await _start_shell(env)
    env["keys"].present.add("K1")
    assert await _activate(env, ref.id) is True
    jobs1 = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs1[0] == 1
    # second activation is a no-op — no duplicate step job
    assert await _activate(env, ref.id) is False
    jobs2 = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs2[0] == 1


@pytest.mark.asyncio
async def test_non_shell_start_unchanged(env, db):
    """Default start() behavior is untouched: running, first job exists."""
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await env["wf"].start(
            "wf.protected@v1", {"order_id": "o1"},
            JobContext(actor=Actor.user("u1")), cur)
    status, _ = await _run_row(db, ref.id)
    assert status == "running"
    jobs = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 1


# ── dispatch-time validation ───────────────────────────────────────────────


async def _first_step_job(db, run_id):
    return await (await db.execute(
        "SELECT j.id, s.id FROM keelflow_jobs j"
        " JOIN keelflow_step_runs s ON s.job_id = j.id"
        " WHERE s.run_id=%s AND s.step_id='a'", (run_id,))).fetchone()


@pytest.mark.asyncio
async def test_validation_deferred_inside_grace_window(env, db):
    """Fast-worker race: the key is not yet in the application when the
    job is claimed — the job re-schedules instead of running or dying."""
    ref = await _start_shell(env)
    env["keys"].present.add("K1")
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    # application has NOT committed the key yet (simulate by removing
    # it — the hook answers negative)
    env["keys"].present.clear()
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status, error FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "running"             # re-scheduled, not terminal
    assert row[1].startswith(VALIDATION_DEFERRAL)
    assert CALLS == []                     # handler never ran


@pytest.mark.asyncio
async def test_validation_passes_once_key_materializes(env, db):
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    # application commit landed before the claim: key present
    env["keys"].present.add("K1")
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))
    ).fetchone()
    assert row[0] == "done"
    assert CALLS == ["ok"]


@pytest.mark.asyncio
async def test_orphan_stalls_past_deadline_and_propagates(env, db):
    """True orphan: the application transaction never committed. Past
    the grace deadline the job terminalizes stalled — the handler never
    runs, the run outcome is stalled, and step b never dispatches."""
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    # wind the clock back so the grace deadline (0.5s) has passed
    await db.execute(
        "UPDATE keelflow_workflow_runs SET activated_at=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=10), ref.id))
    env["keys"].present.clear()            # never committed
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status, error FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "stalled"
    assert CALLS == []
    status, outcome = await _run_row(db, ref.id)
    assert (status, outcome) == ("stalled", "stalled")
    steps = await (await db.execute(
        "SELECT step_id, status, job_id FROM keelflow_step_runs"
        " WHERE run_id=%s ORDER BY step_id", (ref.id,))).fetchall()
    # step b never got a job — nothing downstream of an invalid run
    b = next(s for s in steps if s[0] == "b")
    assert b[2] is None


@pytest.mark.asyncio
async def test_hook_error_never_stalls(env, db):
    """Hook outage: the application is unreachable. Even far past the
    deadline the job defers — an error is not a negative answer."""
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    await db.execute(
        "UPDATE keelflow_workflow_runs SET activated_at=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    env["keys"].fail = True
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status, error FROM keelflow_jobs WHERE id=%s",
        (job_id,))).fetchone()
    assert row[0] == "running"
    assert row[1].startswith(VALIDATION_DEFERRAL)
    assert "hook error" in row[1]
    assert CALLS == []
    # recovery: hook returns, key present → the same job proceeds
    env["keys"].fail = False
    env["keys"].present.add("K1")
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))
    ).fetchone()
    assert row[0] == "done"


@pytest.mark.asyncio
async def test_missing_hook_defers_forever(env, db):
    """A protection key without any registered hook is a deployment
    error: defer, never stall."""
    env["reg"].register_workflow(WorkflowDefinition(
        name="wf.nohook@v1",
        steps=(StepSpec(id="a", type="t.ok@v1"),),
        validation_grace_seconds=0.5,
    ))
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await env["wf"].start(
            "wf.nohook@v1", {}, JobContext(actor=Actor.user("u1")), cur,
            shell=True, protection_key="K9")
        await env["wf"].activate(cur, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    await db.execute(
        "UPDATE keelflow_workflow_runs SET activated_at=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))
    ).fetchone()
    assert row[0] == "running"
    assert CALLS == []


# ── reconciliation sweep ───────────────────────────────────────────────────


async def _sweep(env):
    session = await env["storage"].connect()
    try:
        # the port adapter, not the raw chancy client — same object
        # the worker supervision wires in production
        return await reconcile_dormant_once(
            session, env["storage"], env["reg"], env["jobs"].kernel)
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_sweep_activates_validated_dormant_run(env, db):
    """Application committed but crashed before calling activate: the
    sweep validates the key and activates — self-healing."""
    ref = await _start_shell(env)
    env["keys"].present.add("K1")
    counts = await _sweep(env)
    assert counts["activated"] == 1
    status, _ = await _run_row(db, ref.id)
    assert status == "running"
    jobs = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 1


@pytest.mark.asyncio
async def test_sweep_stalls_orphan_past_deadline(env, db):
    ref = await _start_shell(env)
    await db.execute(
        "UPDATE keelflow_workflow_runs SET dormant_since=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    counts = await _sweep(env)
    assert counts["stalled"] == 1
    status, outcome = await _run_row(db, ref.id)
    assert (status, outcome) == ("stalled", "stalled")
    # stalled runs never dispatch anything
    jobs = await (await db.execute(
        "SELECT count(*) FROM keelflow_jobs")).fetchone()
    assert jobs[0] == 0


@pytest.mark.asyncio
async def test_sweep_defers_orphan_inside_grace(env, db):
    ref = await _start_shell(env)
    counts = await _sweep(env)
    assert counts["deferred"] == 1 and counts["stalled"] == 0
    status, _ = await _run_row(db, ref.id)
    assert status == "dormant"


@pytest.mark.asyncio
async def test_sweep_hook_error_settles_nothing(env, db):
    ref = await _start_shell(env)
    await db.execute(
        "UPDATE keelflow_workflow_runs SET dormant_since=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    env["keys"].fail = True
    counts = await _sweep(env)
    assert counts["hook_errors"] == 1 and counts["stalled"] == 0
    status, _ = await _run_row(db, ref.id)
    assert status == "dormant"


@pytest.mark.asyncio
async def test_sweep_unkeyed_shell_left_alone(env, db):
    """Shells without a protection key rely on explicit activation —
    the sweep neither activates nor stalls them."""
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await env["wf"].start(
            "wf.protected@v1", {}, JobContext(actor=Actor.user("u1")),
            cur, shell=True)
    await db.execute(
        "UPDATE keelflow_workflow_runs SET dormant_since=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    counts = await _sweep(env)
    assert counts["unkeyed"] == 1 and counts["stalled"] == 0
    status, _ = await _run_row(db, ref.id)
    assert status == "dormant"


# ── standalone (non-workflow) protection keys ──────────────────────────────


@pytest.mark.asyncio
async def test_standalone_job_validates_key_from_payload(env, db):
    """Standalone jobs carry the protection key in their payload and
    validate through the job type's hook — same three-way semantics."""
    keys = env["keys"]
    env["reg"].register_job_type(JobTypeSpec(
        type="t.protected@v1", input_schema=In, handler=OkH,
        validation_hook=keys.hook, validation_grace_seconds=0.5))
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await env["jobs"].builder("t.protected@v1") \
            .context(JobContext(actor=Actor.user("u1"))) \
            .payload({"x": 1, "protection_key": "KS-1"}) \
            .enqueue(cur)
    keys.present.add("KS-1")
    await worker_mod.dispatch(ref.id)
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (ref.id,))).fetchone()
    assert row[0] == "done"


@pytest.mark.asyncio
async def test_standalone_orphan_stalls_past_deadline(env, db):
    keys = env["keys"]
    env["reg"].register_job_type(JobTypeSpec(
        type="t.protected@v1", input_schema=In, handler=OkH,
        validation_hook=keys.hook, validation_grace_seconds=0.5))
    async with (await _conn(autocommit=False)) as conn, \
            conn.transaction(), conn.cursor() as cur:
        ref = await env["jobs"].builder("t.protected@v1") \
            .context(JobContext(actor=Actor.user("u1"))) \
            .payload({"x": 1, "protection_key": "KS-2"}) \
            .enqueue(cur)
    await db.execute(
        "UPDATE keelflow_jobs SET created_at=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    keys.present.clear()
    await worker_mod.dispatch(ref.id)
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (ref.id,))).fetchone()
    assert row[0] == "stalled"
    assert CALLS == []


# ── cancellation propagation mid-workflow ──────────────────────────────────


@pytest.mark.asyncio
async def test_key_deletion_mid_workflow_stalls_next_step(env, db):
    """The application record disappears mid-run (cancelled/deleted):
    the next step's validation fails and the workflow stalls instead of
    executing against a dead record — key validation as cancellation
    propagation."""
    keys = env["keys"]
    ref = await _start_shell(env)
    keys.present.add("K1")
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    assert CALLS == ["ok"]
    # step a done → advance enqueued step b; now the application record
    # is deleted before step b runs
    keys.present.clear()
    row_b = await (await db.execute(
        "SELECT j.id, s.id FROM keelflow_jobs j"
        " JOIN keelflow_step_runs s ON s.job_id = j.id"
        " WHERE s.run_id=%s AND s.step_id='b'", (ref.id,))).fetchone()
    assert row_b is not None
    await worker_mod.dispatch(str(row_b[0]), str(row_b[1]))
    b_row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (row_b[0],))).fetchone()
    # inside grace → deferred (not yet stalled); wind past the deadline
    assert b_row[0] == "running"
    await db.execute(
        "UPDATE keelflow_workflow_runs SET activated_at=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    await worker_mod.dispatch(str(row_b[0]), str(row_b[1]))
    b_row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (row_b[0],))).fetchone()
    assert b_row[0] == "stalled"
    status, outcome = await _run_row(db, ref.id)
    assert (status, outcome) == ("stalled", "stalled")
    assert CALLS == ["ok"]  # step b handler never executed


# ── manual revival ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stalled_step_revives_after_key_appears(env, db):
    """Manual revival (decision 0004): resume_step accepts stalled
    steps and re-dispatch validates again — while the key is still
    absent the step stalls again; once the key exists the run
    completes. Never automatic, never silent."""
    keys = env["keys"]
    ref = await _start_shell(env)
    keys.present.add("K1")
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    keys.present.clear()
    row_b = await (await db.execute(
        "SELECT j.id, s.id FROM keelflow_jobs j"
        " JOIN keelflow_step_runs s ON s.job_id = j.id"
        " WHERE s.run_id=%s AND s.step_id='b'", (ref.id,))).fetchone()
    await db.execute(
        "UPDATE keelflow_workflow_runs SET activated_at=%s WHERE id=%s",
        (datetime.now(UTC) - timedelta(seconds=3600), ref.id))
    await worker_mod.dispatch(str(row_b[0]), str(row_b[1]))
    status, outcome = await _run_row(db, ref.id)
    assert (status, outcome) == ("stalled", "stalled")

    async def _revive_and_dispatch_b():
        async with (await _conn(autocommit=False)) as conn, \
                conn.transaction(), conn.cursor() as cur:
            await env["wf"].resume_step(cur, str(ref.id), "b",
                                        JobContext(actor=Actor.user("op")))
        row = await (await db.execute(
            "SELECT j.id, s.id FROM keelflow_jobs j"
            " JOIN keelflow_step_runs s ON s.job_id = j.id"
            " WHERE s.run_id=%s AND s.step_id='b'"
            "   AND j.status IN ('queued','claimed','running')"
            " ORDER BY j.created_at DESC LIMIT 1", (ref.id,))).fetchone()
        assert row is not None
        await worker_mod.dispatch(str(row[0]), str(row[1]))

    # revival while the key is STILL absent → stalls again, no magic
    await _revive_and_dispatch_b()
    status, outcome = await _run_row(db, ref.id)
    assert (status, outcome) == ("stalled", "stalled")

    # the application record finally exists → revival completes the run
    keys.present.add("K1")
    await _revive_and_dispatch_b()
    status, outcome = await _run_row(db, ref.id)
    assert (status, outcome) == ("done", "succeeded")


# ── zombie rescue (kernel-death survival) ──────────────────────────────


@pytest.mark.asyncio
async def test_zombie_rescue_returns_stuck_running_to_pending(env, db):
    """An engine row wedged in `running` beyond the threshold (kernel
    job died past retry — proven in resilience testing) returns to
    pending with a re-dispatch push; cancel-requested rows settle
    cancelled instead of redispatching."""
    from keelflow.engine.kernel import as_kernel
    from keelflow.engine.reconcile import rescue_zombies_once

    keys = env["keys"]
    keys.present.add("K1")
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, step_run_id = await _first_step_job(db, ref.id)
    # simulate the wedge: row running, no live owner, past threshold
    await db.execute(
        "UPDATE keelflow_jobs SET status='running',"
        " updated_at = now() - interval '1 hour' WHERE id=%s", (job_id,))

    session = await env["storage"].connect()
    counts = await rescue_zombies_once(session, env["storage"],
                                       as_kernel(env["kernel"]),
                                       registry=env["reg"],
                                       after_s=60)
    assert counts["rescued"] == 1
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))).fetchone()
    assert row[0] == "queued"
    # the row dispatches normally afterwards — a fresh worker can adopt it
    await worker_mod.dispatch(str(job_id), str(step_run_id))
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))).fetchone()
    assert row[0] == "done"
    await session.close()


@pytest.mark.asyncio
async def test_zombie_rescue_honors_cancel(env, db):
    from keelflow.engine.kernel import as_kernel
    from keelflow.engine.reconcile import rescue_zombies_once

    keys = env["keys"]
    keys.present.add("K1")
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, _ = await _first_step_job(db, ref.id)
    await db.execute(
        "UPDATE keelflow_jobs SET status='running', cancel_requested=true,"
        " updated_at = now() - interval '1 hour' WHERE id=%s", (job_id,))
    session = await env["storage"].connect()
    counts = await rescue_zombies_once(session, env["storage"],
                                       as_kernel(env["kernel"]),
                                       registry=env["reg"],
                                       after_s=60)
    assert counts["cancelled"] == 1 and counts["rescued"] == 0
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))).fetchone()
    assert row[0] == "cancelled"
    # regression (soak): the owning step must settle in the same
    # transaction — before the fix the run wedged in `running` with a
    # `claimed` step forever, a no-silent-loss violation
    run = await (await db.execute(
        "SELECT status FROM keelflow_workflow_runs WHERE id=%s",
        (ref.id,))).fetchone()
    assert run[0] in ("failed", "cancelled", "done"), run[0]
    step = await (await db.execute(
        "SELECT status FROM keelflow_step_runs"
        " WHERE job_id=%s", (job_id,))).fetchone()
    assert step[0] == "cancelled", step[0]
    await session.close()


@pytest.mark.asyncio
async def test_zombie_rescue_ignores_young_and_human_rows(env, db):
    """Negative proof: young rows (live owner) and human/wait rows
    (blocked by design, never dispatched) are never rescued."""
    from keelflow.engine.kernel import as_kernel
    from keelflow.engine.reconcile import rescue_zombies_once

    keys = env["keys"]
    keys.present.add("K1")
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, _ = await _first_step_job(db, ref.id)
    # young running row — a worker plausibly owns it
    await db.execute(
        "UPDATE keelflow_jobs SET status='running' WHERE id=%s", (job_id,))
    # an old human row — blocked by design
    await db.execute(
        "INSERT INTO keelflow_jobs (id, type, status, payload, context,"
        " updated_at) VALUES (gen_random_uuid(), 'human.review@v1',"
        " 'waiting', '{}', '{}', now() - interval '2 hours')"),  # human row — rescue must exclude it)
    session = await env["storage"].connect()
    counts = await rescue_zombies_once(session, env["storage"],
                                       as_kernel(env["kernel"]), after_s=60)
    assert counts["rescued"] == 0 and counts["cancelled"] == 0
    row = await (await db.execute(
        "SELECT status FROM keelflow_jobs WHERE id=%s", (job_id,))).fetchone()
    assert row[0] == "running"  # untouched — a live owner may exist
    await session.close()


@pytest.mark.asyncio
async def test_zombie_rescue_preserves_future_delays(env, db):
    """Pending rows with a future run_at are deliberate delays — the
    rescue must not accelerate them even when ancient-looking."""
    from keelflow.engine.kernel import as_kernel
    from keelflow.engine.reconcile import rescue_zombies_once

    keys = env["keys"]
    keys.present.add("K1")
    ref = await _start_shell(env)
    await _activate(env, ref.id)
    job_id, _ = await _first_step_job(db, ref.id)
    await db.execute(
        "UPDATE keelflow_jobs SET status='queued',"
        " run_at = now() + interval '1 hour',"
        " updated_at = now() - interval '2 hours' WHERE id=%s", (job_id,))
    session = await env["storage"].connect()
    counts = await rescue_zombies_once(session, env["storage"],
                                       as_kernel(env["kernel"]), after_s=60)
    assert counts["rescued"] == 0
    row = await (await db.execute(
        "SELECT status, run_at > now() + interval '50 minutes' AS future"
        " FROM keelflow_jobs WHERE id=%s", (job_id,))).fetchone()
    assert row[0] == "queued" and row[1] is True
    await session.close()

