"""T0.3: schema upgrade rehearsal with persisted data.

Proves the Alembic path upgrades a prior-revision database forward to
head while preserving live job/run rows — the acceptance evidence for
the upgrade policy in the readiness gate. Runs on a throwaway
`keelflow_test_<uid>` database via `temp_test_db`, never the suite DB.
"""
from __future__ import annotations

import os
from pathlib import Path

import psycopg
import psycopg.errors
import pytest

from keelflow.testing import temp_test_db

ROOT = Path(__file__).resolve().parent.parent


def _alembic_upgrade(dsn: str, revision: str = "head") -> None:
    """Run `alembic upgrade <rev>` in-process against `dsn`."""
    from alembic.config import Config

    from alembic import command

    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "alembic"))
    os.environ["KEELFLOW_DSN"] = dsn.replace(
        "postgresql://", "postgresql+psycopg://", 1)
    try:
        command.upgrade(cfg, revision)
    finally:
        os.environ.pop("KEELFLOW_DSN", None)


@pytest.mark.asyncio
async def test_upgrade_from_prior_revision_preserves_data():
    """Seed a job + run at revision 0006, upgrade to head, verify rows
    and the new column/index exist."""
    async with temp_test_db() as dsn:
        # prior release schema (0006) — not 'head'
        _alembic_upgrade(dsn, "0006")
        conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
        try:
            await conn.execute(
                "INSERT INTO keelflow_jobs"
                " (id, type, status, payload, context)"
                " VALUES (gen_random_uuid(), 'mig.t@v1', 'pending',"
                "         '{\"k\":1}', '{\"actor\":{\"type\":\"user\",\"id\":\"u\"}}')")
            # rewrite-mapping probes: one human job (→waiting), one wait
            # job (→waiting), one machine job (→queued) — the per-entity
            # split the migration must land exactly.
            await conn.execute(
                "INSERT INTO keelflow_jobs"
                " (id, type, status, payload, context)"
                " VALUES (gen_random_uuid(), 'human.mig@v1', 'pending',"
                "         '{}', '{}')")
            await conn.execute(
                "INSERT INTO keelflow_jobs"
                " (id, type, status, payload, context)"
                " VALUES (gen_random_uuid(), 'wait.mig@v1', 'pending',"
                "         '{}', '{}')")
            run_row = await (await conn.execute(
                "INSERT INTO keelflow_workflow_runs (workflow, inputs)"
                " VALUES ('mig.wf@v1', '{}') RETURNING id")).fetchone()
            sr = await (await conn.execute(
                "INSERT INTO keelflow_step_runs"
                " (run_id, step_id, type, status)"
                " VALUES (%s, 'rv', 'human.mig@v1', 'blocked') RETURNING id",
                (run_row[0],))).fetchone()
            await conn.execute(
                "INSERT INTO keelflow_step_runs"
                " (run_id, step_id, type, status)"
                " VALUES (%s, 'up', 'mig.t@v1', 'pending')",
                (run_row[0],))
            job_row = await (await conn.execute(
                "SELECT id FROM keelflow_jobs WHERE type='mig.t@v1'")).fetchone()
            await conn.execute(
                "INSERT INTO keelflow_chunks (job_id, idx, status)"
                " VALUES (%s, 0, 'pending')", (job_row[0],))
            await conn.execute(
                "INSERT INTO keelflow_row_status (job_id, row_key, status)"
                " VALUES (%s, 'r1', 'pending'), (%s, 'r2', 'processing')",
                (job_row[0], job_row[0]))
        finally:
            await conn.close()

        _alembic_upgrade(dsn, "head")

        conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
        try:
            row = await (await conn.execute(
                "SELECT type, status, payload, unique_key, progress, progress_at"
                " FROM keelflow_jobs WHERE type='mig.t@v1'")).fetchone()
            assert row[0] == "mig.t@v1" and row[1] == "queued"
            assert row[3] is None              # new column readable
            assert row[4] is None and row[5] is None
            tok = await (await conn.execute(
                "SELECT column_name FROM information_schema.columns"
                " WHERE table_name='keelflow_jobs'"
                " AND column_name='execution_token'")).fetchone()
            assert tok is not None
            run = await (await conn.execute(
                "SELECT workflow, status FROM keelflow_workflow_runs"
            )).fetchone()
            assert run[0] == "mig.wf@v1" and run[1] == "running"
            pk = await (await conn.execute(
                "SELECT column_name FROM information_schema.columns"
                " WHERE table_name='keelflow_workflow_runs'"
                " AND column_name='protection_key'")).fetchone()
            assert pk is not None
            # per-entity rewrite mapping, exact (0014):
            # human/wait jobs → waiting; machine jobs → queued;
            # step blocked → waiting, pending → queued;
            # chunk/row pending → queued; row processing → running.
            human = await (await conn.execute(
                "SELECT status FROM keelflow_jobs WHERE type='human.mig@v1'"
            )).fetchone()
            assert human[0] == "waiting"
            wait_j = await (await conn.execute(
                "SELECT status FROM keelflow_jobs WHERE type='wait.mig@v1'"
            )).fetchone()
            assert wait_j[0] == "waiting"
            steps = await (await conn.execute(
                "SELECT step_id, status FROM keelflow_step_runs"
                " ORDER BY step_id")).fetchall()
            assert dict(steps) == {"rv": "waiting", "up": "queued"}
            chunk = await (await conn.execute(
                "SELECT status FROM keelflow_chunks")).fetchone()
            assert chunk[0] == "queued"
            rows = await (await conn.execute(
                "SELECT row_key, status FROM keelflow_row_status"
                " ORDER BY row_key")).fetchall()
            assert dict(rows) == {"r1": "queued", "r2": "running"}
            # phantom values are gone from every constraint: inserting a
            # legacy status must fail loudly (negative proof)
            run_id = (await (await conn.execute(
                "SELECT id FROM keelflow_workflow_runs")).fetchone())[0]
            job_id = (await (await conn.execute(
                "SELECT id FROM keelflow_jobs WHERE type='mig.t@v1'"
            )).fetchone())[0]
            for table, bad in (
                ("keelflow_jobs", "blocked"),
                ("keelflow_jobs", "pending"),
                ("keelflow_step_runs", "blocked"),
                ("keelflow_chunks", "claimed"),
                ("keelflow_row_status", "processing"),
            ):
                rejected = False
                try:
                    async with conn.transaction():
                        if table == "keelflow_jobs":
                            await conn.execute(
                                "INSERT INTO keelflow_jobs"
                                " (type, status) VALUES ('x@v1', %s)", (bad,))
                        elif table == "keelflow_step_runs":
                            await conn.execute(
                                "INSERT INTO keelflow_step_runs"
                                " (run_id, step_id, type, status)"
                                " VALUES (%s, 'x', 'x@v1', %s)",
                                (run_id, bad))
                        elif table == "keelflow_chunks":
                            await conn.execute(
                                "INSERT INTO keelflow_chunks"
                                " (job_id, idx, status)"
                                " VALUES (%s, 9, %s)", (job_id, bad))
                        else:
                            await conn.execute(
                                "INSERT INTO keelflow_row_status"
                                " (job_id, row_key, status)"
                                " VALUES (%s, 'rx', %s)", (job_id, bad))
                except psycopg.errors.CheckViolation:
                    rejected = True
                assert rejected, f"{table} accepted legacy status {bad!r}"
            # alembic recorded head
            rev = await (await conn.execute(
                "SELECT version_num FROM alembic_version")).fetchone()
            assert int(rev[0]) >= 11  # head moves with migrations
        finally:
            await conn.close()


@pytest.mark.asyncio
async def test_upgrade_is_idempotent_on_head():
    """`upgrade head` on an already-current DB is a no-op, not a
    fake-success that skips real state."""
    async with temp_test_db() as dsn:
        _alembic_upgrade(dsn, "head")
        _alembic_upgrade(dsn, "head")   # second run must not error
        conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
        try:
            rev = await (await conn.execute(
                "SELECT version_num FROM alembic_version")).fetchone()
            assert int(rev[0]) >= 11  # head moves with migrations
        finally:
            await conn.close()
