"""Schema/spec enum guard (status-vocabulary plan, S2 gate).

The spec↔schema drift was the root cause of the original vocabulary
defect: enums lived in several places and diverged silently. This
guard reads the ACTUAL PostgreSQL CHECK constraints for all five
lifecycle tables and compares the exact allowed-value sets against the
individually-addressable normative entries in `spec/01-schema.md`
(`### Status enum — \\`keelflow_<table>\\`` headings).

Positive proof: a fresh init-db schema matches all five spec entries.
Negative proof: a mutated schema (one member removed) is rejected with
a diagnostic naming the table and the expected/actual values. Comparing
the shared SDK `JobStatus` enum instead does not satisfy this gate —
per-table enums differ (chunks/rows lack waiting/claimed/stalled…).
"""
from __future__ import annotations

import re
from pathlib import Path

import psycopg
import pytest

from keelflow.postgres.schema import apply_async
from keelflow.testing import temp_test_db

SPEC = Path(__file__).resolve().parent.parent / "spec" / "01-schema.md"

TABLES = (
    "keelflow_jobs",
    "keelflow_workflow_runs",
    "keelflow_step_runs",
    "keelflow_chunks",
    "keelflow_row_status",
)


def spec_enum(table: str) -> frozenset[str]:
    """The normative enum for one table, from its own spec-01 entry.

    Format: `### Status enum — \\`keelflow_x\\`` followed by a line
    holding the backtick-quoted, pipe-separated value list.
    """
    text = SPEC.read_text()
    m = re.search(
        rf"### Status enum — `{re.escape(table)}`\s*\n+\s*`([a-z_ |]+)`",
        text)
    if not m:
        raise AssertionError(
            f"spec/01-schema.md has no individually-addressable enum entry"
            f" for {table} — add a `### Status enum — \\`{table}\\`` section")
    return frozenset(v.strip() for v in m.group(1).split("|"))


async def live_check_values(conn, table: str) -> frozenset[str]:
    """Parse the actual CHECK constraint values out of pg_constraint."""
    row = await (await conn.cursor(row_factory=__import__(
        "psycopg.rows", fromlist=["dict_row"]).dict_row).execute(
        "SELECT pg_get_constraintdef(c.oid) AS def"
        " FROM pg_constraint c"
        " JOIN pg_class t ON t.oid = c.conrelid"
        " WHERE t.relname = %s AND c.conname LIKE '%%status%%check%%'",
        (table,),
    )).fetchone()
    assert row, f"no status CHECK constraint on {table}"
    # PG normalizes `IN (...)` to `= ANY (ARRAY['a'::text, ...])`
    m = re.search(r"ARRAY\[([^\]]+)\]", row["def"], re.DOTALL)
    assert m, f"unparseable constraint on {table}: {row['def']}"
    return frozenset(
        v.strip().split("::")[0].strip("'")
        for v in m.group(1).split(","))


async def check_schema_matches_spec(conn) -> list[str]:
    """Compare all five tables; returns diagnostics for every mismatch."""
    problems = []
    for table in TABLES:
        live = await live_check_values(conn, table)
        want = spec_enum(table)
        if live != want:
            problems.append(
                f"{table}: spec says {sorted(want)},"
                f" schema constraint says {sorted(live)}")
    return problems



def _alembic_upgrade_local(dsn: str, revision: str = "head") -> None:
    """Run `alembic upgrade <rev>` in-process against `dsn`."""
    import os

    from alembic.config import Config

    from alembic import command

    root = Path(__file__).resolve().parent.parent
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "alembic"))
    os.environ["KEELFLOW_DSN"] = dsn.replace(
        "postgresql://", "postgresql+psycopg://", 1)
    try:
        command.upgrade(cfg, revision)
    finally:
        os.environ.pop("KEELFLOW_DSN", None)


@pytest.mark.asyncio
async def test_fresh_schema_matches_spec_enums():
    """Positive proof: fresh init-db schema satisfies every spec entry."""
    async with temp_test_db() as dsn:
        conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
        try:
            await apply_async(conn)
            problems = await check_schema_matches_spec(conn)
            assert problems == [], "\n".join(problems)
        finally:
            await conn.close()


@pytest.mark.asyncio
async def test_guard_rejects_mutated_schema():
    """Negative proof: remove one member from one table's constraint —
    the guard must fail with a diagnostic naming table + values."""
    async with temp_test_db() as dsn:
        conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
        try:
            await apply_async(conn)
            await conn.execute(
                "ALTER TABLE keelflow_chunks"
                " DROP CONSTRAINT keelflow_chunks_status_check")
            await conn.execute(
                "ALTER TABLE keelflow_chunks"
                " ADD CONSTRAINT keelflow_chunks_status_check"
                " CHECK (status IN ('queued','done','failed','cancelled'))")
            problems = await check_schema_matches_spec(conn)
            assert len(problems) == 1
            assert "keelflow_chunks" in problems[0]
            assert "running" in problems[0]  # names expected/actual values
        finally:
            await conn.close()


@pytest.mark.asyncio
async def test_init_db_and_upgrade_db_converge():
    """Fresh schema.sql application and alembic upgrade-to-head must
    produce identical status CHECK constraints on all five tables."""
    async with temp_test_db() as dsn_init, temp_test_db() as dsn_upg:
        conn_init = await psycopg.AsyncConnection.connect(
            dsn_init, autocommit=True)
        try:
            await apply_async(conn_init)
            _alembic_upgrade_local(dsn_upg, "head")
            conn_upg = await psycopg.AsyncConnection.connect(
                dsn_upg, autocommit=True)
            try:
                for table in TABLES:
                    a = await live_check_values(conn_init, table)
                    b = await live_check_values(conn_upg, table)
                    assert a == b, f"{table}: init-db {sorted(a)} != upgrade-db {sorted(b)}"
            finally:
                await conn_upg.close()
        finally:
            await conn_init.close()
