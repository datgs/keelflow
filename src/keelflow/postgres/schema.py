"""Apply the engine schema (`schema.sql`) to a psycopg connection.

Used by tests and by the Alembic migration in `alembic/versions/`.
All statements are idempotent (`IF NOT EXISTS`).

Concurrent application is serialized on a session-scoped advisory lock:
`CREATE INDEX` takes an exclusive table lock even with `IF NOT EXISTS`
(the existence check happens after the lock), so parallel workers
booting against the same database otherwise pile up lock queues on
`keelflow_jobs` and deadlock against traffic — observed in the soak as
`psycopg.errors.DeadlockDetected` at worker startup.
"""
from __future__ import annotations

from pathlib import Path

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

# Fixed advisory-lock key for schema application (arbitrary, namespaced).
_SCHEMA_LOCK_KEY = 0x6B65656C  # "keel"


def schema_sql() -> str:
    return SCHEMA_PATH.read_text()


def apply_sync(conn) -> None:
    """Apply schema on a psycopg (sync) connection; commits."""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (_SCHEMA_LOCK_KEY,))
        try:
            cur.execute(schema_sql())
        finally:
            cur.execute("SELECT pg_advisory_unlock(%s)", (_SCHEMA_LOCK_KEY,))
    conn.commit()


async def apply_async(conn) -> None:
    """Apply schema on a psycopg AsyncConnection; commits."""
    async with conn.cursor() as cur:
        await cur.execute("SELECT pg_advisory_lock(%s)", (_SCHEMA_LOCK_KEY,))
        try:
            await cur.execute(schema_sql())
        finally:
            await cur.execute(
                "SELECT pg_advisory_unlock(%s)", (_SCHEMA_LOCK_KEY,))
    await conn.commit()
