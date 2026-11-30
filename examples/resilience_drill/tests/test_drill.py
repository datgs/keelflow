"""Resilience drill smoke test — the real failure-and-recovery path,
run fast against the test database.

Verifies end-to-end, in one drill pass:
- worker blackout mid-flight: the fleet stops for seconds, processing
  resumes by itself when workers return;
- zombie rescue: a job rewound into an old `running` state whose
  kernel dispatch completes vacuously is recovered by the rescue
  sweep and finishes — the exact production failure kernel retries
  cannot fix;
- the consistency oracle: rows written == items enqueued, nothing
  machine-owned stuck at the end.

The full database-outage variant (`--docker`) is a manual drill — it
stops a real container and never runs in the suite.

Requires Postgres at KEELFLOW_TEST_DSN (skipped when unavailable).
"""
from __future__ import annotations

import os

import psycopg
import pytest
from resilience_drill.drill import drill, main

DSN = os.environ.get(
    "KEELFLOW_TEST_DSN",
    "postgresql://postgres:postgres@localhost:5544/keelflow_test")


def test_drill_refuses_a_non_drill_database(monkeypatch):
    monkeypatch.setenv(
        "KEELFLOW_DEMO_DSN", "postgresql://postgres:postgres@x/production")
    with pytest.raises(SystemExit, match="refusing"):
        main([])


@pytest.mark.asyncio
async def test_drill_blackout_and_zombie_rescue_recover_everything():
    try:
        conn = await psycopg.AsyncConnection.connect(DSN, connect_timeout=3)
        await conn.close()
    except Exception as exc:  # noqa: BLE001 - env-dependent skip
        pytest.skip(f"postgres unavailable: {exc}")

    rc = await drill(DSN, n_items=8, docker=False,
                     pg_container="keelflow-pg",
                     blackout_s=2.0, zombie_dispatch_s=1.0)
    assert rc == 0, "drill oracle must prove consistency after recovery"
