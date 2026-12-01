"""Status vocabulary rename — queued/waiting split, phantom removal.

Revision ID: 0014
Revises: 0013
Create Date: 2026-12-01

Plan: docs/plans/active/status-vocabulary-semantics.md. Data posture is
disposable (alpha library), but rows are rewritten in place per entity
rather than purged — the mapping is total for live statuses:

- keelflow_jobs: `pending` → `waiting` for human.*/wait.* types
  (they were never self-progressing), `pending` → `queued` otherwise.
  Operation: REWRITE IN PLACE.
- keelflow_step_runs: `blocked` → `waiting` (human/wait steps),
  `pending` → `queued`. Operation: REWRITE IN PLACE.
- keelflow_chunks: `pending` → `queued`; `claimed` drops out of the
  CHECK (no row can hold it — chunk_claim writes `running` directly).
  Operation: REWRITE IN PLACE.
- keelflow_row_status: `pending` → `queued`, `processing` → `running`.
  Operation: REWRITE IN PLACE.
- keelflow_workflow_runs: `blocked` drops out of the CHECK (phantom —
  runs never held it). Operation: CONSTRAINT REPLACE ONLY.

Constraint order: drop old CHECK constraints first (they would reject
the new values mid-rewrite), rewrite data, then install the new CHECKs.
Mixed-version workers are NOT supported during the upgrade — stop
workers first.

Outbox `pending` and run `callback_state` are separate lifecycles and
are not touched.
"""
from alembic import op

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None

# (table, constraint, new enum) — PG names CHECK constraints after
# table+column unless explicitly named.
_CHECKS = [
    ("keelflow_jobs", "keelflow_jobs_status_check",
     "('queued','waiting','claimed','running','done','failed','cancelled','stalled')"),
    ("keelflow_workflow_runs", "keelflow_workflow_runs_status_check",
     "('dormant','running','done','failed','cancelled','stalled')"),
    ("keelflow_step_runs", "keelflow_step_runs_status_check",
     "('queued','waiting','claimed','running','done','failed','cancelled','skipped','stalled')"),
    ("keelflow_chunks", "keelflow_chunks_status_check",
     "('queued','running','done','failed','cancelled')"),
    ("keelflow_row_status", "keelflow_row_status_status_check",
     "('queued','running','done','failed')"),
]

# Default values flip with the rename; without this the DEFAULT keeps
# emitting the old word and fresh inserts violate the new CHECK.
_DEFAULTS = [
    ("keelflow_jobs", "queued"),
    ("keelflow_step_runs", "queued"),
    ("keelflow_chunks", "queued"),
    ("keelflow_row_status", "queued"),
]


def upgrade() -> None:
    for table, constraint, _enum in _CHECKS:
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {constraint}")

    # ── data rewrites, per entity (order irrelevant — independent tables)
    # jobs: human/wait rows were never self-progressing → waiting;
    # everything else was machine work → queued.
    op.execute(
        "UPDATE keelflow_jobs SET status='waiting'"
        " WHERE status='pending'"
        "   AND (type LIKE 'human.%' OR type LIKE 'wait.%')")
    op.execute(
        "UPDATE keelflow_jobs SET status='queued' WHERE status='pending'")
    # step_runs: blocked was the human/wait attach state → waiting;
    # pending was upstream-dependency queuing → queued.
    op.execute(
        "UPDATE keelflow_step_runs SET status='waiting' WHERE status='blocked'")
    op.execute(
        "UPDATE keelflow_step_runs SET status='queued' WHERE status='pending'")
    # chunks/rows: machine work throughout.
    op.execute(
        "UPDATE keelflow_chunks SET status='queued' WHERE status='pending'")
    op.execute(
        "UPDATE keelflow_row_status SET status='queued' WHERE status='pending'")
    op.execute(
        "UPDATE keelflow_row_status SET status='running' WHERE status='processing'")

    # ── defaults + new constraints
    for table, default in _DEFAULTS:
        op.execute(
            f"ALTER TABLE {table} ALTER COLUMN status SET DEFAULT '{default}'")
    for table, constraint, enum in _CHECKS:
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {constraint}"
            f" CHECK (status IN {enum})")

    # ── indexes: CREATE INDEX IF NOT EXISTS never updates a changed
    # predicate, so each affected index is dropped and recreated.
    op.execute("DROP INDEX IF EXISTS ix_jobs_claim")
    op.execute(
        "CREATE INDEX ix_jobs_claim ON keelflow_jobs (status, run_at, type)"
        " WHERE status = 'queued'")
    op.execute("DROP INDEX IF EXISTS ix_jobs_native_claim")
    op.execute(
        "CREATE INDEX ix_jobs_native_claim ON keelflow_jobs (run_at, id)"
        " WHERE status = 'queued' AND dispatch_queued")
    op.execute("DROP INDEX IF EXISTS ux_jobs_unique_key")
    op.execute(
        "CREATE UNIQUE INDEX ux_jobs_unique_key"
        " ON keelflow_jobs (type, unique_key)"
        " WHERE unique_key IS NOT NULL"
        "   AND status IN ('queued','waiting','claimed','running')")
    op.execute("DROP INDEX IF EXISTS ix_jobs_assignee")
    op.execute(
        "CREATE INDEX ix_jobs_assignee ON keelflow_jobs (assignee)"
        " WHERE status IN ('waiting','claimed')")


def downgrade() -> None:
    """Best-effort reverse, per entity — the mappings differ and must
    not be merged (see plan rollback notes). Rows terminalized through
    the new cancellation paths cannot be un-terminalized; row-level
    `running` cannot be told apart from old `processing` — accepted as
    lossy, consistent with the alpha-stage disposable-data posture."""
    for table, constraint, _enum in _CHECKS:
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {constraint}")

    op.execute(
        "UPDATE keelflow_jobs SET status='pending'"
        " WHERE status='waiting'"
        "   AND (type LIKE 'human.%' OR type LIKE 'wait.%')")
    op.execute(
        "UPDATE keelflow_jobs SET status='pending' WHERE status='queued'")
    # only human/wait steps ever hold `waiting` — machine steps progress
    # queued→claimed — so reversing waiting→blocked is exact.
    op.execute(
        "UPDATE keelflow_step_runs SET status='blocked' WHERE status='waiting'")
    op.execute(
        "UPDATE keelflow_step_runs SET status='pending' WHERE status='queued'")
    op.execute(
        "UPDATE keelflow_chunks SET status='pending' WHERE status='queued'")
    op.execute(
        "UPDATE keelflow_row_status SET status='pending' WHERE status='queued'")
    # lossy by design: running rows that originated as `processing`
    # cannot be distinguished from genuinely-started rows.
    op.execute(
        "UPDATE keelflow_row_status SET status='processing' WHERE status='running'")

    op.execute(
        "ALTER TABLE keelflow_jobs ALTER COLUMN status SET DEFAULT 'pending'")
    op.execute(
        "ALTER TABLE keelflow_step_runs ALTER COLUMN status SET DEFAULT 'pending'")
    op.execute(
        "ALTER TABLE keelflow_chunks ALTER COLUMN status SET DEFAULT 'pending'")
    op.execute(
        "ALTER TABLE keelflow_row_status ALTER COLUMN status SET DEFAULT 'pending'")

    op.execute(
        "ALTER TABLE keelflow_jobs ADD CONSTRAINT keelflow_jobs_status_check"
        " CHECK (status IN ('pending','claimed','running','done','failed',"
        "                  'cancelled','blocked','stalled'))")
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD CONSTRAINT keelflow_workflow_runs_status_check"
        " CHECK (status IN ('dormant','running','done','failed','cancelled',"
        "                  'blocked','stalled'))")
    op.execute(
        "ALTER TABLE keelflow_step_runs"
        " ADD CONSTRAINT keelflow_step_runs_status_check"
        " CHECK (status IN ('pending','claimed','running','done','failed',"
        "                  'cancelled','blocked','skipped','stalled'))")
    op.execute(
        "ALTER TABLE keelflow_chunks ADD CONSTRAINT keelflow_chunks_status_check"
        " CHECK (status IN ('pending','claimed','running','done','failed','cancelled'))")
    op.execute(
        "ALTER TABLE keelflow_row_status"
        " ADD CONSTRAINT keelflow_row_status_status_check"
        " CHECK (status IN ('pending','processing','done','failed'))")

    op.execute("DROP INDEX IF EXISTS ix_jobs_claim")
    op.execute(
        "CREATE INDEX ix_jobs_claim ON keelflow_jobs (status, run_at, type)"
        " WHERE status = 'pending'")
    op.execute("DROP INDEX IF EXISTS ix_jobs_native_claim")
    op.execute(
        "CREATE INDEX ix_jobs_native_claim ON keelflow_jobs (run_at, id)"
        " WHERE status = 'pending' AND dispatch_queued")
    op.execute("DROP INDEX IF EXISTS ux_jobs_unique_key")
    op.execute(
        "CREATE UNIQUE INDEX ux_jobs_unique_key"
        " ON keelflow_jobs (type, unique_key)"
        " WHERE unique_key IS NOT NULL"
        "   AND status IN ('pending','claimed','running','blocked')")
    op.execute("DROP INDEX IF EXISTS ix_jobs_assignee")
    op.execute(
        "CREATE INDEX ix_jobs_assignee ON keelflow_jobs (assignee)"
        " WHERE status IN ('pending','claimed')")
