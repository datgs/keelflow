"""Protection-key integration (decision 0004): stalled states + shell runs.

Revision ID: 0011
Revises: 0010
Create Date: 2026-11-29
"""
from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def _extend_check(table: str, column: str, values: list[str]) -> None:
    """Postgres has no ALTER CHECK; drop and re-add. Constraint names are
    the default `<table>_<column>_check` because the base schema uses
    inline CHECK clauses."""
    op.execute(
        f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS"
        f" {table}_{column}_check"
    )
    vals = ",".join(f"'{v}'" for v in values)
    op.execute(
        f"ALTER TABLE {table} ADD CONSTRAINT {table}_{column}_check"
        f" CHECK ({column} IN ({vals}))"
    )


def upgrade() -> None:
    _extend_check(
        "keelflow_jobs", "status",
        ["pending", "claimed", "running", "done", "failed", "cancelled",
         "blocked", "stalled"],
    )
    _extend_check(
        "keelflow_step_runs", "status",
        ["pending", "claimed", "running", "done", "failed", "cancelled",
         "blocked", "skipped", "stalled"],
    )
    _extend_check(
        "keelflow_workflow_runs", "status",
        ["dormant", "running", "done", "failed", "cancelled", "blocked",
         "stalled"],
    )
    _extend_check(
        "keelflow_workflow_runs", "terminal_outcome",
        ["succeeded", "rejected", "failed", "cancelled", "stalled"],
    )
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD COLUMN IF NOT EXISTS protection_key TEXT"
    )
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD COLUMN IF NOT EXISTS dormant_since TIMESTAMPTZ"
    )
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD COLUMN IF NOT EXISTS activated_at TIMESTAMPTZ"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_runs_dormant"
        " ON keelflow_workflow_runs (dormant_since)"
        " WHERE status = 'dormant'"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_runs_dormant")
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " DROP COLUMN IF EXISTS activated_at"
    )
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " DROP COLUMN IF EXISTS dormant_since"
    )
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " DROP COLUMN IF EXISTS protection_key"
    )
    # Rows already in the new states would violate the restored checks;
    # downgrade is only safe before any stalled/dormant data exists.
    _extend_check(
        "keelflow_jobs", "status",
        ["pending", "claimed", "running", "done", "failed", "cancelled",
         "blocked"],
    )
    _extend_check(
        "keelflow_step_runs", "status",
        ["pending", "claimed", "running", "done", "failed", "cancelled",
         "blocked", "skipped"],
    )
    _extend_check(
        "keelflow_workflow_runs", "status",
        ["running", "done", "failed", "cancelled", "blocked"],
    )
    _extend_check(
        "keelflow_workflow_runs", "terminal_outcome",
        ["succeeded", "rejected", "failed", "cancelled"],
    )
