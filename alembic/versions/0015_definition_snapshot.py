"""Definition snapshot + drift hash columns on workflow runs.

Revision ID: 0015
Revises: 0014
Create Date: 2026-12-01

Plan: docs/plans/active/definition-snapshot.md. Purely additive:
three nullable columns, no rewrite of existing rows. Pre-existing runs
keep NULL snapshot/hash and use the legacy step-set drift comparison.

Downgrade warning: dropping these columns is DESTRUCTIVE to the new
data — snapshots of completed runs are not re-derivable (the whole
point is that the registry no longer holds that structure). Export or
back up before downgrading any deployment that cares about run history.
"""
from alembic import op

revision = "0015"
down_revision = "0014"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD COLUMN IF NOT EXISTS definition_snapshot JSONB")
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD COLUMN IF NOT EXISTS definition_hash TEXT")
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " ADD COLUMN IF NOT EXISTS failure_reason TEXT")


def downgrade() -> None:
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " DROP COLUMN IF EXISTS failure_reason")
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " DROP COLUMN IF EXISTS definition_hash")
    op.execute(
        "ALTER TABLE keelflow_workflow_runs"
        " DROP COLUMN IF EXISTS definition_snapshot")
