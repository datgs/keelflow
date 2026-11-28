"""Publish-time fan-out (decision 0002): outbox rows become pure facts.

Revision ID: 0012
Revises: 0011
Create Date: 2026-11-29
"""
from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The callback dispatcher is retired: per-subscriber delivery
    # tracking no longer exists — reactions are jobs.
    op.execute("DROP TABLE IF EXISTS keelflow_outbox_deliveries")
    # Rows are born 'published' now; nothing will ever sit in 'pending'.
    op.execute("DROP INDEX IF EXISTS ix_outbox_pending")
    # Any rows the old dispatcher never delivered are historical facts
    # too — mark them published so purge treats them uniformly. Their
    # reactions are long past; re-delivering them now would be wrong.
    op.execute(
        "UPDATE keelflow_outbox SET status='published',"
        " published_at=COALESCE(published_at, now())"
        " WHERE status <> 'published'"
    )


def downgrade() -> None:
    op.execute(
        "CREATE TABLE IF NOT EXISTS keelflow_outbox_deliveries ("
        " outbox_id BIGINT NOT NULL REFERENCES keelflow_outbox(id)"
        "   ON DELETE CASCADE,"
        " subscriber TEXT NOT NULL,"
        " delivered_at TIMESTAMPTZ NOT NULL DEFAULT now(),"
        " PRIMARY KEY (outbox_id, subscriber))"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_outbox_pending"
        " ON keelflow_outbox (id) WHERE status = 'pending'"
    )
