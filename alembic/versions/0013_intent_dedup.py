"""Durable intent dedup for the framework relay (decision 0003).

Revision ID: 0013
Revises: 0012
Create Date: 2026-11-29
"""
from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Idempotency beyond the job non-terminal window: a relay crash
    # between the engine commit and the outbox ack re-delivers the
    # intent, possibly after its jobs turned terminal — this table is
    # the durable answer. Inserted in the same engine transaction as
    # the fact + fan-out jobs, so a present row proves the intent's
    # reactions exist.
    op.execute(
        "CREATE TABLE IF NOT EXISTS keelflow_intent_dedup ("
        " intent_id TEXT PRIMARY KEY,"
        " type      TEXT NOT NULL,"
        " relayed_at TIMESTAMPTZ NOT NULL DEFAULT now())"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS keelflow_intent_dedup")
