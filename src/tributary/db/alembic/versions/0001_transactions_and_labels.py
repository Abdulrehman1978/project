"""transactions and labels tables (Phase C1)

Revision ID: 0001
Revises:
Create Date: 2026-12-07
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "transactions",
        sa.Column("transaction_id", sa.Uuid(as_uuid=False), primary_key=True),
        sa.Column("step", sa.Integer(), nullable=False),
        sa.Column("type", sa.String(16), nullable=False),
        sa.Column("amount", sa.Double(), nullable=False),
        sa.Column("name_orig", sa.String(64), nullable=False),
        sa.Column("oldbalance_org", sa.Double(), nullable=False),
        sa.Column("name_dest", sa.String(64), nullable=False),
        sa.Column("oldbalance_dest", sa.Double(), nullable=False),
        sa.Column("features", postgresql.JSONB(), nullable=False),
        sa.Column("features_version", sa.String(32), nullable=False),
        sa.Column("fraud_probability", sa.Double(), nullable=False),
        sa.Column("decision", sa.String(16), nullable=False),
        sa.Column("threshold", sa.Double(), nullable=False),
        sa.Column("scored_by", sa.String(16), nullable=False),
        sa.Column("model_backend", sa.String(16), nullable=False),
        sa.Column("model_version", sa.String(64), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("produced_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("enriched_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("scored_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "stored_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )
    op.create_index("ix_transactions_event_time", "transactions", ["event_time"])
    op.create_index(
        "ix_transactions_name_orig_event_time", "transactions", ["name_orig", "event_time"]
    )
    op.create_table(
        "labels",
        sa.Column("transaction_id", sa.Uuid(as_uuid=False), primary_key=True),
        sa.Column("is_fraud", sa.Boolean(), nullable=False),
        sa.Column("labelled_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "stored_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )


def downgrade() -> None:
    op.drop_table("labels")
    op.drop_index("ix_transactions_name_orig_event_time", table_name="transactions")
    op.drop_index("ix_transactions_event_time", table_name="transactions")
    op.drop_table("transactions")
