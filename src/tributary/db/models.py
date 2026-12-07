"""Table definitions. Alembic migrations create exactly these; `tributary db check` fails if the
database and this file disagree.

C1 tables: `transactions`, `labels`. `dead_letters` and `replay_audit` arrive with the DLQ in C2.
"""

from __future__ import annotations

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Double,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData()

transactions = Table(
    "transactions",
    metadata,
    # transaction_id is the idempotency key: ON CONFLICT DO NOTHING on this PK (ADR-0001).
    Column("transaction_id", Uuid(as_uuid=False), primary_key=True),
    Column("step", Integer, nullable=False),
    Column("type", String(16), nullable=False),
    Column("amount", Double, nullable=False),
    Column("name_orig", String(64), nullable=False),
    Column("oldbalance_org", Double, nullable=False),
    Column("name_dest", String(64), nullable=False),
    Column("oldbalance_dest", Double, nullable=False),
    Column("features", JSONB, nullable=False),
    Column("features_version", String(32), nullable=False),
    Column("fraud_probability", Double, nullable=False),
    Column("decision", String(16), nullable=False),
    Column("threshold", Double, nullable=False),
    Column("scored_by", String(16), nullable=False),
    Column("model_backend", String(16), nullable=False),
    Column("model_version", String(64), nullable=False),
    Column("event_time", DateTime(timezone=True), nullable=False),
    Column("produced_at", DateTime(timezone=True), nullable=False),
    Column("enriched_at", DateTime(timezone=True), nullable=False),
    Column("scored_at", DateTime(timezone=True), nullable=False),
    Column("stored_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Index("ix_transactions_event_time", "event_time"),
    Index("ix_transactions_name_orig_event_time", "name_orig", "event_time"),
)

labels = Table(
    "labels",
    metadata,
    # No foreign key to transactions: a label may arrive before its transaction is stored.
    Column("transaction_id", Uuid(as_uuid=False), primary_key=True),
    Column("is_fraud", Boolean, nullable=False),
    Column("labelled_at", DateTime(timezone=True), nullable=False),
    Column("stored_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
