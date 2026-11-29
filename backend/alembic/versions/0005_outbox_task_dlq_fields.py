"""Add dead_letter_reason and dead_lettered_at to outbox_events and agent_tasks.

Revision ID: 0005_outbox_task_dlq_fields
Revises: 0004_approval_hash_and_ttl
Create Date: 2026-11-29 21:08:00+08:00
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "0005_outbox_task_dlq_fields"
down_revision = "0004_approval_hash_and_ttl"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("outbox_events", sa.Column("dead_letter_reason", sa.Text(), nullable=True))
    op.add_column(
        "outbox_events",
        sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_outbox_events_dlq",
        "outbox_events",
        ["dead_lettered_at"],
        unique=False,
        postgresql_where=sa.text("status = 'DEAD_LETTER'"),
    )

    op.add_column("agent_tasks", sa.Column("dead_letter_reason", sa.Text(), nullable=True))
    op.add_column(
        "agent_tasks",
        sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("agent_tasks", "dead_lettered_at")
    op.drop_column("agent_tasks", "dead_letter_reason")
    op.drop_index("ix_outbox_events_dlq", table_name="outbox_events")
    op.drop_column("outbox_events", "dead_lettered_at")
    op.drop_column("outbox_events", "dead_letter_reason")
