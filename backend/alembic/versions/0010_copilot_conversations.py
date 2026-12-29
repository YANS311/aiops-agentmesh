"""Add persistent Interactive AIOps Copilot conversation and message tables.

Revision ID: 0010_copilot_conversations
Revises: 0009_seed_safety_write_controls
Create Date: 2026-12-20 20:55:00+08:00
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0010_copilot_conversations"
down_revision = "0009_seed_safety_write_controls"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "copilot_conversations",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("owner_actor_id", sa.String(length=128), nullable=False),
        sa.Column("owner_role", sa.String(length=32), nullable=False),
        sa.Column(
            "title",
            sa.String(length=255),
            nullable=False,
            server_default=sa.text("'新排障会话'"),
        ),
        sa.Column(
            "status",
            sa.String(length=32),
            nullable=False,
            server_default=sa.text("'ACTIVE'"),
        ),
        sa.Column(
            "active_incident_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("incidents.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "pending_context",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_copilot_conversations_owner_actor_id",
        "copilot_conversations",
        ["owner_actor_id"],
    )
    op.create_index(
        "ix_copilot_conversations_status",
        "copilot_conversations",
        ["status"],
    )
    op.create_index(
        "ix_copilot_conversations_active_incident_id",
        "copilot_conversations",
        ["active_incident_id"],
    )
    op.create_index(
        "ix_copilot_conversations_owner_updated",
        "copilot_conversations",
        ["owner_actor_id", "updated_at", "id"],
    )

    op.create_table(
        "copilot_messages",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=False), primary_key=True, nullable=False),
        sa.Column(
            "conversation_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("copilot_conversations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("role", sa.String(length=16), nullable=False),
        sa.Column(
            "message_type",
            sa.String(length=32),
            nullable=False,
            server_default=sa.text("'text'"),
        ),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column(
            "incident_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("incidents.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "metadata_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_copilot_messages_conversation_id",
        "copilot_messages",
        ["conversation_id"],
    )
    op.create_index(
        "ix_copilot_messages_incident_id",
        "copilot_messages",
        ["incident_id"],
    )
    op.create_index(
        "ix_copilot_messages_conv_id_id",
        "copilot_messages",
        ["conversation_id", "id"],
    )


def downgrade() -> None:
    op.drop_index("ix_copilot_messages_conv_id_id", table_name="copilot_messages")
    op.drop_index("ix_copilot_messages_incident_id", table_name="copilot_messages")
    op.drop_index("ix_copilot_messages_conversation_id", table_name="copilot_messages")
    op.drop_table("copilot_messages")

    op.drop_index("ix_copilot_conversations_owner_updated", table_name="copilot_conversations")
    op.drop_index("ix_copilot_conversations_active_incident_id", table_name="copilot_conversations")
    op.drop_index("ix_copilot_conversations_status", table_name="copilot_conversations")
    op.drop_index("ix_copilot_conversations_owner_actor_id", table_name="copilot_conversations")
    op.drop_table("copilot_conversations")
