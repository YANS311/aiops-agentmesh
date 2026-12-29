"""Add durable copilot_message_operations table for idempotent submissions.

Revision ID: 0011_copilot_message_idempotency
Revises: 0010_copilot_conversations
Create Date: 2026-12-23
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0011_copilot_message_idempotency"
down_revision: Union[str, None] = "0010_copilot_conversations"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "copilot_message_operations",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=False), primary_key=True),
        sa.Column(
            "conversation_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("copilot_conversations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("owner_actor_id", sa.String(length=128), nullable=False),
        sa.Column("operation_id", sa.String(length=128), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            nullable=False,
            server_default=sa.text("'IN_PROGRESS'"),
        ),
        sa.Column(
            "user_message_id",
            sa.BigInteger(),
            sa.ForeignKey("copilot_messages.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "assistant_message_id",
            sa.BigInteger(),
            sa.ForeignKey("copilot_messages.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "incident_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("incidents.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_detail", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint(
            "conversation_id",
            "owner_actor_id",
            "operation_id",
            name="uq_copilot_msg_ops_conv_actor_op",
        ),
    )
    op.create_index(
        "ix_copilot_message_operations_conversation_id",
        "copilot_message_operations",
        ["conversation_id"],
    )
    op.create_index(
        "ix_copilot_message_operations_incident_id",
        "copilot_message_operations",
        ["incident_id"],
    )
    op.create_index(
        "ix_copilot_msg_ops_status_updated",
        "copilot_message_operations",
        ["status", "updated_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_copilot_msg_ops_status_updated", table_name="copilot_message_operations")
    op.drop_index(
        "ix_copilot_message_operations_incident_id", table_name="copilot_message_operations"
    )
    op.drop_index(
        "ix_copilot_message_operations_conversation_id", table_name="copilot_message_operations"
    )
    op.drop_table("copilot_message_operations")
