"""Add conversation creation idempotency key and authoritative version column.

Revision ID: 0014_copilot_conv_idem_ver
Revises: 0013_copilot_op_lease_fencing
Create Date: 2026-12-24
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0014_copilot_conv_idem_ver"
down_revision: Union[str, None] = "0013_copilot_op_lease_fencing"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "copilot_conversations",
        sa.Column("creation_idempotency_key", sa.String(length=128), nullable=True),
    )
    op.add_column(
        "copilot_conversations",
        sa.Column("creation_request_hash", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "copilot_conversations",
        sa.Column(
            "version",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.create_index(
        "uq_copilot_conversations_owner_team_create_key",
        "copilot_conversations",
        ["owner_actor_id", "team_id", "creation_idempotency_key"],
        unique=True,
        postgresql_where=sa.text("creation_idempotency_key IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "uq_copilot_conversations_owner_team_create_key",
        table_name="copilot_conversations",
    )
    op.drop_column("copilot_conversations", "version")
    op.drop_column("copilot_conversations", "creation_request_hash")
    op.drop_column("copilot_conversations", "creation_idempotency_key")
