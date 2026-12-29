"""Add lease and fencing token columns to copilot_message_operations.

Revision ID: 0013_copilot_op_lease_fencing
Revises: 0012_incident_team_scope
Create Date: 2026-12-24
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0013_copilot_op_lease_fencing"
down_revision: Union[str, None] = "0012_incident_team_scope"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "copilot_message_operations",
        sa.Column(
            "fencing_token",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.add_column(
        "copilot_message_operations",
        sa.Column("lease_owner", sa.String(length=128), nullable=True),
    )
    op.add_column(
        "copilot_message_operations",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_copilot_msg_ops_in_progress_lease",
        "copilot_message_operations",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'IN_PROGRESS'"),
    )


def downgrade() -> None:
    op.drop_index(
        "ix_copilot_msg_ops_in_progress_lease",
        table_name="copilot_message_operations",
    )
    op.drop_column("copilot_message_operations", "lease_expires_at")
    op.drop_column("copilot_message_operations", "lease_owner")
    op.drop_column("copilot_message_operations", "fencing_token")
