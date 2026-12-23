"""Add team_id scope columns to incidents and copilot_conversations.

Revision ID: 0012_incident_team_scope
Revises: 0011_copilot_message_idempotency
Create Date: 2026-12-23
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0012_incident_team_scope"
down_revision: Union[str, None] = "0011_copilot_message_idempotency"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "incidents",
        sa.Column(
            "team_id",
            sa.String(length=64),
            nullable=False,
            server_default=sa.text("'default-sre-team'"),
        ),
    )
    op.create_index("ix_incidents_team_id", "incidents", ["team_id"])

    op.add_column(
        "copilot_conversations",
        sa.Column(
            "team_id",
            sa.String(length=64),
            nullable=False,
            server_default=sa.text("'default-sre-team'"),
        ),
    )
    op.create_index(
        "ix_copilot_conversations_team_id", "copilot_conversations", ["team_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_copilot_conversations_team_id", table_name="copilot_conversations")
    op.drop_column("copilot_conversations", "team_id")
    op.drop_index("ix_incidents_team_id", table_name="incidents")
    op.drop_column("incidents", "team_id")
