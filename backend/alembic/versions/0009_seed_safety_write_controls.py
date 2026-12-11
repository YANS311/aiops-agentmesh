"""Seed authoritative default emergency_write_stop row without overwriting existing operator decisions.

Revision ID: 0009_seed_safety_write_controls
Revises: 0008_safety_write_controls
Create Date: 2026-12-11 13:06:00+08:00
"""

from __future__ import annotations

from alembic import op

revision = "0009_seed_safety_write_controls"
down_revision = "0008_safety_write_controls"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        INSERT INTO safety_write_controls (control_key, enabled, reason, updated_by)
        VALUES ('emergency_write_stop', FALSE, 'initialized by migration 0009', 'system')
        ON CONFLICT (control_key) DO NOTHING
        """
    )


def downgrade() -> None:
    # Intentionally preserve operator-managed emergency_write_stop state on downgrade
    pass
