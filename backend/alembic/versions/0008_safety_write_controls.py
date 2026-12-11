"""Add authoritative safety_write_controls table for multi-replica Fail-Closed emergency write stop.

Revision ID: 0008_safety_write_controls
Revises: 0007_pagination_indexes
Create Date: 2026-12-07 20:20:00+08:00
"""

from __future__ import annotations

from alembic import op

revision = "0008_safety_write_controls"
down_revision = "0007_pagination_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS safety_write_controls (
            control_key TEXT PRIMARY KEY,
            enabled BOOLEAN NOT NULL DEFAULT FALSE,
            reason TEXT NOT NULL DEFAULT '',
            updated_by TEXT NOT NULL DEFAULT 'system',
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        """
        INSERT INTO safety_write_controls (control_key, enabled, reason, updated_by)
        VALUES ('emergency_write_stop', FALSE, 'initialized by migration 0008', 'system')
        ON CONFLICT (control_key) DO NOTHING
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS safety_write_controls")
