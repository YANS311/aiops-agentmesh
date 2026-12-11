"""PostgreSQL session advisory lock for serializing Alembic schema migrations (SRE-01)."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.engine import Connection

# Deterministic 64-bit PostgreSQL advisory lock key for AIOps-AgentMesh schema migrations
ALEMBIC_MIGRATION_ADVISORY_LOCK_ID: int = 7281940511


def acquire_migration_advisory_lock_sync(connection: Connection) -> None:
    """Acquire PostgreSQL session-level advisory lock before executing Alembic migrations."""
    if connection.dialect.name != "postgresql":
        return
    connection.execute(
        text("SELECT pg_advisory_lock(:lock_id)"),
        {"lock_id": ALEMBIC_MIGRATION_ADVISORY_LOCK_ID},
    )


def release_migration_advisory_lock_sync(connection: Connection) -> None:
    """Release PostgreSQL session-level advisory lock after Alembic migrations commit or abort."""
    if connection.dialect.name != "postgresql":
        return
    connection.execute(
        text("SELECT pg_advisory_unlock(:lock_id)"),
        {"lock_id": ALEMBIC_MIGRATION_ADVISORY_LOCK_ID},
    )
