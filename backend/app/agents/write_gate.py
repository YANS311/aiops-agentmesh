"""Multi-replica Fail-Closed Emergency Write Stop control backed by PostgreSQL 16."""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.agents.tools import PolicyViolationError
from app.observability.metrics import FAIL_CLOSED_BLOCKS_TOTAL

logger = logging.getLogger(__name__)

_ENSURE_TABLE_SQL = text(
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


async def ensure_write_stop_table(session: AsyncSession) -> None:
    await session.execute(_ENSURE_TABLE_SQL)


async def get_write_stop_state(session_factory: async_sessionmaker[AsyncSession]) -> dict[str, Any]:
    """Read authoritative emergency write-stop flag from PG16. Fail-Closed on DB error."""
    try:
        async with session_factory() as session:
            await ensure_write_stop_table(session)
            await session.commit()
            row = (
                await session.execute(
                    text(
                        "SELECT enabled, reason, updated_by, updated_at "
                        "FROM safety_write_controls WHERE control_key = 'emergency_write_stop'"
                    )
                )
            ).one_or_none()
            if row is None:
                return {
                    "enabled": False,
                    "reason": "",
                    "updated_by": "system",
                    "updated_at": None,
                    "fail_closed_fallback": False,
                }
            return {
                "enabled": bool(row.enabled),
                "reason": str(row.reason or ""),
                "updated_by": str(row.updated_by or "system"),
                "updated_at": row.updated_at.isoformat() if row.updated_at else None,
                "fail_closed_fallback": False,
            }
    except Exception as exc:
        logger.error("Fail-Closed: cannot read safety_write_controls (%s); treating write-stop as ACTIVE", exc)
        return {
            "enabled": True,
            "reason": f"Fail-Closed fallback: control state store unavailable ({type(exc).__name__})",
            "updated_by": "system",
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "fail_closed_fallback": True,
        }


async def set_write_stop_state(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    enabled: bool,
    actor_id: str,
    reason: str = "",
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    async with session_factory() as session:
        async with session.begin():
            await ensure_write_stop_table(session)
            await session.execute(
                text(
                    """
                    INSERT INTO safety_write_controls (control_key, enabled, reason, updated_by, updated_at)
                    VALUES ('emergency_write_stop', :enabled, :reason, :updated_by, :updated_at)
                    ON CONFLICT (control_key) DO UPDATE SET
                        enabled = EXCLUDED.enabled,
                        reason = EXCLUDED.reason,
                        updated_by = EXCLUDED.updated_by,
                        updated_at = EXCLUDED.updated_at
                    """
                ),
                {
                    "enabled": bool(enabled),
                    "reason": (reason or "").strip()[:300],
                    "updated_by": actor_id,
                    "updated_at": now,
                },
            )
    logger.warning(
        "Security audit: emergency_write_stop set enabled=%s actor=%s reason=%s",
        enabled,
        actor_id,
        reason,
    )
    return {
        "enabled": bool(enabled),
        "reason": (reason or "").strip()[:300],
        "updated_by": actor_id,
        "updated_at": now.isoformat(),
        "fail_closed_fallback": False,
    }


async def assert_writes_allowed(session: AsyncSession, *, entrypoint: str) -> None:
    """Fail-Closed check invoked by ALL high-risk write entrypoints (PolicyGuard, API, Worker, Replay)."""
    if session is None:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="EMERGENCY_WRITE_STOP_STORE_UNAVAILABLE").inc()
        raise PolicyViolationError(
            f"Fail-Closed ({entrypoint}): missing DB session to verify emergency write-stop state; write blocked."
        )
    try:
        exists = (
            await session.execute(text("SELECT to_regclass('public.safety_write_controls')"))
        ).scalar_one_or_none()
        if exists is None:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="EMERGENCY_WRITE_STOP_STORE_UNAVAILABLE").inc()
            raise PolicyViolationError(
                f"Fail-Closed ({entrypoint}): authoritative safety_write_controls table is missing; write blocked."
            )
        row = (
            await session.execute(
                text(
                    "SELECT enabled, reason, updated_by "
                    "FROM safety_write_controls WHERE control_key = 'emergency_write_stop'"
                )
            )
        ).one_or_none()
    except PolicyViolationError:
        raise
    except Exception as exc:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="EMERGENCY_WRITE_STOP_STORE_UNAVAILABLE").inc()
        raise PolicyViolationError(
            f"Fail-Closed ({entrypoint}): unable to verify emergency write-stop state ({type(exc).__name__}); write blocked."
        ) from exc

    if row is not None and bool(row.enabled):
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="EMERGENCY_WRITE_STOP_ACTIVE").inc()
        raise PolicyViolationError(
            f"Fail-Closed ({entrypoint}): Emergency Write Stop is ACTIVE "
            f"(set by {row.updated_by}: {row.reason or 'no reason specified'}). "
            "All new high-risk writes are blocked."
        )
