"""Post-restore PostgreSQL 16 authoritative task & outbox reconciliation (SRE-03)."""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import AgentTask, Incident, OutboxEvent, RemediationApproval
from app.db.repositories import append_trace_event
from app.redis_bus.events import RedisEventBus

logger = logging.getLogger(__name__)

_READONLY_REQUEUE_ROLES = {"COORDINATOR", "LOG_DIAGNOSTICS", "DB_DIAGNOSTICS", "REMEDIATION"}


async def reconcile_post_restore_state(
    session_factory: async_sessionmaker[AsyncSession],
    redis_bus: RedisEventBus,
    *,
    actor_id: str,
) -> dict[str, Any]:
    """Reconcile in-flight tasks and outbox events after PostgreSQL backup/failover restore.

    Rules (PostgreSQL is the authoritative source of truth):
      1. Stale RUNNING read-only tasks -> safely reset to QUEUED.
      2. Stale RUNNING EXECUTOR tasks with approval.status == 'EXECUTING_INTENT' ->
         NEVER auto-replay; escalate incident to NEEDS_HUMAN_REVIEW with audit trace.
      3. Count PENDING outbox_events for OutboxRelay backfill once Redis is reachable.
    """
    now = datetime.now(timezone.utc)
    readonly_requeued = 0
    unknown_writes_escalated = 0
    outbox_pending = 0
    incidents_audited = 0

    async with session_factory() as session:
        async with session.begin():
            incidents_audited = int(
                (await session.execute(select(func.count(Incident.id)))).scalar_one()
            )
            running_tasks = (
                await session.execute(
                    select(AgentTask)
                    .where(AgentTask.status == "RUNNING")
                    .with_for_update(skip_locked=True)
                )
            ).scalars().all()

            for task in running_tasks:
                incident = (
                    await session.execute(
                        select(Incident).where(Incident.id == task.incident_id).with_for_update()
                    )
                ).scalar_one()

                if task.agent_role == "EXECUTOR":
                    approval = (
                        await session.execute(
                            select(RemediationApproval)
                            .where(RemediationApproval.incident_id == incident.id)
                            .with_for_update()
                        )
                    ).scalar_one_or_none()
                    if approval is not None and approval.status == "EXECUTING_INTENT":
                        task.status = "FAILED"
                        task.max_attempts = task.attempt_count
                        task.error_message = (
                            "Post-restore reconciliation: irreversible write intent persisted before "
                            "DB restore/failover; automatic replay blocked; human verification required."
                        )
                        task.completed_at = now
                        task.lease_owner = None
                        task.lease_expires_at = None
                        incident.status = "NEEDS_HUMAN_REVIEW"
                        incident.version += 1
                        unknown_writes_escalated += 1
                        await append_trace_event(
                            session,
                            incident_id=incident.id,
                            agent_role="RECONCILIATION",
                            event_type="POST_RESTORE_UNKNOWN_WRITE_HUMAN_REQUIRED",
                            risk_tier="HIGH_RISK_WRITE",
                            summary=(
                                f"Post-restore reconciliation by {actor_id} escalated EXECUTING_INTENT "
                                f"task {task.id} to NEEDS_HUMAN_REVIEW (auto-replay forbidden)."
                            ),
                            payload={
                                "actor_id": actor_id,
                                "task_id": str(task.id),
                                "approval_id": str(approval.id),
                            },
                        )
                        continue

                if task.agent_role in _READONLY_REQUEUE_ROLES:
                    task.status = "QUEUED"
                    task.lease_owner = None
                    task.lease_expires_at = None
                    task.locked_at = None
                    readonly_requeued += 1
                    await append_trace_event(
                        session,
                        incident_id=incident.id,
                        agent_role="RECONCILIATION",
                        event_type="POST_RESTORE_READONLY_TASK_REQUEUED",
                        risk_tier="READ_ONLY",
                        summary=(
                            f"Post-restore reconciliation by {actor_id} safely requeued "
                            f"read-only {task.agent_role} task {task.id}."
                        ),
                        payload={"actor_id": actor_id, "task_id": str(task.id)},
                    )

            outbox_pending = int(
                (
                    await session.execute(
                        select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PENDING")
                    )
                ).scalar_one()
            )

    try:
        redis_ok = bool(await redis_bus.ping())
    except Exception:
        redis_ok = False

    return {
        "status": "reconciled",
        "reconciled_by": actor_id,
        "reconciled_at": now.isoformat(),
        "incidents_audited": incidents_audited,
        "readonly_tasks_requeued": readonly_requeued,
        "unknown_writes_escalated": unknown_writes_escalated,
        "outbox_pending_count": outbox_pending,
        "redis_available": redis_ok,
    }
