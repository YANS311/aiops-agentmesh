import asyncio
from contextlib import suppress
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import logging
import time
from typing import TYPE_CHECKING, Any
from uuid import UUID

from redis.exceptions import RedisError
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import flag_modified

from app.a2a.client import A2AClient
from app.agents.consensus import run_parallel_diagnosis_and_attribution
from app.agents.llm import LLMProvider, MalformedLLMOutputError
from app.agents.reliability import OutboxRelay
from app.agents.semantics import ExecutionOutcome
from app.agents.tools import (
    ApprovalRequiredError,
    PolicyGuard,
    PolicyViolationError,
    ToolRegistry,
    run_remediation_post_check,
)
from app.agents.write_gate import assert_writes_allowed
from app.db.models import (
    A2APeer,
    AgentTask,
    Incident,
    RemediationApproval,
    TraceEvent,
)
from app.db.repositories import (
    DEFAULT_LEASE_SECONDS,
    append_trace_event,
    claim_next_queued_task,
    get_approval_for_update,
    get_incident_full,
    renew_task_lease,
    serialize_trace_event,
)
from app.observability.clients import extract_trace_id_from_traceparent
from app.observability.logging import bind_log_context
from app.observability.metrics import (
    FAIL_CLOSED_BLOCKS_TOTAL,
    REMEDIATION_OUTCOMES_TOTAL,
    TASK_DURATION_SECONDS,
)
from app.observability.telemetry import (
    build_span_links_from_carrier,
    extract_trace_context,
    get_tracer,
    inject_trace_context,
    sanitize_span_attributes,
)
from app.redis_bus.events import RedisEventBus
from app.skills.loader import SkillRegistry

if TYPE_CHECKING:
    from app.agents.trajectory_consumer import TrajectoryStreamConsumer

logger = logging.getLogger(__name__)

TERMINAL_INCIDENT_STATUSES = {"RESOLVED", "REJECTED", "FAILED", "NEEDS_HUMAN_REVIEW"}


class IncidentNotFoundError(LookupError):
    pass


class ConflictStateError(RuntimeError):
    pass


class FailClosedBlockedError(PermissionError):
    def __init__(self, message: str, trace_event: TraceEvent) -> None:
        super().__init__(message)
        self.trace_event = trace_event


class ApprovalExpiredError(ConflictStateError):
    """Raised when an approval has exceeded its TTL and transitioned to EXPIRED."""


class PlanHashMismatchError(PermissionError):
    """Raised Fail-Closed when execution_plan_hash does not match the canonical plan."""


def compute_execution_plan_hash(tool_name: str, action_plan: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"tool_name": tool_name, "action_plan": action_plan},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


__all__ = [
    "AIOpsOrchestrator",
    "AgentWorker",
    "ApprovalExpiredError",
    "ConflictStateError",
    "FailClosedBlockedError",
    "IncidentNotFoundError",
    "PlanHashMismatchError",
    "TERMINAL_INCIDENT_STATUSES",
    "compute_execution_plan_hash",
    "serialize_trace_event",
]


class AIOpsOrchestrator:
    """Coordinates multi-agent troubleshooting, Fail-Closed approval gate, and Trajectory archival."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        redis_bus: RedisEventBus,
        skill_registry: SkillRegistry,
        tool_registry: ToolRegistry,
        llm_provider: LLMProvider,
        step_delay_ms: int = 0,
        trajectory_consumer: "TrajectoryStreamConsumer | None" = None,
        outbox_relay: OutboxRelay | None = None,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
        approval_ttl_seconds: int = 900,
        a2a_client: A2AClient | None = None,
        a2a_peer_urls: list[str] | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.redis_bus = redis_bus
        self.skill_registry = skill_registry
        self.tool_registry = tool_registry
        self.policy_guard = PolicyGuard(tool_registry)
        self.llm = llm_provider
        self.step_delay_ms = step_delay_ms
        self.trajectory_consumer = trajectory_consumer
        self.outbox_relay = outbox_relay or OutboxRelay(
            session_factory=session_factory, redis_bus=redis_bus
        )
        self.lease_seconds = lease_seconds
        self.approval_ttl_seconds = approval_ttl_seconds
        self.a2a_client = a2a_client or A2AClient()
        self.a2a_peer_urls = list(a2a_peer_urls or [])
        self._worker_wakeups: set[asyncio.Event] = set()

    def register_worker_wakeup(self, ev: asyncio.Event) -> None:
        self._worker_wakeups.add(ev)

    def unregister_worker_wakeup(self, ev: asyncio.Event) -> None:
        self._worker_wakeups.discard(ev)

    def notify_worker(self) -> None:
        for ev in tuple(self._worker_wakeups):
            ev.set()

    async def _publish_pending(
        self, incident_id: UUID, events: list[TraceEvent], blackboard: dict[str, Any] | None = None
    ) -> None:
        """Trace events were already written to outbox_events inside the business transaction.

        No bare XADD here: we only refresh the (non-authoritative) blackboard cache and wake
        the OutboxRelay, so a Redis outage can never lose an event or break the business path.
        """
        if blackboard is not None:
            try:
                await self.redis_bus.set_blackboard_cache(incident_id, blackboard)
            except RedisError:
                logger.warning("Blackboard cache refresh skipped (Redis unavailable)", exc_info=True)
        if events:
            self.outbox_relay.notify()

    async def inject_incident(
        self,
        *,
        fault_type: str,
        title: str | None = None,
        severity: str | None = None,
        service_name: str | None = None,
        alert_payload: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> Incident:
        skill = self.skill_registry.match_for_fault(fault_type)
        resolved_severity = severity or (skill.default_severity if skill else "P1")
        resolved_service = service_name or (skill.default_service if skill else "unknown-service")
        resolved_title = title or (
            f"[{resolved_severity}] {skill.title} on {resolved_service}"
            if skill
            else f"[{resolved_severity}] {fault_type} on {resolved_service}"
        )
        payload = dict(alert_payload or {})
        payload.setdefault("fault_type", fault_type)
        payload.setdefault("service_name", resolved_service)

        pending_events: list[TraceEvent] = []
        async with self.session_factory() as session:
            async with session.begin():
                if idempotency_key:
                    existing = (
                        await session.execute(
                            select(Incident).where(Incident.idempotency_key == idempotency_key)
                        )
                    ).scalar_one_or_none()
                    if existing is not None:
                        return existing

                trace_ctx = inject_trace_context({})
                incident = Incident(
                    idempotency_key=idempotency_key,
                    title=resolved_title,
                    severity=resolved_severity,
                    service_name=resolved_service,
                    fault_type=fault_type,
                    status="OPEN",
                    alert_payload=payload,
                    blackboard={"stage": "OPEN", "evidence": {}, "_trace_context": trace_ctx},
                )
                session.add(incident)
                await session.flush()

                pending_events.append(
                    await append_trace_event(
                        session,
                        incident_id=incident.id,
                        agent_role="SYSTEM",
                        event_type="ALERT_INJECTED",
                        risk_tier="NONE",
                        summary=f"Fault alert injected: {resolved_title}",
                        payload={"fault_type": fault_type, "service_name": resolved_service},
                    )
                )

                coord_task = AgentTask(
                    incident_id=incident.id,
                    agent_role="COORDINATOR",
                    step_order=10,
                    action_type="ORCHESTRATE",
                    status="QUEUED",
                    input_payload=inject_trace_context({"fault_type": fault_type}),
                )
                session.add(coord_task)
                await session.flush()
                incident_id = incident.id
                blackboard_copy = dict(incident.blackboard)

        await self._publish_pending(incident_id, pending_events, blackboard_copy)
        self.notify_worker()
        return incident

    async def confirm_nl_incident(
        self,
        *,
        query: str,
        fault_type: str,
        service_name: str,
        matched_runbook: str,
        target_a2a_peer: str | None,
        suggested_skill: str | None,
        severity: str,
        parsed_summary: str,
    ) -> Incident:
        """Confirm a parsed natural-language troubleshooting draft and launch the pipeline."""
        resolved_title = f"[{severity}] {parsed_summary[:180]}"
        payload: dict[str, Any] = {
            "source": "natural_language",
            "nl_query": query,
            "fault_type": fault_type,
            "service_name": service_name,
            "matched_runbook": matched_runbook,
            "target_a2a_peer": target_a2a_peer,
            "suggested_skill": suggested_skill,
        }
        pending_events: list[TraceEvent] = []
        async with self.session_factory() as session:
            async with session.begin():
                trace_ctx = inject_trace_context({})
                incident = Incident(
                    title=resolved_title,
                    severity=severity,
                    service_name=service_name,
                    fault_type=fault_type,
                    status="OPEN",
                    alert_payload=payload,
                    blackboard={
                        "stage": "OPEN",
                        "evidence": {},
                        "_trace_context": trace_ctx,
                        "nl_intent": {
                            "query": query,
                            "matched_runbook": matched_runbook,
                            "target_a2a_peer": target_a2a_peer,
                            "suggested_skill": suggested_skill,
                            "parsed_summary": parsed_summary,
                        },
                    },
                )
                session.add(incident)
                await session.flush()

                pending_events.append(
                    await append_trace_event(
                        session,
                        incident_id=incident.id,
                        agent_role="SYSTEM",
                        event_type="ALERT_INJECTED",
                        risk_tier="NONE",
                        summary=f"NL fault incident created: {resolved_title}",
                        payload={"fault_type": fault_type, "service_name": service_name},
                    )
                )
                pending_events.append(
                    await append_trace_event(
                        session,
                        incident_id=incident.id,
                        agent_role="SYSTEM",
                        event_type="NL_INCIDENT_CONFIRMED",
                        risk_tier="NONE",
                        summary=f"User confirmed NL intent -> Runbook `{matched_runbook}` (peer={target_a2a_peer or 'auto'})",
                        payload=payload,
                    )
                )
                session.add(
                    AgentTask(
                        incident_id=incident.id,
                        agent_role="COORDINATOR",
                        step_order=10,
                        action_type="ORCHESTRATE",
                        status="QUEUED",
                        input_payload=inject_trace_context(
                            {"fault_type": fault_type, "source": "natural_language"}
                        ),
                    )
                )
                await session.flush()
                incident_id = incident.id
                blackboard_copy = dict(incident.blackboard)

        await self._publish_pending(incident_id, pending_events, blackboard_copy)
        self.notify_worker()
        return incident

    async def ingest_alertmanager_alert(
        self,
        *,
        fingerprint: str,
        fault_type: str,
        title: str | None = None,
        severity: str | None = None,
        service_name: str | None = None,
        alert_payload: dict[str, Any] | None = None,
    ) -> tuple[Incident, str]:
        """Ingest one Alertmanager alert with concurrency-safe active-fingerprint deduplication.

        Uses PG transaction-scoped advisory lock (`pg_advisory_xact_lock(hashtext(fingerprint))`)
        backed by partial unique index `uq_incidents_active_fingerprint` so concurrent duplicate
        webhooks atomically increment `dedup_count` without creating duplicate incidents.
        """
        skill = self.skill_registry.match_for_fault(fault_type)
        resolved_severity = severity or (skill.default_severity if skill else "P1")
        resolved_service = service_name or (skill.default_service if skill else "unknown-service")
        resolved_title = title or (
            f"[{resolved_severity}] {skill.title} on {resolved_service}"
            if skill
            else f"[{resolved_severity}] {fault_type} on {resolved_service}"
        )
        payload = dict(alert_payload or {})
        payload.setdefault("fault_type", fault_type)
        payload.setdefault("service_name", resolved_service)
        payload["fingerprint"] = fingerprint

        pending_events: list[TraceEvent] = []
        action = "created"
        now = datetime.now(timezone.utc)

        async with self.session_factory() as session:
            async with session.begin():
                # Serialize concurrent webhooks sharing the exact same fingerprint.
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:fp))"),
                    {"fp": fingerprint},
                )
                existing = (
                    await session.execute(
                        select(Incident)
                        .where(
                            Incident.alert_fingerprint == fingerprint,
                            Incident.status.notin_(("RESOLVED", "FAILED", "REJECTED")),
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()

                if existing is not None:
                    existing.dedup_count += 1
                    existing.last_triggered_at = now
                    existing.version += 1
                    pending_events.append(
                        await append_trace_event(
                            session,
                            incident_id=existing.id,
                            agent_role="SYSTEM",
                            event_type="ALERT_DEDUPLICATED",
                            risk_tier="NONE",
                            summary=(
                                f"Alert storm suppressed for fingerprint `{fingerprint}` "
                                f"(dedup_count={existing.dedup_count})."
                            ),
                            payload={
                                "fingerprint": fingerprint,
                                "dedup_count": existing.dedup_count,
                                "last_triggered_at": now.isoformat(),
                            },
                        )
                    )
                    incident = existing
                    incident_id = existing.id
                    blackboard_copy = dict(existing.blackboard or {})
                    action = "deduplicated"
                else:
                    trace_ctx = inject_trace_context({})
                    incident = Incident(
                        alert_fingerprint=fingerprint,
                        dedup_count=1,
                        last_triggered_at=now,
                        title=resolved_title,
                        severity=resolved_severity,
                        service_name=resolved_service,
                        fault_type=fault_type,
                        status="OPEN",
                        alert_payload=payload,
                        blackboard={"stage": "OPEN", "evidence": {}, "_trace_context": trace_ctx},
                    )
                    session.add(incident)
                    await session.flush()

                    pending_events.append(
                        await append_trace_event(
                            session,
                            incident_id=incident.id,
                            agent_role="SYSTEM",
                            event_type="ALERT_INJECTED",
                            risk_tier="NONE",
                            summary=f"Alertmanager webhook ingested: {resolved_title}",
                            payload={
                                "fault_type": fault_type,
                                "service_name": resolved_service,
                                "fingerprint": fingerprint,
                                "source": "alertmanager",
                            },
                        )
                    )

                    session.add(
                        AgentTask(
                            incident_id=incident.id,
                            agent_role="COORDINATOR",
                            step_order=10,
                            action_type="ORCHESTRATE",
                            status="QUEUED",
                            input_payload=inject_trace_context(
                                {"fault_type": fault_type, "fingerprint": fingerprint}
                            ),
                        )
                    )
                    await session.flush()
                    incident_id = incident.id
                    blackboard_copy = dict(incident.blackboard)

        await self._publish_pending(incident_id, pending_events, blackboard_copy)
        if action == "created":
            self.notify_worker()
        return incident, action

    async def process_one_task(self, worker_id: str = "worker-1") -> bool:
        """Claim one QUEUED task (FOR UPDATE SKIP LOCKED + lease) and execute it."""
        async with self.session_factory() as claim_session:
            async with claim_session.begin():
                task = await claim_next_queued_task(
                    claim_session, worker_id, lease_seconds=self.lease_seconds
                )
                if task is None:
                    return False
                task_id = task.id

        await self.execute_claimed_task(task_id, worker_id)
        return True

    async def _lease_heartbeat(self, task_id: UUID, worker_id: str) -> None:
        interval = max(0.05, self.lease_seconds / 3.0)
        while True:
            await asyncio.sleep(interval)
            try:
                async with self.session_factory() as hb_session:
                    async with hb_session.begin():
                        await renew_task_lease(
                            hb_session,
                            task_id=task_id,
                            worker_id=worker_id,
                            lease_seconds=self.lease_seconds,
                        )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "Lease heartbeat failed for task %s (worker=%s)", task_id, worker_id, exc_info=True
                )

    async def execute_claimed_task(self, task_id: UUID, worker_id: str) -> bool:
        """Execute a claimed task while renewing its lease.

        Returns False when the lease was lost (fencing): a zombie worker whose task was
        reclaimed by the watchdog can never commit duplicate side effects.
        """
        heartbeat = asyncio.create_task(
            self._lease_heartbeat(task_id, worker_id), name=f"lease-heartbeat-{task_id}"
        )
        try:
            return await self._execute_claimed_task(task_id, worker_id)
        finally:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat

    async def _execute_claimed_task(self, task_id: UUID, worker_id: str) -> bool:
        if self.step_delay_ms > 0:
            await asyncio.sleep(self.step_delay_ms / 1000.0)

        pending_events: list[TraceEvent] = []
        blackboard_snapshot: dict[str, Any] | None = None
        enqueued_more = False
        exec_started = time.perf_counter()
        metric_role = "UNKNOWN"
        metric_status = "FAILED"

        async with self.session_factory() as session:
            async with session.begin():
                task = (
                    await session.execute(
                        select(AgentTask).where(AgentTask.id == task_id).with_for_update()
                    )
                ).scalar_one_or_none()
                # Fencing token check: only the current lease owner may commit side effects.
                if task is None or task.status != "RUNNING" or task.lease_owner != worker_id:
                    logger.warning(
                        "Fencing: worker %s no longer owns task %s (status=%s, owner=%s); aborting.",
                        worker_id,
                        task_id,
                        task.status if task is not None else None,
                        task.lease_owner if task is not None else None,
                    )
                    return False
                incident_id = task.incident_id
                agent_role = task.agent_role
                metric_role = agent_role
                incident = (
                    await session.execute(
                        select(Incident).where(Incident.id == incident_id).with_for_update()
                    )
                ).scalar_one()

                parent_carrier = (
                    task.input_payload
                    if isinstance(task.input_payload, dict) and task.input_payload.get("traceparent")
                    else (incident.blackboard or {}).get("_trace_context")
                )
                parent_ctx = extract_trace_context(
                    parent_carrier if isinstance(parent_carrier, dict) else None
                )
                tracer = get_tracer("aiops.worker")
                with tracer.start_as_current_span(
                    "worker.task.execute",
                    context=parent_ctx,
                    attributes={
                        "aiops.stage": True,
                        "aiops.stage_name": f"Agent 执行 ({agent_role})",
                        "incident.id": str(incident_id),
                        "task.id": str(task_id),
                        "agent.role": agent_role,
                        "worker.id": worker_id,
                    },
                ):
                    with bind_log_context(incident_id=str(incident_id), task_id=str(task_id)):
                        try:
                            if agent_role == "COORDINATOR":
                                enqueued_more = await self._handle_coordinator(
                                    session, incident, task, pending_events
                                )
                            elif agent_role in {"LOG_DIAGNOSTICS", "DB_DIAGNOSTICS"}:
                                enqueued_more = await self._handle_diagnostic_agent(
                                    session, incident, task, pending_events
                                )
                            elif agent_role == "REMEDIATION":
                                await self._handle_remediation_agent(
                                    session, incident, task, pending_events
                                )
                            elif agent_role == "EXECUTOR":
                                approval = await get_approval_for_update(session, incident.id)
                                await self._execute_approved_remediation(
                                    session, incident, task, approval, pending_events
                                )
                            else:
                                raise RuntimeError(f"Unsupported agent_role: {agent_role}")

                            metric_status = task.status
                            blackboard_snapshot = dict(incident.blackboard or {})
                            logger.info("Completed agent task role=%s status=%s", agent_role, task.status)
                        except (
                            PolicyViolationError,
                            ApprovalRequiredError,
                            PlanHashMismatchError,
                            MalformedLLMOutputError,
                        ) as exc:
                            now = datetime.now(timezone.utc)
                            task.status = "FAILED"
                            task.max_attempts = task.attempt_count
                            task.error_message = str(exc)
                            task.completed_at = now
                            incident.status = "FAILED"
                            incident.version += 1
                            metric_status = "FAILED"

                            if isinstance(exc, PlanHashMismatchError):
                                ev_type = "PLAN_HASH_MISMATCH"
                            elif isinstance(exc, (PolicyViolationError, ApprovalRequiredError)):
                                ev_type = "POLICY_VIOLATION_BLOCKED"
                            else:
                                ev_type = "INCIDENT_FAILED"
                            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason=ev_type).inc()
                            risk_tier = (
                                "HIGH_RISK_WRITE"
                                if isinstance(
                                    exc,
                                    (PolicyViolationError, ApprovalRequiredError, PlanHashMismatchError),
                                )
                                else "NONE"
                            )
                            pending_events.append(
                                await append_trace_event(
                                    session,
                                    incident_id=incident.id,
                                    agent_role=agent_role,
                                    event_type=ev_type,
                                    risk_tier=risk_tier,
                                    summary=str(exc),
                                    payload={"task_id": str(task.id), "error": str(exc)},
                                )
                            )
                            if ev_type != "INCIDENT_FAILED":
                                pending_events.append(
                                    await append_trace_event(
                                        session,
                                        incident_id=incident.id,
                                        agent_role="SYSTEM",
                                        event_type="INCIDENT_FAILED",
                                        risk_tier=risk_tier,
                                        summary=f"Incident terminated Fail-Closed due to {ev_type}",
                                        payload={"reason": str(exc)},
                                    )
                                )
                            blackboard_snapshot = dict(incident.blackboard or {})
                            logger.warning("Agent task failed closed role=%s reason=%s", agent_role, ev_type)

                if task.status != "RUNNING":
                    task.lease_expires_at = None

        TASK_DURATION_SECONDS.labels(agent_role=metric_role, status=metric_status).observe(
            time.perf_counter() - exec_started
        )
        await self._publish_pending(incident_id, pending_events, blackboard_snapshot)
        if enqueued_more:
            self.notify_worker()
        return True

    async def _handle_coordinator(
        self,
        session: AsyncSession,
        incident: Incident,
        task: AgentTask,
        pending_events: list[TraceEvent],
    ) -> bool:
        incident.status = "TRIAGING"
        skill = self.skill_registry.match_for_fault(incident.fault_type)
        if skill is None:
            raise MalformedLLMOutputError(
                f"No declarative Runbook Skill matched fault_type={incident.fault_type!r}"
            )

        plan = await self.llm.plan_triage(
            fault_type=incident.fault_type,
            service_name=incident.service_name,
            alert_payload=incident.alert_payload or {},
            skill=skill,
        )

        bb = dict(incident.blackboard or {})
        bb["stage"] = "DIAGNOSING"
        bb["matched_skill"] = {
            "skill_id": skill.skill_id,
            "title": skill.title,
            "risk_level": skill.remediation.risk_level,
        }
        bb.setdefault("evidence", {})
        incident.blackboard = bb
        flag_modified(incident, "blackboard")
        incident.status = "DIAGNOSING"
        incident.version += 1

        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role="COORDINATOR",
                event_type="SKILL_MATCHED",
                risk_tier="NONE",
                summary=f"Matched declarative Runbook Skill {skill.skill_id}: {skill.title}",
                payload={"skill_id": skill.skill_id, "fault_type": incident.fault_type},
            )
        )
        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role="COORDINATOR",
                event_type="PLAN_CREATED",
                risk_tier="NONE",
                summary=plan.summary,
                payload={"fanout": [plan.log_tool, plan.db_tool]},
            )
        )

        session.add_all(
            [
                AgentTask(
                    incident_id=incident.id,
                    agent_role="LOG_DIAGNOSTICS",
                    step_order=20,
                    action_type="READ_ONLY_DIAGNOSE",
                    status="QUEUED",
                    input_payload=inject_trace_context(
                        {"skill_id": skill.skill_id, "tool_hint": plan.log_tool}
                    ),
                ),
                AgentTask(
                    incident_id=incident.id,
                    agent_role="DB_DIAGNOSTICS",
                    step_order=20,
                    action_type="READ_ONLY_DIAGNOSE",
                    status="QUEUED",
                    input_payload=inject_trace_context(
                        {"skill_id": skill.skill_id, "tool_hint": plan.db_tool}
                    ),
                ),
            ]
        )

        task.status = "COMPLETED"
        task.output_payload = {"matched_skill": skill.skill_id, "summary": plan.summary}
        task.completed_at = datetime.now(timezone.utc)
        await session.flush()
        return True

    async def _handle_diagnostic_agent(
        self,
        session: AsyncSession,
        incident: Incident,
        task: AgentTask,
        pending_events: list[TraceEvent],
    ) -> bool:
        skill = self.skill_registry.match_for_fault(incident.fault_type)
        if skill is None:
            raise MalformedLLMOutputError(f"Missing skill for {incident.fault_type}")

        plan = await self.llm.plan_diagnostic_step(
            agent_role=task.agent_role,
            alert_payload=incident.alert_payload or {},
            skill=skill,
        )

        merged_a2a_peers = list(self.a2a_peer_urls)
        if plan.tool_name == "delegate_a2a_diagnosis":
            db_peer_urls = (
                await session.execute(
                    select(A2APeer.base_url).where(A2APeer.enabled.is_(True))
                )
            ).scalars().all()
            for u in db_peer_urls:
                norm = u.strip().rstrip("/")
                if norm and norm not in merged_a2a_peers:
                    merged_a2a_peers.append(norm)

        trace_ctx = (incident.blackboard or {}).get("_trace_context")
        incident_trace_id = (
            extract_trace_id_from_traceparent(trace_ctx.get("traceparent"))
            if isinstance(trace_ctx, dict)
            else None
        )
        diag_context = {
            "incident_id": str(incident.id),
            "fault_type": incident.fault_type,
            "service_name": incident.service_name,
            "alert_payload": incident.alert_payload,
            "db_session": session,
            "redis_client": self.redis_bus.redis,
            "a2a_client": self.a2a_client,
            "a2a_peer_urls": merged_a2a_peers,
            "loki_client": self.tool_registry.loki_client,
            "tempo_client": self.tool_registry.tempo_client,
            "trace_id": incident_trace_id,
        }
        with get_tracer("aiops.tools").start_as_current_span(
            "agent.tool.invoke",
            attributes=sanitize_span_attributes(
                {
                    "aiops.stage": True,
                    "aiops.stage_name": f"Agent 工具调用 ({plan.tool_name})",
                    "incident.id": str(incident.id),
                    "task.id": str(task.id),
                    "agent.role": task.agent_role,
                    "tool.name": plan.tool_name,
                }
            ),
        ) as tool_span:
            spec, tool_output = await self.policy_guard.execute_authorized_async(
                agent_role=task.agent_role,
                tool_name=plan.tool_name,
                incident=incident,
                context=diag_context,
                approval=None,
            )
            tool_span.set_attribute("tool.permission", spec.permission.value)
            if isinstance(tool_output, dict):
                if tool_output.get("evidence_source"):
                    tool_span.set_attribute("evidence.source", str(tool_output["evidence_source"]))
                if "probe_available" in tool_output:
                    tool_span.set_attribute("tool.probe_available", bool(tool_output["probe_available"]))
                if tool_output.get("a2a_status"):
                    tool_span.set_attribute("a2a.status", str(tool_output["a2a_status"]))
                if tool_output.get("execution_status"):
                    tool_span.set_attribute("tool.execution_status", str(tool_output["execution_status"]))

        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role=task.agent_role,
                event_type="TOOL_CALL_AUTO_ALLOWED",
                risk_tier=spec.permission.value,
                summary=f"Auto-allowed READ_ONLY tool `{spec.name}` for {task.agent_role}",
                payload={"tool_name": spec.name, "permission": spec.permission.value},
            )
        )

        bb = dict(incident.blackboard or {})
        evidence = dict(bb.get("evidence") or {})
        if spec.name == "delegate_a2a_diagnosis":
            a2a_status = str(tool_output.get("a2a_status", "FAILED"))
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role=task.agent_role,
                    event_type="A2A_TASK_DELEGATED",
                    risk_tier="READ_ONLY",
                    summary=f"Delegated A2A read-only skill `{tool_output.get('target_skill')}` to {tool_output.get('peer_url', 'peer')}",
                    payload={
                        "target_skill": tool_output.get("target_skill"),
                        "peer_url": tool_output.get("peer_url"),
                        "a2a_task_id": tool_output.get("task_id"),
                    },
                )
            )
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role=task.agent_role,
                    event_type="A2A_TASK_COMPLETED" if a2a_status == "COMPLETED" else "A2A_TASK_FAILED",
                    risk_tier="READ_ONLY",
                    summary=(
                        f"A2A skill `{tool_output.get('target_skill')}` finished with state={a2a_status}"
                    ),
                    payload=tool_output,
                )
            )
            bb["a2a_artifacts"] = tool_output.get("artifacts", {})
            evidence["a2a_diagnosis"] = tool_output
        else:
            evidence_key = "log_diagnostics" if task.agent_role == "LOG_DIAGNOSTICS" else "db_diagnostics"
            evidence[evidence_key] = tool_output

        if (
            task.agent_role == "LOG_DIAGNOSTICS"
            and self.tool_registry.execution_mode == "live"
            and self.tool_registry.tempo_client is not None
        ):
            _, tempo_output = await self.policy_guard.execute_authorized_async(
                agent_role=task.agent_role,
                tool_name="query_tempo_bottlenecks",
                incident=incident,
                context=diag_context,
                approval=None,
            )
            evidence["tempo_bottlenecks"] = tempo_output

        bb["evidence"] = evidence
        incident.blackboard = bb
        flag_modified(incident, "blackboard")
        incident.version += 1

        task.status = "COMPLETED"
        task.output_payload = {"tool_name": spec.name, "result": tool_output}
        task.completed_at = datetime.now(timezone.utc)
        await session.flush()

        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role=task.agent_role,
                event_type="TOOL_RESULT",
                risk_tier=spec.permission.value,
                summary=f"{task.agent_role} collected telemetry from {tool_output.get('source', spec.name)}",
                payload=tool_output,
            )
        )

        diag_rows = (
            await session.execute(
                select(AgentTask).where(
                    AgentTask.incident_id == incident.id,
                    AgentTask.agent_role.in_(["LOG_DIAGNOSTICS", "DB_DIAGNOSTICS"]),
                )
            )
        ).scalars().all()
        all_diag_done = len(diag_rows) == 2 and all(r.status == "COMPLETED" for r in diag_rows)
        if not all_diag_done:
            return False

        existing_rem = (
            await session.execute(
                select(AgentTask.id).where(
                    AgentTask.incident_id == incident.id,
                    AgentTask.agent_role == "REMEDIATION",
                )
            )
        ).scalar_one_or_none()
        if existing_rem is not None:
            return False

        session.add(
            AgentTask(
                incident_id=incident.id,
                agent_role="REMEDIATION",
                step_order=30,
                action_type="PROPOSE_REMEDIATION",
                status="QUEUED",
                input_payload=inject_trace_context({"skill_id": skill.skill_id}),
            )
        )
        await session.flush()
        return True

    async def _handle_remediation_agent(
        self,
        session: AsyncSession,
        incident: Incident,
        task: AgentTask,
        pending_events: list[TraceEvent],
    ) -> None:
        skill = self.skill_registry.match_for_fault(incident.fault_type)
        if skill is None:
            raise MalformedLLMOutputError(f"Missing skill for {incident.fault_type}")

        evidence = dict((incident.blackboard or {}).get("evidence") or {})
        with get_tracer("aiops.consensus").start_as_current_span(
            "agent.consensus.arbiter",
            attributes={
                "aiops.stage": True,
                "aiops.stage_name": "多智能体共识仲裁 & Shapley 归因",
                "incident.id": str(incident.id),
                "fault.type": incident.fault_type,
            },
        ):
            consensus_report, shapley_report = await run_parallel_diagnosis_and_attribution(
                llm_provider=self.llm,
                fault_type=incident.fault_type,
                service_name=incident.service_name,
                evidence=evidence,
                alert_payload=incident.alert_payload or {},
                skill=skill,
            )

        bb = dict(incident.blackboard or {})
        bb["consensus_report"] = consensus_report.to_json_dict()
        bb["shapley_attribution"] = shapley_report.to_json_dict()

        if consensus_report.status == "CONFLICT_FAIL_CLOSED":
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="CONSENSUS_CONFLICT_BLOCKED").inc()
            now = datetime.now(timezone.utc)
            bb["stage"] = "NEEDS_HUMAN_REVIEW"
            incident.blackboard = bb
            flag_modified(incident, "blackboard")
            incident.root_cause_summary = consensus_report.reason
            incident.status = "NEEDS_HUMAN_REVIEW"
            incident.version += 1

            task.status = "FAILED"
            task.error_message = consensus_report.reason
            task.output_payload = {
                "consensus_report": bb["consensus_report"],
                "shapley_attribution": bb["shapley_attribution"],
            }
            task.completed_at = now
            await session.flush()

            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="CONSENSUS_ARBITER",
                    event_type="CONSENSUS_CONFLICT_ALERT",
                    risk_tier="HIGH_RISK_WRITE",
                    summary=consensus_report.reason,
                    payload={
                        "consensus_report": bb["consensus_report"],
                        "shapley_attribution": bb["shapley_attribution"],
                    },
                )
            )
            logger.warning(
                "Consensus Arbiter Fail-Closed block: disagreement=%.3f confidence=%.3f",
                consensus_report.disagreement_score,
                consensus_report.consensus_confidence,
            )
            return

        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role="CONSENSUS_ARBITER",
                event_type="CONSENSUS_REACHED",
                risk_tier="READ_ONLY",
                summary=consensus_report.reason,
                payload={
                    "agreed_root_cause": consensus_report.agreed_root_cause,
                    "consensus_confidence": consensus_report.consensus_confidence,
                    "agreement_ratio": consensus_report.agreement_ratio,
                    "shapley_shares": {
                        a.agent_id: a.normalized_share for a in shapley_report.attributions
                    },
                },
            )
        )

        proposal = await self.llm.propose_remediation(
            fault_type=incident.fault_type,
            service_name=incident.service_name,
            blackboard=evidence,
            alert_payload=incident.alert_payload or {},
            skill=skill,
        )

        incident.root_cause_summary = proposal.root_cause_summary
        bb["stage"] = "PENDING_APPROVAL"
        bb["remediation_proposal"] = {
            "tool_name": proposal.tool_name,
            "proposed_command": proposal.proposed_command,
            "blast_radius": proposal.blast_radius,
            "rollback_command": proposal.rollback_command,
            "rationale": proposal.rationale,
        }
        incident.blackboard = bb
        flag_modified(incident, "blackboard")
        incident.status = "PENDING_APPROVAL"
        incident.version += 1

        now = datetime.now(timezone.utc)
        task.status = "COMPLETED"
        task.output_payload = bb["remediation_proposal"]
        task.completed_at = now

        executor_task = AgentTask(
            incident_id=incident.id,
            agent_role="EXECUTOR",
            step_order=40,
            action_type="HIGH_RISK_WRITE",
            status="BLOCKED_APPROVAL",
            input_payload=inject_trace_context(
                {"tool_name": proposal.tool_name, "skill_id": skill.skill_id}
            ),
        )
        session.add(executor_task)
        await session.flush()

        action_plan = {
            "tool_name": proposal.tool_name,
            "target_resource": incident.service_name,
            "blast_radius": proposal.blast_radius,
            "rollback_command": proposal.rollback_command,
            "rationale": proposal.rationale,
        }
        plan_hash = compute_execution_plan_hash(proposal.tool_name, action_plan)
        expires_at = now + timedelta(seconds=self.approval_ttl_seconds)

        approval = RemediationApproval(
            incident_id=incident.id,
            task_id=executor_task.id,
            skill_id=skill.skill_id,
            risk_level=skill.remediation.risk_level,
            proposed_command=proposal.proposed_command,
            action_plan=action_plan,
            execution_plan_hash=plan_hash,
            expires_at=expires_at,
            status="PENDING",
        )
        session.add(approval)
        await session.flush()

        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role="REMEDIATION",
                event_type="REMEDIATION_PROPOSED",
                risk_tier="HIGH_RISK_WRITE",
                summary=f"Proposed high-risk write action `{proposal.tool_name}`",
                payload=bb["remediation_proposal"],
            )
        )
        pending_events.append(
            await append_trace_event(
                session,
                incident_id=incident.id,
                agent_role="POLICY_GATE",
                event_type="APPROVAL_REQUIRED",
                risk_tier="HIGH_RISK_WRITE",
                summary=(
                    f"Execution suspended in PENDING_APPROVAL: human sign-off required "
                    f"for `{proposal.tool_name}` (risk={skill.remediation.risk_level})."
                ),
                payload={"approval_id": str(approval.id), "risk_level": skill.remediation.risk_level},
            )
        )

    async def _execute_approved_remediation(
        self,
        session: AsyncSession,
        incident: Incident,
        task: AgentTask,
        approval: RemediationApproval | None,
        pending_events: list[TraceEvent],
    ) -> None:
        await assert_writes_allowed(session, entrypoint="worker_or_executor")

        plan_tool = str((approval.action_plan or {}).get("tool_name") or "") if approval else ""
        task_tool = str((task.input_payload or {}).get("tool_name") or "")
        tool_name = task_tool or plan_tool

        if approval is not None:
            if approval.status == "EXECUTING_INTENT":
                now_unk = datetime.now(timezone.utc)
                task.status = "FAILED"
                task.max_attempts = task.attempt_count
                task.error_message = (
                    "Irreversible write intent already persisted; refusing automatic re-execution. "
                    "Human verification required."
                )
                task.completed_at = now_unk
                incident.status = "NEEDS_HUMAN_REVIEW"
                bb_unk = dict(incident.blackboard or {})
                bb_unk["stage"] = "NEEDS_HUMAN_REVIEW"
                incident.blackboard = bb_unk
                flag_modified(incident, "blackboard")
                incident.version += 1
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="EXECUTION_OUTCOME_UNKNOWN_HUMAN_REQUIRED").inc()
                pending_events.append(
                    await append_trace_event(
                        session,
                        incident_id=incident.id,
                        agent_role="POLICY_GATE",
                        event_type="EXECUTION_OUTCOME_UNKNOWN_HUMAN_REQUIRED",
                        risk_tier="HIGH_RISK_WRITE",
                        summary="Refused re-execution of EXECUTING_INTENT write; escalated to NEEDS_HUMAN_REVIEW.",
                        payload={"approval_id": str(approval.id), "task_id": str(task.id)},
                    )
                )
                return

            now_check = datetime.now(timezone.utc)
            if approval.expires_at is not None and now_check > approval.expires_at:
                approval.status = "EXPIRED"
                incident.status = "EXPIRED"
                bb_exp = dict(incident.blackboard or {})
                bb_exp["stage"] = "EXPIRED"
                incident.blackboard = bb_exp
                flag_modified(incident, "blackboard")
                incident.version += 1
                task.status = "FAILED"
                task.max_attempts = task.attempt_count
                task.error_message = f"Approval {approval.id} expired before worker execution."
                task.completed_at = now_check
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="APPROVAL_EXPIRED").inc()
                pending_events.append(
                    await append_trace_event(
                        session,
                        incident_id=incident.id,
                        agent_role="POLICY_GATE",
                        event_type="APPROVAL_EXPIRED",
                        risk_tier="HIGH_RISK_WRITE",
                        summary="Fail-Closed: approval TTL expired before worker executed remediation.",
                        payload={
                            "approval_id": str(approval.id),
                            "expires_at": approval.expires_at.isoformat(),
                            "task_id": str(task.id),
                        },
                    )
                )
                return

            if task_tool and plan_tool and task_tool != plan_tool:
                raise PlanHashMismatchError(
                    f"Task tool_name={task_tool!r} does not match approved action_plan tool_name={plan_tool!r}."
                )

            recomputed_hash = compute_execution_plan_hash(plan_tool, approval.action_plan or {})
            if approval.execution_plan_hash and not hmac.compare_digest(
                recomputed_hash, approval.execution_plan_hash
            ):
                raise PlanHashMismatchError(
                    "Fail-Closed: approval execution_plan_hash mismatch detected before worker execution."
                )
        exec_ctx = {
            "service_name": incident.service_name,
            "alert_payload": incident.alert_payload,
            "blackboard": incident.blackboard,
            "db_session": session,
            "redis_client": self.redis_bus.redis,
            "enable_live_remediation": self.tool_registry.enable_live_remediation,
            "live_remediation_allowed_app_name": self.tool_registry.live_remediation_allowed_app_name,
        }
        spec, exec_result = await self.policy_guard.execute_authorized_async(
            agent_role="EXECUTOR",
            tool_name=tool_name,
            incident=incident,
            context=exec_ctx,
            approval=approval,
        )

        now = datetime.now(timezone.utc)
        assert approval is not None

        if exec_result.get("simulated", True):
            exec_result["execution_outcome"] = ExecutionOutcome.SIMULATED.value
            REMEDIATION_OUTCOMES_TOTAL.labels(outcome=ExecutionOutcome.SIMULATED.value).inc()

            approval.status = "EXECUTED"
            approval.executed_at = now
            approval.execution_result = exec_result

            task.status = "COMPLETED"
            task.output_payload = exec_result
            task.completed_at = now

            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="EXECUTOR",
                    event_type="REMEDIATION_SIMULATED",
                    risk_tier=spec.permission.value,
                    summary=f"Simulated remediation `{spec.name}` (no real production mutation).",
                    payload=exec_result,
                )
            )
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="EXECUTOR",
                    event_type="HIGH_RISK_EXECUTED",
                    risk_tier=spec.permission.value,
                    summary=f"Executed approved remediation `{spec.name}` [outcome=SIMULATED]",
                    payload=exec_result,
                )
            )
            bb = dict(incident.blackboard or {})
            bb["stage"] = "AWAITING_TRAJECTORY_ARCHIVE"
            bb["execution_outcome"] = ExecutionOutcome.SIMULATED.value
            bb["execution_result"] = exec_result
            incident.blackboard = bb
            flag_modified(incident, "blackboard")
            incident.version += 1
            return

        # Real execution path: run independent read-only Post-Check (never trust write tool return value).
        with get_tracer("aiops.remediation").start_as_current_span(
            "remediation.post_check",
            attributes={
                "aiops.stage": True,
                "aiops.stage_name": "独立只读后置校验 (Post-Check)",
                "incident.id": str(incident.id),
                "tool.name": spec.name,
            },
        ):
            post_check = await run_remediation_post_check(incident, exec_result, exec_ctx)
        outcome = str(post_check.get("outcome", ExecutionOutcome.UNKNOWN.value))
        exec_result["execution_outcome"] = outcome
        exec_result["post_check"] = post_check
        REMEDIATION_OUTCOMES_TOTAL.labels(outcome=outcome).inc()

        approval.executed_at = now
        approval.execution_result = exec_result
        bb = dict(incident.blackboard or {})
        bb["execution_outcome"] = outcome
        bb["execution_result"] = exec_result
        bb["post_check"] = post_check

        if outcome == ExecutionOutcome.VERIFIED.value:
            approval.status = "EXECUTED"
            task.status = "COMPLETED"
            task.output_payload = exec_result
            task.completed_at = now

            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="POST_CHECK",
                    event_type="POST_CHECK_VERIFIED",
                    risk_tier="READ_ONLY",
                    summary=str(post_check.get("summary", "Independent post-check verified recovery.")),
                    payload=post_check,
                )
            )
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="EXECUTOR",
                    event_type="HIGH_RISK_EXECUTED",
                    risk_tier=spec.permission.value,
                    summary=f"Executed & verified remediation `{spec.name}` [outcome=VERIFIED]",
                    payload=exec_result,
                )
            )
            bb["stage"] = "AWAITING_TRAJECTORY_ARCHIVE"
        elif outcome == ExecutionOutcome.UNKNOWN.value:
            # Never auto-retry high-risk writes when post-check is inconclusive; require human reconciliation.
            approval.status = "EXECUTED"
            task.status = "FAILED"
            task.max_attempts = task.attempt_count
            task.error_message = str(post_check.get("summary", "Post-check inconclusive"))
            task.output_payload = exec_result
            task.completed_at = now

            incident.status = "NEEDS_HUMAN_REVIEW"
            bb["stage"] = "NEEDS_HUMAN_REVIEW"
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="POST_CHECK",
                    event_type="POST_CHECK_UNKNOWN_RECONCILE_REQUIRED",
                    risk_tier="HIGH_RISK_WRITE",
                    summary=str(post_check.get("summary", "Post-check timed out; human reconciliation required.")),
                    payload=post_check,
                )
            )
        else:
            approval.status = "EXECUTED"
            task.status = "FAILED"
            task.max_attempts = task.attempt_count
            task.error_message = str(post_check.get("summary", "Post-check failed"))
            task.output_payload = exec_result
            task.completed_at = now

            incident.status = "FAILED"
            bb["stage"] = "FAILED"
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="POST_CHECK",
                    event_type="POST_CHECK_FAILED",
                    risk_tier="HIGH_RISK_WRITE",
                    summary=str(post_check.get("summary", "Independent post-check failed.")),
                    payload=post_check,
                )
            )
            pending_events.append(
                await append_trace_event(
                    session,
                    incident_id=incident.id,
                    agent_role="SYSTEM",
                    event_type="INCIDENT_FAILED",
                    risk_tier="HIGH_RISK_WRITE",
                    summary=f"Incident marked FAILED after independent Post-Check failed for `{spec.name}`.",
                    payload={"execution_outcome": outcome},
                )
            )

        incident.blackboard = bb
        flag_modified(incident, "blackboard")
        incident.version += 1

    async def approve_remediation(
        self,
        incident_id: UUID,
        *,
        approved_by: str,
        approved_by_role: str = "SRE_APPROVER",
        comment: str | None = None,
    ) -> Incident:
        pending_events: list[TraceEvent] = []
        with bind_log_context(
            incident_id=str(incident_id),
            actor_id=approved_by,
            actor_role=approved_by_role,
        ):
            async with self.session_factory() as session:
                async with session.begin():
                    incident = (
                        await session.execute(
                            select(Incident).where(Incident.id == incident_id).with_for_update()
                        )
                    ).scalar_one_or_none()
                    if incident is None:
                        raise IncidentNotFoundError(f"Incident {incident_id} not found")

                    approval = await get_approval_for_update(session, incident_id)
                    if (
                        incident.status != "PENDING_APPROVAL"
                        or approval is None
                        or approval.status != "PENDING"
                    ):
                        raise ConflictStateError(
                            f"Cannot approve incident in status={incident.status}, "
                            f"approval_status={approval.status if approval else 'NONE'}"
                        )

                    now = datetime.now(timezone.utc)
                    expired_err: ApprovalExpiredError | None = None
                    tampered_err: PlanHashMismatchError | None = None
                    blackboard_copy = dict(incident.blackboard or {})
                    trace_parent_ctx = extract_trace_context(
                        blackboard_copy.get("_trace_context")
                        if isinstance(blackboard_copy.get("_trace_context"), dict)
                        else None
                    )

                    approval_links = build_span_links_from_carrier(
                        blackboard_copy.get("_trace_context")
                        if isinstance(blackboard_copy.get("_trace_context"), dict)
                        else None
                    )
                    with get_tracer("aiops.api").start_as_current_span(
                        "incident.remediation.approve",
                        context=trace_parent_ctx,
                        links=approval_links,
                        attributes=sanitize_span_attributes(
                            {
                                "aiops.stage": True,
                                "aiops.stage_name": "人工 SRE 审批放行",
                                "incident.id": str(incident.id),
                                "approval.id": str(approval.id),
                                "actor.id": approved_by,
                            }
                        ),
                    ):
                        if approval.expires_at is not None and now > approval.expires_at:
                            approval.status = "EXPIRED"
                            incident.status = "EXPIRED"
                            blackboard_copy["stage"] = "EXPIRED"
                            incident.blackboard = blackboard_copy
                            flag_modified(incident, "blackboard")
                            incident.version += 1
                            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="APPROVAL_EXPIRED").inc()
                            pending_events.append(
                                await append_trace_event(
                                    session,
                                    incident_id=incident.id,
                                    agent_role="POLICY_GATE",
                                    event_type="APPROVAL_EXPIRED",
                                    risk_tier="HIGH_RISK_WRITE",
                                    summary="Approval TTL expired before sign-off; transitioned to EXPIRED.",
                                    payload={
                                        "approval_id": str(approval.id),
                                        "expires_at": approval.expires_at.isoformat(),
                                        "actor_id": approved_by,
                                    },
                                )
                            )
                            expired_err = ApprovalExpiredError(
                                f"Approval {approval.id} expired at {approval.expires_at.isoformat()}."
                            )
                        else:
                            tool_name = str((approval.action_plan or {}).get("tool_name", ""))
                            recomputed_hash = compute_execution_plan_hash(
                                tool_name, approval.action_plan or {}
                            )
                            if approval.execution_plan_hash and not hmac.compare_digest(
                                recomputed_hash, approval.execution_plan_hash
                            ):
                                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="PLAN_HASH_MISMATCH").inc()
                                pending_events.append(
                                    await append_trace_event(
                                        session,
                                        incident_id=incident.id,
                                        agent_role="POLICY_GATE",
                                        event_type="PLAN_HASH_MISMATCH",
                                        risk_tier="HIGH_RISK_WRITE",
                                        summary="Fail-Closed: approval execution_plan_hash mismatch detected.",
                                        payload={
                                            "approval_id": str(approval.id),
                                            "expected_hash": approval.execution_plan_hash,
                                            "actual_hash": recomputed_hash,
                                            "actor_id": approved_by,
                                        },
                                    )
                                )
                                tampered_err = PlanHashMismatchError(
                                    "Approval execution_plan_hash mismatch: action_plan was tampered."
                                )
                            else:
                                approval.status = "APPROVED"
                                approval.approved_by = approved_by
                                approval.approved_by_role = approved_by_role
                                approval.approval_comment = comment
                                approval.decided_at = now

                                incident.status = "EXECUTING_REMEDIATION"
                                blackboard_copy["stage"] = "EXECUTING_REMEDIATION"
                                incident.blackboard = blackboard_copy
                                flag_modified(incident, "blackboard")
                                incident.version += 1

                                exec_task = (
                                    await session.execute(
                                        select(AgentTask)
                                        .where(AgentTask.id == approval.task_id)
                                        .with_for_update()
                                    )
                                ).scalar_one()
                                exec_task.status = "QUEUED"

                                pending_events.append(
                                    await append_trace_event(
                                        session,
                                        incident_id=incident.id,
                                        agent_role="HUMAN_OPERATOR",
                                        event_type="APPROVAL_GRANTED",
                                        risk_tier="HIGH_RISK_WRITE",
                                        summary=f"Operator {approved_by} ({approved_by_role}) approved high-risk remediation execution.",
                                        payload={
                                            "actor_id": approved_by,
                                            "actor_role": approved_by_role,
                                            "approved_by": approved_by,
                                            "comment": comment or "",
                                            "approval_id": str(approval.id),
                                            "execution_plan_hash": approval.execution_plan_hash,
                                        },
                                    )
                                )

        await self._publish_pending(incident_id, pending_events, blackboard_copy)
        if expired_err is not None:
            raise expired_err
        if tampered_err is not None:
            raise tampered_err
        logger.info("Remediation approved by %s (%s)", approved_by, approved_by_role)
        self.notify_worker()
        async with self.session_factory() as read_sess:
            refreshed = await get_incident_full(read_sess, incident_id)
            assert refreshed is not None
            return refreshed

    async def reject_remediation(
        self,
        incident_id: UUID,
        *,
        rejected_by: str,
        rejected_by_role: str = "SRE_APPROVER",
        comment: str | None = None,
    ) -> Incident:
        pending_events: list[TraceEvent] = []
        with bind_log_context(
            incident_id=str(incident_id),
            actor_id=rejected_by,
            actor_role=rejected_by_role,
        ):
            async with self.session_factory() as session:
                async with session.begin():
                    incident = (
                        await session.execute(
                            select(Incident).where(Incident.id == incident_id).with_for_update()
                        )
                    ).scalar_one_or_none()
                    if incident is None:
                        raise IncidentNotFoundError(f"Incident {incident_id} not found")

                    approval = await get_approval_for_update(session, incident_id)
                    if (
                        incident.status != "PENDING_APPROVAL"
                        or approval is None
                        or approval.status != "PENDING"
                    ):
                        raise ConflictStateError(
                            f"Cannot reject incident in status={incident.status}, "
                            f"approval_status={approval.status if approval else 'NONE'}"
                        )

                    now = datetime.now(timezone.utc)
                    approval.status = "REJECTED"
                    approval.approved_by = rejected_by
                    approval.approved_by_role = rejected_by_role
                    approval.approval_comment = comment
                    approval.decided_at = now

                    incident.status = "REJECTED"
                    bb = dict(incident.blackboard or {})
                    bb["stage"] = "REJECTED"
                    incident.blackboard = bb
                    flag_modified(incident, "blackboard")
                    incident.version += 1

                    exec_task = (
                        await session.execute(
                            select(AgentTask)
                            .where(AgentTask.id == approval.task_id)
                            .with_for_update()
                        )
                    ).scalar_one()
                    exec_task.status = "FAILED"
                    exec_task.error_message = f"Rejected by {rejected_by} ({rejected_by_role})"
                    exec_task.completed_at = now

                    pending_events.append(
                        await append_trace_event(
                            session,
                            incident_id=incident.id,
                            agent_role="HUMAN_OPERATOR",
                            event_type="APPROVAL_REJECTED",
                            risk_tier="HIGH_RISK_WRITE",
                            summary=f"Operator {rejected_by} ({rejected_by_role}) rejected remediation; high-risk write aborted.",
                            payload={
                                "actor_id": rejected_by,
                                "actor_role": rejected_by_role,
                                "rejected_by": rejected_by,
                                "comment": comment or "",
                            },
                        )
                    )
                    blackboard_copy = dict(incident.blackboard)
            logger.info("Remediation rejected by %s (%s)", rejected_by, rejected_by_role)

        await self._publish_pending(incident_id, pending_events, blackboard_copy)
        async with self.session_factory() as read_sess:
            refreshed = await get_incident_full(read_sess, incident_id)
            assert refreshed is not None
            return refreshed

    async def execute_remediation_direct(
        self,
        incident_id: UUID,
        *,
        actor_id: str = "system",
        actor_role: str = "SRE_APPROVER",
    ) -> Incident:
        """Explicit execution entrypoint enforcing Fail-Closed human approval gate."""
        pending_events: list[TraceEvent] = []
        blocked_exc: ApprovalRequiredError | PolicyViolationError | None = None
        blocked_trace: TraceEvent | None = None
        expired_direct_err: ApprovalExpiredError | None = None
        tampered_direct_err: PlanHashMismatchError | None = None
        blackboard_copy: dict[str, Any] | None = None

        with bind_log_context(
            incident_id=str(incident_id),
            actor_id=actor_id,
            actor_role=actor_role,
        ):
            async with self.session_factory() as session:
                async with session.begin():
                    incident = (
                        await session.execute(
                            select(Incident).where(Incident.id == incident_id).with_for_update()
                        )
                    ).scalar_one_or_none()
                    if incident is None:
                        raise IncidentNotFoundError(f"Incident {incident_id} not found")

                    approval = await get_approval_for_update(session, incident_id)
                    tool_name = (
                        (approval.action_plan or {}).get("tool_name")
                        if approval is not None
                        else ""
                    )

                    try:
                        await assert_writes_allowed(session, entrypoint="api_direct_execute")
                        self.policy_guard.authorize_tool_call(
                            agent_role="EXECUTOR",
                            tool_name=tool_name,
                            incident=incident,
                            approval=approval,
                        )
                    except (ApprovalRequiredError, PolicyViolationError) as exc:
                        blocked_exc = exc
                        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="APPROVAL_REQUIRED_FAIL_CLOSED").inc()
                        blocked_trace = await append_trace_event(
                            session,
                            incident_id=incident.id,
                            agent_role="POLICY_GATE",
                            event_type="EXECUTION_BLOCKED_FAIL_CLOSED",
                            risk_tier="HIGH_RISK_WRITE",
                            summary=str(exc),
                            payload={
                                "incident_status": incident.status,
                                "approval_status": approval.status if approval else "NONE",
                                "actor_id": actor_id,
                                "actor_role": actor_role,
                                "code": "APPROVAL_REQUIRED_FAIL_CLOSED",
                            },
                        )
                        pending_events.append(blocked_trace)
                        blackboard_copy = dict(incident.blackboard or {})
                        logger.warning("Direct /execute blocked Fail-Closed for actor=%s", actor_id)
                    else:
                        assert approval is not None
                        now = datetime.now(timezone.utc)
                        if approval.expires_at is not None and now > approval.expires_at:
                            approval.status = "EXPIRED"
                            incident.status = "EXPIRED"
                            bb = dict(incident.blackboard or {})
                            bb["stage"] = "EXPIRED"
                            incident.blackboard = bb
                            flag_modified(incident, "blackboard")
                            incident.version += 1
                            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="APPROVAL_EXPIRED").inc()
                            pending_events.append(
                                await append_trace_event(
                                    session,
                                    incident_id=incident.id,
                                    agent_role="POLICY_GATE",
                                    event_type="APPROVAL_EXPIRED",
                                    risk_tier="HIGH_RISK_WRITE",
                                    summary="Approval TTL expired before /execute; transitioned to EXPIRED.",
                                    payload={"approval_id": str(approval.id)},
                                )
                            )
                            blackboard_copy = dict(incident.blackboard or {})
                            expired_direct_err = ApprovalExpiredError(
                                f"Approval {approval.id} expired at {approval.expires_at.isoformat()}."
                            )
                        else:
                            recomputed_hash = compute_execution_plan_hash(
                                tool_name, approval.action_plan or {}
                            )
                            if approval.execution_plan_hash and not hmac.compare_digest(
                                recomputed_hash, approval.execution_plan_hash
                            ):
                                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="PLAN_HASH_MISMATCH").inc()
                                pending_events.append(
                                    await append_trace_event(
                                        session,
                                        incident_id=incident.id,
                                        agent_role="POLICY_GATE",
                                        event_type="PLAN_HASH_MISMATCH",
                                        risk_tier="HIGH_RISK_WRITE",
                                        summary="Fail-Closed: execution_plan_hash mismatch detected on /execute.",
                                        payload={
                                            "approval_id": str(approval.id),
                                            "expected_hash": approval.execution_plan_hash,
                                            "actual_hash": recomputed_hash,
                                        },
                                    )
                                )
                                blackboard_copy = dict(incident.blackboard or {})
                                tampered_direct_err = PlanHashMismatchError(
                                    "Approval execution_plan_hash mismatch: action_plan was tampered."
                                )
                            else:
                                exec_task = (
                                    await session.execute(
                                        select(AgentTask)
                                        .where(AgentTask.id == approval.task_id)
                                        .with_for_update()
                                    )
                                ).scalar_one()
                                if exec_task.status != "COMPLETED":
                                    await self._execute_approved_remediation(
                                        session, incident, exec_task, approval, pending_events
                                    )
                                blackboard_copy = dict(incident.blackboard or {})

        await self._publish_pending(incident_id, pending_events, blackboard_copy)
        if expired_direct_err is not None:
            raise expired_direct_err
        if tampered_direct_err is not None:
            raise tampered_direct_err
        if blocked_exc is not None:
            assert blocked_trace is not None
            raise FailClosedBlockedError(str(blocked_exc), blocked_trace)

        await self.outbox_relay.drain()
        if self.trajectory_consumer is not None:
            await self.trajectory_consumer.drain_until_empty()
            await self.outbox_relay.drain()

        async with self.session_factory() as read_sess:
            refreshed = await get_incident_full(read_sess, incident_id)
            assert refreshed is not None
            return refreshed


class AgentWorker:
    """Async background task runner consuming PG16 FOR UPDATE SKIP LOCKED queue."""

    def __init__(
        self,
        orchestrator: AIOpsOrchestrator,
        worker_id: str = "worker-main",
        trajectory_consumer: "TrajectoryStreamConsumer | None" = None,
    ) -> None:
        self.orchestrator = orchestrator
        self.worker_id = worker_id
        self.trajectory_consumer = trajectory_consumer
        self._stop_event = asyncio.Event()
        self._wakeup_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def run_until_quiescent(self, max_steps: int = 25) -> int:
        """Deterministically drive tasks -> outbox relay -> stream consumer until idle.

        Returns the number of PG16 agent tasks executed.
        """
        processed = 0
        consumer_rounds = 0
        relay = self.orchestrator.outbox_relay
        while processed < max_steps and consumer_rounds < max_steps:
            if await self.orchestrator.process_one_task(self.worker_id):
                processed += 1
                continue
            await relay.drain()
            if self.trajectory_consumer is not None:
                drained = await self.trajectory_consumer.drain_until_empty()
                if drained > 0:
                    consumer_rounds += 1
                    continue
            break
        await relay.drain()
        return processed

    async def _loop(self) -> None:
        self.orchestrator.register_worker_wakeup(self._wakeup_event)
        try:
            while not self._stop_event.is_set():
                self._wakeup_event.clear()
                try:
                    did_work = await self.orchestrator.process_one_task(self.worker_id)
                    if did_work:
                        continue
                    from app.eval.engine import process_one_eval_run

                    did_eval = await process_one_eval_run(
                        self.orchestrator.session_factory,
                        llm_provider=self.orchestrator.llm,
                    )
                    if did_eval is not None:
                        continue
                except Exception:
                    logger.exception("Unhandled error in AgentWorker loop")

                if self._stop_event.is_set():
                    break
                try:
                    await asyncio.wait_for(self._wakeup_event.wait(), timeout=0.2)
                except TimeoutError:
                    pass
        finally:
            self.orchestrator.unregister_worker_wakeup(self._wakeup_event)

    def start(self) -> None:
        if self._task is None:
            self._stop_event.clear()
            self._task = asyncio.create_task(self._loop(), name=f"agent-worker-{self.worker_id}")

    async def stop(self, timeout: float = 10.0) -> bool:
        """Graceful drain: stop claiming new tasks and wait (bounded) for the in-flight task.

        Returns True if the in-flight work finished within the timeout. On timeout the task is
        cancelled; its lease then expires and the LeaseWatchdog reclaims it (no work is lost).
        """
        self._stop_event.set()
        self._wakeup_event.set()
        self.orchestrator.notify_worker()
        drained = True
        if self._task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(self._task), timeout=timeout)
            except TimeoutError:
                drained = False
                self._task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._task
            self._task = None
        return drained
