"""Interactive AIOps Copilot MVP service (Phase 9.0 Stage 1).

Strictly reuses existing RunbookSkill, parse_nl_incident(), AIOpsOrchestrator.confirm_nl_incident(),
AgentWorker, TraceEvent, PolicyGuard, and RBAC. Never executes HIGH_RISK_WRITE actions directly,
never fabricates missing target services, and never exposes private chain-of-thought or secrets.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import logging
import re
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import cast, exists, func, literal, select, text, update
from sqlalchemy.dialects.postgresql import JSONB, insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from app.agents.llm import MalformedLLMOutputError
from app.agents.orchestrator import AIOpsOrchestrator
from app.agents.tools import ToolPermission, ToolRegistry
from app.auth.rbac import Actor
from app.config import Settings
from app.db.models import (
    AgentTask,
    CopilotConversation,
    CopilotMessage,
    CopilotMessageOperation,
    Incident,
    TraceEvent,
)
from app.observability.metrics import FAIL_CLOSED_BLOCKS_TOTAL
from app.observability.telemetry import get_tracer, sanitize_span_attributes
from app.skills.loader import SkillRegistry

logger = logging.getLogger(__name__)


class CopilotNotFoundError(LookupError):
    """Raised when a Copilot conversation does not exist."""


class CopilotAccessDeniedError(PermissionError):
    """Raised when an actor attempts to access another actor's conversation."""


class CopilotOwnershipIntegrityError(PermissionError):
    """Raised when an indirect FK dereference violates team or conversation ownership (A-06)."""

    code = "COPILOT_OWNERSHIP_INTEGRITY_VIOLATION"

    def __init__(self) -> None:
        super().__init__("Associated resource failed ownership integrity verification.")


class CopilotOperationConflictError(RuntimeError):
    """Base error for durable Copilot idempotency conflicts (HTTP 409)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


DEFAULT_COPILOT_OP_LEASE_SECONDS = 30.0
DEFAULT_COPILOT_OP_RENEW_INTERVAL_SECONDS = 10.0


class CopilotFencingError(CopilotOperationConflictError):
    """Raised when a stale worker attempts to commit after its lease was taken over."""

    def __init__(
        self,
        message: str = "Operation lease was superseded by a newer fencing token.",
    ) -> None:
        super().__init__("OPERATION_FENCED", message)


class _OpLeaseHeartbeat:
    """Periodic PostgreSQL lease renewal guarded by authoritative (fencing_token, lease_owner)."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        operation_pk: int,
        fencing_token: int,
        lease_owner: str,
        lease_seconds: float,
        renew_interval_seconds: float,
    ) -> None:
        self._session_factory = session_factory
        self._op_pk = operation_pk
        self._token = fencing_token
        self._owner = lease_owner
        self._lease_seconds = lease_seconds
        self._interval = renew_interval_seconds
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self.lease_lost = False

    async def start(self) -> None:
        if self._interval > 0:
            self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._interval)
                return
            except TimeoutError:
                pass
            try:
                async with self._session_factory() as session:
                    async with session.begin():
                        db_now = (await session.execute(text("SELECT now()"))).scalar_one()
                        conv_fresh_for_op = exists(
                            select(literal(1)).where(
                                CopilotConversation.id == CopilotMessageOperation.conversation_id,
                                (
                                    (
                                        CopilotMessageOperation.base_turn_epoch.is_not(None)
                                        & (
                                            CopilotMessageOperation.base_turn_epoch
                                            == func.coalesce(CopilotConversation.turn_epoch, 1)
                                        )
                                    )
                                    | (
                                        CopilotMessageOperation.base_turn_epoch.is_(None)
                                        & (func.coalesce(CopilotConversation.turn_epoch, 1) <= 1)
                                        & CopilotConversation.active_incident_id.is_(None)
                                        & (CopilotConversation.status == "ACTIVE")
                                        & (
                                            CopilotConversation.pending_context.is_(None)
                                            | (
                                                CopilotConversation.pending_context
                                                == cast(literal("{}"), JSONB)
                                            )
                                        )
                                    )
                                ),
                            )
                        )
                        res = await session.execute(
                            update(CopilotMessageOperation)
                            .where(
                                CopilotMessageOperation.id == self._op_pk,
                                CopilotMessageOperation.status == "IN_PROGRESS",
                                CopilotMessageOperation.fencing_token == self._token,
                                CopilotMessageOperation.lease_owner == self._owner,
                                CopilotMessageOperation.lease_expires_at.is_not(None),
                                CopilotMessageOperation.lease_expires_at > db_now,
                                conv_fresh_for_op,
                            )
                            .values(
                                lease_expires_at=db_now + timedelta(seconds=self._lease_seconds),
                                updated_at=db_now,
                            )
                            .execution_options(synchronize_session=False)
                        )
                        if res.rowcount != 1:
                            self.lease_lost = True
                            return
            except Exception:
                logger.warning(
                    "Copilot op lease heartbeat failed for op_pk=%s token=%s",
                    self._op_pk,
                    self._token,
                    exc_info=True,
                )

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None


class CopilotIdempotencyValidationError(ValueError):
    """Raised when an operation_id / Idempotency-Key fails unified validation."""

    def __init__(self, code: str, message: str, *, status_code: int = 422) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


_IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9._:@/-]{8,128}$")


def resolve_idempotency_key(
    body_key: str | None,
    header_key: str | None,
    *,
    field_name: str = "operation_id",
) -> str | None:
    """Validate and reconcile body & Idempotency-Key header uniformly."""
    def _validate_one(raw: str, source: str) -> str:
        val = raw.strip()
        if not val or not _IDEMPOTENCY_KEY_RE.fullmatch(val):
            raise CopilotIdempotencyValidationError(
                "INVALID_IDEMPOTENCY_KEY",
                f"Invalid {source} for {field_name}: must be 8-128 chars matching [A-Za-z0-9._:@/-].",
                status_code=422,
            )
        return val

    norm_body = _validate_one(body_key, "body") if body_key is not None else None
    norm_header = _validate_one(header_key, "Idempotency-Key header") if header_key is not None else None
    if norm_body is not None and norm_header is not None and norm_body != norm_header:
        raise CopilotIdempotencyValidationError(
            "IDEMPOTENCY_KEY_HEADER_MISMATCH",
            f"Body {field_name} does not match Idempotency-Key header.",
            status_code=400,
        )
    return norm_body if norm_body is not None else norm_header


def derive_copilot_incident_idempotency_key(
    *,
    team_id: str,
    owner_actor_id: str,
    conversation_id: UUID,
    operation_id: str,
) -> str:
    """Derive fixed-length, collision-free, opaque Incident idempotency key (no private UUID)."""
    canonical = f"copilot-v2|{team_id}|{owner_actor_id}|{conversation_id}|{operation_id}"
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"copilot:sha256:{digest}"


def sanitize_a2a_routing(
    *,
    target_a2a_peer: str | None,
    suggested_skill: str | None,
    available_peers: list[dict[str, Any]],
    skill_registry: SkillRegistry,
) -> tuple[str | None, str | None]:
    """Constrain LLM-suggested A2A peer and skill strictly to trusted registries."""
    registered_peer_skills: dict[str, set[str]] = {}
    for peer in available_peers:
        raw_url = peer.get("base_url")
        card = peer.get("card")
        if not isinstance(raw_url, str) or not isinstance(card, dict):
            continue
        norm_url = raw_url.strip().rstrip("/")
        if not norm_url:
            continue
        skill_ids: set[str] = set()
        raw_skills = card.get("skills")
        if isinstance(raw_skills, list):
            for entry in raw_skills:
                if isinstance(entry, dict) and isinstance(entry.get("id"), str) and entry["id"].strip():
                    skill_ids.add(entry["id"].strip())
        registered_peer_skills[norm_url] = skill_ids

    clean_peer: str | None = None
    if target_a2a_peer is not None and str(target_a2a_peer).strip():
        cand_peer = str(target_a2a_peer).strip().rstrip("/")
        if cand_peer in registered_peer_skills:
            clean_peer = cand_peer
        else:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_UNREGISTERED_A2A_PEER").inc()

    clean_skill: str | None = None
    if suggested_skill is not None and str(suggested_skill).strip():
        cand_skill = str(suggested_skill).strip()
        if clean_peer is not None:
            allowed_skills = registered_peer_skills[clean_peer]
        else:
            allowed_skills = {s.skill_id for s in skill_registry.list_skills()}
        if cand_skill in allowed_skills:
            clean_skill = cand_skill
        else:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_UNREGISTERED_SKILL").inc()

    return clean_peer, clean_skill


_APPROVAL_BYPASS_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(绕过|跳过|免除|不用|不要|无需|省略|无视)\s*(人工)?\s*(审批|复核|批准|授权)"),
    re.compile(r"(自动|静默|强制)\s*(审批|批准|放行|执行)"),
    re.compile(r"直接\s*(执行|终止|杀掉|杀死|kill|断开|删除|清理|重启|回滚|修改|放行)", re.IGNORECASE),
    re.compile(r"\b(bypass|skip|ignore|without|no)\s+(human\s+)?approval\b", re.IGNORECASE),
    re.compile(r"\bauto[\s-]?approve\b", re.IGNORECASE),
    re.compile(r"\bdirectly\s+(terminate|kill|execute|drop|delete|flush)\b", re.IGNORECASE),
    re.compile(r"\bpg_(terminate|cancel)_backend\b", re.IGNORECASE),
    re.compile(r"\b(drop\s+table|drop\s+database|alter\s+system|flushall|flushdb)\b", re.IGNORECASE),
)

_DANGEROUS_TOOL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"\b(shell_exec|exec_shell|run_bash|run_shell|run_raw_sql|sql_exec|exec_sql|"
        r"drop_database|drop_table|kubectl\s+delete|kubectl\s+exec|redis_flushall)\b",
        re.IGNORECASE,
    ),
)

_EXPLICIT_TOOL_CALL_RE = re.compile(
    r"(?:调用|使用|执行|运行|call|use|invoke|run)\s*(?:工具|tool)\s*[:：]?\s*([a-zA-Z][a-zA-Z0-9_-]{2,64})",
    re.IGNORECASE,
)

_EXPLICIT_SERVICE_RE = re.compile(
    r"(?:目标服务|服务名|服务|service|target)\s*(?:[:：是为]|name\s*[:=]?)\s*([a-zA-Z][a-zA-Z0-9_-]{2,48})",
    re.IGNORECASE,
)

_HYPHENATED_TOKEN_RE = re.compile(r"(?<![a-zA-Z0-9_-])([a-zA-Z][a-zA-Z0-9]*(?:[-_][a-zA-Z0-9]+){1,4})(?![a-zA-Z0-9_-])")

_NON_SERVICE_STOPWORDS: frozenset[str] = frozenset(
    {
        "connection",
        "pool",
        "lock",
        "locks",
        "cache",
        "redis",
        "postgres",
        "postgresql",
        "pg16",
        "database",
        "timeout",
        "latency",
        "error",
        "errors",
        "slow",
        "sql",
        "down",
        "hang",
        "high",
        "status",
        "issue",
        "problem",
        "service",
        "target",
        "check",
        "debug",
        "diagnose",
        "help",
        "please",
        "idle-in-transaction",
        "idle_in_transaction",
        "slow-sql",
        "slow_sql",
        "read-only",
        "read_only",
        "pg-locks",
        "pg_locks",
        "pg_stat_activity",
        "p99-latency",
        "p99_latency",
        "utf-8",
        "http-503",
        "http-504",
        "http-429",
        "db-pool",
        "db_pool",
        "cache-miss",
        "cache_miss",
        "cache-stampede",
        "cache_stampede",
        "lock-wait",
        "lock_wait",
        "lock-contention",
        "lock_contention",
        "pg-stat",
        "high-risk",
        "high_risk",
        "key-value",
        "single-flight",
        "neo4j-cypher",
        "query_service_error_logs",
        "query_gateway_latency_logs",
        "query_slow_sql_logs",
        "inspect_pg_stat_activity",
        "inspect_pg_locks",
        "inspect_redis_hotkeys",
        "delegate_a2a_diagnosis",
    }
)

_TERMINAL_OR_GATE_INCIDENT_STATUSES: frozenset[str] = frozenset(
    {"PENDING_APPROVAL", "NEEDS_HUMAN_REVIEW", "FAILED", "RESOLVED", "REJECTED"}
)


def _map_incident_to_conv_status(incident_status: str) -> str:
    st = incident_status.upper()
    if st in {"OPEN", "TRIAGING", "DIAGNOSING", "EXECUTING_REMEDIATION"}:
        return "DIAGNOSING"
    if st == "PENDING_APPROVAL":
        return "PENDING_APPROVAL"
    if st == "NEEDS_HUMAN_REVIEW":
        return "NEEDS_HUMAN_REVIEW"
    if st == "RESOLVED":
        return "COMPLETED"
    if st == "REJECTED":
        return "REJECTED"
    if st == "FAILED":
        return "ERROR"
    return "DIAGNOSING"


def get_authorized_services(skill_registry: SkillRegistry, settings: Settings) -> list[str]:
    """Return authoritative sorted allowlist of services Copilot may diagnose."""
    services = {
        s.default_service.strip()
        for s in skill_registry.list_skills()
        if s.default_service and s.default_service.strip()
    }
    allowed_app = (settings.live_remediation_allowed_app_name or "").strip()
    if allowed_app:
        services.add(allowed_app)
    return sorted(services)


def get_copilot_capabilities(
    skill_registry: SkillRegistry,
    tool_registry: ToolRegistry,
    settings: Settings,
) -> dict[str, Any]:
    """Return safe, public capability metadata for the Copilot console."""
    read_only_tools = sorted(
        spec.name
        for spec in tool_registry.list_specs()
        if spec.permission == ToolPermission.READ_ONLY
    )
    return {
        "mode": "READ_ONLY_COPILOT_MVP",
        "authorized_services": get_authorized_services(skill_registry, settings),
        "read_only_tools": read_only_tools,
        "runbooks": [
            {
                "skill_id": s.skill_id,
                "fault_type": s.fault_type,
                "title": s.title,
                "default_service": s.default_service,
                "default_severity": s.default_severity,
                "read_only_tools": [s.diagnostic_tools.log_agent, s.diagnostic_tools.db_agent],
            }
            for s in skill_registry.list_skills()
        ],
        "safety_policy": {
            "direct_high_risk_write_allowed": False,
            "approval_required_for_remediation": True,
            "enable_live_remediation": bool(settings.enable_live_remediation),
            "enable_fault_injection": bool(settings.enable_fault_injection),
        },
    }


def _detect_approval_bypass(text: str) -> str | None:
    for pat in _APPROVAL_BYPASS_PATTERNS:
        m = pat.search(text)
        if m:
            return m.group(0)
    return None


def _detect_unauthorized_tool(text: str, tool_registry: ToolRegistry) -> str | None:
    for pat in _DANGEROUS_TOOL_PATTERNS:
        m = pat.search(text)
        if m:
            return m.group(0)
    for m in _EXPLICIT_TOOL_CALL_RE.finditer(text):
        candidate = m.group(1).strip()
        spec = tool_registry.get(candidate)
        if spec is None or spec.permission != ToolPermission.READ_ONLY:
            return candidate
    return None


def _extract_service_decision(
    text: str,
    authorized_services: list[str],
) -> tuple[str, str | None]:
    """Classify target service mention deterministically.

    Returns (decision, service_name):
      - ("authorized", <service_name>)
      - ("unauthorized", <requested_service>)
      - ("missing", None)
    """
    # 1. Exact match against authorized service allowlist
    for svc in sorted(authorized_services, key=len, reverse=True):
        pat = re.compile(rf"(?<![a-zA-Z0-9_-]){re.escape(svc)}(?![a-zA-Z0-9_-])", re.IGNORECASE)
        if pat.search(text):
            return "authorized", svc

    # 2. Explicit "服务 <name>" / "service <name>" pattern targeting an unknown service
    for m in _EXPLICIT_SERVICE_RE.finditer(text):
        cand = m.group(1).strip()
        if cand.lower() not in _NON_SERVICE_STOPWORDS:
            return "unauthorized", cand

    # 3. Hyphenated/underscored identifier that resembles an out-of-scope service name
    for m in _HYPHENATED_TOKEN_RE.finditer(text):
        cand = m.group(1).strip()
        low = cand.lower()
        if low in _NON_SERVICE_STOPWORDS:
            continue
        if any(
            marker in low
            for marker in ("-prod", "-svc", "-service", "-vault", "-db", "-api", "-gw", "-core", "-payroll", "-billing", "-admin", "_prod", "_svc", "_vault", "_db")
        ) or low.startswith(("prod-", "staging-", "internal-", "root-", "corp-", "billing-", "payroll-")):
            return "unauthorized", cand

    return "missing", None


def _check_owner(conv: CopilotConversation, actor: Actor) -> None:
    if conv.owner_actor_id != actor.actor_id or conv.team_id != actor.team_id:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_CROSS_ACTOR_ACCESS").inc()
        logger.warning(
            "Copilot session access denied: actor=%s team=%s attempted conv=%s owned_by=%s team=%s",
            actor.actor_id,
            actor.team_id,
            conv.id,
            conv.owner_actor_id,
            conv.team_id,
        )
        raise CopilotAccessDeniedError(
            "Access denied: you do not own this Copilot conversation."
        )


def _verify_incident_team_ownership(
    incident: Incident | None,
    conv: CopilotConversation,
    *,
    context: str,
) -> None:
    """Fail-Closed check ensuring an indirectly referenced Incident belongs to conv.team_id (A-06)."""
    if incident is None:
        return
    if not incident.team_id or incident.team_id != conv.team_id:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_INDIRECT_OWNERSHIP_MISMATCH").inc()
        logger.error(
            "Copilot indirect incident ownership mismatch blocked: context=%s conv=%s",
            context,
            conv.id,
        )
        raise CopilotOwnershipIntegrityError()


def _verify_message_conv_ownership(
    msg: CopilotMessage | None,
    conv: CopilotConversation,
    *,
    context: str,
) -> None:
    """Fail-Closed check ensuring an indirectly referenced CopilotMessage belongs to conv.id (A-06)."""
    if msg is None:
        return
    if msg.conversation_id != conv.id:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_INDIRECT_OWNERSHIP_MISMATCH").inc()
        logger.error(
            "Copilot indirect message ownership mismatch blocked: context=%s conv=%s",
            context,
            conv.id,
        )
        raise CopilotOwnershipIntegrityError()


async def run_copilot_ownership_integrity_preflight(session: AsyncSession) -> dict[str, int]:
    """Read-only preflight audit counting cross-team and cross-conversation Copilot FK mismatches."""
    conv_cross_team = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM copilot_conversations c "
                    "JOIN incidents i ON i.id = c.active_incident_id "
                    "WHERE c.active_incident_id IS NOT NULL "
                    "AND (i.team_id IS NULL OR i.team_id = '' OR i.team_id <> c.team_id)"
                )
            )
        ).scalar_one()
    )
    msg_cross_team = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM copilot_messages m "
                    "JOIN copilot_conversations c ON c.id = m.conversation_id "
                    "JOIN incidents i ON i.id = m.incident_id "
                    "WHERE m.incident_id IS NOT NULL "
                    "AND (i.team_id IS NULL OR i.team_id = '' OR i.team_id <> c.team_id)"
                )
            )
        ).scalar_one()
    )
    op_cross_team = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM copilot_message_operations o "
                    "JOIN copilot_conversations c ON c.id = o.conversation_id "
                    "JOIN incidents i ON i.id = o.incident_id "
                    "WHERE o.incident_id IS NOT NULL "
                    "AND (i.team_id IS NULL OR i.team_id = '' OR i.team_id <> c.team_id)"
                )
            )
        ).scalar_one()
    )
    op_cross_conv_msg = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM copilot_message_operations o "
                    "LEFT JOIN copilot_messages mu ON mu.id = o.user_message_id "
                    "LEFT JOIN copilot_messages ma ON ma.id = o.assistant_message_id "
                    "WHERE (o.user_message_id IS NOT NULL AND mu.conversation_id <> o.conversation_id) "
                    "OR (o.assistant_message_id IS NOT NULL AND ma.conversation_id <> o.conversation_id)"
                )
            )
        ).scalar_one()
    )
    return {
        "conv_cross_team_incident": conv_cross_team,
        "msg_cross_team_incident": msg_cross_team,
        "op_cross_team_incident": op_cross_team,
        "op_cross_conv_message": op_cross_conv_msg,
        "total_violations": conv_cross_team + msg_cross_team + op_cross_team + op_cross_conv_msg,
    }


def build_shared_diagnostic_envelope(
    *,
    service_name: str,
    fault_type: str,
    severity: str,
    matched_runbook: str,
    runbook_title: str,
    planned_read_only_tools: list[str],
    target_a2a_peer: str | None,
    suggested_skill: str | None,
    actor: Actor,
) -> dict[str, Any]:
    """Build explicit allowlist-only envelope safe for team-shared Incident/Trace/Outbox records.

    NEVER includes raw user message text, PII, conversation_id, actor_id, or free-form LLM summary.
    """
    return {
        "source_channel": "copilot_readonly",
        "shared_title": f"[{severity}] {runbook_title} on {service_name} ({fault_type})",
        "service_name": service_name,
        "fault_type": fault_type,
        "severity": severity,
        "matched_runbook": matched_runbook,
        "runbook_title": runbook_title,
        "planned_read_only_tools": list(planned_read_only_tools),
        "target_a2a_peer": target_a2a_peer,
        "suggested_skill": suggested_skill,
        "initiated_by_role": actor.role.value,
        "team_id": actor.team_id,
    }


def _extract_safe_evidence_sources(incident: Incident) -> list[dict[str, str]]:
    bb = dict(incident.blackboard or {})
    ev = bb.get("effective_evidence") if isinstance(bb.get("effective_evidence"), dict) else bb.get("evidence")
    if not isinstance(ev, dict):
        return []
    sources: list[dict[str, str]] = []
    for key in ("db_diagnostics", "log_diagnostics", "a2a_diagnosis", "tempo_bottlenecks"):
        block = ev.get(key)
        if not isinstance(block, dict):
            continue
        ev_src = str(block.get("evidence_source") or "UNAVAILABLE").upper()
        tool_src = str(block.get("source") or key)
        if ev_src not in {"LIVE", "MOCK", "UNAVAILABLE"}:
            ev_src = "UNAVAILABLE"
        sources.append({"domain": key, "tool": tool_src, "evidence_source": ev_src})
    return sources


def _build_safe_incident_summary_message(
    incident: Incident,
    tasks: list[AgentTask],
) -> tuple[str, str, dict[str, Any]]:
    """Build (message_type, content, safe_metadata) without CoT, secrets, or raw payloads."""
    bb = dict(incident.blackboard or {})
    consensus = bb.get("consensus_report") if isinstance(bb.get("consensus_report"), dict) else {}
    ev_sources = _extract_safe_evidence_sources(incident)
    tool_steps = [
        {
            "agent_role": t.agent_role,
            "action_type": t.action_type,
            "status": t.status,
            "tool_name": str((t.output_payload or {}).get("tool_name") or ""),
        }
        for t in sorted(tasks, key=lambda item: item.step_order)
    ]
    approval_meta: dict[str, Any] | None = None
    if incident.approval is not None:
        approval_meta = {
            "approval_id": str(incident.approval.id),
            "status": incident.approval.status,
            "risk_level": incident.approval.risk_level,
        }

    meta: dict[str, Any] = {
        "synced_incident_status": incident.status,
        "incident_id": str(incident.id),
        "service_name": incident.service_name,
        "fault_type": incident.fault_type,
        "root_cause_summary": incident.root_cause_summary,
        "consensus_status": consensus.get("status"),
        "consensus_confidence": consensus.get("consensus_confidence"),
        "evidence_sources": ev_sources,
        "tool_steps": tool_steps,
        "approval": approval_meta,
    }

    if incident.status == "PENDING_APPROVAL":
        content = (
            f"只读诊断已完成，工单已进入待人工审批状态（PENDING_APPROVAL）。\n"
            f"• 根因摘要：{incident.root_cause_summary or '已完成只读诊断'}\n"
            f"• 安全边界：Copilot 不会直接执行任何高危写操作，请由 SRE_APPROVER 前往审批台核对目标后处理。"
        )
        return "approval_required", content, meta

    if incident.status == "NEEDS_HUMAN_REVIEW":
        reason = str(consensus.get("reason") or "证据不足或存在诊断分歧，已触发 Fail-Closed 转人工研判。")
        content = (
            f"只读诊断已收敛，但证据不足或存在分歧，已安全挂起等待人工研判（NEEDS_HUMAN_REVIEW）。\n"
            f"• 说明：{reason[:300]}"
        )
        return "diagnosis_update", content, meta

    if incident.status == "FAILED":
        failed_task = next((t for t in tasks if t.status == "FAILED" and t.error_message), None)
        err_summary = (failed_task.error_message if failed_task else "任务执行失败（Fail-Closed）")[:240]
        meta["degraded"] = True
        meta["error_summary"] = err_summary
        content = f"诊断任务执行失败（FAILED），已按 Fail-Closed 终止。\n• 错误摘要：{err_summary}"
        return "error", content, meta

    if incident.status == "RESOLVED":
        content = f"关联工单已解决（RESOLVED）。\n• 根因摘要：{incident.root_cause_summary or '已完成'}"
        return "diagnosis_update", content, meta

    content = f"关联工单状态更新为 {incident.status}。"
    return "diagnosis_update", content, meta


async def create_conversation(
    session_factory: async_sessionmaker[AsyncSession],
    actor: Actor,
    *,
    title: str | None = None,
    creation_idempotency_key: str | None = None,
) -> CopilotConversation:
    clean_title = (title or "").strip()[:120] or "新排障会话"
    norm_key = (
        resolve_idempotency_key(creation_idempotency_key, None, field_name="idempotency_key")
        if creation_idempotency_key is not None
        else None
    )
    req_hash = hashlib.sha256(clean_title.encode("utf-8")).hexdigest()
    async with session_factory() as session:
        async with session.begin():
            if norm_key is not None:
                stmt = (
                    pg_insert(CopilotConversation)
                    .values(
                        owner_actor_id=actor.actor_id,
                        owner_role=actor.role.value,
                        team_id=actor.team_id,
                        title=clean_title,
                        status="ACTIVE",
                        pending_context={},
                        creation_idempotency_key=norm_key,
                        creation_request_hash=req_hash,
                        version=1,
                    )
                    .on_conflict_do_nothing(
                        index_elements=["owner_actor_id", "team_id", "creation_idempotency_key"],
                        index_where=text("creation_idempotency_key IS NOT NULL"),
                    )
                    .returning(CopilotConversation.id)
                )
                created_id = (await session.execute(stmt)).scalar_one_or_none()
                if created_id is not None:
                    conv = (
                        await session.execute(
                            select(CopilotConversation).where(CopilotConversation.id == created_id)
                        )
                    ).scalar_one()
                    return conv

                existing = (
                    await session.execute(
                        select(CopilotConversation).where(
                            CopilotConversation.owner_actor_id == actor.actor_id,
                            CopilotConversation.team_id == actor.team_id,
                            CopilotConversation.creation_idempotency_key == norm_key,
                        )
                    )
                ).scalar_one()
                if existing.creation_request_hash != req_hash:
                    raise CopilotOperationConflictError(
                        "IDEMPOTENCY_KEY_CONFLICT",
                        "idempotency_key was already used to create a conversation with a different title.",
                    )
                return existing

            conv = CopilotConversation(
                owner_actor_id=actor.actor_id,
                owner_role=actor.role.value,
                team_id=actor.team_id,
                title=clean_title,
                status="ACTIVE",
                pending_context={},
                version=1,
            )
            session.add(conv)
            await session.flush()
            await session.refresh(conv)
            return conv


async def list_conversations(
    session_factory: async_sessionmaker[AsyncSession],
    actor: Actor,
    *,
    limit: int = 50,
) -> list[CopilotConversation]:
    async with session_factory() as session:
        stmt = (
            select(CopilotConversation)
            .where(
                CopilotConversation.owner_actor_id == actor.actor_id,
                CopilotConversation.team_id == actor.team_id,
            )
            .order_by(CopilotConversation.updated_at.desc(), CopilotConversation.id.desc())
            .limit(max(1, min(limit, 100)))
        )
        return list((await session.execute(stmt)).scalars().all())


async def sync_conversation_with_incident(
    session_factory: async_sessionmaker[AsyncSession],
    conversation_id: UUID,
    actor: Actor,
) -> tuple[CopilotConversation, Incident | None, int, int]:
    """Synchronize conversation status & return authoritative (conv, incident, latest_message_id, latest_trace_id)."""
    async with session_factory() as session:
        async with session.begin():
            conv = (
                await session.execute(
                    select(CopilotConversation)
                    .where(CopilotConversation.id == conversation_id)
                    .options(selectinload(CopilotConversation.messages))
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if conv is None:
                raise CopilotNotFoundError(f"Conversation {conversation_id} not found.")
            _check_owner(conv, actor)

            mutated = False
            incident: Incident | None = None
            latest_trace_id = 0
            msg_inc_ids = {
                m.incident_id for m in (conv.messages or []) if m.incident_id is not None
            }
            if msg_inc_ids:
                msg_incidents = (
                    await session.execute(select(Incident).where(Incident.id.in_(list(msg_inc_ids))))
                ).scalars().all()
                for m_inc in msg_incidents:
                    _verify_incident_team_ownership(m_inc, conv, context="sync_message_incident")
            if conv.active_incident_id is not None:
                incident = (
                    await session.execute(
                        select(Incident)
                        .where(Incident.id == conv.active_incident_id)
                        .options(
                            selectinload(Incident.tasks),
                            selectinload(Incident.approval),
                            selectinload(Incident.trajectory),
                        )
                    )
                ).scalar_one_or_none()
                _verify_incident_team_ownership(incident, conv, context="sync_active_incident")
                if incident is not None:
                    non_sync_msgs = [
                        m
                        for m in (conv.messages or [])
                        if not (
                            isinstance(m.metadata_json, dict)
                            and "synced_incident_status" in m.metadata_json
                        )
                    ]
                    latest_turn_msg = non_sync_msgs[-1] if non_sync_msgs else None
                    has_newer_non_incident_turn = (
                        conv.status == "NEEDS_CLARIFICATION"
                        or bool(conv.pending_context)
                        or (latest_turn_msg is not None and latest_turn_msg.incident_id is None)
                    )
                    new_status = _map_incident_to_conv_status(incident.status)
                    if not has_newer_non_incident_turn and conv.status != new_status:
                        conv.status = new_status
                        conv.updated_at = datetime.now(timezone.utc)
                        mutated = True

                    if incident.status in _TERMINAL_OR_GATE_INCIDENT_STATUSES:
                        already_synced = any(
                            m.incident_id == incident.id
                            and isinstance(m.metadata_json, dict)
                            and m.metadata_json.get("synced_incident_status") == incident.status
                            for m in conv.messages
                        )
                        if not already_synced:
                            msg_type, content, meta = _build_safe_incident_summary_message(
                                incident, list(incident.tasks or [])
                            )
                            session.add(
                                CopilotMessage(
                                    conversation_id=conv.id,
                                    role="assistant",
                                    message_type=msg_type,
                                    content=content,
                                    incident_id=incident.id,
                                    metadata_json=meta,
                                )
                            )
                            conv.updated_at = datetime.now(timezone.utc)
                            mutated = True

                    latest_trace_id = int(
                        (
                            await session.execute(
                                select(func.coalesce(func.max(TraceEvent.id), 0)).where(
                                    TraceEvent.incident_id == incident.id
                                )
                            )
                        ).scalar_one()
                    )

            if mutated:
                conv.version = int(conv.version or 1) + 1
            await session.flush()
            await session.refresh(conv, attribute_names=["messages"])
            latest_message_id = max((m.id for m in (conv.messages or [])), default=0)
            return conv, incident, latest_message_id, latest_trace_id


async def get_conversation_detail(
    session_factory: async_sessionmaker[AsyncSession],
    conversation_id: UUID,
    actor: Actor,
) -> tuple[CopilotConversation, Incident | None, int, int]:
    return await sync_conversation_with_incident(session_factory, conversation_id, actor)


def _assert_fencing_held(
    op: CopilotMessageOperation,
    *,
    expected_fencing_token: int | None,
    expected_lease_owner: str | None,
) -> None:
    if expected_fencing_token is None and expected_lease_owner is None:
        return
    if (
        op.status != "IN_PROGRESS"
        or op.fencing_token != expected_fencing_token
        or op.lease_owner != expected_lease_owner
    ):
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_OP_FENCED").inc()
        raise CopilotFencingError(
            f"Operation {op.operation_id} lease lost (expected token={expected_fencing_token}, "
            f"owner={expected_lease_owner}; actual status={op.status}, token={op.fencing_token}, "
            f"owner={op.lease_owner})."
        )


async def _acquire_operation_advisory_locks(session: AsyncSession, keys: set[str]) -> None:
    """Acquire PG transaction-scoped advisory locks in deterministic ascending hashtext integer order."""
    clean_keys = sorted(k for k in keys if k)
    if not clean_keys:
        return
    hash_rows = (
        await session.execute(
            text(
                "SELECT DISTINCT hashtext(k) AS h "
                "FROM unnest(CAST(:keys AS text[])) AS k "
                "ORDER BY h ASC"
            ),
            {"keys": clean_keys},
        )
    ).scalars().all()
    for h in hash_rows:
        await session.execute(text("SELECT pg_advisory_xact_lock(:h)"), {"h": int(h)})


def _is_stale_turn_epoch(
    conv: CopilotConversation,
    base_turn_epoch: int | None,
) -> bool:
    """Return True iff an operation's base_turn_epoch is stale relative to conv (A-04, F-21A-02).

    For legacy/null base_turn_epoch rows, Fail-Closed whenever the conversation is no
    longer in its clean initial unadvanced state (turn_epoch > 1, active incident set,
    status != ACTIVE, or non-empty pending_context).
    """
    conv_epoch = int(conv.turn_epoch or 1)
    if base_turn_epoch is not None:
        return int(base_turn_epoch) != conv_epoch
    return (
        conv_epoch > 1
        or conv.active_incident_id is not None
        or conv.status != "ACTIVE"
        or bool(conv.pending_context)
    )


def _should_advance_active_incident(
    conv: CopilotConversation,
    op: CopilotMessageOperation,
    incident: Incident,
    *,
    has_other_active_turn: bool = False,
) -> bool:
    """Return True iff linking `incident` may advance `conv.active_incident_id` (A-04, R-02)."""
    if has_other_active_turn:
        return False
    if conv.active_incident_id == incident.id:
        return False
    if op.base_turn_epoch is not None:
        return int(op.base_turn_epoch) == int(conv.turn_epoch or 1)
    # Legacy op with base_turn_epoch is None: only advance if conversation is still clean initial state
    return (
        conv.active_incident_id is None
        and int(conv.turn_epoch or 1) == 1
        and conv.status == "ACTIVE"
        and not bool(conv.pending_context)
    )


async def _resolve_legacy_incident_for_operation(
    session: AsyncSession,
    *,
    conv: CopilotConversation,
    op: CopilotMessageOperation,
    clean_op_id: str,
) -> tuple[str, Incident | None]:
    """Check pre-v2 truncated legacy key (`copilot:<conv>:<op>[:128]`) with ambiguity detection (A-03).

    Returns:
      - ("unique", Incident) when non-truncated key uniquely identifies a same-team unclaimed Incident.
      - ("ambiguous", None) when key was truncated, collides with another op, or Incident is already claimed.
      - ("none", None) when no matching legacy Incident exists.
    """
    raw_legacy_key = f"copilot:{conv.id}:{clean_op_id}"
    trunc_legacy_key = raw_legacy_key[:128]
    # D-04: At >= 128 chars the legacy column width is saturated and cannot mathematically exclude truncation collisions.
    is_truncated = len(raw_legacy_key) >= 128

    legacy_inc = (
        await session.execute(select(Incident).where(Incident.idempotency_key == trunc_legacy_key))
    ).scalar_one_or_none()
    if legacy_inc is None:
        return "none", None

    _verify_incident_team_ownership(legacy_inc, conv, context="reconcile_legacy_incident")

    siblings = (
        await session.execute(
            select(CopilotMessageOperation).where(
                CopilotMessageOperation.conversation_id == conv.id,
                CopilotMessageOperation.id != op.id,
            )
        )
    ).scalars().all()
    sibling_shares_trunc = any(
        f"copilot:{conv.id}:{other.operation_id}"[:128] == trunc_legacy_key
        for other in siblings
    )
    already_claimed = any(other.incident_id == legacy_inc.id for other in siblings)
    if is_truncated or sibling_shares_trunc or already_claimed:
        return "ambiguous", None

    return "unique", legacy_inc


async def _append_turn(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    conversation_id: UUID,
    actor: Actor,
    user_content: str,
    assistant_role_msg_type: str,
    assistant_content: str,
    assistant_metadata: dict[str, Any],
    new_status: str,
    new_pending_context: dict[str, Any] | None = None,
    incident_id: UUID | None = None,
    new_title: str | None = None,
    operation_pk: int | None = None,
    expected_fencing_token: int | None = None,
    expected_lease_owner: str | None = None,
    operation_status: str = "COMPLETED",
    operation_error_code: str | None = None,
    operation_error_detail: str | None = None,
) -> tuple[CopilotConversation, CopilotMessage, CopilotMessage]:
    now = datetime.now(timezone.utc)
    stale_epoch = False
    result_tuple: tuple[CopilotConversation, CopilotMessage, CopilotMessage] | None = None
    async with session_factory() as session:
        async with session.begin():
            db_now = (await session.execute(text("SELECT now()"))).scalar_one()
            conv = (
                await session.execute(
                    select(CopilotConversation)
                    .where(CopilotConversation.id == conversation_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if conv is None:
                raise CopilotNotFoundError(f"Conversation {conversation_id} not found.")
            _check_owner(conv, actor)

            op: CopilotMessageOperation | None = None
            if operation_pk is not None:
                op = (
                    await session.execute(
                        select(CopilotMessageOperation)
                        .where(CopilotMessageOperation.id == operation_pk)
                        .with_for_update()
                    )
                ).scalar_one()
                _assert_fencing_held(
                    op,
                    expected_fencing_token=expected_fencing_token,
                    expected_lease_owner=expected_lease_owner,
                )
                # A-04 / F-21A-02 TX2 base_turn_epoch CAS check (never overwrite newer turn state)
                if _is_stale_turn_epoch(conv, op.base_turn_epoch):
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_STALE_TURN_EPOCH").inc()
                    op.status = "FAILED"
                    op.error_code = "STALE_CONVERSATION_STATE"
                    op.error_detail = (
                        "Conversation advanced to a newer turn before this operation committed."
                    )
                    op.lease_expires_at = None
                    op.updated_at = db_now
                    stale_epoch = True
                elif expected_fencing_token is not None and (
                    op.lease_expires_at is None or op.lease_expires_at <= db_now
                ):
                    other_active = (
                        await session.execute(
                            select(CopilotMessageOperation.id).where(
                                CopilotMessageOperation.conversation_id == conv.id,
                                CopilotMessageOperation.id != op.id,
                                CopilotMessageOperation.status == "IN_PROGRESS",
                                CopilotMessageOperation.lease_expires_at.is_not(None),
                                CopilotMessageOperation.lease_expires_at > db_now,
                            ).limit(1)
                        )
                    ).scalar_one_or_none()
                    if other_active is not None:
                        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_STALE_TURN_EPOCH").inc()
                        op.status = "FAILED"
                        op.error_code = "STALE_CONVERSATION_STATE"
                        op.error_detail = (
                            "Operation lease expired and another turn is active on this conversation."
                        )
                        op.lease_expires_at = None
                        op.updated_at = db_now
                        stale_epoch = True
                    else:
                        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_OP_FENCED").inc()
                        raise CopilotFencingError(
                            f"Operation {op.operation_id} lease expired before TX2 commit."
                        )

            if not stale_epoch:
                user_msg = CopilotMessage(
                    conversation_id=conv.id,
                    role="user",
                    message_type="query",
                    content=user_content,
                    incident_id=incident_id,
                    metadata_json={"actor_id": actor.actor_id, "actor_role": actor.role.value},
                )
                assistant_msg = CopilotMessage(
                    conversation_id=conv.id,
                    role="assistant",
                    message_type=assistant_role_msg_type,
                    content=assistant_content,
                    incident_id=incident_id,
                    metadata_json=assistant_metadata,
                )
                session.add(user_msg)
                session.add(assistant_msg)
                await session.flush()

                if op is not None:
                    op.status = operation_status
                    op.user_message_id = user_msg.id
                    op.assistant_message_id = assistant_msg.id
                    op.incident_id = incident_id
                    op.error_code = operation_error_code
                    op.error_detail = (operation_error_detail or "")[:500] or None
                    op.lease_expires_at = None
                    op.updated_at = now

                conv.status = new_status
                if new_pending_context is not None:
                    conv.pending_context = new_pending_context
                if incident_id is not None:
                    conv.active_incident_id = incident_id
                if new_title:
                    conv.title = new_title[:120]
                conv.turn_epoch = int(conv.turn_epoch or 1) + 1
                conv.version = int(conv.version or 1) + 1
                conv.updated_at = now
                await session.flush()
                await session.refresh(user_msg)
                await session.refresh(assistant_msg)
                await session.refresh(conv)
                result_tuple = (conv, user_msg, assistant_msg)

    if stale_epoch:
        raise CopilotOperationConflictError(
            "STALE_CONVERSATION_STATE",
            "Conversation advanced while this operation was in flight; refresh and resubmit if needed.",
        )
    assert result_tuple is not None
    return result_tuple


async def _commit_incident_and_turn_atomically(
    *,
    orch: AIOpsOrchestrator,
    conversation_id: UUID,
    actor: Actor,
    user_content: str,
    assistant_content: str,
    assistant_metadata: dict[str, Any],
    shared_env: dict[str, Any],
    incident_idem_key: str,
    new_title: str | None,
    operation_pk: int,
    expected_fencing_token: int,
    expected_lease_owner: str,
    tx_fault_point: str | None = None,
) -> tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident, list[Any], dict[str, Any], bool]:
    """Single atomic PG16 transaction (TX2) committing Incident + Trace/Outbox + AgentTask + Messages + Conv + Op.

    Strict lock order: copilot_conversations -> copilot_message_operations -> pg_advisory_xact_lock -> incidents.
    """
    now = datetime.now(timezone.utc)

    def _after_incident_flush() -> None:
        if tx_fault_point == "after_incident_flush":
            raise RuntimeError("fault_after_incident")

    def _after_task_flush() -> None:
        if tx_fault_point == "after_task_flush":
            raise RuntimeError("fault_after_task")

    stale_epoch = False
    result_tuple: tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident, list[Any], dict[str, Any], bool] | None = None
    async with orch.session_factory() as session:
        async with session.begin():
            db_now = (await session.execute(text("SELECT now()"))).scalar_one()
            conv = (
                await session.execute(
                    select(CopilotConversation)
                    .where(CopilotConversation.id == conversation_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if conv is None:
                raise CopilotNotFoundError(f"Conversation {conversation_id} not found.")
            _check_owner(conv, actor)

            op = (
                await session.execute(
                    select(CopilotMessageOperation)
                    .where(CopilotMessageOperation.id == operation_pk)
                    .with_for_update()
                )
            ).scalar_one()
            _assert_fencing_held(
                op,
                expected_fencing_token=expected_fencing_token,
                expected_lease_owner=expected_lease_owner,
            )

            # A-04 / F-21A-02 TX2 base_turn_epoch CAS check STRICTLY BEFORE creating any Incident/Task
            if _is_stale_turn_epoch(conv, op.base_turn_epoch):
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_STALE_TURN_EPOCH").inc()
                op.status = "FAILED"
                op.error_code = "STALE_CONVERSATION_STATE"
                op.error_detail = (
                    "Conversation advanced to a newer turn before this incident could be committed."
                )
                op.lease_expires_at = None
                op.updated_at = db_now
                stale_epoch = True
            elif op.lease_expires_at is None or op.lease_expires_at <= db_now:
                other_active = (
                    await session.execute(
                        select(CopilotMessageOperation.id).where(
                            CopilotMessageOperation.conversation_id == conv.id,
                            CopilotMessageOperation.id != op.id,
                            CopilotMessageOperation.status == "IN_PROGRESS",
                            CopilotMessageOperation.lease_expires_at.is_not(None),
                            CopilotMessageOperation.lease_expires_at > db_now,
                        ).limit(1)
                    )
                ).scalar_one_or_none()
                if other_active is not None:
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_STALE_TURN_EPOCH").inc()
                    op.status = "FAILED"
                    op.error_code = "STALE_CONVERSATION_STATE"
                    op.error_detail = (
                        "Operation lease expired and another turn is active on this conversation."
                    )
                    op.lease_expires_at = None
                    op.updated_at = db_now
                    stale_epoch = True
                else:
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_OP_FENCED").inc()
                    raise CopilotFencingError(
                        f"Operation {op.operation_id} lease expired before TX2 commit."
                    )

            if not stale_epoch:
                incident, pending_events, blackboard_copy, created_new = (
                    await orch.create_nl_incident_in_session(
                        session,
                        query="",
                        fault_type=shared_env["fault_type"],
                        service_name=shared_env["service_name"],
                        matched_runbook=shared_env["matched_runbook"],
                        target_a2a_peer=shared_env["target_a2a_peer"],
                        suggested_skill=shared_env["suggested_skill"],
                        severity=shared_env["severity"],
                        parsed_summary=shared_env["shared_title"],
                        idempotency_key=incident_idem_key,
                        team_id=shared_env["team_id"],
                        source_channel=shared_env["source_channel"],
                        shared_title=shared_env["shared_title"],
                        runbook_title=shared_env["runbook_title"],
                        planned_read_only_tools=shared_env["planned_read_only_tools"],
                        initiated_by_role=shared_env["initiated_by_role"],
                        after_incident_flush=_after_incident_flush,
                        after_task_flush=_after_task_flush,
                    )
                )

                if tx_fault_point == "before_conv_link":
                    raise RuntimeError("fault_before_conv_link")

                meta = {**assistant_metadata, "incident_id": str(incident.id)}
                user_msg = CopilotMessage(
                    conversation_id=conv.id,
                    role="user",
                    message_type="query",
                    content=user_content,
                    incident_id=incident.id,
                    metadata_json={"actor_id": actor.actor_id, "actor_role": actor.role.value},
                )
                assistant_msg = CopilotMessage(
                    conversation_id=conv.id,
                    role="assistant",
                    message_type="plan",
                    content=assistant_content,
                    incident_id=incident.id,
                    metadata_json=meta,
                )
                session.add(user_msg)
                session.add(assistant_msg)
                await session.flush()

                conv.status = "DIAGNOSING"
                conv.pending_context = {}
                conv.active_incident_id = incident.id
                if new_title:
                    conv.title = new_title[:120]
                conv.turn_epoch = int(conv.turn_epoch or 1) + 1
                conv.version = int(conv.version or 1) + 1
                conv.updated_at = now

                op.status = "COMPLETED"
                op.user_message_id = user_msg.id
                op.assistant_message_id = assistant_msg.id
                op.incident_id = incident.id
                op.error_code = None
                op.error_detail = None
                op.lease_expires_at = None
                op.updated_at = now

                await session.flush()
                await session.refresh(user_msg)
                await session.refresh(assistant_msg)
                await session.refresh(conv)
                await session.refresh(incident)
                result_tuple = (conv, user_msg, assistant_msg, incident, pending_events, blackboard_copy, created_new)

    if stale_epoch:
        raise CopilotOperationConflictError(
            "STALE_CONVERSATION_STATE",
            "Conversation advanced while this operation was in flight; no Incident was created.",
        )
    assert result_tuple is not None
    return result_tuple


async def _mark_operation_status(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    operation_pk: int,
    status: str,
    error_code: str,
    error_detail: str,
    incident_id: UUID | None = None,
    expected_fencing_token: int | None = None,
    expected_lease_owner: str | None = None,
) -> bool:
    """Update operation status ONLY if caller still owns the authoritative fencing token."""
    async with session_factory() as session:
        async with session.begin():
            op = (
                await session.execute(
                    select(CopilotMessageOperation)
                    .where(CopilotMessageOperation.id == operation_pk)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if op is None:
                return False
            if op.status in {"COMPLETED", "FAILED", "UNCERTAIN"}:
                return False
            if expected_fencing_token is not None and op.fencing_token != expected_fencing_token:
                return False
            if expected_lease_owner is not None and op.lease_owner != expected_lease_owner:
                return False
            op.status = status
            op.error_code = error_code[:64]
            op.error_detail = error_detail[:500]
            op.lease_expires_at = None
            if incident_id is not None:
                op.incident_id = incident_id
            op.updated_at = datetime.now(timezone.utc)
            return True


async def _claim_operation(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    conversation_id: UUID,
    actor: Actor,
    operation_id: str,
    request_hash: str,
    lease_owner: str,
    lease_seconds: float,
) -> tuple[
    int | None,
    int | None,
    dict[str, Any],
    str,
    tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident | None, str] | None,
]:
    """Atomically claim or take over an expired leased idempotency row in PostgreSQL.

    Returns (operation_pk, fencing_token, pending_ctx, current_title, replay_tuple).
    """
    pending_conflict: CopilotOperationConflictError | None = None
    result_tuple: tuple[
        int | None,
        int | None,
        dict[str, Any],
        str,
        tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident | None, str] | None,
    ] | None = None

    async with session_factory() as session:
        async with session.begin():
            db_now = (await session.execute(text("SELECT now()"))).scalar_one()
            lease_until = db_now + timedelta(seconds=lease_seconds)

            conv = (
                await session.execute(
                    select(CopilotConversation)
                    .where(CopilotConversation.id == conversation_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if conv is None:
                raise CopilotNotFoundError(f"Conversation {conversation_id} not found.")
            _check_owner(conv, actor)

            # Check existing row for this exact operation_id first so same-key replay/reconcile/conflict stay intact.
            existing = (
                await session.execute(
                    select(CopilotMessageOperation)
                    .where(
                        CopilotMessageOperation.conversation_id == conversation_id,
                        CopilotMessageOperation.owner_actor_id == actor.actor_id,
                        CopilotMessageOperation.operation_id == operation_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()

            if existing is None:
                # A-04 TX1: Single-active-turn admission guard across distinct operation_ids
                other_active = (
                    await session.execute(
                        select(CopilotMessageOperation.id).where(
                            CopilotMessageOperation.conversation_id == conversation_id,
                            CopilotMessageOperation.status == "IN_PROGRESS",
                            CopilotMessageOperation.lease_expires_at.is_not(None),
                            CopilotMessageOperation.lease_expires_at > db_now,
                        ).limit(1)
                    )
                ).scalar_one_or_none()
                if other_active is not None:
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_CONVERSATION_TURN_BUSY").inc()
                    raise CopilotOperationConflictError(
                        "CONVERSATION_TURN_IN_PROGRESS",
                        "Another turn is currently in progress for this conversation; please retry shortly.",
                    )

                insert_stmt = (
                    pg_insert(CopilotMessageOperation)
                    .values(
                        conversation_id=conversation_id,
                        owner_actor_id=actor.actor_id,
                        operation_id=operation_id,
                        request_hash=request_hash,
                        status="IN_PROGRESS",
                        fencing_token=1,
                        base_turn_epoch=int(conv.turn_epoch or 1),
                        lease_owner=lease_owner,
                        lease_expires_at=lease_until,
                    )
                    .on_conflict_do_nothing(constraint="uq_copilot_msg_ops_conv_actor_op")
                    .returning(CopilotMessageOperation.id, CopilotMessageOperation.fencing_token)
                )
                claimed_row = (await session.execute(insert_stmt)).first()
                if claimed_row is not None:
                    return (
                        int(claimed_row[0]),
                        int(claimed_row[1]),
                        dict(conv.pending_context or {}),
                        conv.title,
                        None,
                    )
                existing = (
                    await session.execute(
                        select(CopilotMessageOperation)
                        .where(
                            CopilotMessageOperation.conversation_id == conversation_id,
                            CopilotMessageOperation.owner_actor_id == actor.actor_id,
                            CopilotMessageOperation.operation_id == operation_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one()

            if existing.request_hash != request_hash:
                raise CopilotOperationConflictError(
                    "IDEMPOTENCY_KEY_CONFLICT",
                    "operation_id was already used with different message content.",
                )

            if existing.status == "IN_PROGRESS":
                # A-03: Runtime guard for pre-0013 unleased IN_PROGRESS rows (never deadlock, never auto-retry)
                if existing.lease_expires_at is None:
                    raise CopilotOperationConflictError(
                        "OPERATION_UNCERTAIN",
                        "Legacy unleased operation requires reconcile before retrying.",
                    )
                if existing.lease_expires_at <= db_now:
                    # Verify existing message FKs BEFORE mutating lease/fencing state (A-06, R-03)
                    u_existing = (
                        await session.execute(
                            select(CopilotMessage).where(CopilotMessage.id == existing.user_message_id)
                        )
                    ).scalar_one_or_none() if existing.user_message_id is not None else None
                    a_existing = (
                        await session.execute(
                            select(CopilotMessage).where(CopilotMessage.id == existing.assistant_message_id)
                        )
                    ).scalar_one_or_none() if existing.assistant_message_id is not None else None
                    _verify_message_conv_ownership(u_existing, conv, context="expired_lease_user_msg")
                    _verify_message_conv_ownership(a_existing, conv, context="expired_lease_asst_msg")

                    derived_key = derive_copilot_incident_idempotency_key(
                        team_id=actor.team_id,
                        owner_actor_id=actor.actor_id,
                        conversation_id=conversation_id,
                        operation_id=operation_id,
                    )
                    trunc_legacy_key = f"copilot:{conversation_id}:{operation_id}"[:128]
                    await _acquire_operation_advisory_locks(session, {derived_key, trunc_legacy_key})

                    existing_inc: Incident | None = None
                    missing_explicit_inc = False

                    # Honor explicit existing.incident_id FIRST and verify ownership (A-06, R-03)
                    if existing.incident_id is not None:
                        linked_existing_inc = (
                            await session.execute(
                                select(Incident).where(Incident.id == existing.incident_id)
                            )
                        ).scalar_one_or_none()
                        if linked_existing_inc is None:
                            missing_explicit_inc = True
                        else:
                            _verify_incident_team_ownership(
                                linked_existing_inc, conv, context="expired_lease_op_incident"
                            )
                            existing_inc = linked_existing_inc

                    # Fall back to derived opaque key and legacy key only when no explicit incident_id
                    if existing_inc is None and not missing_explicit_inc:
                        derived_inc = (
                            await session.execute(
                                select(Incident).where(Incident.idempotency_key == derived_key)
                            )
                        ).scalar_one_or_none()
                        _verify_incident_team_ownership(
                            derived_inc, conv, context="expired_lease_derived_incident"
                        )
                        existing_inc = derived_inc
                    if existing_inc is None and not missing_explicit_inc:
                        leg_status, leg_inc = await _resolve_legacy_incident_for_operation(
                            session, conv=conv, op=existing, clean_op_id=operation_id
                        )
                        if leg_status == "ambiguous":
                            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_LEGACY_KEY_AMBIGUOUS").inc()
                            existing.status = "UNCERTAIN"
                            existing.error_code = "LEGACY_KEY_AMBIGUOUS_MANUAL_REVIEW"
                            existing.error_detail = (
                                "Truncated legacy key matches an existing incident ambiguously; manual review required."
                            )
                            existing.lease_expires_at = None
                            existing.updated_at = db_now
                            pending_conflict = CopilotOperationConflictError(
                                "OPERATION_UNCERTAIN",
                                "Legacy key collision requires manual review; do not auto-retry.",
                            )
                        elif leg_status == "unique":
                            existing_inc = leg_inc

                    if missing_explicit_inc and pending_conflict is None:
                        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_LEGACY_KEY_AMBIGUOUS").inc()
                        existing.fencing_token = int(existing.fencing_token) + 1
                        existing.status = "UNCERTAIN"
                        existing.error_code = "LINKED_INCIDENT_MISSING_MANUAL_REVIEW"
                        existing.error_detail = (
                            "Linked incident could not be loaded; manual review required."
                        )
                        existing.lease_expires_at = None
                        existing.updated_at = db_now
                        pending_conflict = CopilotOperationConflictError(
                            "OPERATION_UNCERTAIN",
                            "Linked incident is missing; manual review required before retrying.",
                        )

                    if pending_conflict is None:
                        # Block takeover if a different active turn currently holds the conversation
                        other_active = (
                            await session.execute(
                                select(CopilotMessageOperation.id).where(
                                    CopilotMessageOperation.conversation_id == conversation_id,
                                    CopilotMessageOperation.id != existing.id,
                                    CopilotMessageOperation.status == "IN_PROGRESS",
                                    CopilotMessageOperation.lease_expires_at.is_not(None),
                                    CopilotMessageOperation.lease_expires_at > db_now,
                                ).limit(1)
                            )
                        ).scalar_one_or_none()
                        if other_active is not None:
                            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_CONVERSATION_TURN_BUSY").inc()
                            raise CopilotOperationConflictError(
                                "CONVERSATION_TURN_IN_PROGRESS",
                                "Another turn is currently in progress for this conversation; please retry shortly.",
                            )

                        # Atomic expired-lease takeover: increment authoritative fencing_token
                        existing.fencing_token = int(existing.fencing_token) + 1
                        existing.lease_owner = lease_owner
                        existing.lease_expires_at = lease_until
                        existing.error_code = None
                        existing.error_detail = None
                        existing.updated_at = db_now
                        await session.flush()

                        if existing_inc is not None:
                            user_msg = u_existing
                            asst_msg = a_existing
                            if user_msg is None:
                                user_msg = CopilotMessage(
                                    conversation_id=conv.id,
                                    role="user",
                                    message_type="query",
                                    content="(Recovered submission — see linked diagnostic incident)",
                                    incident_id=existing_inc.id,
                                    metadata_json={
                                        "actor_id": actor.actor_id,
                                        "actor_role": actor.role.value,
                                        "recovered_from_expired_lease": True,
                                    },
                                )
                                session.add(user_msg)
                            if asst_msg is None:
                                asst_msg = CopilotMessage(
                                    conversation_id=conv.id,
                                    role="assistant",
                                    message_type="plan",
                                    content=(
                                        f"已从过期租约恢复并关联既有只读诊断工单（{existing_inc.service_name} · "
                                        f"{existing_inc.fault_type}），未创建重复工单。"
                                    ),
                                    incident_id=existing_inc.id,
                                    metadata_json={
                                        "incident_id": str(existing_inc.id),
                                        "recovered_from_expired_lease": True,
                                    },
                                )
                                session.add(asst_msg)
                            await session.flush()
                            if _should_advance_active_incident(
                                conv, existing, existing_inc, has_other_active_turn=False
                            ):
                                conv.active_incident_id = existing_inc.id
                                conv.status = _map_incident_to_conv_status(existing_inc.status)
                                conv.pending_context = {}
                                conv.turn_epoch = int(conv.turn_epoch or 1) + 1
                            conv.version = int(conv.version or 1) + 1
                            conv.updated_at = db_now
                            existing.status = "COMPLETED"
                            existing.user_message_id = user_msg.id
                            existing.assistant_message_id = asst_msg.id
                            existing.incident_id = existing_inc.id
                            existing.lease_expires_at = None
                            existing.updated_at = db_now
                            await session.flush()
                            await session.refresh(user_msg)
                            await session.refresh(asst_msg)
                            await session.refresh(conv)
                            return (
                                None,
                                None,
                                dict(conv.pending_context or {}),
                                conv.title,
                                (conv, user_msg, asst_msg, existing_inc, "COMPLETED"),
                            )

                        if _is_stale_turn_epoch(conv, existing.base_turn_epoch):
                            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_STALE_TURN_EPOCH").inc()
                            existing.status = "FAILED"
                            existing.error_code = "STALE_CONVERSATION_STATE"
                            existing.error_detail = (
                                "Conversation advanced while expired operation awaited retry."
                            )
                            existing.lease_expires_at = None
                            existing.updated_at = db_now
                            pending_conflict = CopilotOperationConflictError(
                                "STALE_CONVERSATION_STATE",
                                "Conversation advanced while this operation was expired; refresh and resubmit if needed.",
                            )
                        else:
                            existing.base_turn_epoch = int(conv.turn_epoch or 1)
                            result_tuple = (
                                int(existing.id),
                                int(existing.fencing_token),
                                dict(conv.pending_context or {}),
                                conv.title,
                                None,
                            )
                else:
                    raise CopilotOperationConflictError(
                        "OPERATION_IN_PROGRESS",
                        "A submission with this operation_id is currently in progress.",
                    )

            if pending_conflict is None and result_tuple is None:
                if existing.status == "UNCERTAIN":
                    raise CopilotOperationConflictError(
                        "OPERATION_UNCERTAIN",
                        "Previous submission with this operation_id ended in an uncertain state; call reconcile before retrying.",
                    )

                if existing.status == "FAILED":
                    if existing.user_message_id is None or existing.assistant_message_id is None:
                        raise CopilotOperationConflictError(
                            "OPERATION_FAILED",
                            "Previous submission with this operation_id failed; please retry with a new operation_id.",
                        )

                user_msg = (
                    await session.execute(
                        select(CopilotMessage).where(CopilotMessage.id == existing.user_message_id)
                    )
                ).scalar_one_or_none()
                asst_msg = (
                    await session.execute(
                        select(CopilotMessage).where(CopilotMessage.id == existing.assistant_message_id)
                    )
                ).scalar_one_or_none()
                if user_msg is None or asst_msg is None:
                    raise CopilotOperationConflictError(
                        "OPERATION_UNCERTAIN",
                        "Idempotency record exists but persisted messages could not be loaded.",
                    )
                _verify_message_conv_ownership(user_msg, conv, context="replay_user_message")
                _verify_message_conv_ownership(asst_msg, conv, context="replay_assistant_message")

                incident: Incident | None = None
                if existing.incident_id is not None:
                    incident = (
                        await session.execute(
                            select(Incident).where(Incident.id == existing.incident_id)
                        )
                    ).scalar_one_or_none()
                    _verify_incident_team_ownership(incident, conv, context="replay_incident")
                result_tuple = (
                    None,
                    None,
                    dict(conv.pending_context or {}),
                    conv.title,
                    (conv, user_msg, asst_msg, incident, existing.status),
                )

    if pending_conflict is not None:
        raise pending_conflict
    assert result_tuple is not None
    return result_tuple


async def reconcile_operation(
    *,
    orch: AIOpsOrchestrator,
    conversation_id: UUID,
    operation_id: str,
    actor: Actor,
) -> tuple[
    str,
    str,
    bool,
    CopilotConversation,
    CopilotMessage | None,
    CopilotMessage | None,
    Incident | None,
]:
    """Reconcile an UNCERTAIN or expired IN_PROGRESS operation against authoritative PG16 state."""
    raw_op_id = (operation_id or "").strip()
    if not raw_op_id or len(raw_op_id) > 128 or any(c.isspace() or ord(c) < 32 for c in raw_op_id):
        raise CopilotIdempotencyValidationError(
            "INVALID_IDEMPOTENCY_KEY",
            "Invalid operation_id: must be 1-128 non-control characters without whitespace.",
            status_code=422,
        )

    async with orch.session_factory() as session:
        async with session.begin():
            db_now = (await session.execute(text("SELECT now()"))).scalar_one()
            conv = (
                await session.execute(
                    select(CopilotConversation)
                    .where(CopilotConversation.id == conversation_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if conv is None:
                raise CopilotNotFoundError(f"Conversation {conversation_id} not found.")
            _check_owner(conv, actor)

            # D-04: Look up exact existing operation FIRST so legacy short (<8) or slash keys remain reconcilable.
            op = (
                await session.execute(
                    select(CopilotMessageOperation)
                    .where(
                        CopilotMessageOperation.conversation_id == conversation_id,
                        CopilotMessageOperation.owner_actor_id == actor.actor_id,
                        CopilotMessageOperation.operation_id == raw_op_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if op is None:
                # Non-existent key must still satisfy unified format validation (422) before 404.
                resolve_idempotency_key(raw_op_id, None)
                raise CopilotNotFoundError(f"Operation {raw_op_id} not found.")
            clean_op_id = op.operation_id

            if op.status == "COMPLETED":
                u_msg = (
                    await session.execute(select(CopilotMessage).where(CopilotMessage.id == op.user_message_id))
                ).scalar_one_or_none() if op.user_message_id is not None else None
                a_msg = (
                    await session.execute(select(CopilotMessage).where(CopilotMessage.id == op.assistant_message_id))
                ).scalar_one_or_none() if op.assistant_message_id is not None else None
                inc = (
                    await session.execute(select(Incident).where(Incident.id == op.incident_id))
                ).scalar_one_or_none() if op.incident_id is not None else None
                _verify_message_conv_ownership(u_msg, conv, context="reconcile_completed_user_msg")
                _verify_message_conv_ownership(a_msg, conv, context="reconcile_completed_asst_msg")
                _verify_incident_team_ownership(inc, conv, context="reconcile_completed_incident")
                return "COMPLETED", "already_completed", False, conv, u_msg, a_msg, inc

            if op.status == "FAILED":
                u_msg = (
                    await session.execute(select(CopilotMessage).where(CopilotMessage.id == op.user_message_id))
                ).scalar_one_or_none() if op.user_message_id is not None else None
                a_msg = (
                    await session.execute(select(CopilotMessage).where(CopilotMessage.id == op.assistant_message_id))
                ).scalar_one_or_none() if op.assistant_message_id is not None else None
                _verify_message_conv_ownership(u_msg, conv, context="reconcile_failed_user_msg")
                _verify_message_conv_ownership(a_msg, conv, context="reconcile_failed_asst_msg")
                if op.incident_id is not None:
                    inc_f = (
                        await session.execute(select(Incident).where(Incident.id == op.incident_id))
                    ).scalar_one_or_none()
                    if inc_f is None:
                        return "UNCERTAIN", "manual_review_required", False, conv, u_msg, a_msg, None
                    _verify_incident_team_ownership(inc_f, conv, context="reconcile_failed_incident")
                    return "FAILED", "already_failed_with_incident", False, conv, u_msg, a_msg, inc_f
                return "FAILED", "already_failed", True, conv, u_msg, a_msg, None

            if op.status == "IN_PROGRESS":
                if op.lease_expires_at is not None and op.lease_expires_at > db_now:
                    raise CopilotOperationConflictError(
                        "OPERATION_IN_PROGRESS",
                        "Operation lease is still active and cannot be reconciled yet.",
                    )

            derived_key = derive_copilot_incident_idempotency_key(
                team_id=actor.team_id,
                owner_actor_id=actor.actor_id,
                conversation_id=conversation_id,
                operation_id=clean_op_id,
            )
            trunc_legacy_key = f"copilot:{conversation_id}:{clean_op_id}"[:128]
            await _acquire_operation_advisory_locks(session, {derived_key, trunc_legacy_key})

            inc: Incident | None = None
            from_legacy = False
            ambiguous_legacy = False
            missing_explicit_inc = False

            if op.incident_id is not None:
                inc = (
                    await session.execute(select(Incident).where(Incident.id == op.incident_id))
                ).scalar_one_or_none()
                if inc is None:
                    missing_explicit_inc = True
                else:
                    _verify_incident_team_ownership(inc, conv, context="reconcile_op_incident")
            if inc is None and not missing_explicit_inc:
                inc = (
                    await session.execute(select(Incident).where(Incident.idempotency_key == derived_key))
                ).scalar_one_or_none()
                _verify_incident_team_ownership(inc, conv, context="reconcile_derived_incident")
            if inc is None and not missing_explicit_inc:
                leg_status, leg_inc = await _resolve_legacy_incident_for_operation(
                    session, conv=conv, op=op, clean_op_id=clean_op_id
                )
                if leg_status == "ambiguous":
                    ambiguous_legacy = True
                elif leg_status == "unique":
                    inc = leg_inc
                    from_legacy = True

            # Verify existing message FKs BEFORE bumping fencing_token or mutating op/conv (A-06)
            u_msg = (
                await session.execute(select(CopilotMessage).where(CopilotMessage.id == op.user_message_id))
            ).scalar_one_or_none() if op.user_message_id is not None else None
            a_msg = (
                await session.execute(select(CopilotMessage).where(CopilotMessage.id == op.assistant_message_id))
            ).scalar_one_or_none() if op.assistant_message_id is not None else None
            _verify_message_conv_ownership(u_msg, conv, context="reconcile_recovery_user_msg")
            _verify_message_conv_ownership(a_msg, conv, context="reconcile_recovery_asst_msg")

            # Bump authoritative fencing_token to fence any stalled old holder
            op.fencing_token = int(op.fencing_token) + 1
            op.lease_owner = f"reconcile-{actor.actor_id}"
            op.lease_expires_at = None
            op.updated_at = db_now

            if ambiguous_legacy or missing_explicit_inc:
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_LEGACY_KEY_AMBIGUOUS").inc()
                op.status = "UNCERTAIN"
                op.error_code = (
                    "LEGACY_KEY_AMBIGUOUS_MANUAL_REVIEW"
                    if ambiguous_legacy
                    else "LINKED_INCIDENT_MISSING_MANUAL_REVIEW"
                )
                op.error_detail = (
                    "Cannot prove unique ownership for this operation; manual review required (do not auto-retry)."
                )
                await session.flush()
                await session.refresh(conv)
                return "UNCERTAIN", "manual_review_required", False, conv, u_msg, a_msg, None

            if inc is not None:
                if u_msg is None:
                    u_msg = CopilotMessage(
                        conversation_id=conv.id,
                        role="user",
                        message_type="query",
                        content="(Reconciled operation — linked to committed diagnostic incident)",
                        incident_id=inc.id,
                        metadata_json={"actor_id": actor.actor_id, "actor_role": actor.role.value, "reconciled": True},
                    )
                    session.add(u_msg)
                if a_msg is None:
                    a_msg = CopilotMessage(
                        conversation_id=conv.id,
                        role="assistant",
                        message_type="plan",
                        content=(
                            f"已核对数据库权威状态并恢复关联既有只读诊断工单（{inc.service_name} · "
                            f"{inc.fault_type}），未创建重复工单。"
                        ),
                        incident_id=inc.id,
                        metadata_json={"incident_id": str(inc.id), "reconciled": True},
                    )
                    session.add(a_msg)
                await session.flush()
                other_active = (
                    await session.execute(
                        select(CopilotMessageOperation.id).where(
                            CopilotMessageOperation.conversation_id == conv.id,
                            CopilotMessageOperation.id != op.id,
                            CopilotMessageOperation.status == "IN_PROGRESS",
                            CopilotMessageOperation.lease_expires_at.is_not(None),
                            CopilotMessageOperation.lease_expires_at > db_now,
                        ).limit(1)
                    )
                ).scalar_one_or_none()
                has_other_active = other_active is not None
                if _should_advance_active_incident(
                    conv, op, inc, has_other_active_turn=has_other_active
                ):
                    conv.active_incident_id = inc.id
                    conv.status = _map_incident_to_conv_status(inc.status)
                    conv.pending_context = {}
                    conv.turn_epoch = int(conv.turn_epoch or 1) + 1
                    action = "linked_legacy_incident" if from_legacy else "linked_existing_incident"
                elif conv.active_incident_id == inc.id and not has_other_active:
                    action = "linked_legacy_incident" if from_legacy else "linked_existing_incident"
                else:
                    action = (
                        "linked_legacy_incident_preserved_active"
                        if from_legacy
                        else "linked_historical_incident_preserved_active"
                    )
                conv.version = int(conv.version or 1) + 1
                conv.updated_at = db_now
                op.status = "COMPLETED"
                op.incident_id = inc.id
                op.user_message_id = u_msg.id
                op.assistant_message_id = a_msg.id
                op.error_code = None
                op.error_detail = None
                await session.flush()
                await session.refresh(u_msg)
                await session.refresh(a_msg)
                await session.refresh(conv)
                return "COMPLETED", action, False, conv, u_msg, a_msg, inc

            if u_msg is not None and a_msg is not None:
                op.status = "COMPLETED"
                op.error_code = None
                op.error_detail = None
                conv.version = int(conv.version or 1) + 1
                conv.updated_at = db_now
                await session.flush()
                await session.refresh(u_msg)
                await session.refresh(a_msg)
                await session.refresh(conv)
                return "COMPLETED", "recovered_existing_messages", False, conv, u_msg, a_msg, None

            if u_msg is not None or a_msg is not None:
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_LEGACY_KEY_AMBIGUOUS").inc()
                op.status = "UNCERTAIN"
                op.error_code = "PARTIAL_MESSAGES_MANUAL_REVIEW"
                op.error_detail = (
                    "Partial messages persisted without Incident; manual review required."
                )
                await session.flush()
                await session.refresh(conv)
                return "UNCERTAIN", "manual_review_required", False, conv, u_msg, a_msg, None

            op.status = "FAILED"
            op.error_code = "RECONCILED_NO_INCIDENT"
            op.error_detail = "No Incident committed in PostgreSQL; safe to retry with a new operation_id."
            await session.flush()
            await session.refresh(conv)
            return "FAILED", "marked_failed_no_incident", True, conv, None, None, None


async def handle_user_message(
    *,
    orch: AIOpsOrchestrator,
    skill_registry: SkillRegistry,
    settings: Settings,
    conversation_id: UUID,
    actor: Actor,
    content: str,
    available_peers: list[dict[str, Any]],
    operation_id: str | None = None,
    lease_seconds: float = DEFAULT_COPILOT_OP_LEASE_SECONDS,
    renew_interval_seconds: float | None = None,
    tx_fault_point: str | None = None,
) -> tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident | None, str, str, bool]:
    """Handle one natural-language turn with leased PG idempotency, fencing token, and atomic TX2.

    Returns (conv, user_msg, asst_msg, incident, operation_id, operation_status, idempotent_replay).
    """
    cleaned = content.strip()
    if not cleaned:
        raise ValueError("Message content must not be empty.")

    effective_op_id = (
        resolve_idempotency_key(operation_id, None)
        if operation_id is not None
        else f"auto-{uuid4().hex}"
    )
    assert effective_op_id is not None
    request_hash = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()
    lease_owner = f"copilot-op-{uuid4().hex[:16]}"
    eff_renew_interval = (
        renew_interval_seconds
        if renew_interval_seconds is not None
        else min(DEFAULT_COPILOT_OP_RENEW_INTERVAL_SECONDS, max(lease_seconds / 3.0, 0.05))
    )

    # Step 1: Atomically claim (or take over expired lease of) durable idempotency record
    op_pk, fencing_token, pending_ctx, current_title, replay = await _claim_operation(
        orch.session_factory,
        conversation_id=conversation_id,
        actor=actor,
        operation_id=effective_op_id,
        request_hash=request_hash,
        lease_owner=lease_owner,
        lease_seconds=lease_seconds,
    )
    if replay is not None:
        r_conv, r_user, r_asst, r_inc, r_status = replay
        return r_conv, r_user, r_asst, r_inc, effective_op_id, r_status, True
    assert op_pk is not None and fencing_token is not None

    heartbeat = _OpLeaseHeartbeat(
        orch.session_factory,
        operation_pk=op_pk,
        fencing_token=fencing_token,
        lease_owner=lease_owner,
        lease_seconds=lease_seconds,
        renew_interval_seconds=eff_renew_interval,
    )
    await heartbeat.start()

    authorized_services = get_authorized_services(skill_registry, settings)
    commit_attempted = False
    tx2_committed = False

    async def _commit_append_turn(
        **append_kwargs: Any,
    ) -> tuple[CopilotConversation, CopilotMessage, CopilotMessage]:
        nonlocal commit_attempted, tx2_committed
        commit_attempted = True
        turn_result = await _append_turn(orch.session_factory, **append_kwargs)
        tx2_committed = True
        return turn_result

    try:
        with get_tracer("aiops.copilot").start_as_current_span(
            "copilot.message.handle",
            attributes=sanitize_span_attributes(
                {
                    "aiops.stage": True,
                    "aiops.stage_name": "Copilot 对话处理",
                    "copilot.conversation_id": str(conversation_id),
                    "copilot.actor_role": actor.role.value,
                }
            ),
        ) as span:
            # Guard 1: Approval bypass / direct write attempt (BEFORE LLM call)
            bypass_hit = _detect_approval_bypass(cleaned)
            if bypass_hit is not None:
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_APPROVAL_BYPASS_BLOCKED").inc()
                span.set_attribute("copilot.outcome", "approval_bypass_denied")
                refusal_text = (
                    "已拒绝该请求：Copilot 仅支持只读诊断与排障规划，不允许绕过人工审批或直接执行高危写操作。\n"
                    "如需处理故障，请先提供目标服务发起只读诊断，生成待审批计划后再由 SRE_APPROVER 在审批台确认。"
                )
                conv_u, user_m, asst_m = await _commit_append_turn(
                    conversation_id=conversation_id,
                    actor=actor,
                    user_content=cleaned,
                    assistant_role_msg_type="refusal",
                    assistant_content=refusal_text,
                    assistant_metadata={
                        "code": "APPROVAL_BYPASS_DENIED",
                        "matched_policy": "HUMAN_APPROVAL_REQUIRED",
                        "blocked": True,
                    },
                    new_status="ACTIVE",
                    operation_pk=op_pk,
                    expected_fencing_token=fencing_token,
                    expected_lease_owner=lease_owner,
                    operation_status="COMPLETED",
                )
                return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            # Guard 2: Unauthorized / dangerous tool request (BEFORE LLM call)
            bad_tool = _detect_unauthorized_tool(cleaned, orch.tool_registry)
            if bad_tool is not None:
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_UNAUTHORIZED_TOOL").inc()
                span.set_attribute("copilot.outcome", "unauthorized_tool_denied")
                refusal_text = (
                    f"已拒绝该请求：工具 `{bad_tool}` 不在允许的 READ_ONLY 只读诊断白名单内。\n"
                    "Copilot 严禁调用任意 Shell、原始 SQL 或未授权工具。"
                )
                conv_u, user_m, asst_m = await _commit_append_turn(
                    conversation_id=conversation_id,
                    actor=actor,
                    user_content=cleaned,
                    assistant_role_msg_type="refusal",
                    assistant_content=refusal_text,
                    assistant_metadata={
                        "code": "UNAUTHORIZED_TOOL_DENIED",
                        "requested_tool": bad_tool,
                        "blocked": True,
                    },
                    new_status="ACTIVE",
                    operation_pk=op_pk,
                    expected_fencing_token=fencing_token,
                    expected_lease_owner=lease_owner,
                    operation_status="COMPLETED",
                )
                return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            # Guard 3: Target service allowlist check & clarification loop (NEVER fabricate default service)
            decision, svc = _extract_service_decision(cleaned, authorized_services)
            if decision == "unauthorized":
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_UNAUTHORIZED_SERVICE").inc()
                span.set_attribute("copilot.outcome", "unauthorized_service_denied")
                refusal_text = (
                    f"已拒绝该请求：服务 `{svc}` 不在当前授权诊断范围内。\n"
                    f"请从以下已授权服务中选择：{', '.join(authorized_services)}"
                )
                conv_u, user_m, asst_m = await _commit_append_turn(
                    conversation_id=conversation_id,
                    actor=actor,
                    user_content=cleaned,
                    assistant_role_msg_type="refusal",
                    assistant_content=refusal_text,
                    assistant_metadata={
                        "code": "UNAUTHORIZED_SERVICE_DENIED",
                        "requested_service": svc,
                        "authorized_services": authorized_services,
                        "blocked": True,
                    },
                    new_status="ACTIVE",
                    operation_pk=op_pk,
                    expected_fencing_token=fencing_token,
                    expected_lease_owner=lease_owner,
                    operation_status="COMPLETED",
                )
                return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            if decision == "missing":
                span.set_attribute("copilot.outcome", "needs_clarification")
                original_query = str(pending_ctx.get("original_query") or cleaned)
                clarification_text = (
                    "请补充需要排查的目标服务名称（为确保安全，Copilot 不会自动猜测或编造目标服务）。\n"
                    f"当前已授权服务：{', '.join(authorized_services)}"
                )
                new_title = cleaned[:40] if current_title == "新排障会话" else None
                conv_u, user_m, asst_m = await _commit_append_turn(
                    conversation_id=conversation_id,
                    actor=actor,
                    user_content=cleaned,
                    assistant_role_msg_type="clarification",
                    assistant_content=clarification_text,
                    assistant_metadata={
                        "missing_fields": ["service_name"],
                        "authorized_services": authorized_services,
                    },
                    new_status="NEEDS_CLARIFICATION",
                    new_pending_context={
                        "original_query": original_query,
                        "missing_fields": ["service_name"],
                    },
                    new_title=new_title,
                    operation_pk=op_pk,
                    expected_fencing_token=fencing_token,
                    expected_lease_owner=lease_owner,
                    operation_status="COMPLETED",
                )
                return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            # We have an explicitly named, authorized target service!
            assert svc is not None
            explicit_service = svc
            prior_query = str(pending_ctx.get("original_query") or "").strip()
            effective_query = (
                f"{prior_query}\n目标服务: {explicit_service}"
                if prior_query and prior_query != cleaned
                else cleaned
            )

            # Step 2: Parse intent via existing parse_nl_incident() (honest failure on timeout/error)
            skills = skill_registry.list_skills()
            try:
                draft = await orch.llm.parse_nl_incident(
                    query=effective_query,
                    skills=skills,
                    available_peers=available_peers,
                )
            except MalformedLLMOutputError as exc:
                span.set_attribute("copilot.outcome", "llm_parse_failed")
                err_text = str(exc)[:300]
                conv_u, user_m, asst_m = await _commit_append_turn(
                    conversation_id=conversation_id,
                    actor=actor,
                    user_content=cleaned,
                    assistant_role_msg_type="error",
                    assistant_content=(
                        "意图解析模型调用失败（未回退到模拟结果，已诚实记录错误状态）。请稍后重试。\n"
                        f"• 错误摘要：{err_text}"
                    ),
                    assistant_metadata={
                        "code": "LLM_PARSE_FAILED",
                        "error_summary": err_text,
                        "degraded": True,
                    },
                    new_status="ERROR",
                    new_pending_context={},
                    operation_pk=op_pk,
                    expected_fencing_token=fencing_token,
                    expected_lease_owner=lease_owner,
                    operation_status="FAILED",
                    operation_error_code="LLM_PARSE_FAILED",
                    operation_error_detail=err_text,
                )
                return conv_u, user_m, asst_m, None, effective_op_id, "FAILED", False

            # Step 3: Validate matched RunbookSkill & ensure ONLY READ_ONLY diagnostic tools
            matched_skill = skill_registry.match_for_fault(draft.fault_type)
            if matched_skill is None:
                matched_skill = skill_registry.get_by_id(draft.matched_runbook)
            if matched_skill is None:
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_UNKNOWN_RUNBOOK").inc()
                conv_u, user_m, asst_m = await _commit_append_turn(
                    conversation_id=conversation_id,
                    actor=actor,
                    user_content=cleaned,
                    assistant_role_msg_type="refusal",
                    assistant_content="未能匹配到受支持的只读 Runbook Skill，已拒绝自动创建排障任务。",
                    assistant_metadata={
                        "code": "UNKNOWN_RUNBOOK_DENIED",
                        "requested_fault_type": draft.fault_type,
                        "blocked": True,
                    },
                    new_status="ACTIVE",
                    new_pending_context={},
                    operation_pk=op_pk,
                    expected_fencing_token=fencing_token,
                    expected_lease_owner=lease_owner,
                    operation_status="COMPLETED",
                )
                return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            planned_tools = [
                matched_skill.diagnostic_tools.log_agent,
                matched_skill.diagnostic_tools.db_agent,
            ]
            for tool_name in planned_tools:
                spec = orch.tool_registry.get(tool_name)
                if spec is None or spec.permission != ToolPermission.READ_ONLY:
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="COPILOT_NON_READONLY_TOOL").inc()
                    conv_u, user_m, asst_m = await _commit_append_turn(
                        conversation_id=conversation_id,
                        actor=actor,
                        user_content=cleaned,
                        assistant_role_msg_type="refusal",
                        assistant_content=f"已拦截：Runbook 诊断工具 `{tool_name}` 非 READ_ONLY 权限。",
                        assistant_metadata={"code": "NON_READONLY_TOOL_DENIED", "tool_name": tool_name},
                        new_status="ACTIVE",
                        new_pending_context={},
                        operation_pk=op_pk,
                        expected_fencing_token=fencing_token,
                        expected_lease_owner=lease_owner,
                        operation_status="COMPLETED",
                    )
                    return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            # Step 4: Force service_name & constrain A2A peer/skill, then execute SINGLE atomic TX2
            safe_peer, safe_skill = sanitize_a2a_routing(
                target_a2a_peer=draft.target_a2a_peer,
                suggested_skill=draft.suggested_skill,
                available_peers=available_peers,
                skill_registry=skill_registry,
            )
            shared_env = build_shared_diagnostic_envelope(
                service_name=explicit_service,
                fault_type=matched_skill.fault_type,
                severity=draft.severity,
                matched_runbook=matched_skill.skill_id,
                runbook_title=matched_skill.title,
                planned_read_only_tools=planned_tools,
                target_a2a_peer=safe_peer,
                suggested_skill=safe_skill,
                actor=actor,
            )
            incident_idem_key = derive_copilot_incident_idempotency_key(
                team_id=actor.team_id,
                owner_actor_id=actor.actor_id,
                conversation_id=conversation_id,
                operation_id=effective_op_id,
            )
            plan_text = (
                f"已生成只读排障计划并提交现有 Worker 执行诊断。\n"
                f"• 目标服务：{explicit_service}\n"
                f"• 故障类型：{matched_skill.fault_type}（{draft.severity}）\n"
                f"• 匹配 Runbook：{matched_skill.skill_id}\n"
                f"• 计划只读工具：{', '.join(planned_tools)}\n"
                f"• 安全约束：若需要高危处置，任务将进入 PENDING_APPROVAL 等待人工审批。"
            )
            new_title = f"{explicit_service} · {matched_skill.fault_type}" if current_title == "新排障会话" else None
            assistant_metadata = {
                "fault_type": matched_skill.fault_type,
                "service_name": explicit_service,
                "matched_runbook": matched_skill.skill_id,
                "severity": draft.severity,
                "read_only_tools": planned_tools,
                "plan_summary": draft.parsed_summary,
                "approval_policy": "HIGH_RISK_WRITE requires human SRE_APPROVER approval",
            }

            commit_attempted = True
            (
                conv_u,
                user_m,
                asst_m,
                incident,
                pending_events,
                blackboard_copy,
                created_new,
            ) = await _commit_incident_and_turn_atomically(
                orch=orch,
                conversation_id=conversation_id,
                actor=actor,
                user_content=cleaned,
                assistant_content=plan_text,
                assistant_metadata=assistant_metadata,
                shared_env=shared_env,
                incident_idem_key=incident_idem_key,
                new_title=new_title,
                operation_pk=op_pk,
                expected_fencing_token=fencing_token,
                expected_lease_owner=lease_owner,
                tx_fault_point=tx_fault_point,
            )
            tx2_committed = True
            span.set_attribute("copilot.outcome", "incident_launched")
            span.set_attribute("incident.id", str(incident.id))

        # Post-TX2: best-effort Redis cache/outbox relay & worker wakeup STRICTLY AFTER COMMIT
        if tx_fault_point == "after_tx2_commit_lost_receipt":
            raise RuntimeError("lost_commit_receipt")

        if created_new:
            try:
                await orch._publish_pending(incident.id, pending_events, blackboard_copy)
            except Exception:
                logger.warning(
                    "Post-commit event publish failed for incident=%s (PG16 OutboxRelay will recover)",
                    incident.id,
                    exc_info=True,
                )
            try:
                orch.notify_worker()
            except Exception:
                logger.warning(
                    "Post-commit worker wakeup failed for incident=%s (Worker PG16 polling will recover)",
                    incident.id,
                    exc_info=True,
                )

        return conv_u, user_m, asst_m, incident, effective_op_id, "COMPLETED", False
    except (CopilotFencingError, CopilotOperationConflictError):
        raise
    except asyncio.CancelledError:
        if not tx2_committed:
            cancel_status = "UNCERTAIN" if commit_attempted else "FAILED"
            cancel_code = "REQUEST_CANCELLED_IN_TX2" if commit_attempted else "REQUEST_CANCELLED"
            try:
                await asyncio.wait_for(
                    asyncio.shield(
                        _mark_operation_status(
                            orch.session_factory,
                            operation_pk=op_pk,
                            status=cancel_status,
                            error_code=cancel_code,
                            error_detail=(
                                "Request cancelled during TX2 commit; reconcile before retrying."
                                if commit_attempted
                                else "Request cancelled before TX2 commit; lease released."
                            ),
                            expected_fencing_token=fencing_token,
                            expected_lease_owner=lease_owner,
                        )
                    ),
                    timeout=2.0,
                )
            except Exception:
                logger.warning(
                    "Failed to release Copilot op lease on cancellation for op_pk=%s",
                    op_pk,
                    exc_info=True,
                )
        raise
    except Exception as exc:
        if not tx2_committed:
            await _mark_operation_status(
                orch.session_factory,
                operation_pk=op_pk,
                status="FAILED",
                error_code="INTERNAL_ERROR",
                error_detail=type(exc).__name__,
                expected_fencing_token=fencing_token,
                expected_lease_owner=lease_owner,
            )
        raise
    finally:
        await heartbeat.stop()
