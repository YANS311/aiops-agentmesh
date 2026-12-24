"""Interactive AIOps Copilot MVP service (Phase 9.0 Stage 1).

Strictly reuses existing RunbookSkill, parse_nl_incident(), AIOpsOrchestrator.confirm_nl_incident(),
AgentWorker, TraceEvent, PolicyGuard, and RBAC. Never executes HIGH_RISK_WRITE actions directly,
never fabricates missing target services, and never exposes private chain-of-thought or secrets.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import logging
import re
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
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
)
from app.observability.metrics import FAIL_CLOSED_BLOCKS_TOTAL
from app.observability.telemetry import get_tracer, sanitize_span_attributes
from app.skills.loader import SkillRegistry

logger = logging.getLogger(__name__)


class CopilotNotFoundError(LookupError):
    """Raised when a Copilot conversation does not exist."""


class CopilotAccessDeniedError(PermissionError):
    """Raised when an actor attempts to access another actor's conversation."""


class CopilotOperationConflictError(RuntimeError):
    """Base error for durable Copilot idempotency conflicts (HTTP 409)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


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
) -> CopilotConversation:
    clean_title = (title or "").strip()[:120] or "新排障会话"
    async with session_factory() as session:
        async with session.begin():
            conv = CopilotConversation(
                owner_actor_id=actor.actor_id,
                owner_role=actor.role.value,
                team_id=actor.team_id,
                title=clean_title,
                status="ACTIVE",
                pending_context={},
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
) -> tuple[CopilotConversation, Incident | None]:
    """Synchronize conversation status & append one idempotent safe summary on terminal/gate states."""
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

            incident: Incident | None = None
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
                if incident is not None:
                    new_status = _map_incident_to_conv_status(incident.status)
                    if conv.status != new_status:
                        conv.status = new_status
                        conv.updated_at = datetime.now(timezone.utc)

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

            await session.flush()
            await session.refresh(conv, attribute_names=["messages"])
            return conv, incident


async def get_conversation_detail(
    session_factory: async_sessionmaker[AsyncSession],
    conversation_id: UUID,
    actor: Actor,
) -> tuple[CopilotConversation, Incident | None]:
    return await sync_conversation_with_incident(session_factory, conversation_id, actor)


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
    operation_status: str = "COMPLETED",
    operation_error_code: str | None = None,
    operation_error_detail: str | None = None,
) -> tuple[CopilotConversation, CopilotMessage, CopilotMessage]:
    now = datetime.now(timezone.utc)
    async with session_factory() as session:
        async with session.begin():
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

            if operation_pk is not None:
                op = (
                    await session.execute(
                        select(CopilotMessageOperation)
                        .where(CopilotMessageOperation.id == operation_pk)
                        .with_for_update()
                    )
                ).scalar_one()
                op.status = operation_status
                op.user_message_id = user_msg.id
                op.assistant_message_id = assistant_msg.id
                op.incident_id = incident_id
                op.error_code = operation_error_code
                op.error_detail = (operation_error_detail or "")[:500] or None
                op.updated_at = now

            conv.status = new_status
            if new_pending_context is not None:
                conv.pending_context = new_pending_context
            if incident_id is not None:
                conv.active_incident_id = incident_id
            if new_title:
                conv.title = new_title[:120]
            conv.updated_at = now
            await session.flush()
            await session.refresh(user_msg)
            await session.refresh(assistant_msg)
            await session.refresh(conv)
            return conv, user_msg, assistant_msg


async def _mark_operation_status(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    operation_pk: int,
    status: str,
    error_code: str,
    error_detail: str,
    incident_id: UUID | None = None,
) -> None:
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
                return
            if op.status in {"COMPLETED", "FAILED", "UNCERTAIN"}:
                return
            op.status = status
            op.error_code = error_code[:64]
            op.error_detail = error_detail[:500]
            if incident_id is not None:
                op.incident_id = incident_id
            op.updated_at = datetime.now(timezone.utc)


async def _claim_operation(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    conversation_id: UUID,
    actor: Actor,
    operation_id: str,
    request_hash: str,
) -> tuple[
    int | None,
    dict[str, Any],
    str,
    tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident | None, str] | None,
]:
    """Atomically claim durable idempotency row in PostgreSQL.

    Returns (operation_pk, pending_ctx, current_title, replay_tuple).
    """
    async with session_factory() as session:
        async with session.begin():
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

            insert_stmt = (
                pg_insert(CopilotMessageOperation)
                .values(
                    conversation_id=conversation_id,
                    owner_actor_id=actor.actor_id,
                    operation_id=operation_id,
                    request_hash=request_hash,
                    status="IN_PROGRESS",
                )
                .on_conflict_do_nothing(constraint="uq_copilot_msg_ops_conv_actor_op")
                .returning(CopilotMessageOperation.id)
            )
            claimed_pk = (await session.execute(insert_stmt)).scalar_one_or_none()
            if claimed_pk is not None:
                return int(claimed_pk), dict(conv.pending_context or {}), conv.title, None

            existing = (
                await session.execute(
                    select(CopilotMessageOperation).where(
                        CopilotMessageOperation.conversation_id == conversation_id,
                        CopilotMessageOperation.owner_actor_id == actor.actor_id,
                        CopilotMessageOperation.operation_id == operation_id,
                    )
                )
            ).scalar_one()

            if existing.request_hash != request_hash:
                raise CopilotOperationConflictError(
                    "IDEMPOTENCY_KEY_CONFLICT",
                    "operation_id was already used with different message content.",
                )

            if existing.status == "IN_PROGRESS":
                raise CopilotOperationConflictError(
                    "OPERATION_IN_PROGRESS",
                    "A submission with this operation_id is currently in progress.",
                )

            if existing.status == "UNCERTAIN":
                raise CopilotOperationConflictError(
                    "OPERATION_UNCERTAIN",
                    "Previous submission with this operation_id ended in an uncertain state; manual verification required before retrying.",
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

            incident: Incident | None = None
            if existing.incident_id is not None:
                incident = (
                    await session.execute(
                        select(Incident).where(Incident.id == existing.incident_id)
                    )
                ).scalar_one_or_none()
            return (
                None,
                dict(conv.pending_context or {}),
                conv.title,
                (conv, user_msg, asst_msg, incident, existing.status),
            )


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
) -> tuple[CopilotConversation, CopilotMessage, CopilotMessage, Incident | None, str, str, bool]:
    """Handle one natural-language turn with durable PG idempotency and pre-LLM guards.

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

    # Step 1: Atomically claim durable idempotency record & check ownership
    op_pk, pending_ctx, current_title, replay = await _claim_operation(
        orch.session_factory,
        conversation_id=conversation_id,
        actor=actor,
        operation_id=effective_op_id,
        request_hash=request_hash,
    )
    if replay is not None:
        r_conv, r_user, r_asst, r_inc, r_status = replay
        return r_conv, r_user, r_asst, r_inc, effective_op_id, r_status, True
    assert op_pk is not None

    authorized_services = get_authorized_services(skill_registry, settings)
    incident_launch_attempted = False
    launched_incident_id: UUID | None = None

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
                conv_u, user_m, asst_m = await _append_turn(
                    orch.session_factory,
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
                conv_u, user_m, asst_m = await _append_turn(
                    orch.session_factory,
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
                conv_u, user_m, asst_m = await _append_turn(
                    orch.session_factory,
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
                conv_u, user_m, asst_m = await _append_turn(
                    orch.session_factory,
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
                conv_u, user_m, asst_m = await _append_turn(
                    orch.session_factory,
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
                conv_u, user_m, asst_m = await _append_turn(
                    orch.session_factory,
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
                    conv_u, user_m, asst_m = await _append_turn(
                        orch.session_factory,
                        conversation_id=conversation_id,
                        actor=actor,
                        user_content=cleaned,
                        assistant_role_msg_type="refusal",
                        assistant_content=f"已拦截：Runbook 诊断工具 `{tool_name}` 非 READ_ONLY 权限。",
                        assistant_metadata={"code": "NON_READONLY_TOOL_DENIED", "tool_name": tool_name},
                        new_status="ACTIVE",
                        new_pending_context={},
                        operation_pk=op_pk,
                        operation_status="COMPLETED",
                    )
                    return conv_u, user_m, asst_m, None, effective_op_id, "COMPLETED", False

            # Step 4: Force service_name to user-specified authorized service (never let LLM substitute)
            # Constrain LLM-suggested A2A peer and skill strictly to trusted registries.
            # Propagate ONLY allowlisted metadata into team-shared Incident/Trace/Outbox records.
            # Private raw query and LLM summary stay strictly inside the owner's CopilotMessage.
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
            incident_launch_attempted = True
            incident = await orch.confirm_nl_incident(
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
            )
            launched_incident_id = incident.id

            span.set_attribute("copilot.outcome", "incident_launched")
            span.set_attribute("incident.id", str(incident.id))

            plan_text = (
                f"已生成只读排障计划并提交现有 Worker 执行诊断。\n"
                f"• 目标服务：{explicit_service}\n"
                f"• 故障类型：{matched_skill.fault_type}（{draft.severity}）\n"
                f"• 匹配 Runbook：{matched_skill.skill_id}\n"
                f"• 计划只读工具：{', '.join(planned_tools)}\n"
                f"• 安全约束：若需要高危处置，任务将进入 PENDING_APPROVAL 等待人工审批。"
            )
            new_title = f"{explicit_service} · {matched_skill.fault_type}" if current_title == "新排障会话" else None
            conv_u, user_m, asst_m = await _append_turn(
                orch.session_factory,
                conversation_id=conversation_id,
                actor=actor,
                user_content=cleaned,
                assistant_role_msg_type="plan",
                assistant_content=plan_text,
                assistant_metadata={
                    "incident_id": str(incident.id),
                    "fault_type": matched_skill.fault_type,
                    "service_name": explicit_service,
                    "matched_runbook": matched_skill.skill_id,
                    "severity": draft.severity,
                    "read_only_tools": planned_tools,
                    "plan_summary": draft.parsed_summary,
                    "approval_policy": "HIGH_RISK_WRITE requires human SRE_APPROVER approval",
                },
                new_status="DIAGNOSING",
                new_pending_context={},
                incident_id=incident.id,
                new_title=new_title,
                operation_pk=op_pk,
                operation_status="COMPLETED",
            )
            return conv_u, user_m, asst_m, incident, effective_op_id, "COMPLETED", False
    except Exception as exc:
        target_status = "UNCERTAIN" if incident_launch_attempted else "FAILED"
        target_code = "POST_LAUNCH_FINALIZATION_ERROR" if incident_launch_attempted else "INTERNAL_ERROR"
        await _mark_operation_status(
            orch.session_factory,
            operation_pk=op_pk,
            status=target_status,
            error_code=target_code,
            error_detail=type(exc).__name__,
            incident_id=launched_incident_id,
        )
        raise
