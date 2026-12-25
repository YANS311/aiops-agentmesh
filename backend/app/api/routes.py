from collections import deque
from datetime import datetime, timezone
import asyncio
import base64
import hashlib
import hmac
import ipaddress
import json
import logging
import re
import time
from typing import Any, Literal
from urllib.parse import urlparse
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy import or_, select, text

from app.a2a.client import A2AClientError
from app.a2a.models import AgentCard, AgentCapabilities, AgentSkillCard
from app.agents.reconciliation import reconcile_post_restore_state
from app.agents.tools import PolicyViolationError
from app.agents.write_gate import assert_writes_allowed, get_write_stop_state, set_write_stop_state
from app.api.pagination import PaginatedResponse, paginate_query
from app.agents.orchestrator import (
    TERMINAL_INCIDENT_STATUSES,
    AIOpsOrchestrator,
    ApprovalExpiredError,
    ConflictStateError,
    ExecutionInProgressError,
    FailClosedBlockedError,
    IncidentNotFoundError,
    PlanHashMismatchError,
    serialize_trace_event,
)
from app.api.schemas import (
    A2APeerDiscoverRequest,
    A2APeerDiscoverResponse,
    A2APeerOut,
    A2APeerRegisterRequest,
    A2APeerToggleRequest,
    ActorOut,
    AlertmanagerItemResult,
    AlertmanagerWebhookPayload,
    AlertmanagerWebhookResponse,
    ApprovalDecisionRequest,
    DLQItemOut,
    DLQListResponse,
    DLQReplayResponse,
    CopilotCapabilitiesOut,
    CopilotConversationCreateRequest,
    CopilotConversationDetailOut,
    CopilotConversationSummaryOut,
    CopilotMessageCreateRequest,
    CopilotMessageOut,
    CopilotOperationReconcileRequest,
    CopilotOperationReconcileResponse,
    CopilotTurnResponse,
    GuidanceConnectionOut,
    GuidanceDependencyStatus,
    HealthResponse,
    IncidentDetailOut,
    IncidentObservabilityOut,
    IncidentSummaryOut,
    InjectIncidentRequest,
    NLConfirmRequest,
    NLParseRequest,
    NLParseResponse,
    ObservabilityLogEntryOut,
    ObservabilitySpanOut,
    SkillOut,
    TraceEventOut,
    TrajectoryOut,
)
from app.auth.rbac import Actor, require_authenticated, require_sre_approver
from app.db.models import A2APeer, AgentTask, Incident, OutboxEvent, RemediationApproval, TraceEvent
from app.db.repositories import append_trace_event
from app.observability.clients import (
    LokiClient,
    TempoClient,
    build_grafana_trace_url,
    extract_trace_id_from_traceparent,
)
from app.observability.metrics import FAIL_CLOSED_BLOCKS_TOTAL
from app.db.repositories import (
    get_incident_full,
    get_trajectory_by_incident,
    list_incidents,
    list_trace_events,
    list_trajectories,
)
from app.redis_bus.events import incident_events_stream

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["aiops"])


def _get_orchestrator(request: Request) -> AIOpsOrchestrator:
    return request.app.state.orchestrator


@router.get("/health/live")
async def health_live() -> dict[str, str]:
    """Process liveness probe (zero external dependencies; Redis/DB outage never restarts API)."""
    return {"status": "alive"}


@router.get("/health/ready")
async def health_ready(request: Request) -> dict[str, Any]:
    """Business readiness probe: PostgreSQL 16 is required; Redis degradation is non-fatal."""
    session_factory = request.app.state.session_factory
    redis_bus = request.app.state.redis_bus
    try:
        async with session_factory() as session:
            await session.execute(text("SELECT 1"))
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {type(exc).__name__}") from exc

    try:
        redis_ok = bool(await redis_bus.ping())
    except Exception:
        redis_ok = False

    return {
        "status": "ok" if redis_ok else "degraded",
        "postgres": "ok",
        "redis": "ok" if redis_ok else "degraded",
        "degraded_features": [] if redis_ok else ["sse_stream", "blackboard_cache"],
    }


@router.get("/health", response_model=HealthResponse)
async def health_check(request: Request) -> HealthResponse:
    session_factory = request.app.state.session_factory
    redis_bus = request.app.state.redis_bus
    async with session_factory() as session:
        await session.execute(text("SELECT 1"))
    try:
        redis_ok = bool(await redis_bus.ping())
    except Exception:
        redis_ok = False
    return HealthResponse(
        status="ok" if redis_ok else "degraded",
        postgres="ok",
        redis="ok" if redis_ok else "degraded",
    )


@router.get("/safety/write-stop")
async def get_emergency_write_stop(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> dict[str, Any]:
    return await get_write_stop_state(request.app.state.session_factory)


@router.post("/safety/write-stop")
async def toggle_emergency_write_stop(
    body: dict[str, Any],
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> dict[str, Any]:
    enabled = bool(body.get("enabled", True))
    reason = str(body.get("reason") or "")
    return await set_write_stop_state(
        request.app.state.session_factory,
        enabled=enabled,
        actor_id=actor.actor_id,
        reason=reason,
    )


@router.post("/reliability/reconcile")
async def trigger_post_restore_reconciliation(
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> dict[str, Any]:
    """Post-restore authoritative PG16 task & outbox reconciliation (SRE_APPROVER only)."""
    report = await reconcile_post_restore_state(
        request.app.state.session_factory,
        request.app.state.redis_bus,
        actor_id=actor.actor_id,
    )
    orch = _get_orchestrator(request)
    orch.outbox_relay.notify()
    if report["readonly_tasks_requeued"] > 0:
        orch.notify_worker()
    return report


@router.get("/auth/me", response_model=ActorOut)
async def get_current_actor(actor: Actor = Depends(require_authenticated)) -> ActorOut:
    return ActorOut(actor_id=actor.actor_id, role=actor.role.value)


_BLOCKED_METADATA_HOSTS = {
    "169.254.169.254",
    "169.254.170.2",
    "100.100.100.200",
    "metadata.google.internal",
    "metadata.goog",
}


def _validate_peer_base_url(raw_url: str, request: Request | None = None) -> str:
    cleaned = raw_url.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        raise HTTPException(
            status_code=400,
            detail="Invalid A2A peer URL: must be http:// or https:// with a valid host.",
        )
    if parsed.username is not None or parsed.password is not None:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="A2A_SSRF_BLOCKED").inc()
        raise HTTPException(
            status_code=400,
            detail="Invalid A2A peer URL: embedded credentials are forbidden.",
        )
    if parsed.query or parsed.fragment:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="A2A_SSRF_BLOCKED").inc()
        raise HTTPException(
            status_code=400,
            detail="Invalid A2A peer URL: query strings and fragments are forbidden.",
        )

    host = parsed.hostname.lower().rstrip(".")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)

    # Always block cloud metadata endpoints and link-local addresses
    if host in _BLOCKED_METADATA_HOSTS:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="A2A_SSRF_BLOCKED").inc()
        raise HTTPException(
            status_code=403,
            detail={"code": "A2A_SSRF_BLOCKED", "message": f"Metadata target {host!r} is forbidden."},
        )
    try:
        ip_obj = ipaddress.ip_address(host)
        if ip_obj.is_link_local or ip_obj.is_multicast or ip_obj.is_unspecified:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="A2A_SSRF_BLOCKED").inc()
            raise HTTPException(
                status_code=403,
                detail={"code": "A2A_SSRF_BLOCKED", "message": f"Link-local/reserved IP {host!r} is forbidden."},
            )
    except ValueError:
        pass

    if request is not None:
        settings = request.app.state.settings
        allowed_hosts = set(settings.parsed_a2a_allowed_hosts())
        for env_u in getattr(request.app.state, "a2a_peer_urls", []) or []:
            ep = urlparse(str(env_u))
            if ep.hostname:
                allowed_hosts.add(ep.hostname.lower().rstrip("."))
        allowed_ports = settings.parsed_a2a_allowed_ports()

        host_allowed = any(
            host == allowed or (allowed.startswith(".") and host.endswith(allowed))
            for allowed in allowed_hosts
        )
        if not host_allowed:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="A2A_SSRF_BLOCKED").inc()
            logger.warning("Security audit: A2A SSRF guard blocked unauthorized host=%s", host)
            raise HTTPException(
                status_code=403,
                detail={
                    "code": "A2A_SSRF_BLOCKED",
                    "message": f"Host {host!r} is not in the authorized A2A_ALLOWED_HOSTS allowlist.",
                },
            )
        if allowed_ports and port not in allowed_ports:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="A2A_SSRF_BLOCKED").inc()
            logger.warning("Security audit: A2A SSRF guard blocked unauthorized port=%s host=%s", port, host)
            raise HTTPException(
                status_code=403,
                detail={
                    "code": "A2A_SSRF_BLOCKED",
                    "message": f"Port {port} is not in the authorized A2A_ALLOWED_PORTS allowlist.",
                },
            )
    return cleaned


_URL_CRED_RE = re.compile(r"(://[^:/@\s]+:)([^@\s]+)(@)")


def _redact_probe_error(message: str) -> str:
    """Defense-in-depth: strip URL userinfo passwords and cap length of adapter error text."""
    return _URL_CRED_RE.sub(r"\1***\3", message)[:300]


@router.post("/a2a/peers/discover", response_model=A2APeerDiscoverResponse)
async def discover_a2a_peer(
    body: A2APeerDiscoverRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> A2APeerDiscoverResponse:
    base_url = _validate_peer_base_url(body.base_url, request)
    a2a_client = request.app.state.a2a_client
    try:
        card = await a2a_client.discover_agent_card(base_url, use_cache=False)
    except A2AClientError as exc:
        raise HTTPException(
            status_code=502,
            detail={"code": exc.code, "message": exc.message},
        ) from exc
    return A2APeerDiscoverResponse(base_url=base_url, card=card.model_dump(mode="json"))


@router.post("/a2a/guidance/test-connection", response_model=GuidanceConnectionOut)
async def test_guidance_connection(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> GuidanceConnectionOut:
    """Backend-proxied read-only connectivity probe of the guidance-a2a-adapter.

    Credentials stay in the adapter's local environment; this endpoint only surfaces
    configured-flags, availability, RTT and a redacted error summary.
    """
    a2a_client = request.app.state.a2a_client
    candidate_urls: list[str] = list(request.app.state.a2a_peer_urls or [])
    async with request.app.state.session_factory() as session:
        db_urls = (
            await session.execute(select(A2APeer.base_url).where(A2APeer.enabled.is_(True)))
        ).scalars().all()
    for u in db_urls:
        norm = u.strip().rstrip("/")
        if norm and norm not in candidate_urls:
            candidate_urls.append(norm)

    found = await a2a_client.find_peer_for_skill(candidate_urls, "diagnose_neo4j_cypher")
    if found is None:
        return GuidanceConnectionOut(
            peer_found=False,
            error="No reachable A2A peer advertises `diagnose_neo4j_cypher` (guidance adapter not registered/online).",
        )
    peer_url, card = found

    try:
        data = await a2a_client.get_connectivity(peer_url)
    except A2AClientError as exc:
        return GuidanceConnectionOut(
            peer_found=True, peer_name=card.name, error=f"{exc.code}: {exc.message}"
        )

    def _dep(raw: Any, configured: bool) -> GuidanceDependencyStatus:
        raw = raw if isinstance(raw, dict) else {}
        rtt = raw.get("rtt_ms")
        err = raw.get("error")
        return GuidanceDependencyStatus(
            configured=configured,
            probed=bool(raw.get("probed", False)),
            available=raw.get("available") if isinstance(raw.get("available"), bool) else None,
            rtt_ms=float(rtt) if isinstance(rtt, (int, float)) else None,
            error=_redact_probe_error(str(err)) if err else None,
        )

    adv_configured = bool(data.get("rag_health_configured") or data.get("rag_metrics_configured"))
    return GuidanceConnectionOut(
        peer_found=True,
        peer_name=card.name,
        adapter_mode=str(data.get("adapter_mode") or "") or None,
        neo4j=_dep(data.get("neo4j"), bool(data.get("neo4j_configured"))),
        advisor=_dep(data.get("advisor"), adv_configured),
        rag_health_configured=bool(data.get("rag_health_configured")),
        rag_metrics_configured=bool(data.get("rag_metrics_configured")),
        neo4j_password_configured=bool(data.get("neo4j_password_configured")),
        note=str(data["note"]) if data.get("note") else None,
    )


@router.post("/a2a/peers", response_model=A2APeerOut, status_code=status.HTTP_201_CREATED)
async def register_a2a_peer(
    body: A2APeerRegisterRequest,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> A2APeerOut:
    base_url = _validate_peer_base_url(body.base_url, request)
    a2a_client = request.app.state.a2a_client
    try:
        card = await a2a_client.discover_agent_card(base_url, use_cache=False)
    except A2AClientError as exc:
        raise HTTPException(
            status_code=502,
            detail={"code": exc.code, "message": exc.message},
        ) from exc

    card_dict = card.model_dump(mode="json")
    async with request.app.state.session_factory() as session:
        async with session.begin():
            existing = (
                await session.execute(select(A2APeer).where(A2APeer.base_url == base_url))
            ).scalar_one_or_none()
            if existing is not None:
                existing.name = card.name
                existing.description = card.description
                existing.version = card.version
                existing.agent_card = card_dict
                existing.enabled = body.enabled
                existing.created_by = actor.actor_id
                peer = existing
            else:
                peer = A2APeer(
                    base_url=base_url,
                    name=card.name,
                    description=card.description,
                    version=card.version,
                    agent_card=card_dict,
                    enabled=body.enabled,
                    created_by=actor.actor_id,
                )
                session.add(peer)
            await session.flush()
            await session.refresh(peer)

    return A2APeerOut(
        id=peer.id,
        base_url=peer.base_url,
        status="ONLINE" if peer.enabled else "DISABLED",
        enabled=peer.enabled,
        source="db",
        card=peer.agent_card,
        error=None,
        created_by=peer.created_by,
        created_at=peer.created_at,
    )


@router.get("/a2a/peers", response_model=list[A2APeerOut])
async def list_a2a_peers(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> list[A2APeerOut]:
    a2a_client = request.app.state.a2a_client
    env_urls: list[str] = request.app.state.a2a_peer_urls

    async with request.app.state.session_factory() as session:
        db_peers = (
            await session.execute(select(A2APeer).order_by(A2APeer.created_at.desc()))
        ).scalars().all()

    results: list[A2APeerOut] = []
    seen_urls: set[str] = set()

    for p in db_peers:
        seen_urls.add(p.base_url.rstrip("/"))
        peer_status = "DISABLED"
        error_msg: str | None = None
        card_data = p.agent_card
        if p.enabled:
            try:
                live_card = await a2a_client.discover_agent_card(p.base_url, use_cache=True)
                card_data = live_card.model_dump(mode="json")
                peer_status = "ONLINE"
            except A2AClientError as exc:
                peer_status = "UNREACHABLE"
                error_msg = exc.message
        results.append(
            A2APeerOut(
                id=p.id,
                base_url=p.base_url,
                status=peer_status,
                enabled=p.enabled,
                source="db",
                card=card_data,
                error=error_msg,
                created_by=p.created_by,
                created_at=p.created_at,
            )
        )

    remaining_env = [u for u in env_urls if u.strip().rstrip("/") not in seen_urls]
    if remaining_env:
        discovered = await a2a_client.discover_peers(remaining_env, use_cache=True)
        for item in discovered:
            results.append(
                A2APeerOut(
                    id=None,
                    base_url=item.base_url,
                    status=item.status,
                    enabled=True,
                    source="env",
                    card=item.card.model_dump(mode="json") if item.card else None,
                    error=item.error,
                )
            )
    return results


@router.patch("/a2a/peers/{peer_id}", response_model=A2APeerOut)
async def toggle_a2a_peer(
    peer_id: UUID,
    body: A2APeerToggleRequest,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> A2APeerOut:
    async with request.app.state.session_factory() as session:
        async with session.begin():
            peer = (
                await session.execute(select(A2APeer).where(A2APeer.id == peer_id))
            ).scalar_one_or_none()
            if peer is None:
                raise HTTPException(status_code=404, detail="A2A peer not found")
            peer.enabled = body.enabled
            await session.flush()
            await session.refresh(peer)
    return A2APeerOut(
        id=peer.id,
        base_url=peer.base_url,
        status="ONLINE" if peer.enabled else "DISABLED",
        enabled=peer.enabled,
        source="db",
        card=peer.agent_card,
        created_by=peer.created_by,
        created_at=peer.created_at,
    )


@router.delete("/a2a/peers/{peer_id}")
async def delete_a2a_peer(
    peer_id: UUID,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> dict[str, str]:
    async with request.app.state.session_factory() as session:
        async with session.begin():
            peer = (
                await session.execute(select(A2APeer).where(A2APeer.id == peer_id))
            ).scalar_one_or_none()
            if peer is None:
                raise HTTPException(status_code=404, detail="A2A peer not found")
            await session.delete(peer)
    return {"status": "deleted", "id": str(peer_id)}


@router.get("/skills", response_model=list[SkillOut])
async def get_skills(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> list[SkillOut]:
    skills = request.app.state.skill_registry.list_skills()
    return [
        SkillOut(
            skill_id=s.skill_id,
            fault_type=s.fault_type,
            title=s.title,
            description=s.description.strip(),
            default_severity=s.default_severity,
            default_service=s.default_service,
            diagnostic_tools={
                "log_agent": s.diagnostic_tools.log_agent,
                "db_agent": s.diagnostic_tools.db_agent,
            },
            remediation_tool=s.remediation.tool_name,
            risk_level=s.remediation.risk_level,
        )
        for s in skills
    ]


async def _load_routing_allowlist(request: Request, session: Any) -> Any:
    from app.copilot.redaction import load_trusted_routing_allowlist

    return await load_trusted_routing_allowlist(
        session, getattr(request.app.state, "skill_registry", None)
    )


def _incident_validation_context(incident: Incident, allowlist: Any) -> dict[str, Any]:
    from app.copilot.redaction import is_copilot_incident

    return {
        "is_copilot_incident": is_copilot_incident(incident),
        "trusted_routing": allowlist,
    }


def _assert_incident_team_access(incident_team_id: str, actor: Actor) -> None:
    """Enforce single-team shared Incident boundary (fail-closed HTTP 403 cross-team)."""
    if incident_team_id != actor.team_id:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="CROSS_TEAM_ACCESS_DENIED").inc()
        logger.warning(
            "Cross-team access blocked: actor=%s actor_team=%s resource_team=%s",
            actor.actor_id,
            actor.team_id,
            incident_team_id,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "CROSS_TEAM_ACCESS_DENIED",
                "message": "Access denied: resource belongs to another team.",
            },
        )


async def _ensure_incident_team_or_404(
    session_factory: Any, incident_id: UUID, actor: Actor
) -> str:
    async with session_factory() as session:
        team_id = (
            await session.execute(select(Incident.team_id).where(Incident.id == incident_id))
        ).scalar_one_or_none()
    if team_id is None:
        raise HTTPException(status_code=404, detail="Incident not found")
    _assert_incident_team_access(str(team_id), actor)
    return str(team_id)


@router.post("/incidents/inject", response_model=IncidentSummaryOut, status_code=status.HTTP_201_CREATED)
async def inject_incident(
    body: InjectIncidentRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> IncidentSummaryOut:
    if not bool(getattr(request.app.state, "enable_fault_injection", False)):
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="FAULT_INJECTION_DISABLED").inc()
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "FAULT_INJECTION_DISABLED",
                "message": "Fault injection endpoint is disabled (ENABLE_FAULT_INJECTION=false).",
            },
        )
    orch = _get_orchestrator(request)
    incident = await orch.inject_incident(
        fault_type=body.fault_type,
        title=body.title,
        severity=body.severity,
        service_name=body.service_name,
        alert_payload=body.alert_payload,
        idempotency_key=body.idempotency_key,
        team_id=actor.team_id,
    )
    return IncidentSummaryOut.model_validate(incident)


@router.post("/incidents/nl/parse", response_model=NLParseResponse)
async def parse_nl_incident_intent(
    body: NLParseRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> NLParseResponse:
    orch = _get_orchestrator(request)
    peers = await list_a2a_peers(request, actor)
    available_peers = [
        {"base_url": p.base_url, "card": p.card}
        for p in peers
        if p.enabled and p.card is not None
    ]
    draft = await orch.llm.parse_nl_incident(
        query=body.query,
        skills=request.app.state.skill_registry.list_skills(),
        available_peers=available_peers,
    )
    return NLParseResponse(
        query=body.query,
        fault_type=draft.fault_type,
        service_name=draft.service_name,
        matched_runbook=draft.matched_runbook,
        target_a2a_peer=draft.target_a2a_peer,
        suggested_skill=draft.suggested_skill,
        severity=draft.severity,
        parsed_summary=draft.parsed_summary,
    )


@router.post("/incidents/nl/confirm", response_model=IncidentSummaryOut, status_code=status.HTTP_201_CREATED)
async def confirm_nl_incident_intent(
    body: NLConfirmRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> IncidentSummaryOut:
    orch = _get_orchestrator(request)
    incident = await orch.confirm_nl_incident(
        query=body.query,
        fault_type=body.fault_type,
        service_name=body.service_name,
        matched_runbook=body.matched_runbook,
        target_a2a_peer=body.target_a2a_peer,
        suggested_skill=body.suggested_skill,
        severity=body.severity,
        parsed_summary=body.parsed_summary,
        team_id=actor.team_id,
    )
    return IncidentSummaryOut.model_validate(incident)


def _infer_fault_type(labels: dict[str, str]) -> str:
    explicit = labels.get("fault_type", "").strip()
    if explicit:
        return explicit
    alertname = labels.get("alertname", "").lower()
    if "neo4j" in alertname or "cypher" in alertname:
        return "guidance_neo4j_slow_cypher"
    if "rag" in alertname or "recall" in alertname:
        return "guidance_rag_retrieval_degradation"
    if "redis" in alertname or "cache" in alertname or "stampede" in alertname:
        return "redis_cache_stampede"
    if "lock" in alertname or "slow" in alertname:
        return "slow_sql_lock_contention"
    return "db_connection_pool_exhausted"


def _normalize_severity(raw: str | None) -> str | None:
    if not raw:
        return None
    upper = raw.strip().upper()
    if upper in {"P0", "P1", "P2", "P3"}:
        return upper
    mapping = {"CRITICAL": "P0", "HIGH": "P0", "WARNING": "P1", "MEDIUM": "P2", "INFO": "P3"}
    return mapping.get(upper, "P1")


def _verify_alertmanager_auth(
    raw_body: bytes,
    signature_header: str,
    authorization_header: str,
    secret: str,
) -> None:
    sig = (signature_header or "").strip()
    auth = (authorization_header or "").strip()

    if sig:
        provided = sig[7:].strip() if sig.lower().startswith("sha256=") else sig
        expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(provided.lower(), expected.lower()):
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="WEBHOOK_SIGNATURE_INVALID").inc()
            logger.warning("Security audit: Alertmanager webhook HMAC-SHA256 verification failed")
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={
                    "code": "WEBHOOK_SIGNATURE_INVALID",
                    "message": "Invalid X-Alertmanager-Signature HMAC-SHA256 digest.",
                },
            )
        return

    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
        if not token or not hmac.compare_digest(token, secret):
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="WEBHOOK_SIGNATURE_INVALID").inc()
            logger.warning("Security audit: Alertmanager webhook Bearer token verification failed")
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={
                    "code": "WEBHOOK_SIGNATURE_INVALID",
                    "message": "Invalid Alertmanager Authorization Bearer token.",
                },
            )
        return

    if auth.lower().startswith("basic "):
        encoded = auth[6:].strip()
        try:
            decoded = base64.b64decode(encoded).decode("utf-8")
            _, password = decoded.split(":", 1)
        except Exception:
            password = ""
        if not password or not hmac.compare_digest(password, secret):
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="WEBHOOK_SIGNATURE_INVALID").inc()
            logger.warning("Security audit: Alertmanager webhook Basic Auth verification failed")
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={
                    "code": "WEBHOOK_SIGNATURE_INVALID",
                    "message": "Invalid Alertmanager Authorization Basic credential.",
                },
            )
        return

    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="WEBHOOK_SIGNATURE_MISSING").inc()
    logger.warning("Alertmanager webhook rejected: missing signature, bearer, or basic credentials")
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail={
            "code": "WEBHOOK_SIGNATURE_MISSING",
            "message": "Missing X-Alertmanager-Signature or Authorization (Bearer/Basic) credential.",
        },
    )


def _enforce_webhook_rate_limit(request: Request) -> None:
    limit = int(getattr(request.app.state.settings, "webhook_rate_limit_per_minute", 0) or 0)
    if limit <= 0:
        return
    buckets = getattr(request.app.state, "_webhook_rate_buckets", None)
    if buckets is None:
        buckets = {}
        request.app.state._webhook_rate_buckets = buckets
    client_key = request.client.host if request.client else "unknown"
    now = time.monotonic()
    q: deque[float] = buckets.setdefault(client_key, deque())
    cutoff = now - 60.0
    while q and q[0] < cutoff:
        q.popleft()
    if len(q) >= limit:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="WEBHOOK_RATE_LIMITED").inc()
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={
                "code": "WEBHOOK_RATE_LIMITED",
                "message": f"Alertmanager webhook rate limit exceeded ({limit}/min).",
            },
        )
    q.append(now)


@router.post("/webhooks/alertmanager", response_model=AlertmanagerWebhookResponse)
async def alertmanager_webhook(request: Request) -> AlertmanagerWebhookResponse:
    raw_body = await request.body()
    secret = request.app.state.settings.alertmanager_webhook_secret
    _verify_alertmanager_auth(
        raw_body,
        request.headers.get("x-alertmanager-signature", ""),
        request.headers.get("authorization", ""),
        secret,
    )
    _enforce_webhook_rate_limit(request)
    try:
        body = AlertmanagerWebhookPayload.model_validate_json(raw_body)
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Invalid Alertmanager payload: {exc}") from exc

    orch = _get_orchestrator(request)
    results: list[AlertmanagerItemResult] = []
    for alert in body.alerts:
        merged_labels = {**body.commonLabels, **alert.labels}
        merged_annotations = {**body.commonAnnotations, **alert.annotations}
        fingerprint = (alert.fingerprint or "").strip()
        if not fingerprint:
            canonical = json.dumps(merged_labels, sort_keys=True, ensure_ascii=False)
            fingerprint = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]

        if alert.status.strip().lower() == "resolved":
            results.append(
                AlertmanagerItemResult(
                    fingerprint=fingerprint,
                    incident_id=None,
                    action="ignored_resolved",
                    dedup_count=0,
                    incident_status=None,
                )
            )
            continue

        fault_type = _infer_fault_type(merged_labels)
        severity = _normalize_severity(merged_labels.get("severity"))
        service_name = merged_labels.get("service") or merged_labels.get("instance")
        title = merged_annotations.get("summary") or merged_labels.get("alertname")

        incident, action = await orch.ingest_alertmanager_alert(
            fingerprint=fingerprint,
            fault_type=fault_type,
            title=title,
            severity=severity,
            service_name=service_name,
            alert_payload={
                "source": "alertmanager",
                "receiver": body.receiver,
                "labels": merged_labels,
                "annotations": merged_annotations,
                "startsAt": alert.startsAt,
                "generatorURL": alert.generatorURL,
            },
        )
        results.append(
            AlertmanagerItemResult(
                fingerprint=fingerprint,
                incident_id=incident.id,
                action=action,
                dedup_count=incident.dedup_count,
                incident_status=incident.status,
            )
        )

    return AlertmanagerWebhookResponse(status="ok", processed=len(results), results=results)


@router.get("/incidents", response_model=list[IncidentSummaryOut])
async def get_incidents(
    request: Request,
    fault_type: str | None = Query(default=None),
    blackboard_contains: str | None = Query(default=None),
    actor: Actor = Depends(require_authenticated),
) -> list[IncidentSummaryOut]:
    parsed_bb: dict[str, Any] | None = None
    if blackboard_contains:
        try:
            parsed_bb = json.loads(blackboard_contains)
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid blackboard_contains JSON: {exc}") from exc

    async with request.app.state.session_factory() as session:
        rows = await list_incidents(
            session,
            fault_type=fault_type,
            blackboard_contains=parsed_bb,
            team_id=actor.team_id,
        )
        allowlist = await _load_routing_allowlist(request, session)
    return [
        IncidentSummaryOut.model_validate(
            r, context=_incident_validation_context(r, allowlist)
        )
        for r in rows
    ]


_INCIDENT_SORT_COLUMNS = {
    "created_at": Incident.created_at,
    "updated_at": Incident.updated_at,
    "severity": Incident.severity,
    "status": Incident.status,
}


@router.get("/incidents/paged", response_model=PaginatedResponse[IncidentSummaryOut])
async def get_incidents_paged(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
    status_filter: str | None = Query(default=None, alias="status"),
    fault_type: str | None = Query(default=None),
    q: str | None = Query(default=None, max_length=128),
    sort_by: Literal["created_at", "updated_at", "severity", "status"] = Query(default="created_at"),
    sort_order: Literal["asc", "desc"] = Query(default="desc"),
    _actor: Actor = Depends(require_authenticated),
) -> PaginatedResponse[IncidentSummaryOut]:
    stmt = select(Incident).where(Incident.team_id == _actor.team_id)
    if status_filter and status_filter.strip():
        stmt = stmt.where(Incident.status == status_filter.strip())
    if fault_type and fault_type.strip():
        stmt = stmt.where(Incident.fault_type == fault_type.strip())
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        stmt = stmt.where(
            or_(
                Incident.title.ilike(pattern),
                Incident.service_name.ilike(pattern),
                Incident.fault_type.ilike(pattern),
            )
        )

    sort_col = _INCIDENT_SORT_COLUMNS[sort_by]
    if sort_order == "asc":
        stmt = stmt.order_by(sort_col.asc(), Incident.id.asc())
    else:
        stmt = stmt.order_by(sort_col.desc(), Incident.id.desc())

    async with request.app.state.session_factory() as session:
        rows, total, total_pages = await paginate_query(
            session, stmt, page=page, page_size=page_size
        )
        allowlist = await _load_routing_allowlist(request, session)
    return PaginatedResponse(
        items=[
            IncidentSummaryOut.model_validate(
                r, context=_incident_validation_context(r, allowlist)
            )
            for r in rows
        ],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.get("/traces/paged", response_model=PaginatedResponse[TraceEventOut])
async def get_traces_paged(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    incident_id: UUID | None = Query(default=None),
    event_type: str | None = Query(default=None),
    q: str | None = Query(default=None, max_length=128),
    sort_order: Literal["asc", "desc"] = Query(default="desc"),
    _actor: Actor = Depends(require_authenticated),
) -> PaginatedResponse[TraceEventOut]:
    from app.copilot.redaction import is_copilot_incident

    stmt = (
        select(TraceEvent)
        .join(Incident, Incident.id == TraceEvent.incident_id)
        .where(Incident.team_id == _actor.team_id)
    )
    if incident_id is not None:
        stmt = stmt.where(TraceEvent.incident_id == incident_id)
    if event_type and event_type.strip():
        stmt = stmt.where(TraceEvent.event_type == event_type.strip())
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        stmt = stmt.where(
            or_(
                TraceEvent.summary.ilike(pattern),
                TraceEvent.agent_role.ilike(pattern),
                TraceEvent.event_type.ilike(pattern),
            )
        )

    if sort_order == "asc":
        stmt = stmt.order_by(TraceEvent.created_at.asc(), TraceEvent.id.asc())
    else:
        stmt = stmt.order_by(TraceEvent.created_at.desc(), TraceEvent.id.desc())

    async with request.app.state.session_factory() as session:
        rows, total, total_pages = await paginate_query(
            session, stmt, page=page, page_size=page_size
        )
        parent_map: dict[UUID, bool] = {}
        if rows:
            inc_ids = list({r.incident_id for r in rows})
            incs = (
                await session.execute(select(Incident).where(Incident.id.in_(inc_ids)))
            ).scalars().all()
            parent_map = {inc.id: is_copilot_incident(inc) for inc in incs}
        allowlist = await _load_routing_allowlist(request, session)
    return PaginatedResponse(
        items=[
            TraceEventOut.model_validate(
                r,
                context={
                    "is_copilot_incident": parent_map.get(r.incident_id, False),
                    "trusted_routing": allowlist,
                },
            )
            for r in rows
        ],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.get("/incidents/{incident_id}", response_model=IncidentDetailOut)
async def get_incident_detail(
    incident_id: UUID,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> IncidentDetailOut:
    async with request.app.state.session_factory() as session:
        incident = await get_incident_full(session, incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail="Incident not found")
        _assert_incident_team_access(incident.team_id, actor)
        allowlist = await _load_routing_allowlist(request, session)
    return IncidentDetailOut.model_validate(
        incident, context=_incident_validation_context(incident, allowlist)
    )


@router.get("/incidents/{incident_id}/traces", response_model=list[TraceEventOut])
async def get_incident_traces(
    incident_id: UUID,
    request: Request,
    after_id: int = Query(default=0, ge=0),
    actor: Actor = Depends(require_authenticated),
) -> list[TraceEventOut]:
    from app.copilot.redaction import is_copilot_incident

    await _ensure_incident_team_or_404(request.app.state.session_factory, incident_id, actor)
    async with request.app.state.session_factory() as session:
        parent_inc = (
            await session.execute(select(Incident).where(Incident.id == incident_id))
        ).scalar_one()
        is_cop = is_copilot_incident(parent_inc)
        allowlist = await _load_routing_allowlist(request, session)
        traces = await list_trace_events(session, incident_id, after_id=after_id)
    ctx = {"is_copilot_incident": is_cop, "trusted_routing": allowlist}
    return [TraceEventOut.model_validate(t, context=ctx) for t in traces]


@router.get("/incidents/{incident_id}/events")
async def stream_incident_events(
    incident_id: UUID,
    request: Request,
    after_id: int = Query(default=0, ge=0),
    actor: Actor = Depends(require_authenticated),
) -> StreamingResponse:
    session_factory = request.app.state.session_factory
    redis_bus = request.app.state.redis_bus

    await _ensure_incident_team_or_404(session_factory, incident_id, actor)

    header_last_id = request.headers.get("last-event-id")
    parsed_header_id = int(header_last_id) if header_last_id and header_last_id.isdigit() else 0
    resume_after_id = max(after_id, parsed_header_id)

    async def event_generator():
        from app.copilot.redaction import is_copilot_incident, project_copilot_trace_fields

        stream_key = incident_events_stream(incident_id)
        group_name = f"cg:sse:{uuid4().hex}"
        consumer_name = "sse-1"
        # Create Consumer Group BEFORE reading PG16 history so zero stream entries are missed.
        await redis_bus.ensure_consumer_group(stream_key, group_name, start_id="0")
        last_sent_id = resume_after_id

        def _serialize_projected(ev: TraceEvent, is_cop: bool, allowlist: Any) -> dict[str, Any]:
            raw = serialize_trace_event(ev)
            if is_cop:
                safe_sum, safe_pl = project_copilot_trace_fields(
                    event_type=ev.event_type,
                    summary=ev.summary,
                    payload=ev.payload,
                    is_copilot=True,
                    allowlist=allowlist,
                )
                raw["summary"] = safe_sum
                raw["payload"] = safe_pl
            return raw

        is_cop_stream = False
        allowlist_stream: Any = None

        async def _backfill_missed_pg_traces() -> list[tuple[int, dict[str, Any]]]:
            """Authoritative PostgreSQL backfill before emitting terminal `complete`.
            Propagates DB exceptions so `complete` is NEVER falsely emitted on PG failure.
            """
            async with session_factory() as pg_sess:
                missed = await list_trace_events(pg_sess, incident_id, after_id=last_sent_id)
            return [(ev.id, _serialize_projected(ev, is_cop_stream, allowlist_stream)) for ev in missed]

        try:
            async with session_factory() as session:
                parent_inc = (
                    await session.execute(select(Incident).where(Incident.id == incident_id))
                ).scalar_one()
                if isinstance(parent_inc, str):
                    current_status = parent_inc
                else:
                    is_cop_stream = is_copilot_incident(parent_inc)
                    if is_cop_stream:
                        allowlist_stream = await _load_routing_allowlist(request, session)
                    current_status = parent_inc.status
                history = await list_trace_events(session, incident_id, after_id=resume_after_id)

            for ev in history:
                payload = _serialize_projected(ev, is_cop_stream, allowlist_stream)
                last_sent_id = max(last_sent_id, ev.id)
                yield f"id: {ev.id}\nevent: trace\ndata: {json.dumps(payload)}\n\n"

            if current_status in TERMINAL_INCIDENT_STATUSES:
                backlog = await redis_bus.read_group(
                    stream_key, group_name, consumer_name, count=100, block_ms=None
                )
                if backlog:
                    await redis_bus.ack(stream_key, group_name, *(eid for eid, _ in backlog))
                for ev_id, payload in await _backfill_missed_pg_traces():
                    if ev_id > last_sent_id:
                        last_sent_id = ev_id
                        yield f"id: {ev_id}\nevent: trace\ndata: {json.dumps(payload)}\n\n"
                yield f"event: complete\ndata: {json.dumps({'status': current_status})}\n\n"
                return

            while True:
                if await request.is_disconnected():
                    return

                entries = await redis_bus.read_group(
                    stream_key, group_name, consumer_name, count=50, block_ms=1000
                )
                if not entries:
                    async with session_factory() as check_sess:
                        status_now = (
                            await check_sess.execute(
                                select(Incident.status).where(Incident.id == incident_id)
                            )
                        ).scalar_one()
                    # Authoritative PG read ensures progress even if Redis notifications lagged or dropped.
                    for ev_id, payload in await _backfill_missed_pg_traces():
                        if ev_id > last_sent_id:
                            last_sent_id = ev_id
                            yield f"id: {ev_id}\nevent: trace\ndata: {json.dumps(payload)}\n\n"
                    if status_now in TERMINAL_INCIDENT_STATUSES:
                        flush_entries = await redis_bus.read_group(
                            stream_key, group_name, consumer_name, count=100, block_ms=None
                        )
                        if flush_entries:
                            await redis_bus.ack(
                                stream_key, group_name, *(eid for eid, _ in flush_entries)
                            )
                        # Final authoritative PG backfill AFTER observing terminal status.
                        for ev_id, payload in await _backfill_missed_pg_traces():
                            if ev_id > last_sent_id:
                                last_sent_id = ev_id
                                yield f"id: {ev_id}\nevent: trace\ndata: {json.dumps(payload)}\n\n"
                        yield f"event: complete\ndata: {json.dumps({'status': status_now})}\n\n"
                        return
                    yield ": keepalive\n\n"
                    continue

                # Treat Redis Stream entries strictly as wakeup signals (never advance last_sent_id
                # directly from Redis message IDs, which may arrive out-of-order after OutboxRelay backoff).
                terminal_map = {
                    "INCIDENT_RESOLVED": "RESOLVED",
                    "APPROVAL_REJECTED": "REJECTED",
                    "INCIDENT_FAILED": "FAILED",
                }
                terminal_hint_status: str | None = None
                entry_ids_to_ack: list[str] = []
                for entry_id, msg in entries:
                    entry_ids_to_ack.append(entry_id)
                    ev_type = msg.get("event_type")
                    if ev_type in terminal_map:
                        terminal_hint_status = terminal_map[ev_type]

                if entry_ids_to_ack:
                    await redis_bus.ack(stream_key, group_name, *entry_ids_to_ack)

                for pg_ev_id, payload in await _backfill_missed_pg_traces():
                    if pg_ev_id > last_sent_id:
                        last_sent_id = pg_ev_id
                        yield f"id: {pg_ev_id}\nevent: trace\ndata: {json.dumps(payload)}\n\n"

                if terminal_hint_status is not None:
                    async with session_factory() as check_sess:
                        status_now = (
                            await check_sess.execute(
                                select(Incident.status).where(Incident.id == incident_id)
                            )
                        ).scalar_one()
                    # Final PG backfill AFTER confirming terminal state in PostgreSQL.
                    for pg_ev_id, payload in await _backfill_missed_pg_traces():
                        if pg_ev_id > last_sent_id:
                            last_sent_id = pg_ev_id
                            yield f"id: {pg_ev_id}\nevent: trace\ndata: {json.dumps(payload)}\n\n"
                    final_status = (
                        status_now
                        if status_now in TERMINAL_INCIDENT_STATUSES
                        else terminal_hint_status
                    )
                    yield (
                        f"event: complete\n"
                        f"data: {json.dumps({'status': final_status})}\n\n"
                    )
                    return
        finally:
            await redis_bus.destroy_consumer_group(stream_key, group_name)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/incidents/{incident_id}/approve", response_model=IncidentDetailOut)
async def approve_incident(
    incident_id: UUID,
    body: ApprovalDecisionRequest,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> IncidentDetailOut:
    orch = _get_orchestrator(request)
    await _ensure_incident_team_or_404(request.app.state.session_factory, incident_id, actor)
    try:
        incident = await orch.approve_remediation(
            incident_id,
            approved_by=actor.actor_id,
            approved_by_role=actor.role.value,
            comment=body.comment,
        )
    except IncidentNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ExecutionInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "EXECUTION_IN_PROGRESS",
                "message": str(exc),
                "lease_owner": exc.lease_owner,
                "lease_expires_at": exc.lease_expires_at,
            },
        ) from exc
    except ApprovalExpiredError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "APPROVAL_EXPIRED", "message": str(exc)},
        ) from exc
    except PlanHashMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "PLAN_HASH_MISMATCH", "message": str(exc)},
        ) from exc
    except ConflictStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    async with request.app.state.session_factory() as session:
        allowlist = await _load_routing_allowlist(request, session)
    return IncidentDetailOut.model_validate(
        incident, context=_incident_validation_context(incident, allowlist)
    )


@router.post("/incidents/{incident_id}/reject", response_model=IncidentDetailOut)
async def reject_incident(
    incident_id: UUID,
    body: ApprovalDecisionRequest,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> IncidentDetailOut:
    orch = _get_orchestrator(request)
    await _ensure_incident_team_or_404(request.app.state.session_factory, incident_id, actor)
    try:
        incident = await orch.reject_remediation(
            incident_id,
            rejected_by=actor.actor_id,
            rejected_by_role=actor.role.value,
            comment=body.comment,
        )
    except IncidentNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ExecutionInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "EXECUTION_IN_PROGRESS",
                "message": str(exc),
                "lease_owner": exc.lease_owner,
                "lease_expires_at": exc.lease_expires_at,
            },
        ) from exc
    except ApprovalExpiredError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "APPROVAL_EXPIRED", "message": str(exc)},
        ) from exc
    except PlanHashMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "PLAN_HASH_MISMATCH", "message": str(exc)},
        ) from exc
    except ConflictStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    async with request.app.state.session_factory() as session:
        allowlist = await _load_routing_allowlist(request, session)
    return IncidentDetailOut.model_validate(
        incident, context=_incident_validation_context(incident, allowlist)
    )


@router.post("/incidents/{incident_id}/execute", response_model=IncidentDetailOut)
async def execute_incident_remediation(
    incident_id: UUID,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> IncidentDetailOut:
    orch = _get_orchestrator(request)
    await _ensure_incident_team_or_404(request.app.state.session_factory, incident_id, actor)
    try:
        incident = await orch.execute_remediation_direct(
            incident_id,
            actor_id=actor.actor_id,
            actor_role=actor.role.value,
        )
    except IncidentNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ExecutionInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "EXECUTION_IN_PROGRESS",
                "message": str(exc),
                "lease_owner": exc.lease_owner,
                "lease_expires_at": exc.lease_expires_at,
            },
        ) from exc
    except ApprovalExpiredError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "APPROVAL_EXPIRED", "message": str(exc)},
        ) from exc
    except PlanHashMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "PLAN_HASH_MISMATCH", "message": str(exc)},
        ) from exc
    except FailClosedBlockedError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "APPROVAL_REQUIRED_FAIL_CLOSED",
                "message": str(exc),
                "trace_event_id": exc.trace_event.id,
            },
        ) from exc
    async with request.app.state.session_factory() as session:
        allowlist = await _load_routing_allowlist(request, session)
    return IncidentDetailOut.model_validate(
        incident, context=_incident_validation_context(incident, allowlist)
    )


@router.get("/trajectories", response_model=list[TrajectoryOut])
async def get_trajectories(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> list[TrajectoryOut]:
    async with request.app.state.session_factory() as session:
        rows = await list_trajectories(session, team_id=actor.team_id)
    return [TrajectoryOut.model_validate(r) for r in rows]


@router.get("/trajectories/{incident_id}", response_model=TrajectoryOut)
async def get_trajectory(
    incident_id: UUID,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> TrajectoryOut:
    await _ensure_incident_team_or_404(request.app.state.session_factory, incident_id, actor)
    async with request.app.state.session_factory() as session:
        row = await get_trajectory_by_incident(session, incident_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Trajectory not found")
    return TrajectoryOut.model_validate(row)


@router.get("/incidents/{incident_id}/observability", response_model=IncidentObservabilityOut)
async def get_incident_observability(
    incident_id: UUID,
    request: Request,
    include_low_level: bool = Query(default=False),
    actor: Actor = Depends(require_authenticated),
) -> IncidentObservabilityOut:
    """Aggregate Tempo trace spans (business-stage filtered by default) and Loki logs for an incident."""
    async with request.app.state.session_factory() as session:
        incident = (
            await session.execute(select(Incident).where(Incident.id == incident_id))
        ).scalar_one_or_none()
    if incident is None:
        raise HTTPException(status_code=404, detail=f"Incident {incident_id} not found")
    _assert_incident_team_access(incident.team_id, actor)

    trace_ctx = (incident.blackboard or {}).get("_trace_context")
    traceparent = trace_ctx.get("traceparent") if isinstance(trace_ctx, dict) else None
    trace_id = extract_trace_id_from_traceparent(traceparent)

    grafana_public_url = str(getattr(request.app.state, "grafana_public_url", "http://127.0.0.1:3000"))
    if not trace_id:
        return IncidentObservabilityOut(
            incident_id=incident.id,
            trace_id=None,
            grafana_trace_url=None,
            tempo_available=False,
            tempo_error="No W3C trace_id recorded for this incident (OTEL_ENABLED may have been false).",
            loki_available=False,
            loki_error="No W3C trace_id recorded for this incident.",
            include_low_level=include_low_level,
        )

    tempo_client: TempoClient = request.app.state.tempo_client
    loki_client: LokiClient = request.app.state.loki_client
    tempo_res, loki_res = await asyncio.gather(
        tempo_client.get_trace(trace_id),
        loki_client.query_by_trace_id(trace_id),
    )

    all_spans = tempo_res.spans
    business_spans = [sp for sp in all_spans if sp.is_business_stage]
    visible_spans = all_spans if include_low_level else business_spans
    services = sorted({sp.service_name for sp in all_spans})

    return IncidentObservabilityOut(
        incident_id=incident.id,
        trace_id=trace_id,
        grafana_trace_url=build_grafana_trace_url(grafana_public_url, trace_id),
        tempo_available=tempo_res.available,
        tempo_error=tempo_res.error,
        loki_available=loki_res.available,
        loki_error=loki_res.error,
        include_low_level=include_low_level,
        total_spans=tempo_res.total_spans,
        business_span_count=len(business_spans),
        hidden_low_level_spans=max(0, len(all_spans) - len(business_spans)),
        total_duration_ms=tempo_res.total_duration_ms,
        services=services,
        spans=[ObservabilitySpanOut.model_validate(sp.model_dump()) for sp in visible_spans],
        logs=[ObservabilityLogEntryOut.model_validate(e.model_dump()) for e in loki_res.entries],
    )


_SIDE_EFFECT_OUTCOMES = {"VERIFIED", "SIMULATED", "EXECUTED"}
_DLQ_NOT_FOUND_DETAIL = "DLQ item not found"


def _classify_dlq_ownership(
    *,
    item_type: str,
    item_incident_id: UUID,
    incident: Incident | None,
    actor: Actor,
    trace_event: TraceEvent | None = None,
    embedded_payloads: tuple[dict[str, Any] | None, ...] = (),
) -> str:
    """Classify DLQ record ownership strictly (Fail-Closed).

    Returns one of: "authorized", "cross_team", or "anomalous".
    Never raises so list endpoints can quarantine/report anomalous rows
    without masking them via INNER JOIN filters.
    """
    actor_team = (actor.team_id or "").strip()
    if not actor_team:
        return "anomalous"
    if incident is None:
        return "anomalous"
    inc_team = (incident.team_id or "").strip()
    if not inc_team:
        return "anomalous"
    if item_type == "outbox":
        if trace_event is None or trace_event.incident_id != item_incident_id:
            return "anomalous"
    for payload in (*embedded_payloads, incident.alert_payload):
        if isinstance(payload, dict) and "team_id" in payload and payload["team_id"] is not None:
            p_team = str(payload["team_id"]).strip()
            if not p_team or p_team != inc_team:
                return "anomalous"
    if inc_team != actor_team:
        return "cross_team"
    return "authorized"


@router.get("/reliability/dlq", response_model=DLQListResponse)
async def list_dlq_items(
    request: Request,
    item_type: str = Query(default="all", pattern="^(all|outbox|task)$"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    actor: Actor = Depends(require_sre_approver),
) -> DLQListResponse:
    """List team-scoped DEAD_LETTER outbox events and agent tasks (SRE_APPROVER only).

    Uses LEFT OUTER JOIN so orphan or broken-ownership records are explicitly
    detected, quarantined (Fail-Closed), and counted rather than silently masked.
    """
    from app.copilot.redaction import is_copilot_incident, redact_copilot_dlq_error

    items: list[DLQItemOut] = []
    quarantined_orphan_count = 0
    async with request.app.state.session_factory() as session:
        allowlist = await _load_routing_allowlist(request, session)
        if item_type in {"all", "outbox"}:
            outbox_rows = (
                await session.execute(
                    select(OutboxEvent, Incident, TraceEvent)
                    .outerjoin(Incident, Incident.id == OutboxEvent.incident_id)
                    .outerjoin(TraceEvent, TraceEvent.id == OutboxEvent.trace_event_id)
                    .where(OutboxEvent.status == "DEAD_LETTER")
                    .order_by(OutboxEvent.dead_lettered_at.desc().nullslast(), OutboxEvent.id.desc())
                )
            ).all()
            for row, inc, tr in outbox_rows:
                cls = _classify_dlq_ownership(
                    item_type="outbox",
                    item_incident_id=row.incident_id,
                    incident=inc,
                    actor=actor,
                    trace_event=tr,
                    embedded_payloads=(row.payload, tr.payload if tr is not None else None),
                )
                if cls == "anomalous":
                    quarantined_orphan_count += 1
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP").inc()
                    logger.warning(
                        "Quarantined anomalous outbox DLQ item=%s incident=%s actor=%s",
                        row.id,
                        row.incident_id,
                        actor.actor_id,
                    )
                    continue
                if cls != "authorized":
                    continue
                is_cop = is_copilot_incident(inc)
                items.append(
                    DLQItemOut(
                        item_type="outbox",
                        item_id=str(row.id),
                        incident_id=row.incident_id,
                        status=row.status,
                        event_or_role=row.event_type,
                        action_type="OUTBOX_RELAY",
                        retry_count=row.retry_count,
                        last_error=redact_copilot_dlq_error(row.last_error, is_copilot=is_cop, allowlist=allowlist),
                        dead_letter_reason=redact_copilot_dlq_error(row.dead_letter_reason, is_copilot=is_cop, allowlist=allowlist),
                        dead_lettered_at=row.dead_lettered_at,
                        created_at=row.created_at,
                    )
                )

        if item_type in {"all", "task"}:
            task_rows = (
                await session.execute(
                    select(AgentTask, Incident)
                    .outerjoin(Incident, Incident.id == AgentTask.incident_id)
                    .where(
                        (AgentTask.status == "DEAD_LETTER")
                        | (AgentTask.dead_lettered_at.is_not(None))
                    )
                    .order_by(AgentTask.dead_lettered_at.desc().nullslast(), AgentTask.created_at.desc())
                )
            ).all()
            for t, inc in task_rows:
                cls = _classify_dlq_ownership(
                    item_type="task",
                    item_incident_id=t.incident_id,
                    incident=inc,
                    actor=actor,
                    embedded_payloads=(t.input_payload, t.output_payload),
                )
                if cls == "anomalous":
                    quarantined_orphan_count += 1
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP").inc()
                    logger.warning(
                        "Quarantined anomalous task DLQ item=%s incident=%s actor=%s",
                        t.id,
                        t.incident_id,
                        actor.actor_id,
                    )
                    continue
                if cls != "authorized":
                    continue
                is_cop = is_copilot_incident(inc)
                items.append(
                    DLQItemOut(
                        item_type="task",
                        item_id=str(t.id),
                        incident_id=t.incident_id,
                        status=t.status,
                        event_or_role=t.agent_role,
                        action_type=t.action_type,
                        retry_count=t.attempt_count,
                        last_error=redact_copilot_dlq_error(t.error_message, is_copilot=is_cop, allowlist=allowlist),
                        dead_letter_reason=redact_copilot_dlq_error(t.dead_letter_reason, is_copilot=is_cop, allowlist=allowlist),
                        dead_lettered_at=t.dead_lettered_at,
                        created_at=t.created_at,
                    )
                )

    items.sort(
        key=lambda x: x.dead_lettered_at or x.created_at,
        reverse=True,
    )
    total = len(items)
    sliced = items[offset : offset + limit]
    return DLQListResponse(
        total=total,
        limit=limit,
        offset=offset,
        quarantined_orphan_count=quarantined_orphan_count,
        items=sliced,
    )


@router.get("/reliability/dlq/{item_type}/{item_id}", response_model=DLQItemOut)
async def get_dlq_item(
    item_type: str,
    item_id: str,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> DLQItemOut:
    """Fetch a single team-scoped DLQ item detail (uniform 404 anti-enumeration)."""
    if item_type not in {"outbox", "task"}:
        raise HTTPException(status_code=400, detail="item_type must be 'outbox' or 'task'")

    from app.copilot.redaction import is_copilot_incident, redact_copilot_dlq_error

    async with request.app.state.session_factory() as session:
        allowlist = await _load_routing_allowlist(request, session)
        if item_type == "outbox":
            try:
                outbox_pk = int(item_id)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="Invalid outbox item_id") from exc
            row_pair = (
                await session.execute(
                    select(OutboxEvent, Incident, TraceEvent)
                    .outerjoin(Incident, Incident.id == OutboxEvent.incident_id)
                    .outerjoin(TraceEvent, TraceEvent.id == OutboxEvent.trace_event_id)
                    .where(OutboxEvent.id == outbox_pk)
                )
            ).first()
            if row_pair is None:
                raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
            row, inc, tr = row_pair
            cls = _classify_dlq_ownership(
                item_type="outbox",
                item_incident_id=row.incident_id,
                incident=inc,
                actor=actor,
                trace_event=tr,
                embedded_payloads=(row.payload, tr.payload if tr is not None else None),
            )
            if cls == "anomalous":
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP").inc()
                logger.warning("Blocked anomalous outbox DLQ detail item=%s actor=%s", item_id, actor.actor_id)
                raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
            if cls != "authorized" or row.status != "DEAD_LETTER":
                if cls == "cross_team":
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="CROSS_TEAM_ACCESS_DENIED").inc()
                raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
            is_cop = is_copilot_incident(inc)
            return DLQItemOut(
                item_type="outbox",
                item_id=str(row.id),
                incident_id=row.incident_id,
                status=row.status,
                event_or_role=row.event_type,
                action_type="OUTBOX_RELAY",
                retry_count=row.retry_count,
                last_error=redact_copilot_dlq_error(row.last_error, is_copilot=is_cop, allowlist=allowlist),
                dead_letter_reason=redact_copilot_dlq_error(row.dead_letter_reason, is_copilot=is_cop, allowlist=allowlist),
                dead_lettered_at=row.dead_lettered_at,
                created_at=row.created_at,
            )

        try:
            task_pk = UUID(item_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="Invalid task UUID item_id") from exc
        row_pair = (
            await session.execute(
                select(AgentTask, Incident)
                .outerjoin(Incident, Incident.id == AgentTask.incident_id)
                .where(AgentTask.id == task_pk)
            )
        ).first()
        if row_pair is None:
            raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
        t, inc = row_pair
        cls = _classify_dlq_ownership(
            item_type="task",
            item_incident_id=t.incident_id,
            incident=inc,
            actor=actor,
            embedded_payloads=(t.input_payload, t.output_payload),
        )
        if cls == "anomalous":
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP").inc()
            logger.warning("Blocked anomalous task DLQ detail item=%s actor=%s", item_id, actor.actor_id)
            raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
        if cls != "authorized" or (t.status != "DEAD_LETTER" and t.dead_lettered_at is None):
            if cls == "cross_team":
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="CROSS_TEAM_ACCESS_DENIED").inc()
            raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
        is_cop = is_copilot_incident(inc)
        return DLQItemOut(
            item_type="task",
            item_id=str(t.id),
            incident_id=t.incident_id,
            status=t.status,
            event_or_role=t.agent_role,
            action_type=t.action_type,
            retry_count=t.attempt_count,
            last_error=redact_copilot_dlq_error(t.error_message, is_copilot=is_cop, allowlist=allowlist),
            dead_letter_reason=redact_copilot_dlq_error(t.dead_letter_reason, is_copilot=is_cop, allowlist=allowlist),
            dead_lettered_at=t.dead_lettered_at,
            created_at=t.created_at,
        )


@router.post("/reliability/dlq/{item_type}/{item_id}/replay", response_model=DLQReplayResponse)
async def replay_dlq_item(
    item_type: str,
    item_id: str,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> DLQReplayResponse:
    """Safely replay a team-scoped DEAD_LETTER outbox event or task (uniform 404 anti-enumeration, Fail-Closed)."""
    if item_type not in {"outbox", "task"}:
        raise HTTPException(status_code=400, detail="item_type must be 'outbox' or 'task'")

    orch = _get_orchestrator(request)
    now = datetime.now(timezone.utc)
    blocked_reason: str | None = None
    replayed_incident_id: UUID | None = None
    new_status = "PENDING"

    async with request.app.state.session_factory() as session:
        async with session.begin():
            if item_type == "outbox":
                try:
                    outbox_pk = int(item_id)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail="Invalid outbox item_id") from exc

                outbox_row = (
                    await session.execute(
                        select(OutboxEvent).where(OutboxEvent.id == outbox_pk).with_for_update()
                    )
                ).scalar_one_or_none()
                if outbox_row is None:
                    raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)

                incident_id = outbox_row.incident_id
                incident = (
                    await session.execute(
                        select(Incident).where(Incident.id == incident_id).with_for_update()
                    )
                ).scalar_one_or_none()
                trace_row = (
                    await session.execute(
                        select(TraceEvent).where(TraceEvent.id == outbox_row.trace_event_id)
                    )
                ).scalar_one_or_none()

                cls = _classify_dlq_ownership(
                    item_type="outbox",
                    item_incident_id=incident_id,
                    incident=incident,
                    actor=actor,
                    trace_event=trace_row,
                    embedded_payloads=(
                        outbox_row.payload,
                        trace_row.payload if trace_row is not None else None,
                    ),
                )
                if cls == "anomalous":
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP").inc()
                    logger.warning(
                        "Security audit: blocked anomalous outbox DLQ replay item=%s incident=%s actor=%s",
                        item_id,
                        incident_id,
                        actor.actor_id,
                    )
                    raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
                if cls != "authorized":
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="CROSS_TEAM_ACCESS_DENIED").inc()
                    logger.warning(
                        "Security audit: blocked cross-team outbox DLQ replay item=%s actor=%s team=%s",
                        item_id,
                        actor.actor_id,
                        actor.team_id,
                    )
                    raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
                assert incident is not None

                if outbox_row.status != "DEAD_LETTER":
                    raise HTTPException(
                        status_code=409,
                        detail=f"Outbox item {item_id} is in status={outbox_row.status}, not DEAD_LETTER",
                    )
                replayed_incident_id = incident_id
                approval = (
                    await session.execute(
                        select(RemediationApproval).where(
                            RemediationApproval.incident_id == incident_id
                        )
                    )
                ).scalar_one_or_none()

                bb_outcome = str((incident.blackboard or {}).get("execution_outcome") or "").upper()
                exec_outcome = (
                    str((approval.execution_result or {}).get("execution_outcome") or "").upper()
                    if approval
                    else ""
                )
                has_side_effect = (
                    (approval is not None and approval.status in {"EXECUTED", "EXECUTING_INTENT"})
                    or bb_outcome in _SIDE_EFFECT_OUTCOMES
                    or exec_outcome in _SIDE_EFFECT_OUTCOMES
                )
                if has_side_effect:
                    blocked_reason = (
                        f"Fail-Closed: outbox DLQ replay blocked for incident {incident_id}; "
                        f"remediation side effect already exists (approval_status="
                        f"{approval.status if approval else 'NONE'}, outcome={exec_outcome or bb_outcome})."
                    )
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="REPLAY_BLOCKED_SIDE_EFFECT_EXISTS").inc()
                    logger.warning("Security audit: %s actor=%s", blocked_reason, actor.actor_id)
                    await append_trace_event(
                        session,
                        incident_id=incident_id,
                        agent_role="POLICY_GATE",
                        event_type="REPLAY_BLOCKED_SIDE_EFFECT_EXISTS",
                        risk_tier="HIGH_RISK_WRITE",
                        summary=blocked_reason,
                        payload={
                            "item_type": "outbox",
                            "item_id": item_id,
                            "actor_id": actor.actor_id,
                            "actor_role": actor.role.value,
                        },
                    )
                else:
                    outbox_row.status = "PENDING"
                    outbox_row.retry_count = 0
                    outbox_row.last_error = None
                    outbox_row.dead_letter_reason = None
                    outbox_row.dead_lettered_at = None
                    outbox_row.available_at = now
                    new_status = "PENDING"
                    await append_trace_event(
                        session,
                        incident_id=incident_id,
                        agent_role="HUMAN_OPERATOR",
                        event_type="DLQ_REPLAY_TRIGGERED",
                        risk_tier="NONE",
                        summary=f"SRE {actor.actor_id} replayed dead-lettered outbox event #{item_id}.",
                        payload={
                            "item_type": "outbox",
                            "item_id": item_id,
                            "actor_id": actor.actor_id,
                            "actor_role": actor.role.value,
                        },
                    )
            else:
                try:
                    task_pk = UUID(item_id)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail="Invalid task UUID item_id") from exc

                task_row = (
                    await session.execute(
                        select(AgentTask).where(AgentTask.id == task_pk).with_for_update()
                    )
                ).scalar_one_or_none()
                if task_row is None:
                    raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)

                incident_id = task_row.incident_id
                incident = (
                    await session.execute(
                        select(Incident).where(Incident.id == incident_id).with_for_update()
                    )
                ).scalar_one_or_none()

                cls = _classify_dlq_ownership(
                    item_type="task",
                    item_incident_id=incident_id,
                    incident=incident,
                    actor=actor,
                    embedded_payloads=(task_row.input_payload, task_row.output_payload),
                )
                if cls == "anomalous":
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP").inc()
                    logger.warning(
                        "Security audit: blocked anomalous task DLQ replay item=%s incident=%s actor=%s",
                        item_id,
                        incident_id,
                        actor.actor_id,
                    )
                    raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
                if cls != "authorized":
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="CROSS_TEAM_ACCESS_DENIED").inc()
                    logger.warning(
                        "Security audit: blocked cross-team task DLQ replay item=%s actor=%s team=%s",
                        item_id,
                        actor.actor_id,
                        actor.team_id,
                    )
                    raise HTTPException(status_code=404, detail=_DLQ_NOT_FOUND_DETAIL)
                assert incident is not None

                if task_row.status != "DEAD_LETTER" and task_row.dead_lettered_at is None:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Task {item_id} is in status={task_row.status}, not dead-lettered",
                    )

                replayed_incident_id = incident_id
                approval = (
                    await session.execute(
                        select(RemediationApproval).where(
                            RemediationApproval.incident_id == incident_id
                        )
                    )
                ).scalar_one_or_none()

                bb_outcome = str((incident.blackboard or {}).get("execution_outcome") or "").upper()
                exec_outcome = (
                    str((approval.execution_result or {}).get("execution_outcome") or "").upper()
                    if approval
                    else ""
                )
                has_side_effect = (
                    (approval is not None and approval.status in {"EXECUTED", "EXECUTING_INTENT"})
                    or bb_outcome in _SIDE_EFFECT_OUTCOMES
                    or exec_outcome in _SIDE_EFFECT_OUTCOMES
                )
                if has_side_effect:
                    blocked_reason = (
                        f"Fail-Closed: task DLQ replay blocked for task {item_id} "
                        f"(role={task_row.agent_role}); remediation side effect already exists "
                        f"(approval_status={approval.status if approval else 'NONE'}, "
                        f"outcome={exec_outcome or bb_outcome})."
                    )
                    FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="REPLAY_BLOCKED_SIDE_EFFECT_EXISTS").inc()
                    logger.warning("Security audit: %s actor=%s", blocked_reason, actor.actor_id)
                    await append_trace_event(
                        session,
                        incident_id=incident_id,
                        agent_role="POLICY_GATE",
                        event_type="REPLAY_BLOCKED_SIDE_EFFECT_EXISTS",
                        risk_tier="HIGH_RISK_WRITE",
                        summary=blocked_reason,
                        payload={
                            "item_type": "task",
                            "item_id": item_id,
                            "agent_role": task_row.agent_role,
                            "actor_id": actor.actor_id,
                            "actor_role": actor.role.value,
                        },
                    )
                else:
                    if task_row.agent_role == "EXECUTOR" or task_row.action_type == "HIGH_RISK_WRITE":
                        try:
                            await assert_writes_allowed(session, entrypoint="dlq_task_replay")
                        except PolicyViolationError as exc:
                            blocked_reason = str(exc)
                            await append_trace_event(
                                session,
                                incident_id=incident_id,
                                agent_role="POLICY_GATE",
                                event_type="EXECUTION_BLOCKED_FAIL_CLOSED",
                                risk_tier="HIGH_RISK_WRITE",
                                summary=blocked_reason,
                                payload={
                                    "item_type": "task",
                                    "item_id": item_id,
                                    "agent_role": task_row.agent_role,
                                    "actor_id": actor.actor_id,
                                    "actor_role": actor.role.value,
                                },
                            )
                    if blocked_reason is None:
                        task_row.status = "QUEUED"
                        task_row.attempt_count = 0
                        task_row.error_message = None
                        task_row.dead_letter_reason = None
                        task_row.dead_lettered_at = None
                        task_row.lease_owner = None
                        task_row.lease_expires_at = None
                        task_row.locked_at = None
                        task_row.completed_at = None
                        if incident.status == "FAILED":
                            incident.status = (
                                "EXECUTING_REMEDIATION"
                                if task_row.agent_role == "EXECUTOR"
                                else "DIAGNOSING"
                            )
                            incident.version += 1
                        new_status = "QUEUED"
                        await append_trace_event(
                            session,
                            incident_id=incident_id,
                            agent_role="HUMAN_OPERATOR",
                            event_type="DLQ_REPLAY_TRIGGERED",
                            risk_tier="NONE",
                            summary=f"SRE {actor.actor_id} replayed dead-lettered {task_row.agent_role} task {item_id}.",
                            payload={
                                "item_type": "task",
                                "item_id": item_id,
                                "agent_role": task_row.agent_role,
                                "actor_id": actor.actor_id,
                                "actor_role": actor.role.value,
                            },
                        )

    if blocked_reason is not None:
        orch.outbox_relay.notify()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "REPLAY_BLOCKED_SIDE_EFFECT_EXISTS",
                "message": blocked_reason,
            },
        )

    orch.outbox_relay.notify()
    if item_type == "task":
        orch.notify_worker()

    assert replayed_incident_id is not None
    return DLQReplayResponse(
        status="replayed",
        item_type=item_type,
        item_id=item_id,
        incident_id=replayed_incident_id,
        replayed_by=actor.actor_id,
        new_status=new_status,
    )


# ---------------------------------------------------------------------------
# Phase 9.0 Stage 1: Interactive AIOps Copilot Endpoints (Read-Only MVP)
# ---------------------------------------------------------------------------


@router.get("/copilot/capabilities", response_model=CopilotCapabilitiesOut)
async def get_copilot_capabilities_endpoint(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotCapabilitiesOut:
    from app.copilot.service import get_copilot_capabilities

    orch = _get_orchestrator(request)
    data = get_copilot_capabilities(
        request.app.state.skill_registry,
        orch.tool_registry,
        request.app.state.settings,
    )
    return CopilotCapabilitiesOut(**data)


@router.post(
    "/copilot/conversations",
    response_model=CopilotConversationSummaryOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_copilot_conversation_endpoint(
    body: CopilotConversationCreateRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotConversationSummaryOut:
    from app.copilot.service import (
        CopilotIdempotencyValidationError,
        CopilotOperationConflictError,
        create_conversation,
        resolve_idempotency_key,
    )

    orch = _get_orchestrator(request)
    try:
        create_key = resolve_idempotency_key(
            body.idempotency_key,
            request.headers.get("idempotency-key"),
            field_name="idempotency_key",
        )
        conv = await create_conversation(
            orch.session_factory,
            actor,
            title=body.title,
            creation_idempotency_key=create_key,
        )
    except CopilotIdempotencyValidationError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={"code": exc.code, "message": exc.message},
        ) from exc
    except CopilotOperationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": exc.code, "message": exc.message},
        ) from exc
    return CopilotConversationSummaryOut.model_validate(conv)


@router.get("/copilot/conversations", response_model=list[CopilotConversationSummaryOut])
async def list_copilot_conversations_endpoint(
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> list[CopilotConversationSummaryOut]:
    from app.copilot.service import list_conversations

    orch = _get_orchestrator(request)
    convs = await list_conversations(orch.session_factory, actor)
    return [CopilotConversationSummaryOut.model_validate(c) for c in convs]


@router.get(
    "/copilot/conversations/{conversation_id}",
    response_model=CopilotConversationDetailOut,
)
async def get_copilot_conversation_endpoint(
    conversation_id: UUID,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotConversationDetailOut:
    from app.copilot.service import (
        CopilotAccessDeniedError,
        CopilotNotFoundError,
        CopilotOwnershipIntegrityError,
        get_conversation_detail,
    )

    orch = _get_orchestrator(request)
    try:
        conv, incident, latest_msg_id, latest_trace_id = await get_conversation_detail(
            orch.session_factory, conversation_id, actor
        )
    except CopilotNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except CopilotOwnershipIntegrityError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": exc.code, "message": str(exc)},
        ) from exc
    except CopilotAccessDeniedError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "COPILOT_ACCESS_DENIED", "message": str(exc)},
        ) from exc

    allowlist = None
    if incident is not None:
        async with request.app.state.session_factory() as session:
            allowlist = await _load_routing_allowlist(request, session)
    return CopilotConversationDetailOut(
        **CopilotConversationSummaryOut.model_validate(conv).model_dump(),
        pending_context=dict(conv.pending_context or {}),
        messages=[CopilotMessageOut.model_validate(m) for m in (conv.messages or [])],
        incident=(
            IncidentDetailOut.model_validate(
                incident, context=_incident_validation_context(incident, allowlist)
            )
            if incident is not None
            else None
        ),
        conversation_version=int(conv.version or 1),
        latest_message_id=latest_msg_id,
        latest_trace_id=latest_trace_id,
    )


@router.post(
    "/copilot/conversations/{conversation_id}/messages",
    response_model=CopilotTurnResponse,
)
async def post_copilot_message_endpoint(
    conversation_id: UUID,
    body: CopilotMessageCreateRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotTurnResponse:
    from app.copilot.service import (
        CopilotAccessDeniedError,
        CopilotIdempotencyValidationError,
        CopilotNotFoundError,
        CopilotOperationConflictError,
        CopilotOwnershipIntegrityError,
        handle_user_message,
        resolve_idempotency_key,
    )

    orch = _get_orchestrator(request)
    try:
        op_id = resolve_idempotency_key(
            body.operation_id,
            request.headers.get("idempotency-key"),
        )
    except CopilotIdempotencyValidationError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={"code": exc.code, "message": exc.message},
        ) from exc
    peers = await list_a2a_peers(request, actor)
    available_peers = [
        {"base_url": p.base_url, "card": p.card}
        for p in peers
        if p.enabled and p.card is not None
    ]
    try:
        conv, user_msg, asst_msg, incident, effective_op_id, op_status, is_replay = (
            await handle_user_message(
                orch=orch,
                skill_registry=request.app.state.skill_registry,
                settings=request.app.state.settings,
                conversation_id=conversation_id,
                actor=actor,
                content=body.content,
                available_peers=available_peers,
                operation_id=op_id,
            )
        )
    except CopilotNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except CopilotOwnershipIntegrityError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": exc.code, "message": str(exc)},
        ) from exc
    except CopilotAccessDeniedError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "COPILOT_ACCESS_DENIED", "message": str(exc)},
        ) from exc
    except CopilotOperationConflictError as exc:
        headers = (
            {"Retry-After": "1"}
            if exc.code in {"OPERATION_IN_PROGRESS", "CONVERSATION_TURN_IN_PROGRESS"}
            else None
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": exc.code, "message": exc.message},
            headers=headers,
        ) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)) from exc

    allowlist = None
    if incident is not None:
        async with request.app.state.session_factory() as session:
            allowlist = await _load_routing_allowlist(request, session)
    return CopilotTurnResponse(
        conversation=CopilotConversationSummaryOut.model_validate(conv),
        user_message=CopilotMessageOut.model_validate(user_msg),
        assistant_message=CopilotMessageOut.model_validate(asst_msg),
        incident=(
            IncidentSummaryOut.model_validate(
                incident, context=_incident_validation_context(incident, allowlist)
            )
            if incident is not None
            else None
        ),
        operation_id=effective_op_id,
        operation_status=op_status,
        idempotent_replay=is_replay,
    )


@router.post(
    "/copilot/conversations/{conversation_id}/sync",
    response_model=CopilotConversationDetailOut,
)
async def sync_copilot_conversation_endpoint(
    conversation_id: UUID,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotConversationDetailOut:
    from app.copilot.service import (
        CopilotAccessDeniedError,
        CopilotNotFoundError,
        CopilotOwnershipIntegrityError,
        sync_conversation_with_incident,
    )

    orch = _get_orchestrator(request)
    try:
        conv, incident, latest_msg_id, latest_trace_id = await sync_conversation_with_incident(
            orch.session_factory, conversation_id, actor
        )
    except CopilotNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except CopilotOwnershipIntegrityError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": exc.code, "message": str(exc)},
        ) from exc
    except CopilotAccessDeniedError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "COPILOT_ACCESS_DENIED", "message": str(exc)},
        ) from exc

    allowlist = None
    if incident is not None:
        async with request.app.state.session_factory() as session:
            allowlist = await _load_routing_allowlist(request, session)
    return CopilotConversationDetailOut(
        **CopilotConversationSummaryOut.model_validate(conv).model_dump(),
        pending_context=dict(conv.pending_context or {}),
        messages=[CopilotMessageOut.model_validate(m) for m in (conv.messages or [])],
        incident=(
            IncidentDetailOut.model_validate(
                incident, context=_incident_validation_context(incident, allowlist)
            )
            if incident is not None
            else None
        ),
        conversation_version=int(conv.version or 1),
        latest_message_id=latest_msg_id,
        latest_trace_id=latest_trace_id,
    )


async def _handle_reconcile_copilot_operation(
    conversation_id: UUID,
    operation_id: str,
    request: Request,
    actor: Actor,
) -> CopilotOperationReconcileResponse:
    from app.copilot.service import (
        CopilotAccessDeniedError,
        CopilotIdempotencyValidationError,
        CopilotNotFoundError,
        CopilotOperationConflictError,
        CopilotOwnershipIntegrityError,
        reconcile_operation,
    )

    orch = _get_orchestrator(request)
    try:
        (
            op_status,
            reconciled_action,
            safe_to_retry,
            conv,
            user_msg,
            asst_msg,
            incident,
        ) = await reconcile_operation(
            orch=orch,
            conversation_id=conversation_id,
            operation_id=operation_id,
            actor=actor,
        )
    except CopilotIdempotencyValidationError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={"code": exc.code, "message": exc.message},
        ) from exc
    except CopilotNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except CopilotOwnershipIntegrityError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": exc.code, "message": str(exc)},
        ) from exc
    except CopilotAccessDeniedError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "COPILOT_ACCESS_DENIED", "message": str(exc)},
        ) from exc
    except CopilotOperationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": exc.code, "message": exc.message},
        ) from exc

    allowlist = None
    if incident is not None:
        async with request.app.state.session_factory() as session:
            allowlist = await _load_routing_allowlist(request, session)
    return CopilotOperationReconcileResponse(
        operation_id=operation_id,
        operation_status=op_status,
        reconciled_action=reconciled_action,
        safe_to_retry=safe_to_retry,
        conversation=CopilotConversationSummaryOut.model_validate(conv),
        user_message=CopilotMessageOut.model_validate(user_msg) if user_msg is not None else None,
        assistant_message=CopilotMessageOut.model_validate(asst_msg) if asst_msg is not None else None,
        incident=(
            IncidentSummaryOut.model_validate(
                incident, context=_incident_validation_context(incident, allowlist)
            )
            if incident is not None
            else None
        ),
    )


@router.post(
    "/copilot/conversations/{conversation_id}/operations/reconcile",
    response_model=CopilotOperationReconcileResponse,
)
async def reconcile_copilot_operation_body_endpoint(
    conversation_id: UUID,
    body: CopilotOperationReconcileRequest,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotOperationReconcileResponse:
    return await _handle_reconcile_copilot_operation(
        conversation_id, body.operation_id, request, actor
    )


@router.post(
    "/copilot/conversations/{conversation_id}/operations/{operation_id}/reconcile",
    response_model=CopilotOperationReconcileResponse,
)
async def reconcile_copilot_operation_endpoint(
    conversation_id: UUID,
    operation_id: str,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> CopilotOperationReconcileResponse:
    return await _handle_reconcile_copilot_operation(
        conversation_id, operation_id, request, actor
    )
