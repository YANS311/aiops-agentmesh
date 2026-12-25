"""Unified allowlist projection and legacy free-text redaction for Copilot shared exits (A-05).

Protects all team-shared read/stream/outbox/DLQ surfaces from leaking legacy Copilot
free-form LLM routing values, raw user queries, private conversation IDs, or `copilot:*`
idempotency keys — while leaving registered A2A peer/skill routing, non-Copilot incidents,
and private `copilot_messages` untouched.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.skills.loader import SkillRegistry
from app.db.models import A2APeer, AgentTask, Incident, OutboxEvent, TraceEvent

_COPILOT_KEY_RE = re.compile(r"copilot:[^\s'\",;)}\]]+", re.IGNORECASE)
_PEER_FRAG_RE = re.compile(r"\bpeer=[^\s,)\]]+", re.IGNORECASE)
_URL_RE = re.compile(r"https?://[^\s'\",;)}\]]+", re.IGNORECASE)
_QUERY_FRAG_RE = re.compile(r"(?:,\s*)?\b(?:query|nl_query|parsed_summary)=[^,)\]]+", re.IGNORECASE)

_ALLOWED_SHARED_PAYLOAD_KEYS: frozenset[str] = frozenset(
    {
        "source",
        "source_channel",
        "shared_title",
        "fault_type",
        "service_name",
        "severity",
        "matched_runbook",
        "runbook_title",
        "planned_read_only_tools",
        "target_a2a_peer",
        "suggested_skill",
        "initiated_by_role",
        "team_id",
        "legacy_sanitized",
        "traceparent",
        "tracestate",
    }
)

_ALLOWED_ALERT_INJECTED_KEYS: frozenset[str] = frozenset(
    {
        "source",
        "fault_type",
        "service_name",
        "traceparent",
        "tracestate",
    }
)

_FORBIDDEN_PRIVATE_KEYS: frozenset[str] = frozenset(
    {
        "nl_query",
        "query",
        "parsed_summary",
        "raw_prompt",
        "conversation_id",
        "owner_actor_id",
        "idempotency_key",
        "extra_private",
    }
)

_PRESERVED_OUTBOX_ENVELOPE_KEYS: frozenset[str] = frozenset(
    {
        "id",
        "incident_id",
        "agent_role",
        "event_type",
        "risk_tier",
        "created_at",
        "traceparent",
        "tracestate",
    }
)


@dataclass(frozen=True)
class TrustedRoutingAllowlist:
    """Snapshot of currently registered enabled A2A peers and skills."""

    peer_skills: dict[str, frozenset[str]]
    local_skills: frozenset[str]

    def validate_routing(
        self,
        *,
        target_a2a_peer: Any,
        suggested_skill: Any,
    ) -> tuple[str | None, str | None]:
        clean_peer: str | None = None
        if isinstance(target_a2a_peer, str) and target_a2a_peer.strip():
            cand = target_a2a_peer.strip().rstrip("/")
            if cand in self.peer_skills:
                clean_peer = cand

        clean_skill: str | None = None
        if isinstance(suggested_skill, str) and suggested_skill.strip():
            cand_skill = suggested_skill.strip()
            allowed_skills = (
                self.peer_skills[clean_peer] if clean_peer is not None else self.local_skills
            )
            if cand_skill in allowed_skills:
                clean_skill = cand_skill

        return clean_peer, clean_skill


async def load_trusted_routing_allowlist(
    session: AsyncSession,
    skill_registry: SkillRegistry | None = None,
) -> TrustedRoutingAllowlist:
    """Load enabled A2A peers from PostgreSQL and local Runbook skills."""
    rows = (
        await session.execute(select(A2APeer).where(A2APeer.enabled.is_(True)))
    ).scalars().all()
    peer_skills: dict[str, frozenset[str]] = {}
    for row in rows:
        raw_url = (row.base_url or "").strip().rstrip("/")
        if not raw_url or not isinstance(row.agent_card, dict):
            continue
        skill_ids: set[str] = set()
        raw_skills = row.agent_card.get("skills")
        if isinstance(raw_skills, list):
            for entry in raw_skills:
                if (
                    isinstance(entry, dict)
                    and isinstance(entry.get("id"), str)
                    and entry["id"].strip()
                ):
                    skill_ids.add(entry["id"].strip())
        peer_skills[raw_url] = frozenset(skill_ids)

    local_skills: set[str] = set()
    if skill_registry is not None:
        local_skills = {s.skill_id for s in skill_registry.list_skills() if s.skill_id}
    return TrustedRoutingAllowlist(
        peer_skills=peer_skills,
        local_skills=frozenset(local_skills),
    )


def is_copilot_incident_fields(
    idempotency_key: str | None,
    alert_payload: dict[str, Any] | None,
    blackboard: dict[str, Any] | None,
) -> bool:
    if isinstance(idempotency_key, str) and idempotency_key.lower().startswith("copilot:"):
        return True
    if isinstance(alert_payload, dict) and alert_payload.get("source") == "copilot_readonly":
        return True
    if isinstance(blackboard, dict):
        nl_intent = blackboard.get("nl_intent")
        if isinstance(nl_intent, dict) and nl_intent.get("source") == "copilot_readonly":
            return True
    return False


def is_copilot_incident(incident: Incident | None) -> bool:
    if incident is None or not hasattr(incident, "idempotency_key"):
        return False
    return is_copilot_incident_fields(
        incident.idempotency_key,
        incident.alert_payload if isinstance(incident.alert_payload, dict) else None,
        incident.blackboard if isinstance(incident.blackboard, dict) else None,
    )


def redact_copilot_text(value: str | None) -> str | None:
    if value is None:
        return None
    if "copilot:" not in value.lower():
        return value
    return _COPILOT_KEY_RE.sub("copilot:[REDACTED]", value)


def _strip_forbidden_recursive(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if isinstance(k, str) and k in _FORBIDDEN_PRIVATE_KEYS:
                continue
            out[k] = _strip_forbidden_recursive(v)
        return out
    if isinstance(obj, list):
        return [_strip_forbidden_recursive(item) for item in obj]
    if isinstance(obj, str):
        return redact_copilot_text(obj)
    return obj


def project_copilot_shared_payload(
    payload: dict[str, Any] | None,
    *,
    allowlist: TrustedRoutingAllowlist | None,
) -> dict[str, Any]:
    """Strict allowlist projection for Copilot shared alert/nl_intent/trace payloads."""
    if not isinstance(payload, dict):
        return {}
    projected: dict[str, Any] = {}
    for key in _ALLOWED_SHARED_PAYLOAD_KEYS:
        if key not in payload:
            continue
        if key in {"target_a2a_peer", "suggested_skill"}:
            continue
        val = payload[key]
        if key == "planned_read_only_tools":
            projected[key] = [str(t) for t in val if isinstance(t, str)] if isinstance(val, list) else []
        elif isinstance(val, str):
            projected[key] = redact_copilot_text(val)
        elif isinstance(val, (bool, int, float)) or val is None:
            projected[key] = val

    if allowlist is not None:
        clean_peer, clean_skill = allowlist.validate_routing(
            target_a2a_peer=payload.get("target_a2a_peer"),
            suggested_skill=payload.get("suggested_skill"),
        )
    else:
        clean_peer, clean_skill = None, None

    if "target_a2a_peer" in payload or clean_peer is not None:
        projected["target_a2a_peer"] = clean_peer
    if "suggested_skill" in payload or clean_skill is not None:
        projected["suggested_skill"] = clean_skill

    return projected


def project_copilot_blackboard(
    blackboard: dict[str, Any] | None,
    *,
    allowlist: TrustedRoutingAllowlist | None,
) -> dict[str, Any]:
    if not isinstance(blackboard, dict):
        return {}
    out: dict[str, Any] = {}
    for k, v in blackboard.items():
        if k in _FORBIDDEN_PRIVATE_KEYS:
            continue
        if k == "nl_intent" and isinstance(v, dict):
            out[k] = project_copilot_shared_payload(v, allowlist=allowlist)
        else:
            out[k] = _strip_forbidden_recursive(v)
    return out


def project_copilot_trace_fields(
    *,
    event_type: str,
    summary: str,
    payload: dict[str, Any] | None,
    is_copilot: bool,
    allowlist: TrustedRoutingAllowlist | None,
) -> tuple[str, dict[str, Any]]:
    raw_payload = dict(payload) if isinstance(payload, dict) else {}
    if not is_copilot:
        return summary, raw_payload

    if event_type == "NL_INCIDENT_CONFIRMED":
        proj_payload = project_copilot_shared_payload(raw_payload, allowlist=allowlist)
        matched_runbook = str(proj_payload.get("matched_runbook") or "unknown")
        service_name = str(proj_payload.get("service_name") or "unknown")
        clean_peer = proj_payload.get("target_a2a_peer")
        safe_summary = (
            f"Copilot read-only diagnostic launched -> Runbook `{matched_runbook}` "
            f"(service={service_name}, peer={clean_peer or 'auto'})"
        )
        return safe_summary, proj_payload

    if event_type == "ALERT_INJECTED":
        proj_payload = {
            k: (redact_copilot_text(v) if isinstance(v, str) else v)
            for k, v in raw_payload.items()
            if k in _ALLOWED_ALERT_INJECTED_KEYS
        }
        safe_summary = redact_copilot_text(summary) or ""
        safe_summary = _QUERY_FRAG_RE.sub("", safe_summary)
        safe_summary = _PEER_FRAG_RE.sub("peer=[REDACTED]", safe_summary)
        return safe_summary, proj_payload

    proj_payload = _strip_forbidden_recursive(raw_payload)
    safe_summary = redact_copilot_text(summary) or ""
    safe_summary = _QUERY_FRAG_RE.sub("", safe_summary)
    return safe_summary, proj_payload


def project_copilot_outbox_payload(
    outbox_payload: dict[str, Any] | None,
    *,
    event_type: str,
    is_copilot: bool,
    allowlist: TrustedRoutingAllowlist | None,
) -> dict[str, Any]:
    raw = dict(outbox_payload) if isinstance(outbox_payload, dict) else {}
    if not is_copilot:
        return raw

    nested_payload = raw.get("payload") if isinstance(raw.get("payload"), dict) else {}
    raw_summary = str(raw.get("summary") or "")
    safe_summary, safe_nested = project_copilot_trace_fields(
        event_type=event_type,
        summary=raw_summary,
        payload=nested_payload,
        is_copilot=True,
        allowlist=allowlist,
    )
    out: dict[str, Any] = {}
    for k in _PRESERVED_OUTBOX_ENVELOPE_KEYS:
        if k in raw:
            out[k] = raw[k]
    out["summary"] = safe_summary
    out["payload"] = safe_nested
    return out


_DLQ_SAFE_PREFIX_RE = re.compile(
    r"^(Exhausted\s+\d+/\d+\s+retries|"
    r"RedisError|ConnectionError|ConnectionRefusedError|TimeoutError|OSError|"
    r"RuntimeError|ValueError|TypeError|HTTPStatusError)(?::|\b)",
    re.IGNORECASE,
)


def redact_copilot_dlq_error(
    text: str | None,
    *,
    is_copilot: bool,
    allowlist: TrustedRoutingAllowlist | None = None,
) -> str | None:
    """Allowlist-only projection for Copilot DLQ error fields (A-05).

    Arbitrary free-form error text on Copilot DLQ items is never emitted on shared
    ops surfaces; only known safe failure categories are retained. Non-Copilot DLQ
    items keep their original error detail (with any accidental `copilot:*` redacted).
    """
    if text is None:
        return None
    if not is_copilot:
        return redact_copilot_text(text)

    match = _DLQ_SAFE_PREFIX_RE.match(text.strip())
    if match is not None:
        return f"{match.group(1)}: [REDACTED_COPILOT_DETAIL]"
    return "[REDACTED_COPILOT_DETAIL]"


async def sanitize_legacy_copilot_shared_records(
    session: AsyncSession,
    *,
    allowlist: TrustedRoutingAllowlist,
) -> dict[str, int]:
    """Idempotently scrub legacy Copilot free-text from shared DB tables (preserves copilot_messages).

    Provided as a reusable helper for forward migration 0015 (Batch 2).
    """
    candidate_ids = (
        await session.execute(
            text(
                """
                SELECT i.id
                FROM incidents i
                WHERE lower(COALESCE(i.idempotency_key, '')) LIKE 'copilot:%'
                   OR i.alert_payload->>'source' = 'copilot_readonly'
                   OR i.blackboard->'nl_intent'->>'source' = 'copilot_readonly'
                   OR EXISTS (
                        SELECT 1 FROM copilot_conversations c WHERE c.active_incident_id = i.id
                   )
                   OR EXISTS (
                        SELECT 1 FROM copilot_messages m WHERE m.incident_id = i.id
                   )
                   OR EXISTS (
                        SELECT 1 FROM copilot_message_operations o WHERE o.incident_id = i.id
                   )
                ORDER BY i.id ASC
                """
            )
        )
    ).scalars().all()
    copilot_incidents = (
        (await session.execute(select(Incident).where(Incident.id.in_(candidate_ids))))
        .scalars()
        .all()
        if candidate_ids
        else []
    )
    inc_ids = [inc.id for inc in copilot_incidents]

    updated_incidents = 0
    for inc in copilot_incidents:
        ap = inc.alert_payload if isinstance(inc.alert_payload, dict) else {}
        bb = inc.blackboard if isinstance(inc.blackboard, dict) else {}
        was_0010_nl = ap.get("source") == "natural_language" or "nl_query" in ap or (
            isinstance(bb.get("nl_intent"), dict)
            and ("query" in bb["nl_intent"] or "parsed_summary" in bb["nl_intent"])
        )
        new_ap = project_copilot_shared_payload(ap, allowlist=allowlist)
        if was_0010_nl or not new_ap.get("source"):
            new_ap["source"] = "copilot_readonly"
        new_ap["legacy_sanitized"] = True
        new_bb = project_copilot_blackboard(bb, allowlist=allowlist)
        if isinstance(new_bb.get("nl_intent"), dict):
            if was_0010_nl or not new_bb["nl_intent"].get("source"):
                new_bb["nl_intent"]["source"] = "copilot_readonly"
            new_bb["nl_intent"]["legacy_sanitized"] = True
        orig_title = inc.title or ""
        if was_0010_nl:
            rb = str(new_ap.get("runbook_title") or new_ap.get("matched_runbook") or inc.fault_type)
            new_title = (
                new_ap.get("shared_title")
                or f"[{inc.severity}] {rb} on {inc.service_name} ({inc.fault_type})"
            )[:180]
        else:
            new_title = redact_copilot_text(orig_title) or orig_title
        if new_title != orig_title or new_ap != ap or new_bb != bb:
            inc.title = new_title
            inc.alert_payload = new_ap
            inc.blackboard = new_bb
            updated_incidents += 1

    updated_traces = 0
    updated_outbox = 0
    updated_tasks = 0
    if inc_ids:
        traces = (
            await session.execute(select(TraceEvent).where(TraceEvent.incident_id.in_(inc_ids)))
        ).scalars().all()
        for tr in traces:
            new_sum, new_pl = project_copilot_trace_fields(
                event_type=tr.event_type,
                summary=tr.summary,
                payload=tr.payload,
                is_copilot=True,
                allowlist=allowlist,
            )
            if new_sum != tr.summary or new_pl != tr.payload:
                tr.summary = new_sum
                tr.payload = new_pl
                updated_traces += 1

        outboxes = (
            await session.execute(select(OutboxEvent).where(OutboxEvent.incident_id.in_(inc_ids)))
        ).scalars().all()
        for ob in outboxes:
            new_pl = project_copilot_outbox_payload(
                ob.payload,
                event_type=ob.event_type,
                is_copilot=True,
                allowlist=allowlist,
            )
            new_err = redact_copilot_dlq_error(ob.last_error, is_copilot=True, allowlist=allowlist)
            new_reason = redact_copilot_dlq_error(
                ob.dead_letter_reason, is_copilot=True, allowlist=allowlist
            )
            if (
                new_pl != ob.payload
                or new_err != ob.last_error
                or new_reason != ob.dead_letter_reason
            ):
                ob.payload = new_pl
                ob.last_error = new_err
                ob.dead_letter_reason = new_reason
                updated_outbox += 1

        tasks = (
            await session.execute(select(AgentTask).where(AgentTask.incident_id.in_(inc_ids)))
        ).scalars().all()
        for t in tasks:
            inp = t.input_payload if isinstance(t.input_payload, dict) else {}
            new_inp = _strip_forbidden_recursive(inp)
            new_err = redact_copilot_text(t.error_message)
            new_dlq = redact_copilot_text(t.dead_letter_reason)
            if new_inp != inp or new_err != t.error_message or new_dlq != t.dead_letter_reason:
                t.input_payload = new_inp
                t.error_message = new_err
                t.dead_letter_reason = new_dlq
                updated_tasks += 1

    return {
        "incidents_sanitized": updated_incidents,
        "traces_sanitized": updated_traces,
        "outbox_sanitized": updated_outbox,
        "tasks_sanitized": updated_tasks,
    }
