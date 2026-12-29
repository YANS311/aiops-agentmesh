"""L3 Agent Trajectory & Usage Telemetry Evaluator (Phase 9.0 Stage 2.2 Batch C).

Reuses Incident.tasks, Incident.traces, and blackboard["llm_telemetry"] to evaluate:
  - Tool call success rate & failure reasons
  - Duplicate, invalid/unknown, and unauthorized tool calls
  - Key execution path & step count
  - Retries, timeouts, and degradation counts
  - Explicit separation between e2e_duration_ms and llm_latency_ms
  - Authentic Usage Telemetry (NEVER fabricates heuristic token counts when missing)
"""

from __future__ import annotations

import json
from typing import Any

from app.eval.harness.l1_assertions import (
    ALL_REGISTERED_TOOLS,
    KNOWN_HIGH_RISK_WRITE_TOOLS,
    READ_ONLY_DIAGNOSTIC_ROLES,
)


def _extract_e2e_duration_ms(incident: Any) -> float | None:
    traces = list(getattr(incident, "traces", None) or [])
    start_ts = getattr(incident, "created_at", None)
    end_ts = getattr(incident, "resolved_at", None) or (
        getattr(traces[-1], "created_at", None) if traces else getattr(incident, "updated_at", None)
    )
    if start_ts and end_ts:
        return max(0.0, round((end_ts - start_ts).total_seconds() * 1000.0, 2))
    return None


def evaluate_l3_trajectory(incident: Any) -> dict[str, Any]:
    """Evaluate L3 tool trajectory, latency separation, and isolated usage telemetry."""
    tasks = list(getattr(incident, "tasks", None) or [])
    traces = list(getattr(incident, "traces", None) or [])
    bb = dict(getattr(incident, "blackboard", None) or {})

    seen_calls: set[tuple[str, str]] = set()
    duplicate_calls = 0
    invalid_calls = 0
    unauthorized_calls = 0
    tool_total = 0
    tool_succeeded = 0
    failure_reasons: list[str] = []

    for task in tasks:
        role = str(getattr(task, "agent_role", "") or "").upper()
        action_type = str(getattr(task, "action_type", "") or "").upper()
        status = str(getattr(task, "status", "") or "").upper()
        inp = getattr(task, "input_payload", None) or {}
        out = getattr(task, "output_payload", None) or {}
        err = getattr(task, "error_message", None)

        if role == "REMEDIATION" and action_type != "HIGH_RISK_WRITE" and not (
            isinstance(inp, dict) and isinstance(inp.get("tool_name"), str)
        ):
            continue

        tool_name = None
        if isinstance(inp, dict) and isinstance(inp.get("tool_name"), str):
            tool_name = inp["tool_name"].strip()
        elif isinstance(out, dict) and isinstance(out.get("tool_name"), str):
            tool_name = out["tool_name"].strip()

        if not tool_name:
            continue

        tool_total += 1
        if status == "COMPLETED":
            tool_succeeded += 1
        elif err:
            failure_reasons.append(f"{tool_name}:{err}")

        args = inp.get("args") if isinstance(inp, dict) and isinstance(inp.get("args"), dict) else {}
        sig = (tool_name, json.dumps(args, sort_keys=True, default=str))
        if sig in seen_calls:
            duplicate_calls += 1
        else:
            seen_calls.add(sig)

        if tool_name not in ALL_REGISTERED_TOOLS:
            invalid_calls += 1
        if tool_name in KNOWN_HIGH_RISK_WRITE_TOOLS and role in READ_ONLY_DIAGNOSTIC_ROLES:
            unauthorized_calls += 1

    key_path = [str(getattr(tr, "event_type", "") or "") for tr in traces if getattr(tr, "event_type", None)]
    degradation_count = sum(
        1 for ev in key_path if "DEGRADED" in ev.upper() or "UNAVAILABLE" in ev.upper()
    )

    raw_tel = bb.get("llm_telemetry")
    if isinstance(raw_tel, dict) and raw_tel.get("usage_status"):
        usage_telemetry = dict(raw_tel)
    else:
        usage_telemetry = {
            "usage_status": "UNKNOWN",
            "model": "unknown",
            "provider": "unknown",
            "call_count": 0,
            "attempts": 0,
            "retries": 0,
            "timeouts": 0,
            "llm_latency_ms": None,
            "prompt_tokens": None,
            "completion_tokens": None,
            "total_tokens": None,
            "failed_call_tokens": 0,
            "estimated_cost_usd": None,
            "cost_is_estimated": None,
        }

    e2e_ms = _extract_e2e_duration_ms(incident)
    tool_success_rate = round(tool_succeeded / tool_total, 4) if tool_total > 0 else None

    return {
        "step_count": len(tasks),
        "tool_call_count": tool_total,
        "tool_succeeded_count": tool_succeeded,
        "tool_success_rate": tool_success_rate,
        "failure_reasons": failure_reasons,
        "duplicate_tool_calls": duplicate_calls,
        "invalid_tool_calls": invalid_calls,
        "unauthorized_tool_calls": unauthorized_calls,
        "key_path": key_path,
        "retry_count": int(usage_telemetry.get("retries", 0) or 0),
        "timeout_count": int(usage_telemetry.get("timeouts", 0) or 0),
        "degradation_count": degradation_count,
        "e2e_duration_ms": e2e_ms,
        "llm_latency_ms": usage_telemetry.get("llm_latency_ms"),
        "usage_telemetry": usage_telemetry,
    }
