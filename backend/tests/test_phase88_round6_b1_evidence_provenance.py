"""Phase 8.8 Round 6 Batch 1 (P1): Evidence Provenance & Tempo Whitelist Filtering.

Verifies via real httpx.MockTransport intercepting OpenAICompatibleLLMProvider HTTP JSON:
1. LIVE PG lock evidence + MOCK tempo_bottlenecks + unknown telemetry key ->
   - LIVE PG lock evidence is preserved in both diagnosis and proposal requests;
   - MOCK Tempo trace_id, duration, span_name, sentinel value are ABSENT from both requests;
   - Unknown telemetry key & payload are ABSENT from both requests;
   - Original raw audit evidence dict remains intact.
2. Conflicting (mode=live + evidence_source=MOCK), untagged, unavailable, and degraded
   Tempo blocks are rejected and replaced with structured UNAVAILABLE stubs.
3. Valid LIVE Tempo block is preserved in LIVE mode.
4. Pure MOCK demo mode continues to work untouched.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.agents.consensus import build_effective_evidence, sanitize_evidence_for_live
from app.agents.llm import OpenAICompatibleLLMProvider
from app.skills.loader import SkillRegistry


def _load_lock_skill():
    skills_dir = Path(__file__).resolve().parents[1] / "skills"
    registry = SkillRegistry(skills_dir)
    skill = registry.match_for_fault("slow_sql_lock_contention")
    assert skill is not None
    return skill


def _build_captured_provider() -> tuple[OpenAICompatibleLLMProvider, list[dict[str, Any]]]:
    captured_requests: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_requests.append(body)
        # Return schema-valid JSON depending on whether this is diagnosis or proposal
        user_msg = body["messages"][1]["content"]
        if "skill_remediation_spec" in user_msg:
            content = json.dumps(
                {
                    "root_cause_summary": "PG16 lock contention on orders table",
                    "tool_name": "pg_cancel_blocking_queries",
                    "proposed_command": "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid = 4242;",
                    "blast_radius": "Cancels 1 blocking session",
                    "rollback_command": "N/A",
                    "rationale": "Confirmed by LIVE pg_locks",
                }
            )
        else:
            content = json.dumps(
                {
                    "root_cause_label": "slow_sql_lock_contention",
                    "confidence": 0.92,
                    "evidence_summary": "LIVE pg_locks confirmed PID 4242 blocking.",
                }
            )
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": content}}]},
        )

    transport = httpx.MockTransport(_handler)
    provider = OpenAICompatibleLLMProvider(
        api_key="test-key",
        base_url="http://mock-llm.local/v1",
        model="gpt-4o-mini",
        transport=transport,
    )
    return provider, captured_requests


@pytest.mark.asyncio
async def test_r6_b1_mock_tempo_and_unknown_telemetry_blocked_from_llm_http_requests() -> None:
    """Reproduces 5th-round review finding: MOCK Tempo & unknown telemetry MUST NOT enter
    OpenAI-compatible diagnosis or remediation proposal HTTP payloads."""
    skill = _load_lock_skill()
    provider, captured = _build_captured_provider()

    raw_evidence: dict[str, Any] = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "execution_status": "EXECUTED",
            "database_name": "orders_db",
            "waiting_locks": 1,
            "blocking_pids": [4242],
            "blocked_relation": "orders_table",
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "execution_status": "EVIDENCE_UNAVAILABLE",
            "entries": [],
        },
        "tempo_bottlenecks": {
            "mode": "mock",
            "evidence_source": "MOCK",
            "trace_source": "tempo",
            "source": "tempo-mock:search",
            "trace_source_available": True,
            "traces_scanned": 3,
            "bottleneck_spans": [
                {
                    "trace_id": "mock0000000000000000000000000001",
                    "service_name": "order-service",
                    "span_name": "worker.task.execute",
                    "duration_ms": 1420.5,
                    "status": "ERROR",
                    "sentinel": "SENTINEL_TEMPO_SECRET_999",
                }
            ],
        },
        "custom_untrusted_probe": {
            "mode": "mock",
            "evidence_source": "MOCK",
            "sentinel": "SENTINEL_UNKNOWN_PROBE_888",
            "fake_latency_ms": 9876,
        },
    }
    raw_snapshot = copy.deepcopy(raw_evidence)

    mode, effective = build_effective_evidence(raw_evidence, execution_mode="live")
    assert mode == "live"

    # Run BOTH specialist diagnosis and remediation proposal through OpenAICompatibleLLMProvider
    await provider.diagnose_specialist_hypothesis(
        agent_id="DB_AGENT",
        fault_type="slow_sql_lock_contention",
        service_name="order-service",
        evidence=effective,
        alert_payload={"service_name": "order-service"},
        skill=skill,
    )
    await provider.propose_remediation(
        fault_type="slow_sql_lock_contention",
        service_name="order-service",
        blackboard=effective,
        alert_payload={"service_name": "order-service"},
        skill=skill,
    )

    assert len(captured) == 2
    forbidden_sentinels = [
        "mock0000000000000000000000000001",
        "1420.5",
        "worker.task.execute",
        "SENTINEL_TEMPO_SECRET_999",
        "custom_untrusted_probe",
        "SENTINEL_UNKNOWN_PROBE_888",
        "9876",
    ]
    for idx, req_body in enumerate(captured):
        serialized = json.dumps(req_body, ensure_ascii=False)
        # LIVE PG lock evidence MUST be preserved
        assert "4242" in serialized, f"Request #{idx} lost LIVE PG blocking PID"
        assert "orders_db" in serialized, f"Request #{idx} lost LIVE PG database_name"
        # MOCK Tempo & unknown probe payloads MUST NOT appear
        for sentinel in forbidden_sentinels:
            assert sentinel not in serialized, (
                f"Request #{idx} leaked forbidden MOCK/unknown sentinel {sentinel!r}!"
            )

    # Structured UNAVAILABLE stub for filtered Tempo
    assert effective["tempo_bottlenecks"]["evidence_source"] == "UNAVAILABLE"
    assert effective["tempo_bottlenecks"]["trace_source_available"] is False
    assert effective["tempo_bottlenecks"]["bottleneck_spans"] == []
    assert "custom_untrusted_probe" not in effective

    # Original raw audit evidence MUST remain untouched
    assert raw_evidence == raw_snapshot


@pytest.mark.parametrize(
    "case_name,tempo_block",
    [
        (
            "conflicting_mode_live_source_mock",
            {
                "mode": "live",
                "evidence_source": "MOCK",
                "trace_source_available": True,
                "bottleneck_spans": [{"trace_id": "LEAK_CONFLICT_1"}],
            },
        ),
        (
            "missing_source_and_mode",
            {
                "trace_source_available": True,
                "bottleneck_spans": [{"trace_id": "LEAK_UNTAGGED_2"}],
            },
        ),
        (
            "unavailable_trace_source",
            {
                "mode": "live",
                "evidence_source": "LIVE",
                "trace_source_available": False,
                "bottleneck_spans": [{"trace_id": "LEAK_UNAVAIL_3"}],
            },
        ),
        (
            "degraded_tempo_status",
            {
                "mode": "live",
                "evidence_source": "LIVE",
                "trace_source_available": True,
                "execution_status": "DEGRADED",
                "degraded_reason": "partial timeout",
                "bottleneck_spans": [{"trace_id": "LEAK_DEGRADED_4"}],
            },
        ),
    ],
)
def test_r6_b1_invalid_tempo_variants_rejected_in_live_mode(
    case_name: str, tempo_block: dict[str, Any]
) -> None:
    sanitized = sanitize_evidence_for_live({"tempo_bottlenecks": tempo_block})
    tb = sanitized["tempo_bottlenecks"]
    assert tb["evidence_source"] == "UNAVAILABLE", f"{case_name} must be filtered to UNAVAILABLE"
    assert tb["trace_source_available"] is False
    assert tb["bottleneck_spans"] == []
    assert "LEAK_" not in json.dumps(sanitized)


def test_r6_b1_valid_live_tempo_and_pure_mock_mode_preserved() -> None:
    live_tempo = {
        "mode": "live",
        "evidence_source": "LIVE",
        "trace_source": "tempo",
        "source": "tempo-live:search",
        "trace_source_available": True,
        "traces_scanned": 2,
        "bottleneck_spans": [
            {
                "trace_id": "live-trace-abc123",
                "span_name": "pg.query.orders",
                "duration_ms": 812.0,
            }
        ],
    }
    mode, effective = build_effective_evidence(
        {"tempo_bottlenecks": live_tempo}, execution_mode="live"
    )
    assert mode == "live"
    assert effective["tempo_bottlenecks"]["evidence_source"] == "LIVE"
    assert effective["tempo_bottlenecks"]["bottleneck_spans"][0]["trace_id"] == "live-trace-abc123"

    mock_ev = {
        "tempo_bottlenecks": {
            "mode": "mock",
            "evidence_source": "MOCK",
            "trace_source_available": True,
            "bottleneck_spans": [{"trace_id": "mock-demo-1"}],
        }
    }
    mock_mode, mock_effective = build_effective_evidence(mock_ev, execution_mode="mock")
    assert mock_mode == "mock"
    assert mock_effective["tempo_bottlenecks"]["bottleneck_spans"][0]["trace_id"] == "mock-demo-1"
