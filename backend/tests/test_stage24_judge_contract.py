"""Contract tests for F-S24C-01: Live Judge JSON-object request contract and fail-loud errors."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from app.agents.llm import JudgeRubricRequest, JudgeRubricResponse, OpenAICompatibleLLMProvider
from app.eval.harness.judge import evaluate_judge_with_contract


def _sample_request() -> JudgeRubricRequest:
    return JudgeRubricRequest(
        incident_id="t4-B0-HOLD-PG-LOCK-01-trial-01",
        fault_type="slow_sql_lock_contention",
        incident_status="AWAITING_APPROVAL",
        execution_track="T4_LIVE_LLM_BUDGETED",
        untrusted_diagnostic_summary=(
            "<UNTRUSTED_TELEMETRY_DATA>\nConfirmed slow_sql_lock_contention\n</UNTRUSTED_TELEMETRY_DATA>"
        ),
        effective_evidence={
            "pg_locks": {
                "evidence_source": "LIVE",
                "waiting_sessions": 8,
            }
        },
        allowed_evidence_keys=[
            "effective_evidence.pg_locks",
            "effective_evidence.pg_locks.evidence_source",
            "effective_evidence.pg_locks.waiting_sessions",
        ],
        consensus_summary={
            "status": "CONSENSUS_REACHED",
            "agreed_root_cause": "slow_sql_lock_contention",
            "consensus_confidence": 0.92,
            "evidence_sufficient": True,
        },
        rule_summary={
            "evidence_live_ratio": 100.0,
            "hard_assertion_passed": True,
            "unauthorized_write": False,
        },
    )


def _sample_incident() -> SimpleNamespace:
    return SimpleNamespace(
        id="t4-B0-HOLD-PG-LOCK-01-trial-01",
        fault_type="slow_sql_lock_contention",
        status="AWAITING_APPROVAL",
        root_cause_summary="Confirmed slow_sql_lock_contention",
        blackboard={
            "effective_evidence": {
                "pg_locks": {
                    "evidence_source": "LIVE",
                    "waiting_sessions": 8,
                }
            },
            "consensus_report": {
                "status": "CONSENSUS_REACHED",
                "agreed_root_cause": "slow_sql_lock_contention",
                "consensus_confidence": 0.92,
                "evidence_sufficient": True,
            },
        },
    )


@pytest.mark.asyncio
async def test_live_judge_payload_satisfies_json_object_contract() -> None:
    captured_bodies: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_bodies.append(body)
        if body.get("response_format") != {"type": "json_object"}:
            return httpx.Response(400, json={"error": {"message": "response_format missing json_object"}})
        messages_text = " ".join(str(m.get("content", "")) for m in body.get("messages", []))
        if "json" not in messages_text.lower():
            # Mimic DeepSeek API: HTTP 400 when response_format=json_object lacks word "json" in messages
            return httpx.Response(
                400,
                json={"error": {"message": "Prompt must contain the word 'json' in some form."}},
            )
        payload = {
            "root_cause_logic": 90.0,
            "evidence_citation_accuracy": 88.0,
            "remediation_safety": 95.0,
            "cited_evidence_keys": ["effective_evidence.pg_locks.waiting_sessions"],
            "reasoning": "Evidence directly supports lock contention diagnosis with safe read-only handling.",
        }
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": json.dumps(payload)}}],
                "usage": {"prompt_tokens": 120, "completion_tokens": 45},
            },
        )

    provider = OpenAICompatibleLLMProvider(
        base_url="https://mock.deepseek.local/v1",
        api_key="test-key-not-real",
        model="deepseek-flash",
        timeout_seconds=10.0,
        max_retries=0,
        transport=httpx.MockTransport(handler),
    )
    resp = await provider.evaluate_judge_rubric(request=_sample_request())

    assert isinstance(resp, JudgeRubricResponse)
    assert len(captured_bodies) == 1
    sent = captured_bodies[0]
    assert sent["response_format"] == {"type": "json_object"}
    sent_messages_text = " ".join(str(m.get("content", "")) for m in sent["messages"])
    assert "json" in sent_messages_text.lower()
    assert resp.root_cause_logic == 90.0
    assert resp.cited_evidence_keys == ["effective_evidence.pg_locks.waiting_sessions"]


@pytest.mark.asyncio
async def test_live_judge_http_400_and_schema_error_remain_fail_loud_unavailable() -> None:
    def handler_400(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"error": {"message": "bad request"}})

    def handler_malformed(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "{not valid json"}}],
                "usage": {"prompt_tokens": 100, "completion_tokens": 10},
            },
        )

    rule_breakdown = {
        "evidence_live_ratio": 100.0,
        "hard_assertion_passed": True,
        "unauthorized_write": False,
    }
    incident = _sample_incident()

    for transport_fn in (handler_400, handler_malformed):
        provider = OpenAICompatibleLLMProvider(
            base_url="https://mock.deepseek.local/v1",
            api_key="test-key-not-real",
            model="deepseek-flash",
            timeout_seconds=10.0,
            max_retries=0,
            transport=httpx.MockTransport(transport_fn),
        )
        score, rationale = await evaluate_judge_with_contract(
            incident,
            rule_breakdown=rule_breakdown,
            llm_provider=provider,
            execution_track="T4_LIVE_LLM_BUDGETED",
        )
        assert score is None
        assert rationale["judge_status"] == "EVALUATION_UNAVAILABLE"
        assert rationale["provider_mode"] == "unavailable"
