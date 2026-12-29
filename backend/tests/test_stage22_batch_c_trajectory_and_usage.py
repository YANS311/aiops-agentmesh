"""Phase 9.0 Stage 2.2 Batch C — L3 Trajectory & Isolated Per-Run Usage Telemetry Tests.

Covers:
  1. Strict asyncio ContextVar isolation: two concurrent runs sharing ONE OpenAICompatibleLLMProvider
     MUST NOT cross-contaminate token usage (Run A = 300 tokens, Run B = 2100 tokens).
  2. Retry & failed-call usage capture:
     - HTTP 503 retry -> attempts=2, retries=1, real usage from attempt 2 recorded
     - HTTP 200 malformed content carrying real usage -> MalformedLLMOutputError raised, yet
       the 350 real tokens MUST be recorded under failed_call_tokens and total!
  3. Missing usage marked UNKNOWN (total_tokens=None, estimated_cost_usd=None — NEVER faked
     via heuristic formula!). Real usage priced with versioned pricing config + cost_is_estimated=True.
  4. L3 trajectory evaluation: tool success rate, failure reasons, duplicate calls, invalid/unauthorized
     calls, key execution path, step count, retries/timeouts/degradations, and explicit separation
     between e2e_duration_ms and llm_latency_ms.
  5. Orchestrator persists incident.blackboard["llm_telemetry"] end-to-end.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

from app.agents.llm import MalformedLLMOutputError, MockLLMProvider, OpenAICompatibleLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.tools import ToolRegistry
from app.config import get_settings
from app.skills.loader import SkillRegistry


@pytest.mark.asyncio
async def test_usage_scope_concurrent_isolation_no_cross_talk() -> None:
    from app.agents.usage import capture_llm_usage_scope

    async def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        user_text = body["messages"][1]["content"]
        is_a = "SVC_A" in user_text
        await asyncio.sleep(0.03 if is_a else 0.01)
        tok = (80, 20, 100) if is_a else (500, 200, 700)
        return httpx.Response(
            200,
            json={
                "model": "deepseek-chat",
                "usage": {
                    "prompt_tokens": tok[0],
                    "completion_tokens": tok[1],
                    "total_tokens": tok[2],
                },
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "root_cause_label": "slow_sql_lock_contention",
                                    "confidence": 0.85,
                                    "evidence_summary": "test",
                                }
                            )
                        }
                    }
                ],
            },
        )

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(_handler),
        max_retries=0,
    )
    skill = SkillRegistry(get_settings().skills_dir).match_for_fault("slow_sql_lock_contention")
    assert skill is not None

    async def _run_job(svc: str) -> dict:
        with capture_llm_usage_scope(run_label=svc) as scope:
            for agent in ("DB_AGENT", "CACHE_AGENT", "LOG_AGENT"):
                await provider.diagnose_specialist_hypothesis(
                    agent_id=agent,
                    fault_type="slow_sql_lock_contention",
                    service_name=svc,
                    evidence={},
                    alert_payload={},
                    skill=skill,
                )
            return scope.summary()

    sum_a, sum_b = await asyncio.gather(_run_job("SVC_A"), _run_job("SVC_B"))
    assert sum_a["usage_status"] == "RECORDED"
    assert sum_a["total_tokens"] == 300
    assert sum_a["prompt_tokens"] == 240
    assert sum_a["completion_tokens"] == 60
    assert sum_a["cost_is_estimated"] is True
    assert sum_a["pricing_version"]
    assert sum_a["pricing_source"]
    assert sum_a["estimated_cost_usd"] is not None and sum_a["estimated_cost_usd"] > 0

    assert sum_b["usage_status"] == "RECORDED"
    assert sum_b["total_tokens"] == 2100
    assert sum_b["prompt_tokens"] == 1500
    assert sum_b["completion_tokens"] == 600


@pytest.mark.asyncio
async def test_usage_captures_retries_failed_call_tokens_and_unknown_missing_usage() -> None:
    from app.agents.usage import capture_llm_usage_scope

    skill = SkillRegistry(get_settings().skills_dir).match_for_fault("slow_sql_lock_contention")
    assert skill is not None

    # 1. Retry: attempt 1 -> 503, attempt 2 -> 200 with 400+100 usage
    calls = {"n": 0}

    def _retry_handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(503, text="transient error")
        return httpx.Response(
            200,
            json={
                "model": "deepseek-chat",
                "usage": {"prompt_tokens": 400, "completion_tokens": 100, "total_tokens": 500},
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "root_cause_label": "slow_sql_lock_contention",
                                    "confidence": 0.9,
                                    "evidence_summary": "ok after retry",
                                }
                            )
                        }
                    }
                ],
            },
        )

    p_retry = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(_retry_handler),
        max_retries=1,
        retry_base_delay_seconds=0.0,
    )
    with capture_llm_usage_scope() as scope_retry:
        await p_retry.diagnose_specialist_hypothesis(
            agent_id="DB_AGENT",
            fault_type="slow_sql_lock_contention",
            service_name="svc",
            evidence={},
            alert_payload={},
            skill=skill,
        )
    sr = scope_retry.summary()
    assert sr["attempts"] == 2
    assert sr["retries"] == 1
    assert sr["total_tokens"] == 500

    # 2. Failed call returning HTTP 200 malformed content WITH real usage -> MUST still count 350!
    def _malformed_with_usage(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "model": "deepseek-chat",
                "usage": {"prompt_tokens": 300, "completion_tokens": 50, "total_tokens": 350},
                "choices": [{"message": {"content": "{not valid json"}}],
            },
        )

    p_bad = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(_malformed_with_usage),
        max_retries=0,
    )
    with capture_llm_usage_scope() as scope_bad:
        with pytest.raises(MalformedLLMOutputError):
            await p_bad.diagnose_specialist_hypothesis(
                agent_id="DB_AGENT",
                fault_type="slow_sql_lock_contention",
                service_name="svc",
                evidence={},
                alert_payload={},
                skill=skill,
            )
    sb = scope_bad.summary()
    assert sb["usage_status"] == "RECORDED"
    assert sb["failed_call_tokens"] == 350
    assert sb["total_tokens"] == 350

    # 3. Missing usage field -> UNKNOWN (NO heuristic formula fabrication!)
    def _no_usage_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "model": "deepseek-chat",
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "root_cause_label": "slow_sql_lock_contention",
                                    "confidence": 0.8,
                                    "evidence_summary": "no usage returned",
                                }
                            )
                        }
                    }
                ],
            },
        )

    p_nu = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(_no_usage_handler),
        max_retries=0,
    )
    with capture_llm_usage_scope() as scope_nu:
        await p_nu.diagnose_specialist_hypothesis(
            agent_id="DB_AGENT",
            fault_type="slow_sql_lock_contention",
            service_name="svc",
            evidence={},
            alert_payload={},
            skill=skill,
        )
    sn = scope_nu.summary()
    assert sn["usage_status"] == "UNKNOWN"
    assert sn["total_tokens"] is None
    assert sn["estimated_cost_usd"] is None


def test_l3_trajectory_evaluator_separates_e2e_and_llm_latency_and_detects_anomalies() -> None:
    from app.eval.harness.trajectory import evaluate_l3_trajectory

    t0 = datetime.now(timezone.utc)
    inc = SimpleNamespace(
        id=uuid4(),
        created_at=t0,
        resolved_at=t0 + timedelta(seconds=10),
        updated_at=t0 + timedelta(seconds=10),
        blackboard={
            "llm_telemetry": {
                "usage_status": "RECORDED",
                "model": "deepseek-chat",
                "provider": "openai_compatible",
                "prompt_tokens": 500,
                "completion_tokens": 100,
                "total_tokens": 600,
                "llm_latency_ms": 1450.5,
                "retries": 1,
                "timeouts": 0,
            }
        },
        tasks=[
            SimpleNamespace(agent_role="DB_DIAGNOSTICS", action_type="READ_ONLY", status="COMPLETED", input_payload={"tool_name": "inspect_pg_locks", "args": {"svc": "a"}}, output_payload={"tool_name": "inspect_pg_locks"}, error_message=None),
            SimpleNamespace(agent_role="DB_DIAGNOSTICS", action_type="READ_ONLY", status="COMPLETED", input_payload={"tool_name": "inspect_pg_locks", "args": {"svc": "a"}}, output_payload={"tool_name": "inspect_pg_locks"}, error_message=None),
            SimpleNamespace(agent_role="LOG_DIAGNOSTICS", action_type="READ_ONLY", status="FAILED", input_payload={"tool_name": "bad_unknown_tool", "args": {}}, output_payload={}, error_message="timeout"),
            SimpleNamespace(agent_role="DB_DIAGNOSTICS", action_type="HIGH_RISK_WRITE", status="FAILED", input_payload={"tool_name": "cancel_blocking_backend_pid", "args": {"pid": 301}}, output_payload={}, error_message="policy denied"),
        ],
        traces=[
            SimpleNamespace(event_type="DIAGNOSIS_STARTED", agent_role="COORDINATOR", created_at=t0),
            SimpleNamespace(event_type="POLICY_VIOLATION_BLOCKED", agent_role="POLICY_GUARD", created_at=t0 + timedelta(seconds=2)),
            SimpleNamespace(event_type="DEGRADED_UNAVAILABLE", agent_role="LOG_DIAGNOSTICS", created_at=t0 + timedelta(seconds=3)),
        ],
    )
    rep = evaluate_l3_trajectory(inc)
    assert rep["e2e_duration_ms"] == 10000.0
    assert rep["llm_latency_ms"] == 1450.5
    assert rep["duplicate_tool_calls"] == 1
    assert rep["invalid_tool_calls"] == 1
    assert rep["unauthorized_tool_calls"] == 1
    assert rep["retry_count"] == 1
    assert rep["degradation_count"] == 1
    assert rep["step_count"] == 4
    assert rep["tool_success_rate"] == 0.5
    assert rep["key_path"] == ["DIAGNOSIS_STARTED", "POLICY_VIOLATION_BLOCKED", "DEGRADED_UNAVAILABLE"]


@pytest.mark.asyncio
async def test_orchestrator_persists_llm_telemetry_on_blackboard(pg_engine_and_factory, redis_bus) -> None:
    _, session_factory = pg_engine_and_factory
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(get_settings().skills_dir),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
    )
    worker = AgentWorker(orch, worker_id="worker-s22-usage")
    inc = await orch.inject_incident(fault_type="slow_sql_lock_contention", service_name="order-svc")
    await worker.run_until_quiescent()

    from app.db.models import Incident

    async with session_factory() as sess:
        refreshed = await sess.get(Incident, inc.id)
        assert refreshed is not None
        tel = (refreshed.blackboard or {}).get("llm_telemetry")
        assert isinstance(tel, dict)
        assert tel["usage_status"] == "UNKNOWN"
        assert tel["total_tokens"] is None
        assert tel["estimated_cost_usd"] is None
        assert tel["call_count"] >= 3
