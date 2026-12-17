"""Phase 8.8 Round 5 — Batch 1 (P1):
Unified `effective_evidence` view across consensus, Shapley, proposal, summary, trace, and approval.
Also covers conflicting LIVE/MOCK tags and LIVE missing-entries error_count_5m fallback.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import select

from app.agents.consensus import run_parallel_diagnosis_and_attribution
from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.tools import ToolRegistry
from app.db.models import AgentTask, Incident
from app.db.repositories import get_incident_full, list_trace_events
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


@pytest.mark.asyncio
async def test_r5_b1_real_pg_lock_plus_mock_log_never_leaks_mock_numbers_into_summary_proposal_or_traces(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Exact reproduction of 800368d review P1-1:
    Real LIVE PG16 lock contention + MOCK log (blocked_queries=100, p99_latency_ms=1500):
    - PG lock is confirmed (PENDING_APPROVAL) with LOG_AGENT=UNAVAILABLE (weight=0, shapley=0);
    - Persisted `root_cause_summary`, `remediation_proposal`, Trace events, and approval plan
      MUST NOT contain mocked `100` blocked queries or `1500ms` P99 — MUST show Loki UNAVAILABLE!
    """
    _, session_factory = pg_engine_and_factory
    registry = ToolRegistry(
        execution_mode="live",
        enable_live_remediation=False,
        live_remediation_allowed_app_name="target_order_svc",
    )
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=registry,
        llm_provider=MockLLMProvider(),
    )
    inc = await orch.inject_incident(
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
    )
    async with session_factory() as sess:
        async with sess.begin():
            row = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
            row.blackboard = {
                "evidence": {
                    "db_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "probe_available": True,
                        "database_instance": "127.0.0.1:5436",
                        "database_name": "aiops_mesh_test",
                        "waiting_locks": 1,
                        "blocking_pids": [16308],
                        "candidate_targets": [
                            {
                                "instance_id": "127.0.0.1:5436",
                                "datid": 16384,
                                "database_name": "aiops_mesh_test",
                                "pid": 16308,
                                "backend_start": "2026-12-17T01:00:00+00:00",
                                "xact_start": "2026-12-17T01:05:00+00:00",
                                "application_name": "target_order_svc",
                                "usename": "app_user",
                                "allowed_operation": "cancel_blocking_backend_pid",
                                "eligibility_rule": "blocking_only",
                                "blocked_waiters": [
                                    {
                                        "pid": 16309,
                                        "backend_start": "2026-12-17T01:00:01+00:00",
                                        "xact_start": "2026-12-17T01:05:01+00:00",
                                    }
                                ],
                                "lock_objects": ["orders_tbl"],
                            }
                        ],
                    },
                    "log_diagnostics": {
                        "mode": "mock",
                        "evidence_source": "MOCK",
                        "log_source_available": True,
                        "blocked_queries": 100,
                        "p99_latency_ms": 1500,
                    },
                }
            }
            for ct in (
                await sess.execute(
                    select(AgentTask).where(
                        AgentTask.incident_id == inc.id,
                        AgentTask.agent_role == "COORDINATOR",
                    )
                )
            ).scalars().all():
                ct.status = "COMPLETED"
            sess.add(
                AgentTask(
                    incident_id=inc.id,
                    agent_role="REMEDIATION",
                    step_order=30,
                    action_type="REMEDIATION_PLAN",
                    status="QUEUED",
                    input_payload={"skill_id": "skill.pg16.lock_contention"},
                )
            )

    worker = AgentWorker(orch, worker_id="r5-b1-worker")
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        final = await get_incident_full(sess, inc.id)
        traces = await list_trace_events(sess, inc.id)

    assert final is not None
    assert final.status == "PENDING_APPROVAL"
    assert final.approval is not None
    summary = final.root_cause_summary or ""
    assert "100" not in summary, f"MOCK blocked_queries=100 leaked into root_cause_summary: {summary}"
    assert "1500" not in summary, f"MOCK p99_latency_ms=1500 leaked into root_cause_summary: {summary}"
    assert "UNAVAILABLE" in summary, f"Expected UNAVAILABLE Loki note in summary: {summary}"

    prop = (final.blackboard or {}).get("remediation_proposal") or {}
    assert "100" not in str(prop.get("root_cause_summary", ""))
    assert "1500" not in str(prop.get("root_cause_summary", ""))

    for t in traces:
        if t.event_type == "REMEDIATION_PROPOSED":
            assert "1500" not in str(t.payload)
            assert "blocking 100 queries" not in str(t.payload)


@pytest.mark.asyncio
async def test_r5_b1_conflicting_live_mock_tags_and_live_error_count_5m_without_entries_fail_closed() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    assert pool_skill is not None

    # 1. Conflicting tags {mode: "live", evidence_source: "MOCK"} MUST be rejected in LIVE mode!
    ev_conflict = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "total_connections": 20,
            "max_connections": 100,
            "idle_in_transaction_count": 2,
            "candidate_targets": [{"pid": 1770}],
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "MOCK",  # CONFLICTING!
            "log_source_available": True,
            "entries": [{"message": "ERROR pg.pool.acquire: connection pool exhausted"}],
        },
    }
    cons_1, shapley_1 = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_conflict,
        alert_payload={},
        skill=pool_skill,
        execution_mode="live",
    )
    assert cons_1.status == "CONFLICT_FAIL_CLOSED"
    assert cons_1.evidence_sufficient is False
    by_agent = {h.agent_id: h for h in cons_1.hypotheses}
    assert by_agent["LOG_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent["LOG_AGENT"].weight == 0.0
    assert {a.agent_id: a.shapley_value for a in shapley_1.attributions}["LOG_AGENT"] == 0.0

    # 2. LIVE log with error_count_5m but NO entries MUST NOT fall back to mock shape!
    ev_no_entries = {
        "db_diagnostics": ev_conflict["db_diagnostics"],
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source_available": True,
            "error_count_5m": 42,
        },
    }
    cons_2, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_no_entries,
        alert_payload={},
        skill=pool_skill,
        execution_mode="live",
    )
    assert cons_2.status == "CONFLICT_FAIL_CLOSED"
    assert cons_2.evidence_sufficient is False
