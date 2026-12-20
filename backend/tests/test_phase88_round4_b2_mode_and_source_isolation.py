"""Phase 8.8 Round 4 — Batch 2 (P1):
Explicit execution_mode & strict LIVE/MOCK evidence source isolation tests.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from app.agents.consensus import run_parallel_diagnosis_and_attribution
from app.agents.llm import MockLLMProvider
from app.agents.shapley import DiagnosticHypothesis
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


class _OverconfidentLLM(MockLLMProvider):
    async def diagnose_specialist_hypothesis(
        self,
        *,
        agent_id: str,
        fault_type: str,
        service_name: str,
        evidence: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: Any,
    ) -> DiagnosticHypothesis:
        return DiagnosticHypothesis(
            agent_id=agent_id,
            root_cause_label=fault_type,
            confidence=0.99,
            weight=1.0,
            evidence_source="LIVE",
            evidence_summary=f"{agent_id} overconfident 0.99 claim.",
        )


@pytest.mark.asyncio
async def test_b2_empty_or_untagged_evidence_cannot_pass_live_or_default_gate_even_with_099_llm() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    assert pool_skill is not None

    # 1. Completely empty evidence {} with 0.99 LLM -> MUST fail-closed (never silently treated as MOCK!)
    cons_empty, shapley_empty = await run_parallel_diagnosis_and_attribution(
        llm_provider=_OverconfidentLLM(),
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence={},
        alert_payload={},
        skill=pool_skill,
        execution_mode="live",
    )
    assert cons_empty.status == "CONFLICT_FAIL_CLOSED"
    assert cons_empty.evidence_sufficient is False
    assert cons_empty.valid_voter_count == 0
    for attr in shapley_empty.attributions:
        assert attr.shapley_value == 0.0

    # 2. Missing evidence_source tags (untagged dict) with 0.99 LLM -> MUST fail-closed in LIVE mode
    cons_untagged, shapley_untagged = await run_parallel_diagnosis_and_attribution(
        llm_provider=_OverconfidentLLM(),
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence={
            "db_diagnostics": {"total_connections": 95, "max_connections": 100, "idle_in_transaction_count": 3},
            "log_diagnostics": {"entries": [{"message": "ERROR pg.pool.acquire: connection pool exhausted"}]},
        },
        alert_payload={},
        skill=pool_skill,
        execution_mode="live",
    )
    assert cons_untagged.status == "CONFLICT_FAIL_CLOSED"
    assert cons_untagged.evidence_sufficient is False
    assert cons_untagged.valid_voter_count == 0
    for attr in shapley_untagged.attributions:
        assert attr.shapley_value == 0.0


@pytest.mark.asyncio
async def test_b2_mixed_live_and_mock_evidence_strips_mock_from_voting_and_shapley() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    lock_skill = registry.match_for_fault("slow_sql_lock_contention")
    assert pool_skill and lock_skill

    # 1. LIVE PG (8/100 + 1 idle) + MOCK pool timeout log -> MOCK log MUST NOT supplement LIVE chain!
    ev_mixed_1 = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 8,
            "max_connections": 100,
            "idle_in_transaction_count": 1,
            "candidate_targets": [{"pid": 1770}],
        },
        "log_diagnostics": {
            "mode": "mock",
            "evidence_source": "MOCK",
            "log_source_available": True,
            "error_count_5m": 418,
            "entries": [{"message": "ERROR pg.pool.acquire: connection pool exhausted"}],
        },
    }
    cons_1, shapley_1 = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_mixed_1,
        alert_payload={},
        skill=pool_skill,
        execution_mode="live",
    )
    assert cons_1.status == "CONFLICT_FAIL_CLOSED"
    assert cons_1.evidence_sufficient is False
    by_agent_1 = {h.agent_id: h for h in cons_1.hypotheses}
    shapley_by_1 = {a.agent_id: a for a in shapley_1.attributions}
    assert by_agent_1["LOG_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent_1["LOG_AGENT"].weight == 0.0
    assert shapley_by_1["LOG_AGENT"].shapley_value == 0.0

    # 2. MOCK lock chain + LIVE generic log -> MOCK DB lock chain MUST get weight=0 & Shapley=0!
    ev_mixed_2 = {
        "db_diagnostics": {
            "mode": "mock",
            "evidence_source": "MOCK",
            "probe_available": True,
            "waiting_locks": 3,
            "blocking_pids": [41892],
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source_available": True,
            "entries": [{"message": "slow query warning"}],
        },
    }
    cons_2, shapley_2 = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
        evidence=ev_mixed_2,
        alert_payload={},
        skill=lock_skill,
        execution_mode="live",
    )
    assert cons_2.status == "CONFLICT_FAIL_CLOSED"
    assert cons_2.evidence_sufficient is False
    by_agent_2 = {h.agent_id: h for h in cons_2.hypotheses}
    shapley_by_2 = {a.agent_id: a for a in shapley_2.attributions}
    assert by_agent_2["DB_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent_2["DB_AGENT"].weight == 0.0
    assert shapley_by_2["DB_AGENT"].shapley_value == 0.0


@pytest.mark.asyncio
async def test_b2_neo4j_rag_and_unknown_faults_fail_closed_in_live_mode_even_with_099_llm() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    neo4j_skill = registry.match_for_fault("guidance_neo4j_slow_cypher")
    rag_skill = registry.match_for_fault("guidance_rag_retrieval_degradation")
    assert neo4j_skill and rag_skill

    ev_degraded_a2a = {
        "a2a_diagnosis": {
            "mode": "live",
            "evidence_source": "LIVE",
            "a2a_status": "DEGRADED",
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source_available": True,
            "entries": [{"message": "cypher timeout warning"}],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
        },
    }

    for fault_type, skill in (
        ("guidance_neo4j_slow_cypher", neo4j_skill),
        ("guidance_rag_retrieval_degradation", rag_skill),
    ):
        for provider in (MockLLMProvider(), _OverconfidentLLM()):
            cons, _ = await run_parallel_diagnosis_and_attribution(
                llm_provider=provider,
                fault_type=fault_type,
                service_name="guidance-svc",
                evidence=ev_degraded_a2a,
                alert_payload={},
                skill=skill,
                execution_mode="live",
            )
            assert cons.status == "CONFLICT_FAIL_CLOSED", f"{fault_type} must fail-closed in LIVE mode"
            assert cons.evidence_sufficient is False
            for h in cons.hypotheses:
                assert "27" not in h.evidence_summary
                assert "418" not in h.evidence_summary
                assert "219" not in h.evidence_summary
