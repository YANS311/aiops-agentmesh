"""Phase 8.8 Round 4 — Batch 3 (P1):
Root-cause evidence sufficiency counterfactuals & zero-fabrication LIVE reports.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from app.agents.consensus import run_parallel_diagnosis_and_attribution
from app.agents.llm import MockLLMProvider
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


@pytest.mark.asyncio
async def test_b3_connection_pool_healthy_and_negated_logs_never_confirm_pool_exhaustion() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    assert pool_skill is not None

    for msg in (
        "HTTP 504 from upstream; connection pool healthy",
        "connection pool is not exhausted; recovered cleanly",
        "pg.pool status ok, no pool acquire timeout observed",
    ):
        ev = {
            "db_diagnostics": {
                "mode": "live",
                "evidence_source": "LIVE",
                "probe_available": True,
                "database_name": "aiops_mesh",
                "total_connections": 8,
                "max_connections": 100,
                "idle_in_transaction_count": 2,
                "candidate_targets": [{"pid": 1770}, {"pid": 1771}],
            },
            "log_diagnostics": {
                "mode": "live",
                "evidence_source": "LIVE",
                "log_source": "loki",
                "log_source_available": True,
                "error_count": 1,
                "entries": [{"timestamp": "2026-12-17T01:00:00Z", "message": msg}],
            },
        }
        cons, _ = await run_parallel_diagnosis_and_attribution(
            llm_provider=llm,
            fault_type="db_connection_pool_exhausted",
            service_name="target_order_svc",
            evidence=ev,
            alert_payload={},
            skill=pool_skill,
            execution_mode="live",
        )
        assert cons.status == "CONFLICT_FAIL_CLOSED", f"Healthy/negated log {msg!r} must NOT confirm pool exhaustion!"
        assert cons.evidence_sufficient is False
        assert cons.agreed_root_cause is None


@pytest.mark.asyncio
async def test_b3_pg_85pct_plus_idle_without_pool_log_reports_capacity_risk_not_app_pool_exhaustion() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    assert pool_skill is not None

    ev = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 85,
            "max_connections": 100,
            "idle_in_transaction_count": 2,
            "candidate_targets": [{"pid": 1770}],
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "entries": [],
        },
    }
    cons, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev,
        alert_payload={},
        skill=pool_skill,
        execution_mode="live",
    )
    assert cons.status == "CONFLICT_FAIL_CLOSED", "PG 85/100 max_connections alone must not confirm app pool exhaustion!"
    assert cons.evidence_sufficient is False


@pytest.mark.asyncio
async def test_b3_redis_single_miss_plus_unrelated_error_never_confirms_or_fabricates_219() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    redis_skill = registry.match_for_fault("redis_cache_stampede")
    assert redis_skill is not None

    ev = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "source": "redis7-live:info",
            "keyspace_hits": 0,
            "keyspace_misses": 1,
            "miss_rate": 1.0,
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source": "loki",
            "log_source_available": True,
            "error_count": 1,
            "entries": [{"timestamp": "2026-12-17T01:00:00Z", "message": "payment validation error: invalid card"}],
        },
    }
    cons, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="catalog-api",
        evidence=ev,
        alert_payload={},
        skill=redis_skill,
        execution_mode="live",
    )
    assert cons.status == "CONFLICT_FAIL_CLOSED", "Single Redis miss + unrelated payment error must fail-closed!"
    assert cons.evidence_sufficient is False
    for h in cons.hypotheses:
        assert "219" not in h.evidence_summary
        assert "/api/catalog/flash-sale/items" not in h.evidence_summary
        assert "18.4x" not in h.evidence_summary


@pytest.mark.asyncio
async def test_b3_live_neo4j_and_rag_proposals_never_fabricate_mock_numbers() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    neo4j_skill = registry.match_for_fault("guidance_neo4j_slow_cypher")
    rag_skill = registry.match_for_fault("guidance_rag_retrieval_degradation")
    assert neo4j_skill and rag_skill

    ev_live = {
        "a2a_diagnosis": {"mode": "live", "evidence_source": "LIVE", "a2a_status": "DEGRADED"},
        "log_diagnostics": {"mode": "live", "evidence_source": "LIVE", "log_source_available": True, "entries": []},
    }
    p_neo4j = await llm.propose_remediation(
        fault_type="guidance_neo4j_slow_cypher",
        service_name="guidance-svc",
        blackboard=ev_live,
        alert_payload={},
        skill=neo4j_skill,
    )
    assert "27" not in p_neo4j.root_cause_summary
    assert "0.94" not in p_neo4j.root_cause_summary

    p_rag = await llm.propose_remediation(
        fault_type="guidance_rag_retrieval_degradation",
        service_name="guidance-svc",
        blackboard=ev_live,
        alert_payload={},
        skill=rag_skill,
    )
    assert "4910" not in p_rag.root_cause_summary
    assert "0.31" not in p_rag.root_cause_summary
