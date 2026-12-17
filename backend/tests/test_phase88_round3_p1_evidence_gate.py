"""Phase 8.8 Round 3 — Batch 2 (P1): Deterministic Evidence Sufficiency Gate tests.

Separates three independent dimensions:
  1. Evidence availability (can telemetry be collected?)
  2. Evidence sufficiency (do observed facts actually support the specific root cause?)
  3. Consensus agreement (do independent agents agree?)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from app.agents.consensus import ConsensusArbiter, run_parallel_diagnosis_and_attribution
from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.shapley import DiagnosticHypothesis
from app.agents.tools import ToolRegistry
from app.db.models import AgentTask, Incident
from app.db.repositories import get_incident_full
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


class _OverconfidentBypassLLM(MockLLMProvider):
    """Adversarial LLM stub that self-reports confidence=0.99 for all 3 agents even when
    observed telemetry is insufficient, proving the deterministic EvidenceSufficiencyGate
    cannot be bypassed by LLM self-reported confidence.
    """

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
            evidence_summary=f"{agent_id} claims 99% confidence without sufficient facts.",
        )


@pytest.mark.asyncio
async def test_p1_evidence_sufficiency_gate_blocks_all_insufficient_live_scenarios() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    lock_skill = registry.match_for_fault("slow_sql_lock_contention")
    redis_skill = registry.match_for_fault("redis_cache_stampede")
    assert pool_skill and lock_skill and redis_skill

    # 1. Generic gateway 504 (with error_count=1!) + DB unavailable -> MUST FAIL-CLOSED
    ev_504_no_db = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source": "loki",
            "log_source_available": True,
            "error_count": 1,
            "entries": [{"timestamp": "2026-12-16T01:00:00Z", "message": "upstream gateway timeout 504"}],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "total_connections": None,
            "max_connections": None,
            "idle_in_transaction_count": None,
            "candidate_targets": [],
        },
    }
    cons_1, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_504_no_db,
        alert_payload={},
        skill=pool_skill,
    )
    assert cons_1.status == "CONFLICT_FAIL_CLOSED", f"Generic 504 + DB unavail must fail-closed: {cons_1}"
    assert cons_1.agreed_root_cause is None
    assert cons_1.evidence_sufficient is False

    # 2. PG 8/100 + 1 idle + generic 504 (with error_count=1!) -> MUST FAIL-CLOSED
    ev_8_100_plus_504 = {
        "log_diagnostics": ev_504_no_db["log_diagnostics"],
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 8,
            "max_connections": 100,
            "idle_in_transaction_count": 1,
            "oldest_idle_tx_seconds": 3.11,
            "candidate_targets": [{"pid": 1770}],
        },
    }
    cons_2, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_8_100_plus_504,
        alert_payload={},
        skill=pool_skill,
    )
    assert cons_2.status == "CONFLICT_FAIL_CLOSED", f"8/100 + generic 504 must fail-closed: {cons_2}"
    assert cons_2.agreed_root_cause is None
    assert cons_2.evidence_sufficient is False

    # 3. PG 80/100 + 0 idle + 0 candidates + no valid logs -> MUST FAIL-CLOSED
    #    (PG instance max_connections != app pool exhaustion)
    ev_80_100_no_idle = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "entries": [],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 80,
            "max_connections": 100,
            "idle_in_transaction_count": 0,
            "candidate_targets": [],
        },
    }
    cons_3, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_80_100_no_idle,
        alert_payload={},
        skill=pool_skill,
    )
    assert cons_3.status == "CONFLICT_FAIL_CLOSED", f"80/100 with 0 idle & no logs must fail-closed: {cons_3}"
    assert cons_3.agreed_root_cause is None
    assert cons_3.evidence_sufficient is False

    # 4. Redis 1000 hits / 0 misses (miss_rate=0.0) + no logs -> MUST FAIL-CLOSED, NO 18.4x, NO 2 votes from 1 probe!
    ev_redis_healthy = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "entries": [],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "source": "redis7-live:info",
            "keyspace_hits": 1000,
            "keyspace_misses": 0,
            "miss_rate": 0.0,
        },
    }
    cons_4, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="catalog-api",
        evidence=ev_redis_healthy,
        alert_payload={},
        skill=redis_skill,
    )
    assert cons_4.status == "CONFLICT_FAIL_CLOSED", f"Healthy Redis 1000 hits/0 misses must fail-closed: {cons_4}"
    assert cons_4.agreed_root_cause is None
    assert cons_4.evidence_sufficient is False
    for h in cons_4.hypotheses:
        assert "18.4x" not in h.evidence_summary
        assert "catalog:flash_sale:top100" not in h.evidence_summary
    by_agent_4 = {h.agent_id: h for h in cons_4.hypotheses}
    assert by_agent_4["DB_AGENT"].evidence_source == "UNAVAILABLE", (
        "Single Redis probe must NOT grant DB_AGENT an independent LIVE vote!"
    )

    # 5. Unattributed lock wait (waiting_locks=1, blocking_pids=[]) -> MUST FAIL-CLOSED
    ev_unattributed_lock = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "entries": [],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "waiting_locks": 1,
            "blocking_pids": [],
            "candidate_targets": [],
        },
    }
    cons_5, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
        evidence=ev_unattributed_lock,
        alert_payload={},
        skill=lock_skill,
    )
    assert cons_5.status == "CONFLICT_FAIL_CLOSED"
    assert cons_5.agreed_root_cause is None
    assert cons_5.evidence_sufficient is False

    # 6. Adversarial overconfident LLM (all 3 agents report 0.99) on insufficient evidence
    #    MUST STILL BE BLOCKED by deterministic EvidenceSufficiencyGate!
    cons_adv, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=_OverconfidentBypassLLM(),
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_80_100_no_idle,
        alert_payload={},
        skill=pool_skill,
    )
    assert cons_adv.status == "CONFLICT_FAIL_CLOSED", (
        "Deterministic EvidenceSufficiencyGate MUST block overconfident LLM on insufficient evidence!"
    )
    assert cons_adv.evidence_sufficient is False


@pytest.mark.asyncio
async def test_p1_evidence_sufficiency_gate_allows_positive_verified_cases() -> None:
    registry = SkillRegistry(SKILLS_DIR)
    llm = MockLLMProvider()
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    lock_skill = registry.match_for_fault("slow_sql_lock_contention")
    assert pool_skill and lock_skill

    # Positive 1: Real local PG blocking chain (waiting_locks=1, blocking_pids=[1770])
    ev_local_lock = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "entries": [],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "waiting_locks": 1,
            "blocking_pids": [1770],
            "candidate_targets": [{"pid": 1770, "eligibility_rule": "blocking_only"}],
        },
    }
    cons_lock, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
        evidence=ev_local_lock,
        alert_payload={},
        skill=lock_skill,
    )
    assert cons_lock.evidence_sufficient is True
    assert cons_lock.status == "CONSENSUS_REACHED"
    assert cons_lock.agreed_root_cause == "slow_sql_lock_contention"

    # Positive 2: Explicit pool exhaustion log + PG idle-in-tx evidence
    ev_pool_verified = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source": "loki",
            "log_source_available": True,
            "error_count": 3,
            "entries": [
                {"timestamp": "2026-12-16T01:00:00Z", "message": "ERROR pg.pool.acquire: connection pool exhausted"}
            ],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 42,
            "max_connections": 100,
            "idle_in_transaction_count": 2,
            "oldest_idle_tx_seconds": 35.0,
            "candidate_targets": [{"pid": 1770, "eligibility_rule": "idle_in_tx_only"}],
        },
    }
    cons_pool, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="payment-core",
        evidence=ev_pool_verified,
        alert_payload={},
        skill=pool_skill,
    )
    assert cons_pool.evidence_sufficient is True
    assert cons_pool.status == "CONSENSUS_REACHED"
    assert cons_pool.agreed_root_cause == "db_connection_pool_exhausted"


@pytest.mark.asyncio
async def test_p1_orchestrator_end_to_end_never_creates_approval_on_generic_504(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Full Orchestrator test: generic 504 + DB unavailable MUST route to NEEDS_HUMAN_REVIEW
    and MUST NOT create RemediationApproval.
    """
    _, session_factory = pg_engine_and_factory
    registry = ToolRegistry(execution_mode="live", enable_live_remediation=False)
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=registry,
        llm_provider=MockLLMProvider(),
    )
    inc = await orch.inject_incident(
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
    )
    async with session_factory() as sess:
        async with sess.begin():
            inc_row = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
            inc_row.blackboard = {
                "evidence": {
                    "log_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "log_source": "loki",
                        "log_source_available": True,
                        "error_count": 1,
                        "entries": [
                            {"timestamp": "2026-12-16T01:00:00Z", "message": "upstream gateway timeout 504"}
                        ],
                    },
                    "db_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "probe_available": False,
                        "total_connections": None,
                        "max_connections": None,
                        "idle_in_transaction_count": None,
                        "candidate_targets": [],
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
                    input_payload={"skill_id": "skill.pg16.pool_exhaustion"},
                )
            )

    worker = AgentWorker(orch, worker_id="p88r3-worker-p1-504")
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        final = await get_incident_full(sess, inc.id)
    assert final is not None
    assert final.status == "NEEDS_HUMAN_REVIEW"
    assert final.approval is None
