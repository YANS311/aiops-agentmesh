"""Phase 8.8: Independent RED -> GREEN tests for:
1. Diagnosis truthfulness, evidence grounding, and UNAVAILABLE telemetry degradation (SRE).
2. Shared PostgreSQL instance isolation for `aiops_pg_waiting_locks` and blocking-chain diagnostics (DBA).
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.consensus import run_parallel_diagnosis_and_attribution
from app.agents.llm import MockLLMProvider
from app.agents.tools import _live_inspect_pg_locks
from app.config import get_settings
from app.observability.metrics import PG_WAITING_LOCKS_GAUGE, refresh_db_gauges
from app.skills.loader import SkillRegistry

REPO_ROOT = Path(__file__).resolve().parents[2]


def _replace_db_name(db_url: str, new_db: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{new_db}"))


# ---------------------------------------------------------------------------
# Item 1 (SRE): Diagnosis Truthfulness & Evidence Grounding
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sre_diagnosis_truthfulness_no_hallucination_with_partial_live_evidence() -> None:
    """Given PG 8/100 + 1 idle target (3.11s) + Loki unreachable + no Redis telemetry:
    - MUST report actual 8/100 connections (never '连接已全部打满' / 'saturated all 100');
    - MUST report actual 1 target session (never hardcoded '14');
    - MUST explicitly declare Loki & Redis UNAVAILABLE (never fabricate '418' errors or 'Redis 状态正常');
    - UNAVAILABLE agents MUST NOT cast positive votes or carry evidence_source='LIVE'.
    """
    registry = SkillRegistry(REPO_ROOT / "backend" / "skills")
    skill = registry.match_for_fault("db_connection_pool_exhausted")
    assert skill is not None

    evidence = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "source": "loki-live:unreachable",
            "error_count_5m": None,
            "degraded_reason": "Loki unreachable",
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "source": "pg16-live:pg_stat_activity",
            "database_instance": "10.244.0.5:5432",
            "database_name": "aiops_mesh",
            "total_connections": 8,
            "active_connections": 2,
            "max_connections": 100,
            "idle_in_transaction_count": 1,
            "oldest_idle_tx_seconds": 3.11,
            "suspect_pids": [1770],
            "candidate_targets": [
                {
                    "instance_id": "10.244.0.5:5432",
                    "datid": 16384,
                    "database_name": "aiops_mesh",
                    "pid": 1770,
                    "backend_start": "2026-12-15T08:15:10+00:00",
                    "application_name": "target_order_svc",
                    "usename": "p87_ro_probe",
                }
            ],
        },
    }

    llm = MockLLMProvider()
    consensus, _shapley = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=evidence,
        alert_payload={"alertname": "PgConnectionPoolExhausted"},
        skill=skill,
    )

    by_agent = {h.agent_id: h for h in consensus.hypotheses}

    # 1. LOG_AGENT & CACHE_AGENT MUST be marked UNAVAILABLE and excluded from positive voting
    assert by_agent["LOG_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent["LOG_AGENT"].weight == 0.0
    assert by_agent["LOG_AGENT"].confidence == 0.0
    assert "418" not in by_agent["LOG_AGENT"].evidence_summary
    assert "UNAVAILABLE" in by_agent["LOG_AGENT"].evidence_summary

    assert by_agent["CACHE_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent["CACHE_AGENT"].weight == 0.0
    assert by_agent["CACHE_AGENT"].confidence == 0.0
    assert "正常" not in by_agent["CACHE_AGENT"].evidence_summary
    assert "UNAVAILABLE" in by_agent["CACHE_AGENT"].evidence_summary

    # 2. DB_AGENT MUST reflect actual 8/100 (NOT '打满') and 1 idle session (3.11s)
    assert by_agent["DB_AGENT"].evidence_source == "LIVE"
    assert "8/100" in by_agent["DB_AGENT"].evidence_summary
    assert "连接数打满" not in by_agent["DB_AGENT"].evidence_summary
    assert "3.11" in by_agent["DB_AGENT"].evidence_summary

    # 3. Remediation proposal MUST strictly match observed facts (8/100, 1 target, Loki UNAVAILABLE)
    proposal = await llm.propose_remediation(
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        blackboard=evidence,
        alert_payload={"alertname": "PgConnectionPoolExhausted"},
        skill=skill,
    )
    assert "8/100" in proposal.root_cause_summary
    assert "saturated all 100" not in proposal.root_cause_summary
    assert "418" not in proposal.root_cause_summary
    assert "UNAVAILABLE" in proposal.root_cause_summary
    assert "14" not in proposal.blast_radius
    assert "1" in proposal.blast_radius
    assert "120 seconds" not in proposal.proposed_command


# ---------------------------------------------------------------------------
# Item 3 (DBA): Shared PostgreSQL Instance Isolation (metrics.py & tools.py)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dba_shared_pg_instance_isolates_waiting_locks_metric_and_blocking_pids(
    pg_engine_and_factory,
) -> None:
    """Lock contention in another database on the same PG16 instance MUST NOT leak into:
    1. `aiops_pg_waiting_locks` Prometheus gauge (`metrics.py:123`);
    2. `_live_inspect_pg_locks` `waiting_locks` or `blocking_pids` (`tools.py:372`).
    """
    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    other_db_name = "aiops_p88_lock_other_db"
    other_db_url = _replace_db_name(auth_db_url, other_db_name)

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    other_engine = None
    waiter_task = None
    try:
        async with admin_engine.connect() as admin_conn:
            await admin_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :d AND pid <> pg_backend_pid()"
                ),
                {"d": other_db_name},
            )
            await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{other_db_name}"'))
            await admin_conn.execute(text(f'CREATE DATABASE "{other_db_name}"'))

        other_engine = create_async_engine(other_db_url)
        async with other_engine.begin() as init_conn:
            await init_conn.execute(
                text("CREATE TABLE lock_probe (id INT PRIMARY KEY, val TEXT)")
            )
            await init_conn.execute(text("INSERT INTO lock_probe VALUES (1, 'v0')"))

        # Hold row lock in other_db on conn_blocker, block conn_waiter on the same row in other_db
        async with other_engine.connect() as conn_blocker, other_engine.connect() as conn_waiter:
            await conn_blocker.execute(text("UPDATE lock_probe SET val = 'v1' WHERE id = 1"))
            blocker_pid = int((await conn_blocker.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            async def _blocked_update() -> None:
                try:
                    await conn_waiter.execute(text("UPDATE lock_probe SET val = 'v2' WHERE id = 1"))
                except Exception:
                    pass

            waiter_task = asyncio.create_task(_blocked_update())
            try:
                await asyncio.sleep(0.5)

                # Verify lock contention genuinely exists in other_db
                other_waiting = int(
                    (
                        await conn_blocker.execute(
                            text(
                                "SELECT count(*)::int FROM pg_locks l "
                                "JOIN pg_stat_activity a ON a.pid = l.pid "
                                "WHERE NOT l.granted AND a.datname = current_database()"
                            )
                        )
                    ).scalar_one()
                )
                assert other_waiting >= 1, "Precondition failed: expected real waiting lock in other_db"

                # 1. Refresh Prometheus runtime metrics on authorized DB -> MUST be 0 (not polluted by other_db!)
                await refresh_db_gauges(session_factory)
                metric_val = PG_WAITING_LOCKS_GAUGE._value.get()
                assert metric_val == 0.0, (
                    f"Shared-instance leak: aiops_pg_waiting_locks={metric_val} counted lock in {other_db_name}!"
                )

                # 2. Run _live_inspect_pg_locks on authorized DB -> waiting_locks=0 and blocker_pid excluded
                async with session_factory() as auth_session:
                    lock_res = await _live_inspect_pg_locks({"db_session": auth_session})
                    assert lock_res["waiting_locks"] == 0
                    assert blocker_pid not in lock_res["blocking_pids"]
            finally:
                # Release lock BEFORE exiting conn_waiter context so waiter finishes cleanly
                await conn_blocker.rollback()
                await asyncio.wait_for(waiter_task, timeout=5.0)
    finally:
        if waiter_task is not None and not waiter_task.done():
            waiter_task.cancel()
        if other_engine is not None:
            await other_engine.dispose()
        async with admin_engine.connect() as admin_conn:
            await admin_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :d AND pid <> pg_backend_pid()"
                ),
                {"d": other_db_name},
            )
            await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{other_db_name}"'))
        await admin_engine.dispose()
