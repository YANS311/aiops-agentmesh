"""Phase 8.8: Independent RED -> GREEN tests for:
1. Diagnosis truthfulness, evidence sufficiency, and UNAVAILABLE telemetry degradation (SRE).
2. Shared PostgreSQL instance isolation for `aiops_pg_waiting_locks`, blocking-chain diagnostics,
   candidate target collection, and pre-execution verification (DBA & Security).
"""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.consensus import run_parallel_diagnosis_and_attribution
from app.agents.llm import MockLLMProvider
from app.agents.tools import _collect_live_pg_remediation_targets, _live_inspect_pg_locks
from app.config import get_settings
from app.observability.metrics import PG_WAITING_LOCKS_GAUGE, refresh_db_gauges
from app.skills.loader import SkillRegistry

REPO_ROOT = Path(__file__).resolve().parents[2]


def _replace_db_name(db_url: str, new_db: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{new_db}"))


def _replace_credentials(db_url: str, user: str, password: str, new_db: str | None = None) -> str:
    parsed = urlparse(db_url)
    host = parsed.hostname or "127.0.0.1"
    port = f":{parsed.port}" if parsed.port else ""
    netloc = f"{user}:{password}@{host}{port}"
    path = f"/{new_db}" if new_db else parsed.path
    return urlunparse(parsed._replace(netloc=netloc, path=path))


# ---------------------------------------------------------------------------
# Item 1 (SRE): Diagnosis Truthfulness, Evidence Sufficiency & Zero Hallucination
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sre_diagnosis_truthfulness_no_hallucination_with_partial_live_evidence() -> None:
    """Given PG 8/100 + 1 idle target (3.11s) + Loki unreachable + no Redis telemetry:
    - MUST report actual 8/100 connections (never '连接已全部打满' / 'saturated all 100');
    - MUST report actual 1 target session (never hardcoded '14');
    - MUST explicitly declare Loki & Redis UNAVAILABLE (never fabricate '418' errors or 'Redis 状态正常');
    - UNAVAILABLE agents MUST NOT cast positive votes, carry evidence_source='LIVE', or get Shapley credit;
    - Single remaining agent with insufficient evidence MUST NOT confirm root cause (CONFLICT_FAIL_CLOSED).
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
    consensus, shapley = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=evidence,
        alert_payload={"alertname": "PgConnectionPoolExhausted"},
        skill=skill,
    )

    by_agent = {h.agent_id: h for h in consensus.hypotheses}
    shapley_by_agent = {a.agent_id: a for a in shapley.attributions}

    # 1. LOG_AGENT & CACHE_AGENT MUST be marked UNAVAILABLE, excluded from voting & Shapley
    assert by_agent["LOG_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent["LOG_AGENT"].weight == 0.0
    assert by_agent["LOG_AGENT"].confidence == 0.0
    assert shapley_by_agent["LOG_AGENT"].shapley_value == 0.0
    assert "418" not in by_agent["LOG_AGENT"].evidence_summary
    assert "UNAVAILABLE" in by_agent["LOG_AGENT"].evidence_summary

    assert by_agent["CACHE_AGENT"].evidence_source == "UNAVAILABLE"
    assert by_agent["CACHE_AGENT"].weight == 0.0
    assert by_agent["CACHE_AGENT"].confidence == 0.0
    assert shapley_by_agent["CACHE_AGENT"].shapley_value == 0.0
    assert "正常" not in by_agent["CACHE_AGENT"].evidence_summary
    assert "UNAVAILABLE" in by_agent["CACHE_AGENT"].evidence_summary

    # 2. DB_AGENT reflects actual 8/100 (NOT '打满') and 1 idle session (3.11s)
    assert by_agent["DB_AGENT"].evidence_source == "LIVE"
    assert "8/100" in by_agent["DB_AGENT"].evidence_summary
    assert "连接数打满" not in by_agent["DB_AGENT"].evidence_summary
    assert "3.11" in by_agent["DB_AGENT"].evidence_summary

    # 3. Single remaining voter with 8/100 utilization MUST NOT confirm root cause!
    assert consensus.status == "CONFLICT_FAIL_CLOSED", (
        f"Single voter with 8/100 connections must not reach CONSENSUS_REACHED: {consensus.status}"
    )
    assert consensus.agreed_root_cause is None
    assert consensus.valid_voter_count == 1
    assert set(consensus.unavailable_agents) == {"LOG_AGENT", "CACHE_AGENT"}

    # 4. Remediation proposal strictly matches observed facts (8/100, 1 target, Loki UNAVAILABLE)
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


@pytest.mark.asyncio
async def test_sre_insufficient_evidence_never_confirms_root_cause_across_fault_types() -> None:
    """PR #4 SRE review matrix:
    A. PG 8/100 with 0 idle sessions & 0 candidates -> CONFLICT_FAIL_CLOSED (no confirmed root cause).
    B. slow_sql_lock_contention with waiting_locks=0 & blocking_pids=[] -> CONFLICT_FAIL_CLOSED,
       no hardcoded PIDs 41892/41907 or 'orders_ledger' in proposal.
    C. redis_cache_stampede with Redis probe FAILED + null metrics + Loki unavailable ->
       ALL agents UNAVAILABLE (weight=0, shapley=0), CONFLICT_FAIL_CLOSED, no '18.4x' or '219'.
    D. Live Loki response with log_source_available=True & 1 generic timeout entry ->
       LOG_AGENT is LIVE (not UNAVAILABLE), proposal does NOT falsely claim Loki UNAVAILABLE.
    """
    registry = SkillRegistry(REPO_ROOT / "backend" / "skills")
    llm = MockLLMProvider()

    # Case A: PG 8/100, 0 idle, 0 candidates, Loki unreachable
    pool_skill = registry.match_for_fault("db_connection_pool_exhausted")
    assert pool_skill is not None
    ev_no_idle = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": False,
            "log_source_available": False,
            "source": "loki-live:unreachable",
            "entries": [],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 8,
            "active_connections": 1,
            "max_connections": 100,
            "idle_in_transaction_count": 0,
            "oldest_idle_tx_seconds": 0.0,
            "suspect_pids": [],
            "candidate_targets": [],
        },
    }
    cons_a, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_no_idle,
        alert_payload={},
        skill=pool_skill,
    )
    assert cons_a.status == "CONFLICT_FAIL_CLOSED"
    assert cons_a.agreed_root_cause is None

    # Case B: slow_sql_lock_contention with waiting_locks=0, blocking_pids=[]
    lock_skill = registry.match_for_fault("slow_sql_lock_contention")
    assert lock_skill is not None
    ev_no_lock = {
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
            "waiting_locks": 0,
            "blocking_pids": [],
            "candidate_targets": [],
        },
    }
    cons_b, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
        evidence=ev_no_lock,
        alert_payload={},
        skill=lock_skill,
    )
    assert cons_b.status == "CONFLICT_FAIL_CLOSED"
    assert cons_b.agreed_root_cause is None
    prop_b = await llm.propose_remediation(
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
        blackboard=ev_no_lock,
        alert_payload={},
        skill=lock_skill,
    )
    assert "41892" not in prop_b.proposed_command
    assert "41907" not in prop_b.proposed_command
    assert "orders_ledger" not in prop_b.blast_radius
    assert "2 long-running" not in prop_b.blast_radius

    # Case C: redis_cache_stampede with Redis probe FAILED & null metrics + Loki unreachable
    redis_skill = registry.match_for_fault("redis_cache_stampede")
    assert redis_skill is not None
    ev_redis_timeout = {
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
            "probe_available": False,
            "execution_status": "FAILED",
            "cache_hit_ratio": None,
            "used_memory_human": None,
            "evicted_keys": None,
            "miss_rate": None,
            "degraded_reason": "Redis probe timeout",
        },
    }
    cons_c, shapley_c = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="catalog-api",
        evidence=ev_redis_timeout,
        alert_payload={},
        skill=redis_skill,
    )
    assert cons_c.status == "CONFLICT_FAIL_CLOSED"
    assert cons_c.agreed_root_cause is None
    for hyp in cons_c.hypotheses:
        assert hyp.evidence_source == "UNAVAILABLE", f"{hyp.agent_id} must be UNAVAILABLE on Redis timeout"
        assert hyp.weight == 0.0
        assert hyp.confidence == 0.0
    for attr in shapley_c.attributions:
        assert attr.shapley_value == 0.0, f"{attr.agent_id} got non-zero Shapley {attr.shapley_value} while UNAVAILABLE"

    prop_c = await llm.propose_remediation(
        fault_type="redis_cache_stampede",
        service_name="catalog-api",
        blackboard=ev_redis_timeout,
        alert_payload={},
        skill=redis_skill,
    )
    assert "18.4x" not in prop_c.root_cause_summary
    assert "219" not in prop_c.root_cause_summary
    assert "UNAVAILABLE" in prop_c.root_cause_summary

    # Case D: Live Loki succeeds with 1 generic timeout log (no error_count_5m key)
    ev_loki_generic = {
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "log_source": "loki",
            "log_source_available": True,
            "entries": [{"timestamp": "2026-12-16T01:00:00Z", "message": "upstream gateway timeout 504"}],
        },
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "database_name": "aiops_mesh",
            "total_connections": 8,
            "max_connections": 100,
            "idle_in_transaction_count": 0,
            "candidate_targets": [],
        },
    }
    cons_d, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        evidence=ev_loki_generic,
        alert_payload={},
        skill=pool_skill,
    )
    log_hyp = {h.agent_id: h for h in cons_d.hypotheses}["LOG_AGENT"]
    assert log_hyp.evidence_source == "LIVE"
    assert log_hyp.confidence < 0.60, "Generic timeout log must not strongly confirm PG pool exhaustion"
    prop_d = await llm.propose_remediation(
        fault_type="db_connection_pool_exhausted",
        service_name="target_order_svc",
        blackboard=ev_loki_generic,
        alert_payload={},
        skill=pool_skill,
    )
    assert "Loki 日志源 UNAVAILABLE" not in prop_d.root_cause_summary


# ---------------------------------------------------------------------------
# Item 3 (DBA & Security): Shared PG Instance Isolation + Safe Temp DB Lifecycle
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dba_shared_pg_instance_isolates_waiting_locks_metric_and_blocking_pids(
    pg_engine_and_factory,
) -> None:
    """Lock contention in another database on the same PG16 instance MUST NOT leak into:
    1. `aiops_pg_waiting_locks` Prometheus gauge (`metrics.py:123`);
    2. `_live_inspect_pg_locks` `waiting_locks` or `blocking_pids` (`tools.py:372`).
    Uses a unique per-run temp database name and only cleans up resources created in this run.
    """
    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    other_db_name = f"aiops_p88_tmp_{uuid.uuid4().hex[:10]}"
    other_db_url = _replace_db_name(auth_db_url, other_db_name)

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    other_engine = None
    waiter_task = None
    created_by_this_run = False
    try:
        async with admin_engine.connect() as admin_conn:
            exists = (
                await admin_conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :d"),
                    {"d": other_db_name},
                )
            ).scalar_one_or_none()
            if exists is not None:
                raise RuntimeError(f"Temp DB name collision detected: {other_db_name}; aborting safely.")
            await admin_conn.execute(text(f'CREATE DATABASE "{other_db_name}"'))
            created_by_this_run = True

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

                # 1. Refresh Prometheus runtime metrics on authorized DB -> MUST be 0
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
                await conn_blocker.rollback()
                await asyncio.wait_for(waiter_task, timeout=5.0)
    finally:
        if waiter_task is not None and not waiter_task.done():
            waiter_task.cancel()
        if other_engine is not None:
            await other_engine.dispose()
        if created_by_this_run:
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


@pytest.mark.asyncio
async def test_sec_cross_db_blocker_in_A_blocking_B_excluded_from_A_candidates(
    pg_engine_and_factory,
) -> None:
    """PR #4 Security review row 4:
    An active non-superuser session in DB A holding a shared-catalog lock that ONLY blocks a
    waiter in DB B MUST NOT appear in DB A's `_collect_candidate_targets` or `_live_inspect_pg_locks`.
    """
    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    suffix = uuid.uuid4().hex[:10]
    other_db_name = f"aiops_p88_xblk_{suffix}"
    temp_role = f"p88_ro_role_{suffix}"
    temp_pwd = f"P88_{suffix}_Pwd!"
    allowed_app = f"p88_xblk_app_{suffix}"

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    role_a_engine = None
    role_b_engine = None
    blocker_task = None
    waiter_task = None
    created_db = False
    created_role = False
    try:
        async with admin_engine.connect() as admin_conn:
            if (
                await admin_conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :d"), {"d": other_db_name}
                )
            ).scalar_one_or_none() is not None:
                raise RuntimeError(f"Temp DB collision: {other_db_name}")
            await admin_conn.execute(text(f'CREATE DATABASE "{other_db_name}"'))
            created_db = True

            await admin_conn.execute(
                text(f"CREATE ROLE {temp_role} LOGIN NOSUPERUSER PASSWORD '{temp_pwd}'")
            )
            created_role = True
            auth_db_name = str(
                (await admin_conn.execute(text("SELECT current_database()"))).scalar_one()
            )
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{auth_db_name}" TO {temp_role}'))
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{other_db_name}" TO {temp_role}'))

        role_a_engine = create_async_engine(_replace_credentials(auth_db_url, temp_role, temp_pwd))
        role_b_engine = create_async_engine(
            _replace_credentials(auth_db_url, temp_role, temp_pwd, new_db=other_db_name)
        )

        async with role_a_engine.connect() as conn_a, role_b_engine.connect() as conn_b:
            await conn_a.execute(text(f"SET application_name = '{allowed_app}'"))
            # Acquire lock on shared catalog pg_db_role_setting inside an open txn on DB A,
            # then stay state='active' via pg_sleep so it is NOT 'idle in transaction'.
            await conn_a.execute(text(f"ALTER ROLE {temp_role} SET work_mem = '8MB'"))
            blocker_pid = int((await conn_a.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            async def _keep_active_in_a() -> None:
                try:
                    await conn_a.execute(text("SELECT pg_sleep(5)"))
                except Exception:
                    pass

            async def _blocked_in_b() -> None:
                try:
                    await conn_b.execute(text(f"ALTER ROLE {temp_role} SET work_mem = '16MB'"))
                except Exception:
                    pass

            blocker_task = asyncio.create_task(_keep_active_in_a())
            await asyncio.sleep(0.2)
            waiter_task = asyncio.create_task(_blocked_in_b())
            try:
                await asyncio.sleep(0.6)

                # Confirm blocker_pid in DB A is genuinely blocking the waiter in DB B
                async with session_factory() as check_sess:
                    is_blocking_b = (
                        await check_sess.execute(
                            text(
                                "SELECT EXISTS ("
                                "  SELECT 1 FROM pg_stat_activity w "
                                "  WHERE w.datname = :other_db "
                                "    AND :bpid = ANY(pg_blocking_pids(w.pid))"
                                ")"
                            ),
                            {"other_db": other_db_name, "bpid": blocker_pid},
                        )
                    ).scalar_one()
                    assert is_blocking_b is True, "Precondition failed: expected DB A session to block DB B waiter"

                    # DB A diagnostics & candidate collection MUST NOT include blocker_pid!
                    lock_res = await _live_inspect_pg_locks({"db_session": check_sess})
                    assert lock_res["waiting_locks"] == 0
                    assert blocker_pid not in lock_res["blocking_pids"]

                    _, _, candidates = await _collect_live_pg_remediation_targets(
                        check_sess, allowed_app, operation="cancel_blocking_backend_pid"
                    )
                    candidate_pids = [c["pid"] for c in candidates]
                    assert blocker_pid not in candidate_pids, (
                        f"Cross-DB candidate leak: DB A blocker PID {blocker_pid} only blocks "
                        f"DB B ({other_db_name}), must NOT appear in DB A candidate_targets!"
                    )
            finally:
                # Cancel pg_sleep in DB A so rollback proceeds promptly
                async with admin_engine.connect() as cancel_conn:
                    await cancel_conn.execute(
                        text("SELECT pg_cancel_backend(:pid)"), {"pid": blocker_pid}
                    )
                await asyncio.wait_for(blocker_task, timeout=5.0)
                await conn_a.rollback()
                await asyncio.wait_for(waiter_task, timeout=5.0)
                await conn_b.rollback()
    finally:
        for t in (blocker_task, waiter_task):
            if t is not None and not t.done():
                t.cancel()
        if role_a_engine is not None:
            await role_a_engine.dispose()
        if role_b_engine is not None:
            await role_b_engine.dispose()
        async with admin_engine.connect() as admin_conn:
            if created_db:
                await admin_conn.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname = :d AND pid <> pg_backend_pid()"
                    ),
                    {"d": other_db_name},
                )
                await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{other_db_name}"'))
            if created_role:
                await admin_conn.execute(text(f'REVOKE ALL ON DATABASE "{auth_db_name}" FROM {temp_role}'))
                await admin_conn.execute(text(f"ALTER ROLE {temp_role} RESET ALL"))
                await admin_conn.execute(text(f"DROP ROLE IF EXISTS {temp_role}"))
        await admin_engine.dispose()
