"""Phase 8.8 Round 3 — Batch 1 (P0):
Approval target, display, hash binding, operation-scoped eligibility,
cancel-vs-terminate semantic unification, and legacy-plan Fail-Closed tests.

All live DB tests use isolated, unique per-run temporary databases/roles and
verify ZERO side-effect execution calls whenever any safety gate rejects.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from typing import Any
from urllib.parse import urlparse, urlunparse

import asyncpg
import pytest
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator, compute_execution_plan_hash
from app.agents.tools import (
    PolicyGuard,
    PolicyViolationError,
    ToolRegistry,
    _collect_live_pg_remediation_targets,
    _live_inspect_pg_locks,
)
from app.config import get_settings
from app.db.models import Incident, RemediationApproval
from app.db.repositories import get_incident_full
from app.skills.loader import SkillRegistry

from pathlib import Path

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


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


def _attach_pg_admin_call_counter(engine) -> dict[str, int]:
    counts = {"terminate": 0, "cancel": 0}

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _count(conn, cursor, statement, parameters, context, executemany):
        low = str(statement).lower()
        if "pg_terminate_backend(" in low:
            counts["terminate"] += 1
        if "pg_cancel_backend(" in low:
            counts["cancel"] += 1

    return counts


# ---------------------------------------------------------------------------
# P0-1: Mixed local lock + cross-DB idle-in-tx blocker MUST NOT leak cross-DB
#       idle session into lock candidates, approval plan, display, or guard!
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_p0_lock_eligibility_excludes_cross_db_idle_and_keeps_display_plan_hash_consistent(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Reproduces the exact P0 bug from f304205 review:
    - Session 1 (DB A, idle in transaction) blocks a waiter in DB A (legitimate lock target).
    - Session 2 (DB A, idle in transaction) ONLY blocks a waiter in DB B (cross-DB only).
    Requirements:
    1. Lock candidate collector (`operation="cancel_blocking_backend_pid"`) returns ONLY Session 1.
    2. Orchestrator approval plan `approved_targets`, `blast_radius`, `proposed_command`, and
       `execution_plan_hash` ALL bind ONLY Session 1 (display == plan == hash).
    3. Once Session 1's local lock clears (even if Session 1 stays `idle in transaction`),
       re-validating the old approval plan MUST FAIL-CLOSED with 0 side-effect calls!
    4. Lock remediation command displays `pg_cancel_backend` and NEVER calls `pg_terminate_backend`.
    """
    engine, session_factory = pg_engine_and_factory
    admin_calls = _attach_pg_admin_call_counter(engine)
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    suffix = uuid.uuid4().hex[:10]
    other_db = f"aiops_p88r3_b_{suffix}"
    temp_role = f"p88r3_role_{suffix}"
    temp_pwd = f"P88r3_{suffix}_Pwd!"
    allowed_app = f"p88r3_app_{suffix}"
    lock_table = f"p88r3_lock_tbl_{suffix}"

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    role_a_eng = None
    role_b_eng = None
    waiter_a_task = None
    waiter_b_task = None
    created_db = False
    created_role = False
    created_table = False
    auth_db_name = ""

    try:
        async with admin_engine.connect() as admin_conn:
            auth_db_name = str(
                (await admin_conn.execute(text("SELECT current_database()"))).scalar_one()
            )
            if (
                await admin_conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :d"), {"d": other_db}
                )
            ).scalar_one_or_none() is not None:
                raise RuntimeError(f"Temp DB collision: {other_db}")
            await admin_conn.execute(text(f'CREATE DATABASE "{other_db}"'))
            created_db = True

            await admin_conn.execute(
                text(f"CREATE ROLE {temp_role} LOGIN NOSUPERUSER PASSWORD '{temp_pwd}'")
            )
            created_role = True
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{auth_db_name}" TO {temp_role}'))
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{other_db}" TO {temp_role}'))

            await admin_conn.execute(
                text(f"CREATE TABLE {lock_table} (id INT PRIMARY KEY, val TEXT)")
            )
            created_table = True
            await admin_conn.execute(text(f"INSERT INTO {lock_table} VALUES (1, 'v0')"))
            await admin_conn.execute(text(f"GRANT SELECT, UPDATE ON TABLE {lock_table} TO {temp_role}"))

        role_a_eng = create_async_engine(
            _replace_credentials(auth_db_url, temp_role, temp_pwd),
            connect_args={"server_settings": {"application_name": allowed_app}},
        )
        role_b_eng = create_async_engine(
            _replace_credentials(auth_db_url, temp_role, temp_pwd, new_db=other_db),
            connect_args={"server_settings": {"application_name": allowed_app}},
        )

        async with (
            role_a_eng.connect() as local_blocker,
            role_a_eng.connect() as local_waiter,
            role_a_eng.connect() as cross_blocker,
            role_b_eng.connect() as cross_waiter,
        ):
            # Session 1: DB A idle-in-tx blocking DB A waiter
            await local_blocker.execute(text(f"UPDATE {lock_table} SET val = 'v1' WHERE id = 1"))
            local_blocker_pid = int(
                (await local_blocker.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            )

            # Session 2: DB A idle-in-tx blocking ONLY DB B waiter via shared role setting lock
            await cross_blocker.execute(text(f"ALTER ROLE {temp_role} SET work_mem = '8MB'"))
            cross_blocker_pid = int(
                (await cross_blocker.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            )

            async def _wait_a() -> None:
                try:
                    await local_waiter.execute(text(f"UPDATE {lock_table} SET val = 'v2' WHERE id = 1"))
                except Exception:
                    pass

            async def _wait_b() -> None:
                try:
                    await cross_waiter.execute(text(f"ALTER ROLE {temp_role} SET work_mem = '16MB'"))
                except Exception:
                    pass

            waiter_a_task = asyncio.create_task(_wait_a())
            waiter_b_task = asyncio.create_task(_wait_b())
            try:
                await asyncio.sleep(0.5)

                # 1. Operation-scoped lock collector MUST return ONLY local_blocker_pid (NEVER cross_blocker_pid)
                async with session_factory() as sess:
                    lock_ev = await _live_inspect_pg_locks(
                        {"db_session": sess, "live_remediation_allowed_app_name": allowed_app}
                    )
                    assert lock_ev["waiting_locks"] >= 1
                    assert local_blocker_pid in lock_ev["blocking_pids"]
                    assert cross_blocker_pid not in lock_ev["blocking_pids"]
                    cand_pids = [t["pid"] for t in lock_ev["candidate_targets"]]
                    assert cand_pids == [local_blocker_pid], (
                        f"P0 LEAK: lock candidate_targets included cross-DB idle session! "
                        f"expected=[{local_blocker_pid}], got={cand_pids}"
                    )

                # 2. Full Orchestrator flow: display, action_plan, and hash MUST bind ONLY local_blocker_pid
                registry = ToolRegistry(
                    execution_mode="live",
                    enable_live_remediation=True,
                    live_remediation_allowed_app_name=allowed_app,
                )
                orch = AIOpsOrchestrator(
                    session_factory=session_factory,
                    redis_bus=redis_bus,
                    skill_registry=SkillRegistry(SKILLS_DIR),
                    tool_registry=registry,
                    llm_provider=MockLLMProvider(),
                )
                worker = AgentWorker(orch, worker_id="p88r3-worker-mixed")
                inc = await orch.inject_incident(
                    fault_type="slow_sql_lock_contention",
                    service_name="order-ledger",
                )
                await worker.run_until_quiescent()

                async with session_factory() as sess:
                    mid = await get_incident_full(sess, inc.id)
                assert mid is not None and mid.status == "PENDING_APPROVAL"
                assert mid.approval is not None
                plan = mid.approval.action_plan
                approved_pids = [t["pid"] for t in plan["approved_targets"]]
                assert approved_pids == [local_blocker_pid], (
                    f"P0 plan mismatch: expected [{local_blocker_pid}], got {approved_pids}"
                )
                assert plan["approved_target_count"] == 1
                assert str(local_blocker_pid) in plan["blast_radius"]
                assert str(cross_blocker_pid) not in plan["blast_radius"]
                assert plan.get("proposed_command") == mid.approval.proposed_command
                assert "pg_cancel_backend" in mid.approval.proposed_command
                assert plan.get("eligibility_rule") == "blocking_only"
                assert plan.get("pg_admin_function") == "pg_cancel_backend"
                assert compute_execution_plan_hash(plan["tool_name"], plan) == mid.approval.execution_plan_hash

                # 3. Release local lock (keep local_blocker in a NEW idle-in-tx state!)
                #    Re-validating the old lock approval MUST FAIL-CLOSED with 0 side-effect calls!
                await local_blocker.rollback()
                await asyncio.wait_for(waiter_a_task, timeout=5.0)
                await local_waiter.rollback()
                await local_blocker.execute(text("SELECT 1"))  # still idle in transaction, NOT blocking!

                guard = PolicyGuard(registry)
                mid.status = "EXECUTING_REMEDIATION"
                mid.approval.status = "APPROVED"
                before_term = admin_calls["terminate"]
                before_cancel = admin_calls["cancel"]
                async with session_factory() as sess:
                    with pytest.raises(PolicyViolationError, match="blocking|eligibility|lock"):
                        await guard.execute_authorized_async(
                            agent_role="EXECUTOR",
                            tool_name="cancel_blocking_backend_pid",
                            incident=mid,
                            context={
                                "db_session": sess,
                                "enable_live_remediation": True,
                                "live_remediation_allowed_app_name": allowed_app,
                                "approved_targets": plan["approved_targets"],
                                "approved_target_count": plan["approved_target_count"],
                                "action_plan": plan,
                            },
                            approval=mid.approval,
                        )
                assert admin_calls["terminate"] == before_term, "Zero pg_terminate_backend calls allowed!"
                assert admin_calls["cancel"] == before_cancel, "Zero pg_cancel_backend calls allowed!"
            finally:
                await local_blocker.rollback()
                await cross_blocker.rollback()
                if not waiter_a_task.done():
                    await asyncio.wait_for(waiter_a_task, timeout=5.0)
                await asyncio.wait_for(waiter_b_task, timeout=5.0)
    finally:
        for t in (waiter_a_task, waiter_b_task):
            if t is not None and not t.done():
                t.cancel()
        if role_a_eng is not None:
            await role_a_eng.dispose()
        if role_b_eng is not None:
            await role_b_eng.dispose()
        async with admin_engine.connect() as admin_conn:
            if created_table:
                await admin_conn.execute(text(f"DROP TABLE IF EXISTS {lock_table}"))
            if created_db:
                await admin_conn.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname = :d AND pid <> pg_backend_pid()"
                    ),
                    {"d": other_db},
                )
                await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{other_db}"'))
            if created_role:
                await admin_conn.execute(text(f'REVOKE ALL ON DATABASE "{auth_db_name}" FROM {temp_role}'))
                await admin_conn.execute(text(f"ALTER ROLE {temp_role} RESET ALL"))
                await admin_conn.execute(text(f"DROP ROLE IF EXISTS {temp_role}"))
        await admin_engine.dispose()


# ---------------------------------------------------------------------------
# P0-2: Empty targets MUST NOT create PENDING_APPROVAL; display/plan mismatch
#       and legacy v1 plans MUST be rejected with 0 side-effect calls.
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_p0_empty_targets_blocked_and_mismatch_or_legacy_plans_rejected_zero_side_effects(
    pg_engine_and_factory,
) -> None:
    engine, session_factory = pg_engine_and_factory
    admin_calls = _attach_pg_admin_call_counter(engine)

    registry = ToolRegistry(
        execution_mode="live",
        enable_live_remediation=True,
        live_remediation_allowed_app_name="p88r3_none_app",
    )
    guard = PolicyGuard(registry)

    # 1. Hand-crafted display-vs-plan mismatch MUST be rejected before any DB write
    mismatched_plan = {
        "plan_schema_version": 2,
        "tool_name": "cancel_blocking_backend_pid",
        "allowed_operation": "cancel_blocking_backend_pid",
        "eligibility_rule": "blocking_only",
        "pg_admin_function": "pg_cancel_backend",
        "database_instance": "127.0.0.1:5436",
        "database_name": "aiops_mesh_test",
        "approved_targets": [
            {
                "instance_id": "127.0.0.1:5436",
                "datid": 16384,
                "database_name": "aiops_mesh_test",
                "pid": 999999,
                "backend_start": "2026-12-16T00:00:00+00:00",
                "application_name": "p88r3_none_app",
                "usename": "nobody",
                "allowed_operation": "cancel_blocking_backend_pid",
            }
        ],
        "approved_target_count": 1,
        "blast_radius": "Cancels 1 observed blocking session",
        "proposed_command": "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid = ANY(ARRAY[999999]);",
    }
    inc = Incident(
        title="P0 mismatch test",
        severity="P0",
        service_name="order-ledger",
        fault_type="slow_sql_lock_contention",
        status="EXECUTING_REMEDIATION",
        alert_payload={},
        blackboard={},
    )
    app_mismatch = RemediationApproval(
        incident_id=inc.id,
        task_id=inc.id,
        skill_id="skill.pg16.lock_contention",
        risk_level="HIGH",
        # Display says pg_terminate_backend while action_plan says pg_cancel_backend!
        proposed_command="SELECT pg_terminate_backend(999999);",
        action_plan=mismatched_plan,
        execution_plan_hash=compute_execution_plan_hash("cancel_blocking_backend_pid", mismatched_plan),
        status="APPROVED",
        approved_by="sre-p0",
    )
    async with session_factory() as sess:
        with pytest.raises(PolicyViolationError, match="proposed_command|display|mismatch"):
            await guard.execute_authorized_async(
                agent_role="EXECUTOR",
                tool_name="cancel_blocking_backend_pid",
                incident=inc,
                context={
                    "db_session": sess,
                    "enable_live_remediation": True,
                    "live_remediation_allowed_app_name": "p88r3_none_app",
                    "approved_targets": mismatched_plan["approved_targets"],
                    "approved_target_count": 1,
                    "action_plan": mismatched_plan,
                },
                approval=app_mismatch,
            )

    # 2. Legacy v1 plan (missing plan_schema_version / eligibility_rule / pg_admin_function / proposed_command)
    #    MUST be rejected Fail-Closed (never auto-backfilled)!
    legacy_plan = {
        "tool_name": "cancel_blocking_backend_pid",
        "allowed_operation": "cancel_blocking_backend_pid",
        "database_instance": "127.0.0.1:5436",
        "database_name": "aiops_mesh_test",
        "approved_targets": mismatched_plan["approved_targets"],
        "approved_target_count": 1,
    }
    app_legacy = RemediationApproval(
        incident_id=inc.id,
        task_id=inc.id,
        skill_id="skill.pg16.lock_contention",
        risk_level="HIGH",
        proposed_command="SELECT pg_cancel_backend(999999);",
        action_plan=legacy_plan,
        execution_plan_hash=compute_execution_plan_hash("cancel_blocking_backend_pid", legacy_plan),
        status="APPROVED",
        approved_by="sre-p0",
    )
    async with session_factory() as sess:
        with pytest.raises(PolicyViolationError, match="legacy|plan_schema_version|eligibility_rule"):
            await guard.execute_authorized_async(
                agent_role="EXECUTOR",
                tool_name="cancel_blocking_backend_pid",
                incident=inc,
                context={
                    "db_session": sess,
                    "enable_live_remediation": True,
                    "live_remediation_allowed_app_name": "p88r3_none_app",
                    "approved_targets": legacy_plan["approved_targets"],
                    "approved_target_count": 1,
                    "action_plan": legacy_plan,
                },
                approval=app_legacy,
            )

    assert admin_calls["terminate"] == 0
    assert admin_calls["cancel"] == 0


# ---------------------------------------------------------------------------
# P0-3: Unrecognized operation in collector MUST Fail-Closed (no idle OR blocking fallback)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_p0_collector_rejects_missing_or_unknown_operation(pg_engine_and_factory) -> None:
    _, session_factory = pg_engine_and_factory
    async with session_factory() as sess:
        with pytest.raises(ValueError, match="operation"):
            await _collect_live_pg_remediation_targets(sess, "target_order_svc", operation="unknown_op")


# ---------------------------------------------------------------------------
# P0-4: Empty eligible targets in Orchestrator MUST NOT create PENDING_APPROVAL
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_p0_orchestrator_blocks_empty_target_high_risk_approval(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """When live DB has a lock waiter (waiting_locks=1) but ZERO whitelisted eligible
    candidate targets (e.g. non-whitelisted app or cross-DB blocker), Orchestrator MUST NOT
    create a PENDING_APPROVAL with approved_targets=[] — must route to NEEDS_HUMAN_REVIEW.
    """
    _, session_factory = pg_engine_and_factory
    registry = ToolRegistry(
        execution_mode="live",
        enable_live_remediation=False,
        live_remediation_allowed_app_name="p88r3_unmatched_app_xyz",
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
    # Seed blackboard with live lock evidence where blocking_pids=[99999] but 0 whitelisted candidates
    async with session_factory() as sess:
        async with sess.begin():
            from sqlalchemy import select
            from app.db.models import AgentTask

            inc_row = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
            inc_row.blackboard = {
                "evidence": {
                    "db_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "probe_available": True,
                        "database_instance": "127.0.0.1:5436",
                        "database_name": "aiops_mesh_test",
                        "waiting_locks": 1,
                        "blocking_pids": [99999],
                        "candidate_targets": [],
                    },
                    "log_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "probe_available": False,
                        "log_source_available": False,
                        "entries": [],
                    },
                }
            }
            rem_task = AgentTask(
                incident_id=inc.id,
                agent_role="REMEDIATION",
                step_order=30,
                action_type="REMEDIATION_PLAN",
                status="QUEUED",
                input_payload={"skill_id": "skill.pg16.lock_contention"},
            )
            sess.add(rem_task)
            await sess.flush()
            # Cancel initial COORDINATOR task so worker runs REMEDIATION directly with our seeded evidence
            coord_tasks = (
                await sess.execute(
                    select(AgentTask).where(
                        AgentTask.incident_id == inc.id,
                        AgentTask.agent_role == "COORDINATOR",
                    )
                )
            ).scalars().all()
            for ct in coord_tasks:
                ct.status = "COMPLETED"

    worker = AgentWorker(orch, worker_id="p88r3-worker-empty")
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        final = await get_incident_full(sess, inc.id)
    assert final is not None
    assert final.status == "NEEDS_HUMAN_REVIEW", f"Empty-target PG write must not approve, got {final.status}"
    assert final.approval is None, "Must NOT create RemediationApproval when approved_targets is empty!"

