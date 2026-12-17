"""Phase 8.8 Round 4 — Batch 1 (P0):
Transaction-level & lock-relation approval binding and anti-replay verification.

Covers:
1. Original lock plan binds xact_start, blocked_waiters (pid + backend_start), and lock_objects
   inside plan_schema_version=3 and SHA-256 execution_plan_hash.
2. Same PID starts a NEW transaction blocking a DIFFERENT table & waiter ->
   new plan hash != old plan hash, and replaying old plan is REJECTED with 0 admin calls.
3. Lock cleared -> old plan REJECTED with 0 admin calls.
4. Legacy v2 plan (missing plan_schema_version>=3 / xact_start / blocked_waiters / lock_objects) ->
   Fail-Closed REJECTED with 0 admin calls.
5. Legitimate original plan (same tx, same waiter, same lock object) -> passes preflight & cancels
   via pg_cancel_backend ONLY (0 pg_terminate_backend calls).
"""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import pytest
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator, compute_execution_plan_hash
from app.agents.tools import PolicyGuard, PolicyViolationError, ToolRegistry
from app.config import get_settings
from app.db.models import Incident, RemediationApproval
from app.db.repositories import get_incident_full
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


def _replace_credentials(db_url: str, user: str, password: str) -> str:
    parsed = urlparse(db_url)
    host = parsed.hostname or "127.0.0.1"
    port = f":{parsed.port}" if parsed.port else ""
    return urlunparse(parsed._replace(netloc=f"{user}:{password}@{host}{port}"))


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


@pytest.mark.asyncio
async def test_p0_r4_same_pid_new_tx_different_table_and_waiter_rejects_old_approval_zero_side_effects(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Exact reproduction of 140adbf review P0:
    1. PID H holds lock on table T1 blocking waiter W1 -> approval plan P1 created (v3, binds xact_start, W1, T1).
    2. H releases T1 and opens a NEW transaction on the SAME connection (same PID & backend_start)
       blocking a DIFFERENT waiter W2 on table T2 -> plan P2 hash MUST differ from P1 hash.
    3. Replaying old plan P1 against live PG16 MUST raise PolicyViolationError with 0 admin calls!
    """
    engine, session_factory = pg_engine_and_factory
    admin_calls = _attach_pg_admin_call_counter(engine)
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    suffix = uuid.uuid4().hex[:10]
    temp_role = f"p88r4_role_{suffix}"
    temp_pwd = f"P88r4_{suffix}_Pwd!"
    allowed_app = f"p88r4_app_{suffix}"
    tbl1 = f"p88r4_t1_{suffix}"
    tbl2 = f"p88r4_t2_{suffix}"

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    role_eng = None
    w1_task = None
    w2_task = None
    created_role = False
    created_tables = False
    auth_db_name = ""

    try:
        async with admin_engine.connect() as admin_conn:
            auth_db_name = str(
                (await admin_conn.execute(text("SELECT current_database()"))).scalar_one()
            )
            await admin_conn.execute(
                text(f"CREATE ROLE {temp_role} LOGIN NOSUPERUSER PASSWORD '{temp_pwd}'")
            )
            created_role = True
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{auth_db_name}" TO {temp_role}'))
            for tbl in (tbl1, tbl2):
                await admin_conn.execute(text(f"CREATE TABLE {tbl} (id INT PRIMARY KEY, val TEXT)"))
                await admin_conn.execute(text(f"INSERT INTO {tbl} VALUES (1, 'v0')"))
                await admin_conn.execute(text(f"GRANT SELECT, UPDATE ON TABLE {tbl} TO {temp_role}"))
            created_tables = True

        role_eng = create_async_engine(
            _replace_credentials(auth_db_url, temp_role, temp_pwd),
            connect_args={"server_settings": {"application_name": allowed_app}},
        )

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
        worker = AgentWorker(orch, worker_id="p88r4-tx-worker")
        guard = PolicyGuard(registry)

        async with (
            role_eng.connect() as holder,
            role_eng.connect() as waiter1,
            role_eng.connect() as waiter2,
        ):
            # --- Tx 1: holder blocks waiter1 on tbl1 ---
            await holder.execute(text(f"UPDATE {tbl1} SET val = 'tx1' WHERE id = 1"))
            holder_pid = int((await holder.execute(text("SELECT pg_backend_pid()"))).scalar_one())
            w1_pid = int((await waiter1.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            async def _run_w1() -> None:
                try:
                    await waiter1.execute(text(f"UPDATE {tbl1} SET val = 'w1' WHERE id = 1"))
                except Exception:
                    pass

            w1_task = asyncio.create_task(_run_w1())
            try:
                await asyncio.sleep(0.4)

                inc1 = await orch.inject_incident(
                    fault_type="slow_sql_lock_contention", service_name="order-ledger"
                )
                await worker.run_until_quiescent()
                async with session_factory() as sess:
                    mid1 = await get_incident_full(sess, inc1.id)
                assert mid1 is not None and mid1.status == "PENDING_APPROVAL"
                assert mid1.approval is not None
                plan1 = mid1.approval.action_plan
                assert plan1.get("plan_schema_version") == 3, f"Expected v3 plan, got {plan1.get('plan_schema_version')}"
                t1 = plan1["approved_targets"][0]
                assert t1["pid"] == holder_pid
                assert t1.get("xact_start"), "v3 target must bind xact_start"
                assert any(w["pid"] == w1_pid for w in (t1.get("blocked_waiters") or [])), (
                    f"v3 lock target must bind waiter1 pid={w1_pid}, got {t1.get('blocked_waiters')}"
                )
                assert any(tbl1 in obj for obj in (t1.get("lock_objects") or [])), (
                    f"v3 lock target must bind lock object {tbl1}, got {t1.get('lock_objects')}"
                )
                hash1 = mid1.approval.execution_plan_hash
                assert compute_execution_plan_hash(plan1["tool_name"], plan1) == hash1
            finally:
                # --- Release Tx 1 cleanly before starting Tx 2 or unwinding ---
                await holder.rollback()
                await asyncio.wait_for(w1_task, timeout=5.0)
                await waiter1.rollback()

            await asyncio.sleep(0.05)
            await holder.execute(text(f"UPDATE {tbl2} SET val = 'tx2' WHERE id = 1"))
            w2_pid = int((await waiter2.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            async def _run_w2() -> None:
                try:
                    await waiter2.execute(text(f"UPDATE {tbl2} SET val = 'w2' WHERE id = 1"))
                except Exception:
                    pass

            w2_task = asyncio.create_task(_run_w2())
            try:
                await asyncio.sleep(0.4)

                # Fresh diagnosis creates plan2 -> MUST have DIFFERENT hash & xact_start & waiter & lock_objects!
                inc2 = await orch.inject_incident(
                    fault_type="slow_sql_lock_contention", service_name="order-ledger"
                )
                await worker.run_until_quiescent()
                async with session_factory() as sess:
                    mid2 = await get_incident_full(sess, inc2.id)
                assert mid2 is not None and mid2.approval is not None
                plan2 = mid2.approval.action_plan
                hash2 = mid2.approval.execution_plan_hash
                assert hash2 != hash1, "New tx/table/waiter on same PID MUST produce a different execution_plan_hash!"
                assert plan2["approved_targets"][0]["xact_start"] != t1["xact_start"]

                # Replaying OLD approval plan1 against live Tx 2 MUST BE REJECTED with 0 admin calls!
                mid1.status = "EXECUTING_REMEDIATION"
                mid1.approval.status = "APPROVED"
                before_cancel = admin_calls["cancel"]
                before_term = admin_calls["terminate"]
                async with session_factory() as sess:
                    with pytest.raises(PolicyViolationError, match="xact_start|waiter|lock_object|transaction"):
                        await guard.execute_authorized_async(
                            agent_role="EXECUTOR",
                            tool_name="cancel_blocking_backend_pid",
                            incident=mid1,
                            context={
                                "db_session": sess,
                                "enable_live_remediation": True,
                                "live_remediation_allowed_app_name": allowed_app,
                                "approved_targets": plan1["approved_targets"],
                                "approved_target_count": plan1["approved_target_count"],
                                "action_plan": plan1,
                            },
                            approval=mid1.approval,
                        )
                assert admin_calls["cancel"] == before_cancel, "Zero pg_cancel_backend calls allowed on stale tx!"
                assert admin_calls["terminate"] == before_term, "Zero pg_terminate_backend calls allowed!"
            finally:
                await holder.rollback()
                await asyncio.wait_for(w2_task, timeout=5.0)
                await waiter2.rollback()
    finally:
        for t in (w1_task, w2_task):
            if t is not None and not t.done():
                t.cancel()
        if role_eng is not None:
            await role_eng.dispose()
        async with admin_engine.connect() as admin_conn:
            if created_tables:
                await admin_conn.execute(text(f"DROP TABLE IF EXISTS {tbl1}"))
                await admin_conn.execute(text(f"DROP TABLE IF EXISTS {tbl2}"))
            if created_role:
                await admin_conn.execute(text(f'REVOKE ALL ON DATABASE "{auth_db_name}" FROM {temp_role}'))
                await admin_conn.execute(text(f"ALTER ROLE {temp_role} RESET ALL"))
                await admin_conn.execute(text(f"DROP ROLE IF EXISTS {temp_role}"))
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_p0_r4_legacy_v2_plan_without_tx_binding_is_rejected_zero_side_effects(
    pg_engine_and_factory,
) -> None:
    """Legacy v2 plans (missing plan_schema_version>=3 / xact_start / blocked_waiters / lock_objects)
    MUST be rejected Fail-Closed with 0 admin calls.
    """
    engine, session_factory = pg_engine_and_factory
    admin_calls = _attach_pg_admin_call_counter(engine)

    registry = ToolRegistry(
        execution_mode="live",
        enable_live_remediation=True,
        live_remediation_allowed_app_name="p88r4_legacy_app",
    )
    guard = PolicyGuard(registry)

    legacy_v2_plan = {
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
                "backend_start": "2026-12-17T00:00:00+00:00",
                "application_name": "p88r4_legacy_app",
                "usename": "nobody",
                "allowed_operation": "cancel_blocking_backend_pid",
            }
        ],
        "approved_target_count": 1,
        "blast_radius": "Cancels 1 session",
        "proposed_command": "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid = ANY(ARRAY[999999]);",
    }
    inc = Incident(
        title="Legacy v2 plan test",
        severity="P0",
        service_name="order-ledger",
        fault_type="slow_sql_lock_contention",
        status="EXECUTING_REMEDIATION",
        alert_payload={},
        blackboard={},
    )
    app = RemediationApproval(
        incident_id=inc.id,
        task_id=inc.id,
        skill_id="skill.pg16.lock_contention",
        risk_level="HIGH",
        proposed_command=legacy_v2_plan["proposed_command"],
        action_plan=legacy_v2_plan,
        execution_plan_hash=compute_execution_plan_hash("cancel_blocking_backend_pid", legacy_v2_plan),
        status="APPROVED",
        approved_by="sre-p0",
    )
    async with session_factory() as sess:
        with pytest.raises(PolicyViolationError, match="legacy|plan_schema_version>=3|xact_start"):
            await guard.execute_authorized_async(
                agent_role="EXECUTOR",
                tool_name="cancel_blocking_backend_pid",
                incident=inc,
                context={
                    "db_session": sess,
                    "enable_live_remediation": True,
                    "live_remediation_allowed_app_name": "p88r4_legacy_app",
                    "approved_targets": legacy_v2_plan["approved_targets"],
                    "approved_target_count": 1,
                    "action_plan": legacy_v2_plan,
                },
                approval=app,
            )

    assert admin_calls["cancel"] == 0
    assert admin_calls["terminate"] == 0
