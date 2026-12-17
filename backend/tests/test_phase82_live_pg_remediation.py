"""Phase 8.2 tests: Real PG16 row-lock chaos -> Fail-Closed whitelist pg_terminate_backend -> VERIFIED Post-Check."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from urllib.parse import urlparse

import asyncpg
import pytest
from sqlalchemy import text

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.semantics import EvidenceSource, ExecutionOutcome
from app.agents.tools import PolicyGuard, PolicyViolationError, ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.config import get_settings
from app.db.models import Incident, RemediationApproval
from app.db.repositories import (
    get_incident_full,
    get_trajectory_by_incident,
    list_trace_events,
)
from app.observability.metrics import render_prometheus_metrics
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"
TARGET_APP_NAME = "target_order_svc"
TARGET_ROLE = "target_order_user"
TARGET_PASSWORD = "target_order_pwd_82"
CHAOS_TABLE = "chaos_pg_lock_orders"


def _parse_test_pg_params() -> dict[str, object]:
    raw_url = os.environ.get("TEST_DATABASE_URL", get_settings().test_database_url)
    cleaned = raw_url.replace("postgresql+asyncpg://", "postgresql://")
    parsed = urlparse(cleaned)
    return {
        "host": parsed.hostname or "127.0.0.1",
        "port": parsed.port or 5436,
        "user": parsed.username or "aiops",
        "password": parsed.password or "aiops_dev_pwd",
        "database": (parsed.path or "/aiops_mesh_test").lstrip("/") or "aiops_mesh_test",
    }


async def _ensure_non_superuser_and_table(admin_params: dict[str, object]) -> None:
    conn = await asyncpg.connect(**admin_params)
    try:
        exists = await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", TARGET_ROLE)
        if not exists:
            await conn.execute(
                f"CREATE ROLE {TARGET_ROLE} WITH LOGIN PASSWORD '{TARGET_PASSWORD}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
            )
        await conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {CHAOS_TABLE} (
                id INT PRIMARY KEY,
                order_no TEXT NOT NULL,
                status TEXT NOT NULL
            )
            """
        )
        await conn.execute(
            f"""
            INSERT INTO {CHAOS_TABLE} (id, order_no, status)
            VALUES (1, 'ORD-TEST-82', 'PENDING')
            ON CONFLICT (id) DO UPDATE SET status = 'PENDING'
            """
        )
        await conn.execute(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {CHAOS_TABLE} TO {TARGET_ROLE}"
        )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_whitelist_guard_rejects_non_whitelisted_and_control_plane_pids(
    db_session,
) -> None:
    """① Fail-Closed whitelist guard MUST reject self PID, non-whitelisted app_name, and superuser PIDs."""
    admin_params = _parse_test_pg_params()
    bystander = await asyncpg.connect(
        **admin_params,
        server_settings={"application_name": "aiops_control_plane_bystander"},
    )
    try:
        bystander_pid = int(await bystander.fetchval("SELECT pg_backend_pid()"))
        bystander_start = await bystander.fetchval(
            "SELECT backend_start FROM pg_stat_activity WHERE pid = $1", bystander_pid
        )
        self_pid = int((await db_session.execute(text("SELECT pg_backend_pid()"))).scalar_one())
        self_meta = (
            await db_session.execute(
                text(
                    "SELECT current_database() AS db_name, backend_start "
                    "FROM pg_stat_activity WHERE pid = :pid"
                ),
                {"pid": self_pid},
            )
        ).one()
        db_name = str(self_meta.db_name)

        registry = ToolRegistry(
            execution_mode="live",
            enable_live_remediation=True,
            live_remediation_allowed_app_name=TARGET_APP_NAME,
        )
        guard = PolicyGuard(registry)
        inc = Incident(
            title="Whitelist guard check",
            severity="P0",
            service_name="order-ledger",
            fault_type="slow_sql_lock_contention",
            status="EXECUTING_REMEDIATION",
            alert_payload={},
            blackboard={},
        )
        approval = RemediationApproval(
            incident_id=inc.id,
            task_id=inc.id,
            skill_id="skill.pg.lock",
            risk_level="HIGH",
            proposed_command="SELECT pg_terminate_backend(...)",
            action_plan={"tool_name": "cancel_blocking_backend_pid"},
            status="APPROVED",
            approved_by="sre-82",
        )

        # Case A: non-whitelisted application_name -> rejected Fail-Closed
        with pytest.raises(PolicyViolationError, match="whitelist"):
            await guard.execute_authorized_async(
                agent_role="EXECUTOR",
                tool_name="cancel_blocking_backend_pid",
                incident=inc,
                context={
                    "db_session": db_session,
                    "enable_live_remediation": True,
                    "live_remediation_allowed_app_name": TARGET_APP_NAME,
                    "approved_targets": [
                        {
                            "database_name": db_name,
                            "pid": bystander_pid,
                            "backend_start": bystander_start.isoformat(),
                        }
                    ],
                    "approved_target_count": 1,
                },
                approval=approval,
            )

        # Case B: own control-plane session (pg_backend_pid) -> rejected Fail-Closed
        with pytest.raises(PolicyViolationError, match="pg_backend_pid"):
            await guard.execute_authorized_async(
                agent_role="EXECUTOR",
                tool_name="cancel_blocking_backend_pid",
                incident=inc,
                context={
                    "db_session": db_session,
                    "enable_live_remediation": True,
                    "live_remediation_allowed_app_name": TARGET_APP_NAME,
                    "approved_targets": [
                        {
                            "database_name": db_name,
                            "pid": self_pid,
                            "backend_start": self_meta.backend_start.isoformat(),
                        }
                    ],
                    "approved_target_count": 1,
                },
                approval=approval,
            )

        # Bystander session MUST still be alive!
        assert await bystander.fetchval("SELECT 1") == 1

        metrics_bytes, _ = render_prometheus_metrics()
        assert 'reason="PG_TERMINATE_WHITELIST_REJECTED"' in metrics_bytes.decode("utf-8")
    finally:
        if not bystander.is_closed():
            await bystander.close()


@pytest.mark.asyncio
async def test_real_pg16_row_lock_chaos_approval_live_terminate_and_verified_post_check(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """② End-to-end real PG16 FOR UPDATE lock chaos -> approve -> real pg_terminate_backend -> VERIFIED -> RESOLVED."""
    _, session_factory = pg_engine_and_factory
    admin_params = _parse_test_pg_params()
    await _ensure_non_superuser_and_table(admin_params)

    target_params = {
        **admin_params,
        "user": TARGET_ROLE,
        "password": TARGET_PASSWORD,
        "server_settings": {"application_name": TARGET_APP_NAME},
    }

    blocker = await asyncpg.connect(**target_params)
    waiter = await asyncpg.connect(**target_params)
    waiter_unblocked = asyncio.Event()

    async def _run_waiter() -> None:
        await waiter.execute("BEGIN")
        await waiter.execute(f"UPDATE {CHAOS_TABLE} SET status = 'PAID' WHERE id = 1")
        await waiter.execute("COMMIT")
        waiter_unblocked.set()

    waiter_task: asyncio.Task[None] | None = None
    blocker_task: asyncio.Task[None] | None = None
    try:
        blocker_pid = int(await blocker.fetchval("SELECT pg_backend_pid()"))

        async def _run_blocker() -> None:
            try:
                # Single-statement active blocking query: acquires row lock via FOR UPDATE CTE first,
                # then sleeps so pg_cancel_backend cancels & rolls back its implicit txn atomically.
                await blocker.execute(
                    f"WITH locked AS (SELECT id FROM {CHAOS_TABLE} WHERE id = 1 FOR UPDATE) "
                    "SELECT pg_sleep(15) FROM locked"
                )
            except Exception:
                pass

        blocker_task = asyncio.create_task(_run_blocker())
        await asyncio.sleep(0.25)
        waiter_task = asyncio.create_task(_run_waiter())
        await asyncio.sleep(0.25)

        consumer = TrajectoryStreamConsumer(
            session_factory=session_factory,
            redis_bus=redis_bus,
            consumer_name="phase82-live-archiver",
        )
        registry = ToolRegistry(
            execution_mode="live",
            enable_live_remediation=True,
            live_remediation_allowed_app_name=TARGET_APP_NAME,
        )
        orch = AIOpsOrchestrator(
            session_factory=session_factory,
            redis_bus=redis_bus,
            skill_registry=SkillRegistry(SKILLS_DIR),
            tool_registry=registry,
            llm_provider=MockLLMProvider(),
            trajectory_consumer=consumer,
        )
        worker = AgentWorker(orch, worker_id="phase82-live-worker", trajectory_consumer=consumer)

        # 1. Trigger lock-contention incident -> Worker inspects real pg_locks and detects blocker_pid
        incident = await orch.inject_incident(
            fault_type="slow_sql_lock_contention",
            service_name="order-ledger",
        )
        await worker.run_until_quiescent()

        async with session_factory() as sess:
            mid = await get_incident_full(sess, incident.id)
        assert mid is not None
        assert mid.status == "PENDING_APPROVAL"
        db_ev = ((mid.blackboard or {}).get("evidence") or {}).get("db_diagnostics") or {}
        assert db_ev.get("evidence_source") == EvidenceSource.LIVE.value
        assert blocker_pid in (db_ev.get("blocking_pids") or [])

        # 2. Human SRE approves -> Executor runs REAL whitelisted pg_terminate_backend(blocker_pid)
        await orch.approve_remediation(
            incident.id, approved_by="sre-lead-82", approved_by_role="SRE_APPROVER"
        )
        await worker.run_until_quiescent()

        # Waiter MUST unblock and commit once Blocker is terminated!
        await asyncio.wait_for(waiter_unblocked.wait(), timeout=5.0)

        async with session_factory() as sess:
            final = await get_incident_full(sess, incident.id)
            traj = await get_trajectory_by_incident(sess, incident.id)
            traces = await list_trace_events(sess, incident.id)

        assert final is not None
        assert final.status == "RESOLVED"
        assert final.approval is not None
        exec_res = final.approval.execution_result or {}
        assert exec_res.get("simulated") is False
        assert exec_res.get("executed_pg_function") == "pg_cancel_backend"
        assert blocker_pid in (exec_res.get("cancelled_pids") or [])
        assert exec_res.get("terminated_pids") == []
        assert exec_res.get("execution_outcome") == ExecutionOutcome.VERIFIED.value
        assert exec_res["post_check"]["outcome"] == ExecutionOutcome.VERIFIED.value
        assert exec_res["post_check"]["probe_data"]["remaining_target_pids"] == []
        assert exec_res["post_check"]["probe_data"]["waiting_locks"] == 0
        assert traj is not None
        assert traj.trajectory_doc["execution_outcome"] == ExecutionOutcome.VERIFIED.value
        assert any(t.event_type == "POST_CHECK_VERIFIED" for t in traces)
    finally:
        for t in (blocker_task, waiter_task):
            if t is not None and not t.done():
                t.cancel()
        for conn in (blocker, waiter):
            if not conn.is_closed():
                try:
                    await conn.close()
                except Exception:
                    pass


@pytest.mark.asyncio
async def test_live_remediation_disabled_by_default_stays_simulated(db_session) -> None:
    """③ Default ENABLE_LIVE_REMEDIATION=false keeps high-risk writes strictly SIMULATED."""
    registry = ToolRegistry(execution_mode="live")  # enable_live_remediation defaults to False
    guard = PolicyGuard(registry)
    inc = Incident(
        title="Default safe simulation",
        severity="P1",
        service_name="order-ledger",
        fault_type="slow_sql_lock_contention",
        status="EXECUTING_REMEDIATION",
        alert_payload={},
        blackboard={},
    )
    approval = RemediationApproval(
        incident_id=inc.id,
        task_id=inc.id,
        skill_id="skill.pg.lock",
        risk_level="HIGH",
        proposed_command="SELECT pg_terminate_backend(...)",
        action_plan={"tool_name": "cancel_blocking_backend_pid"},
        status="APPROVED",
        approved_by="sre-82",
    )
    _, out = await guard.execute_authorized_async(
        agent_role="EXECUTOR",
        tool_name="cancel_blocking_backend_pid",
        incident=inc,
        context={"db_session": db_session, "enable_live_remediation": False},
        approval=approval,
    )
    assert out["simulated"] is True
    assert out["execution_outcome"] == ExecutionOutcome.SIMULATED.value
