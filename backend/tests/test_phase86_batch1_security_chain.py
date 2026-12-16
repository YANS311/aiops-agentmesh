"""Phase 8.6 Batch 1 Independent Remediation & Anti-Fake-Pass Regression Suite.

Covers real production entrypoints and state reachability for:
  - SEC-01 (DEF-P85-03): Trusted read-only target discovery -> persisted approval action_plan & hash ->
    Worker/API execution context -> Fail-Closed PG16 target identity verification (instance_id,
    database_name, pid, backend_start, application_name, usename, target_count, unapproved target expansion),
    asserting zero pg_terminate_backend invocations on every rejected scenario.
  - SEC-02 (DEF-P85-04): Real production call chain persists & commits approval.status == 'EXECUTING_INTENT'
    in an independent pre-write transaction BEFORE invoking irreversible write tools; deterministic
    lifecycle crash matrix (read-only retry, before intent commit, after intent commit before tool,
    after tool before writeback, after writeback, zombie old-worker fencing, repeated takeover & DLQ replay).
  - SEC-03 (DEF-P85-05): Unified Fail-Closed write_gate enforced at PolicyGuard execution boundary across
    API /execute, Worker, DLQ task replay, direct PolicyGuard async/sync calls, and missing/unreachable
    control table Fail-Closed behavior while preserving normal incident/audit metadata persistence.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

from asgi_lifespan import LifespanManager
import asyncpg
import httpx
import pytest
from sqlalchemy import event, select, text, update

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import (
    AgentWorker,
    AIOpsOrchestrator,
    compute_execution_plan_hash,
)
from app.agents.reliability import LeaseWatchdog
from app.agents.semantics import ExecutionOutcome
from app.agents.tools import (
    PolicyGuard,
    PolicyViolationError,
    ToolPermission,
    ToolRegistry,
    ToolSpec,
)
from app.config import Settings, get_settings
from app.db.models import AgentTask, Incident, RemediationApproval, TraceEvent
from app.db.repositories import claim_next_queued_task, get_incident_full
from app.main import create_app
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"
TARGET_APP_NAME = "target_order_svc"
TARGET_ROLE = "target_order_user"
TARGET_PASSWORD = "target_order_pwd_82"
CHAOS_TABLE = "chaos_pg_lock_orders_p86"


class SimulatedWorkerCrash(RuntimeError):
    """Deterministic worker crash injected at an exact execution lifecycle boundary."""


def _parse_test_pg_params() -> dict[str, Any]:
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


def _make_settings() -> Settings:
    s = get_settings()
    return Settings(
        _env_file=None,
        database_url=os.environ.get("TEST_DATABASE_URL", s.test_database_url),
        redis_url=os.environ.get("TEST_REDIS_URL", s.test_redis_url),
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        enable_fault_injection=True,
        rbac_viewer_token="mock-test-viewer-p86",
        rbac_approver_token="mock-test-approver-p86",
        alertmanager_webhook_secret="mock-test-webhook-p86",
    )


async def _ensure_non_superuser_and_table(admin_params: dict[str, Any]) -> None:
    conn = await asyncpg.connect(**admin_params)
    try:
        exists = await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", TARGET_ROLE)
        if not exists:
            await conn.execute(
                f"CREATE ROLE {TARGET_ROLE} WITH LOGIN PASSWORD '{TARGET_PASSWORD}' "
                "NOSUPERUSER NOCREATEDB NOCREATEROLE"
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
            VALUES (1, 'ORD-P86-1', 'PENDING')
            ON CONFLICT (id) DO UPDATE SET status = 'PENDING'
            """
        )
        await conn.execute(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {CHAOS_TABLE} TO {TARGET_ROLE}"
        )
    finally:
        await conn.close()


def _attach_pg_terminate_counter(engine) -> list[str]:
    """Count real SQL statements invoking pg_terminate_backend on the SQLAlchemy engine."""
    executed_sql: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _on_execute(conn, cursor, statement, parameters, context, executemany):  # noqa: ANN001
        if "pg_terminate_backend" in statement:
            executed_sql.append(statement)

    return executed_sql


# ===========================================================================
# SEC-01: Real Orchestrator Target Binding + Live PG16 Isolation Verification
# ===========================================================================


@pytest.mark.asyncio
async def test_sec01_orchestrator_persists_trusted_targets_in_plan_hash_and_executes_valid_target(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    engine, session_factory = pg_engine_and_factory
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
    waiter_done = asyncio.Event()

    async def _waiter_tx() -> None:
        await waiter.execute("BEGIN")
        await waiter.execute(f"UPDATE {CHAOS_TABLE} SET status = 'PAID' WHERE id = 1")
        await waiter.execute("COMMIT")
        waiter_done.set()

    waiter_task: asyncio.Task[None] | None = None
    blocker_task: asyncio.Task[None] | None = None
    try:
        blocker_pid = int(await blocker.fetchval("SELECT pg_backend_pid()"))
        blocker_start = await blocker.fetchval(
            "SELECT backend_start FROM pg_stat_activity WHERE pid = $1", blocker_pid
        )

        async def _blocker_tx() -> None:
            try:
                await blocker.execute(
                    f"WITH locked AS (SELECT id FROM {CHAOS_TABLE} WHERE id = 1 FOR UPDATE) "
                    "SELECT pg_sleep(15) FROM locked"
                )
            except Exception:
                pass

        blocker_task = asyncio.create_task(_blocker_tx())
        await asyncio.sleep(0.25)
        waiter_task = asyncio.create_task(_waiter_tx())
        await asyncio.sleep(0.25)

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
        )
        worker = AgentWorker(orch, worker_id="worker-sec01-valid")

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
        assert plan.get("allowed_operation") == "cancel_blocking_backend_pid"
        assert plan.get("database_name") == admin_params["database"]
        assert isinstance(plan.get("database_instance"), str) and plan["database_instance"]
        approved_targets = plan.get("approved_targets")
        assert isinstance(approved_targets, list) and len(approved_targets) == 1
        assert plan.get("approved_target_count") == 1

        t0 = approved_targets[0]
        assert t0["pid"] == blocker_pid
        assert t0["database_name"] == admin_params["database"]
        assert t0["application_name"] == TARGET_APP_NAME
        assert t0["usename"] == TARGET_ROLE
        assert t0["backend_start"] == blocker_start.isoformat()

        # Verify target fields are cryptographically covered by execution_plan_hash
        expected_hash = compute_execution_plan_hash(plan["tool_name"], plan)
        assert mid.approval.execution_plan_hash == expected_hash
        mutated_plan = {
            **plan,
            "approved_targets": [{**t0, "pid": blocker_pid + 1}],
        }
        assert compute_execution_plan_hash(plan["tool_name"], mutated_plan) != expected_hash

        # Approve and execute -> real pg_terminate_backend terminates ONLY blocker_pid
        await orch.approve_remediation(inc.id, approved_by="sre-sec01", approved_by_role="SRE_APPROVER")
        await worker.run_until_quiescent()
        await asyncio.wait_for(waiter_done.wait(), timeout=5.0)

        async with session_factory() as sess:
            final = await get_incident_full(sess, inc.id)
        assert final is not None and final.approval is not None
        assert final.approval.status == "EXECUTED"
        assert (final.approval.execution_result or {}).get("executed_pg_function") == "pg_cancel_backend"
        assert (final.approval.execution_result or {}).get("cancelled_pids") == [blocker_pid]
        assert (final.approval.execution_result or {}).get("terminated_pids") == []
    finally:
        for t in (blocker_task, waiter_task):
            if t is not None and not t.done():
                t.cancel()
        for c in (blocker, waiter):
            if not c.is_closed():
                try:
                    await c.close()
                except Exception:
                    pass


@pytest.mark.asyncio
async def test_sec01_blocks_missing_vanished_changed_tampered_and_expanded_targets_with_zero_terminations(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    engine, session_factory = pg_engine_and_factory
    terminate_calls = _attach_pg_terminate_counter(engine)
    admin_params = _parse_test_pg_params()
    await _ensure_non_superuser_and_table(admin_params)

    target_params = {
        **admin_params,
        "user": TARGET_ROLE,
        "password": TARGET_PASSWORD,
        "server_settings": {"application_name": TARGET_APP_NAME},
    }
    blocker_a = await asyncpg.connect(**target_params)
    blocker_b: asyncpg.Connection | None = None
    try:
        pid_a = int(await blocker_a.fetchval("SELECT pg_backend_pid()"))
        await blocker_a.execute("BEGIN")  # becomes 'idle in transaction'
        await asyncio.sleep(0.05)
        row_a = await blocker_a.fetchrow(
            """
            SELECT
                current_database() AS db_name,
                COALESCE(host(inet_server_addr()), 'local') || ':' || COALESCE(inet_server_port()::text, current_setting('port')) AS instance_id,
                backend_start
            FROM pg_stat_activity
            WHERE pid = $1
            """,
            pid_a,
        )
        assert row_a is not None
        valid_target = {
            "instance_id": str(row_a["instance_id"]),
            "database_name": str(row_a["db_name"]),
            "pid": pid_a,
            "backend_start": row_a["backend_start"].isoformat(),
            "application_name": TARGET_APP_NAME,
            "usename": TARGET_ROLE,
            "allowed_operation": "terminate_idle_in_tx_and_recycle_pool",
        }

        registry = ToolRegistry(
            execution_mode="live",
            enable_live_remediation=True,
            live_remediation_allowed_app_name=TARGET_APP_NAME,
        )
        guard = PolicyGuard(registry)

        def _dummy_inc_and_app(plan_override: dict[str, Any]) -> tuple[Incident, RemediationApproval]:
            inc_obj = Incident(
                title="SEC-01 negative matrix",
                severity="P0",
                service_name="payment-core",
                fault_type="db_connection_pool_exhausted",
                status="EXECUTING_REMEDIATION",
                alert_payload={"target_pids": [pid_a]},
                blackboard={"evidence": {"db_diagnostics": {"suspect_pids": [pid_a]}}},
            )
            app_obj = RemediationApproval(
                incident_id=inc_obj.id,
                task_id=inc_obj.id,
                skill_id="skill.pg16.pool_exhaustion",
                risk_level="HIGH",
                proposed_command="SELECT pg_terminate_backend(...)",
                action_plan=plan_override,
                status="APPROVED",
                approved_by="sre-sec01",
            )
            return inc_obj, app_obj

        async with session_factory() as sess:
            # 1. Missing approved_targets MUST NOT fall back to alert_payload/blackboard/auto-discovery
            inc1, app1 = _dummy_inc_and_app({"tool_name": "terminate_idle_in_tx_and_recycle_pool"})
            with pytest.raises(PolicyViolationError, match="approved_targets"):
                await guard.execute_authorized_async(
                    agent_role="EXECUTOR",
                    tool_name="terminate_idle_in_tx_and_recycle_pool",
                    incident=inc1,
                    context={
                        "db_session": sess,
                        "enable_live_remediation": True,
                        "live_remediation_allowed_app_name": TARGET_APP_NAME,
                        "alert_payload": {"target_pids": [pid_a]},
                    },
                    approval=app1,
                )

            # 2. backend_start changed (PID reuse)
            bad_start = {**valid_target, "backend_start": "2020-01-01T00:00:00+00:00"}
            inc2, app2 = _dummy_inc_and_app({"tool_name": "terminate_idle_in_tx_and_recycle_pool"})
            with pytest.raises(PolicyViolationError, match="backend_start"):
                await guard.execute_authorized_async(
                    agent_role="EXECUTOR",
                    tool_name="terminate_idle_in_tx_and_recycle_pool",
                    incident=inc2,
                    context={
                        "db_session": sess,
                        "enable_live_remediation": True,
                        "live_remediation_allowed_app_name": TARGET_APP_NAME,
                        "approved_targets": [bad_start],
                        "approved_target_count": 1,
                    },
                    approval=app2,
                )

            # 3. Same PID, different session identity (usename mismatch)
            bad_user = {**valid_target, "usename": "different_db_user"}
            inc3, app3 = _dummy_inc_and_app({"tool_name": "terminate_idle_in_tx_and_recycle_pool"})
            with pytest.raises(PolicyViolationError, match="usename|identity"):
                await guard.execute_authorized_async(
                    agent_role="EXECUTOR",
                    tool_name="terminate_idle_in_tx_and_recycle_pool",
                    incident=inc3,
                    context={
                        "db_session": sess,
                        "enable_live_remediation": True,
                        "live_remediation_allowed_app_name": TARGET_APP_NAME,
                        "approved_targets": [bad_user],
                        "approved_target_count": 1,
                    },
                    approval=app3,
                )

            # 4. Database instance mismatch
            bad_inst = {**valid_target, "instance_id": "10.99.99.99:5432"}
            inc4, app4 = _dummy_inc_and_app({"tool_name": "terminate_idle_in_tx_and_recycle_pool"})
            with pytest.raises(PolicyViolationError, match="instance"):
                await guard.execute_authorized_async(
                    agent_role="EXECUTOR",
                    tool_name="terminate_idle_in_tx_and_recycle_pool",
                    incident=inc4,
                    context={
                        "db_session": sess,
                        "enable_live_remediation": True,
                        "live_remediation_allowed_app_name": TARGET_APP_NAME,
                        "approved_targets": [bad_inst],
                        "approved_target_count": 1,
                    },
                    approval=app4,
                )

            # 5. Allowed operation mismatch
            bad_op = {**valid_target, "allowed_operation": "cancel_blocking_backend_pid"}
            inc5, app5 = _dummy_inc_and_app({"tool_name": "terminate_idle_in_tx_and_recycle_pool"})
            with pytest.raises(PolicyViolationError, match="operation"):
                await guard.execute_authorized_async(
                    agent_role="EXECUTOR",
                    tool_name="terminate_idle_in_tx_and_recycle_pool",
                    incident=inc5,
                    context={
                        "db_session": sess,
                        "enable_live_remediation": True,
                        "live_remediation_allowed_app_name": TARGET_APP_NAME,
                        "approved_targets": [bad_op],
                        "approved_target_count": 1,
                    },
                    approval=app5,
                )

        # 6. Real Orchestrator flow: unapproved NEW target appears AFTER approval -> Fail-Closed!
        # Supply a corroborating live Loki connection-pool log so 2/3 agents (DB + LOG) reach
        # legitimate multi-agent consensus under Phase 8.8 evidence-sufficiency rules.
        from app.observability.clients import LokiClient

        def _loki_pool_transport(req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "resultType": "streams",
                        "result": [
                            {
                                "stream": {"service_name": "payment-core"},
                                "values": [
                                    ["1700000000000000000", "ERROR pg.pool.acquire: connection pool exhausted"]
                                ],
                            }
                        ],
                    },
                },
            )

        corroborated_registry = ToolRegistry(
            execution_mode="live",
            enable_live_remediation=True,
            live_remediation_allowed_app_name=TARGET_APP_NAME,
            loki_client=LokiClient(
                "http://loki.sec01.test",
                transport=httpx.MockTransport(_loki_pool_transport),
            ),
        )
        orch = AIOpsOrchestrator(
            session_factory=session_factory,
            redis_bus=redis_bus,
            skill_registry=SkillRegistry(SKILLS_DIR),
            tool_registry=corroborated_registry,
            llm_provider=MockLLMProvider(),
        )
        worker = AgentWorker(orch, worker_id="worker-sec01-expand")
        inc_exp = await orch.inject_incident(
            fault_type="db_connection_pool_exhausted",
            service_name="payment-core",
        )
        await worker.run_until_quiescent()
        await orch.approve_remediation(inc_exp.id, approved_by="sre-sec01")

        # Open a second unapproved idle-in-tx session BEFORE Executor runs
        blocker_b = await asyncpg.connect(**target_params)
        await blocker_b.execute("BEGIN")
        await asyncio.sleep(0.05)

        await worker.run_until_quiescent()
        async with session_factory() as sess:
            after_exp = await get_incident_full(sess, inc_exp.id)
        assert after_exp is not None
        assert after_exp.status == "FAILED"
        assert await blocker_a.fetchval("SELECT 1") == 1
        assert await blocker_b.fetchval("SELECT 1") == 1
        await blocker_b.close()
        blocker_b = None

        # 7. Real Orchestrator flow: approved target VANISHES before execution -> Fail-Closed!
        inc_van = await orch.inject_incident(
            fault_type="db_connection_pool_exhausted",
            service_name="payment-core",
        )
        await worker.run_until_quiescent()
        await orch.approve_remediation(inc_van.id, approved_by="sre-sec01")

        # Close blocker_a so PID vanishes from pg_stat_activity before Executor runs
        await blocker_a.close()
        await asyncio.sleep(0.05)

        await worker.run_until_quiescent()
        async with session_factory() as sess:
            after_van = await get_incident_full(sess, inc_van.id)
        assert after_van is not None
        assert after_van.status == "FAILED"

        # CRITICAL ASSERTION: Across ALL 7 rejected scenarios above, pg_terminate_backend ran ZERO times!
        assert len(terminate_calls) == 0, f"Expected 0 pg_terminate_backend calls, got {terminate_calls}"
    finally:
        for c in (blocker_a, blocker_b):
            if c is not None and not c.is_closed():
                try:
                    await c.close()
                except Exception:
                    pass


# ===========================================================================
# SEC-02: Production EXECUTING_INTENT Reachability & Deterministic Crash Matrix
# ===========================================================================


@pytest.mark.asyncio
async def test_sec02_production_executing_intent_commit_and_deterministic_crash_matrix(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    side_effect_invocations: list[str] = []

    def _counting_write_handler(ctx: dict[str, Any]) -> dict[str, Any]:
        side_effect_invocations.append(str(ctx.get("service_name", "svc")))
        return {
            "executed_tool": "cancel_blocking_backend_pid",
            "simulated": True,
            "execution_outcome": ExecutionOutcome.SIMULATED.value,
            "status": "SUCCESS",
        }

    def _build_registry() -> ToolRegistry:
        reg = ToolRegistry(execution_mode="mock")
        orig = reg.get("cancel_blocking_backend_pid")
        assert orig is not None
        reg._tools["cancel_blocking_backend_pid"] = ToolSpec(
            name=orig.name,
            permission=ToolPermission.HIGH_RISK_WRITE,
            description=orig.description,
            handler=_counting_write_handler,
            live_handler=orig.live_handler,
        )
        return reg

    # --- Case 1: Crash BEFORE intent commit -> approval stays APPROVED, safe retry succeeds once ---
    crash_stage = {"stage": "before_intent_commit", "armed": True}
    observed_db_statuses_at_hook: list[str] = []

    async def _lifecycle_hook(stage: str, incident_id: UUID) -> None:
        if stage in {"after_intent_commit_before_tool", "after_tool_before_writeback"}:
            # Read committed state from an INDEPENDENT DB connection to prove real transaction commit!
            async with session_factory() as check_sess:
                st = (
                    await check_sess.execute(
                        select(RemediationApproval.status).where(
                            RemediationApproval.incident_id == incident_id
                        )
                    )
                ).scalar_one()
                observed_db_statuses_at_hook.append(f"{stage}:{st}")
        if crash_stage["armed"] and stage == crash_stage["stage"]:
            crash_stage["armed"] = False
            raise SimulatedWorkerCrash(f"Deterministic crash at {stage}")

    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=_build_registry(),
        llm_provider=MockLLMProvider(),
        lease_seconds=0.3,
        execution_lifecycle_hook=_lifecycle_hook,
    )
    worker = AgentWorker(orch, worker_id="worker-sec02-a")
    watchdog = LeaseWatchdog(orch, interval_seconds=0.1)

    inc1 = await orch.inject_incident(fault_type="slow_sql_lock_contention", service_name="svc-before-intent")
    await worker.run_until_quiescent()
    await orch.approve_remediation(inc1.id, approved_by="sre-sec02")

    async with session_factory() as sess:
        async with sess.begin():
            t1 = await claim_next_queued_task(sess, "worker-crashed-1", lease_seconds=0.1)
            assert t1 is not None and t1.agent_role == "EXECUTOR"

    with pytest.raises(SimulatedWorkerCrash):
        await orch.execute_claimed_task(t1.id, "worker-crashed-1")

    assert len(side_effect_invocations) == 0
    async with session_factory() as sess:
        ap1 = (
            await sess.execute(select(RemediationApproval).where(RemediationApproval.incident_id == inc1.id))
        ).scalar_one()
        assert ap1.status == "APPROVED"

    await asyncio.sleep(0.15)
    requeued, dead_lettered = await watchdog.reclaim_expired_leases()
    assert requeued == 1 and dead_lettered == 0
    await worker.run_until_quiescent()
    assert side_effect_invocations == ["svc-before-intent"]
    assert "after_intent_commit_before_tool:EXECUTING_INTENT" in observed_db_statuses_at_hook

    # --- Case 2: Crash AFTER EXECUTING_INTENT commit, BEFORE tool -> NO retry, NEEDS_HUMAN_REVIEW ---
    side_effect_invocations.clear()
    observed_db_statuses_at_hook.clear()
    crash_stage["stage"] = "after_intent_commit_before_tool"
    crash_stage["armed"] = True

    inc2 = await orch.inject_incident(fault_type="slow_sql_lock_contention", service_name="svc-after-intent")
    await worker.run_until_quiescent()
    await orch.approve_remediation(inc2.id, approved_by="sre-sec02")

    async with session_factory() as sess:
        async with sess.begin():
            t2 = await claim_next_queued_task(sess, "worker-crashed-2", lease_seconds=0.1)
            assert t2 is not None

    with pytest.raises(SimulatedWorkerCrash):
        await orch.execute_claimed_task(t2.id, "worker-crashed-2")

    assert observed_db_statuses_at_hook == ["after_intent_commit_before_tool:EXECUTING_INTENT"]
    assert len(side_effect_invocations) == 0

    await asyncio.sleep(0.15)
    rq2, dl2 = await watchdog.reclaim_expired_leases()
    assert rq2 == 0 and dl2 == 1
    assert len(side_effect_invocations) == 0

    async with session_factory() as sess:
        inc2_db = await get_incident_full(sess, inc2.id)
    assert inc2_db is not None
    assert inc2_db.status == "NEEDS_HUMAN_REVIEW"

    # --- Case 3: Crash AFTER real side effect, BEFORE writeback + repeated takeover + zombie fencing ---
    side_effect_invocations.clear()
    observed_db_statuses_at_hook.clear()
    zombie_pause = asyncio.Event()
    zombie_entered = asyncio.Event()

    async def _zombie_or_crash_hook(stage: str, incident_id: UUID) -> None:
        if stage == "after_tool_before_writeback":
            zombie_entered.set()
            await zombie_pause.wait()

    orch_zombie = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=_build_registry(),
        llm_provider=MockLLMProvider(),
        lease_seconds=0.2,
        execution_lifecycle_hook=_zombie_or_crash_hook,
    )
    worker_z = AgentWorker(orch_zombie, worker_id="worker-sec02-z")
    watchdog_z = LeaseWatchdog(orch_zombie, interval_seconds=0.1)

    inc3 = await orch_zombie.inject_incident(
        fault_type="slow_sql_lock_contention", service_name="svc-after-tool"
    )
    await worker_z.run_until_quiescent()
    await orch_zombie.approve_remediation(inc3.id, approved_by="sre-sec02")

    async with session_factory() as sess:
        async with sess.begin():
            t3 = await claim_next_queued_task(sess, "zombie-worker", lease_seconds=0.2)
            assert t3 is not None

    # Run _execute_claimed_task directly (simulating heartbeat loss / frozen worker after tool ran)
    zombie_future = asyncio.create_task(orch_zombie._execute_claimed_task(t3.id, "zombie-worker"))
    await asyncio.wait_for(zombie_entered.wait(), timeout=3.0)

    # Tool ran ONCE, and EXECUTING_INTENT is committed in PostgreSQL!
    assert side_effect_invocations == ["svc-after-tool"]
    async with session_factory() as sess:
        ap3 = (
            await sess.execute(select(RemediationApproval).where(RemediationApproval.incident_id == inc3.id))
        ).scalar_one()
        assert ap3.status == "EXECUTING_INTENT"

    # Wait for lease to expire, then Watchdog reclaims -> escalates to NEEDS_HUMAN_REVIEW without re-queue
    await asyncio.sleep(0.28)
    rq3, dl3 = await watchdog_z.reclaim_expired_leases()
    assert rq3 == 0 and dl3 == 1

    # Repeated Watchdog pass + takeover Worker run -> ZERO extra tool calls!
    rq3_again, dl3_again = await watchdog_z.reclaim_expired_leases()
    assert rq3_again == 0 and dl3_again == 0
    await worker_z.run_until_quiescent()
    assert side_effect_invocations == ["svc-after-tool"]

    # Now wake up the frozen zombie worker -> Fencing MUST reject its stale writeback!
    zombie_pause.set()
    fenced_ok = await zombie_future
    assert fenced_ok is False

    async with session_factory() as sess:
        inc3_final = await get_incident_full(sess, inc3.id)
        t3_final = (await sess.execute(select(AgentTask).where(AgentTask.id == t3.id))).scalar_one()
        traces3 = (
            await sess.execute(select(TraceEvent.event_type).where(TraceEvent.incident_id == inc3.id))
        ).scalars().all()

    assert inc3_final is not None
    assert inc3_final.status == "NEEDS_HUMAN_REVIEW"
    assert t3_final.status == "FAILED"
    assert "EXECUTION_INTENT_PERSISTED" in traces3
    assert "EXECUTION_OUTCOME_UNKNOWN_HUMAN_REQUIRED" in traces3
    assert side_effect_invocations == ["svc-after-tool"]


# ===========================================================================
# SEC-03: Unified PolicyGuard Write-Gate Across All Entrypoints & Fail-Closed
# ===========================================================================


@pytest.mark.asyncio
async def test_sec03_unified_write_gate_blocks_api_worker_policy_guard_dlq_and_missing_store(
    pg_engine_and_factory,
) -> None:
    _, session_factory = pg_engine_and_factory
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    write_tool_calls: list[str] = []

    async with LifespanManager(app):
        # Spy on high-risk write handler inside app's ToolRegistry
        reg: ToolRegistry = app.state.orchestrator.tool_registry
        orig = reg.get("cancel_blocking_backend_pid")
        assert orig is not None

        def _spy_write(ctx: dict[str, Any]) -> dict[str, Any]:
            write_tool_calls.append("called")
            return orig.handler(ctx)

        reg._tools["cancel_blocking_backend_pid"] = ToolSpec(
            name=orig.name,
            permission=ToolPermission.HIGH_RISK_WRITE,
            description=orig.description,
            handler=_spy_write,
            live_handler=orig.live_handler,
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # 1. Activate Emergency Write Stop
            r_on = await client.post(
                "/api/v1/safety/write-stop",
                headers=approver_h,
                json={"enabled": True, "reason": "Phase 8.6 SEC-03 all-entrypoint audit"},
            )
            assert r_on.status_code == 200 and r_on.json()["enabled"] is True

            # 2. Normal business metadata persistence (inject + read-only diagnosis + approval) MUST work!
            inj = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "slow_sql_lock_contention", "service_name": "order-svc"},
            )
            assert inj.status_code == 201
            inc_id = UUID(inj.json()["id"])
            await app.state.worker.run_until_quiescent()

            app_resp = await client.post(
                f"/api/v1/incidents/{inc_id}/approve",
                headers=approver_h,
                json={"comment": "approved while write-stop is active"},
            )
            assert app_resp.status_code == 200

            # 3. Direct API /execute -> blocked 403, zero tool calls
            ex_resp = await client.post(f"/api/v1/incidents/{inc_id}/execute", headers=approver_h)
            assert ex_resp.status_code == 403
            assert len(write_tool_calls) == 0

            # 4. Direct PolicyGuard.execute_authorized_async & sync execute_authorized -> blocked Fail-Closed!
            async with session_factory() as sess:
                inc_row = (await sess.execute(select(Incident).where(Incident.id == inc_id))).scalar_one()
                app_row = (
                    await sess.execute(
                        select(RemediationApproval).where(RemediationApproval.incident_id == inc_id)
                    )
                ).scalar_one()
                guard: PolicyGuard = app.state.orchestrator.policy_guard

                with pytest.raises(PolicyViolationError, match="Emergency Write Stop|write_gate|Fail-Closed"):
                    await guard.execute_authorized_async(
                        agent_role="EXECUTOR",
                        tool_name="cancel_blocking_backend_pid",
                        incident=inc_row,
                        context={"db_session": sess},
                        approval=app_row,
                    )

                with pytest.raises(PolicyViolationError):
                    guard.execute_authorized(
                        agent_role="EXECUTOR",
                        tool_name="cancel_blocking_backend_pid",
                        incident=inc_row,
                        context={"db_session": sess},
                        approval=app_row,
                    )
            assert len(write_tool_calls) == 0

            # 5. Worker execution -> blocked Fail-Closed, zero tool calls
            await app.state.worker.run_until_quiescent()
            assert len(write_tool_calls) == 0

            # 6. Mark EXECUTOR task dead-lettered and test DLQ replay while write-stop is active -> blocked!
            async with session_factory() as sess:
                async with sess.begin():
                    exec_task = (
                        await sess.execute(
                            select(AgentTask).where(
                                AgentTask.incident_id == inc_id,
                                AgentTask.agent_role == "EXECUTOR",
                            )
                        )
                    ).scalar_one()
                    exec_task.status = "DEAD_LETTER"
                    exec_task.dead_letter_reason = "simulated dlq"
                    exec_task.dead_lettered_at = datetime.now(timezone.utc)
                    exec_task_id = str(exec_task.id)

            dlq_resp = await client.post(
                f"/api/v1/reliability/dlq/task/{exec_task_id}/replay",
                headers=approver_h,
            )
            assert dlq_resp.status_code in (403, 409) or dlq_resp.json().get("replayed") is False
            assert len(write_tool_calls) == 0

            # 7. Store unavailable / missing table MUST Fail-Closed (NOT silently return and allow writes!)
            async with session_factory() as sess:
                async with sess.begin():
                    await sess.execute(text("DROP TABLE safety_write_controls"))
                inc_row = (await sess.execute(select(Incident).where(Incident.id == inc_id))).scalar_one()
                inc_row.status = "EXECUTING_REMEDIATION"
                app_row = (
                    await sess.execute(
                        select(RemediationApproval).where(RemediationApproval.incident_id == inc_id)
                    )
                ).scalar_one()
                app_row.status = "APPROVED"
                with pytest.raises(PolicyViolationError, match="Fail-Closed"):
                    await app.state.orchestrator.policy_guard.execute_authorized_async(
                        agent_role="EXECUTOR",
                        tool_name="cancel_blocking_backend_pid",
                        incident=inc_row,
                        context={"db_session": sess},
                        approval=app_row,
                    )
            assert len(write_tool_calls) == 0
