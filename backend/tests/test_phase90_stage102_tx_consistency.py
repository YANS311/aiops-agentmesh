"""Phase 9.0 Stage 1.0.2 Batch 2: P1-4 Atomic TX, Lease Renewal, Fencing Token & Reconcile.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch
from uuid import UUID, uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from redis.exceptions import RedisError
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.llm import MockLLMProvider
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import (
    AgentTask,
    CopilotConversation,
    CopilotMessage,
    CopilotMessageOperation,
    Incident,
    OutboxEvent,
    TraceEvent,
)
from app.main import create_app

BACKEND_ROOT = Path(__file__).resolve().parents[1]


def _make_settings() -> Settings:
    base = get_settings()
    return Settings(
        database_url=base.test_database_url,
        redis_url=base.test_redis_url,
        llm_provider="mock",
        tool_execution_mode="mock",
        enable_live_remediation=False,
        enable_fault_injection=False,
        embedded_workers=False,
        rbac_viewer_token="viewer-p90s102-b2-token",
        rbac_approver_token="approver-p90s102-b2-token",
    )


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


class _SlowMockLLM(MockLLMProvider):
    def __init__(self, delay_s: float = 0.0, started_evt: asyncio.Event | None = None, release_evt: asyncio.Event | None = None) -> None:
        super().__init__()
        self.delay_s = delay_s
        self.started_evt = started_evt
        self.release_evt = release_evt
        self.parse_calls = 0

    async def parse_nl_incident(self, **kwargs):
        self.parse_calls += 1
        if self.started_evt is not None:
            self.started_evt.set()
        if self.release_evt is not None:
            await self.release_evt.wait()
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)
        return await super().parse_nl_incident(**kwargs)


@pytest.mark.asyncio
async def test_alembic_0013_copilot_op_lease_fencing_upgrade_downgrade() -> None:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s102_b2_{uuid4().hex[:8]}"
    admin_url = parsed.set(database="postgres")
    temp_url = parsed.set(database=temp_db)

    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

        def _run_alembic(*args: str) -> None:
            env = {
                **__import__("os").environ,
                "DATABASE_URL": temp_url.render_as_string(hide_password=False),
            }
            proc = subprocess.run(
                [sys.executable, "-m", "alembic", *args],
                cwd=str(BACKEND_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            assert proc.returncode == 0, f"alembic {args} failed: {proc.stderr}\n{proc.stdout}"

        _run_alembic("upgrade", "0012_incident_team_scope")
        _run_alembic("upgrade", "0013_copilot_op_lease_fencing")

        eng = create_async_engine(temp_url)
        try:
            async with eng.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0013_copilot_op_lease_fencing"
                cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT column_name FROM information_schema.columns "
                                "WHERE table_schema='public' AND table_name='copilot_message_operations'"
                            )
                        )
                    ).all()
                }
                assert {"fencing_token", "lease_owner", "lease_expires_at"}.issubset(cols)
                idx = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT indexname FROM pg_indexes "
                                "WHERE tablename='copilot_message_operations'"
                            )
                        )
                    ).all()
                }
                assert "ix_copilot_msg_ops_in_progress_lease" in idx
        finally:
            await eng.dispose()

        _run_alembic("downgrade", "0012_incident_team_scope")
        eng2 = create_async_engine(temp_url)
        try:
            async with eng2.connect() as conn:
                cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT column_name FROM information_schema.columns "
                                "WHERE table_schema='public' AND table_name='copilot_message_operations'"
                            )
                        )
                    ).all()
                }
                assert "fencing_token" not in cols
                assert "lease_owner" not in cols
                assert "lease_expires_at" not in cols
        finally:
            await eng2.dispose()

        _run_alembic("upgrade", "head")
    finally:
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    f"WHERE datname = '{temp_db}' AND pid <> pg_backend_pid()"
                )
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_p1_4_six_fault_injection_points_real_pg16(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b2-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

    async with LifespanManager(app):
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # --- Fault 1: Crash after TX1 claim (expired IN_PROGRESS) -> takeover succeeds ---
            c1 = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op1 = f"op-f1-{uuid4().hex}"
            async with session_factory() as s:
                async with s.begin():
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=UUID(c1),
                            owner_actor_id="sre-lead-01",
                            operation_id=op1,
                            request_hash=__import__("hashlib").sha256(content.encode("utf-8")).hexdigest(),
                            status="IN_PROGRESS",
                            fencing_token=1,
                            lease_owner="crashed-worker-0",
                            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
                        )
                    )
            r1 = await client.post(
                f"/api/v1/copilot/conversations/{c1}/messages",
                headers=headers,
                json={"content": content, "operation_id": op1},
            )
            assert r1.status_code == 200, r1.text
            async with session_factory() as s:
                op_row = (
                    await s.execute(select(CopilotMessageOperation).where(CopilotMessageOperation.operation_id == op1))
                ).scalar_one()
                assert op_row.status == "COMPLETED"
                assert op_row.fencing_token == 2

            # --- Fault 2: Crash after Incident flush inside TX2 before COMMIT -> full rollback ---
            c2 = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op2 = f"op-f2-{uuid4().hex}"
            with pytest.raises(RuntimeError, match="fault_after_incident"):
                await copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=UUID(c2),
                    actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
                    content=content,
                    available_peers=[],
                    operation_id=op2,
                    tx_fault_point="after_incident_flush",
                )
            async with session_factory() as s:
                assert int((await s.execute(select(func.count(Incident.id)).where(Incident.idempotency_key == copilot_service.derive_copilot_incident_idempotency_key(team_id="default-sre-team", owner_actor_id="sre-lead-01", conversation_id=UUID(c2), operation_id=op2)))).scalar_one()) == 0
                assert int((await s.execute(select(func.count(AgentTask.id)).where(AgentTask.status == "QUEUED"))).scalar_one()) == 1  # only c1's task
            r2 = await client.post(
                f"/api/v1/copilot/conversations/{c2}/messages",
                headers=headers,
                json={"content": content, "operation_id": f"op-f2-retry-{uuid4().hex}"},
            )
            assert r2.status_code == 200, r2.text

            # --- Fault 3: Crash after AgentTask(QUEUED) flush inside TX2 before COMMIT -> zero orphan task ---
            c3 = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op3 = f"op-f3-{uuid4().hex}"
            with pytest.raises(RuntimeError, match="fault_after_task"):
                await copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=UUID(c3),
                    actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
                    content=content,
                    available_peers=[],
                    operation_id=op3,
                    tx_fault_point="after_task_flush",
                )
            async with session_factory() as s:
                c3_conv = (await s.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(c3)))).scalar_one()
                assert c3_conv.active_incident_id is None
                # Exactly 2 QUEUED tasks exist (c1 & c2), zero orphan from c3
                assert int((await s.execute(select(func.count(AgentTask.id)).where(AgentTask.status == "QUEUED"))).scalar_one()) == 2

            # --- Fault 4: Exception during notify_worker() after TX2 COMMIT -> PG consistent & polling works ---
            c4 = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op4 = f"op-f4-{uuid4().hex}"
            with patch.object(orch, "notify_worker", side_effect=RuntimeError("wakeup dropped")):
                r4 = await client.post(
                    f"/api/v1/copilot/conversations/{c4}/messages",
                    headers=headers,
                    json={"content": content, "operation_id": op4},
                )
            assert r4.status_code == 200, r4.text
            inc4_id = r4.json()["incident"]["id"]
            r4_retry = await client.post(
                f"/api/v1/copilot/conversations/{c4}/messages",
                headers=headers,
                json={"content": content, "operation_id": op4},
            )
            assert r4_retry.status_code == 200
            assert r4_retry.json()["idempotent_replay"] is True
            assert r4_retry.json()["incident"]["id"] == inc4_id
            # Worker polling PG directly executes the committed task
            worked = await orch.process_one_task(worker_id="poll-recovery-w1")
            assert worked is True

            # --- Fault 5: Before private conversation link inside TX2 -> rollback (0 orphan) ---
            c5 = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op5 = f"op-f5-{uuid4().hex}"
            with pytest.raises(RuntimeError, match="fault_before_conv_link"):
                await copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=UUID(c5),
                    actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
                    content=content,
                    available_peers=[],
                    operation_id=op5,
                    tx_fault_point="before_conv_link",
                )
            async with session_factory() as s:
                key5 = copilot_service.derive_copilot_incident_idempotency_key(
                    team_id="default-sre-team",
                    owner_actor_id="sre-lead-01",
                    conversation_id=UUID(c5),
                    operation_id=op5,
                )
                assert (await s.execute(select(Incident).where(Incident.idempotency_key == key5))).scalar_one_or_none() is None

            # --- Fault 6: Commit succeeded in PG, but caller lost receipt -> retry replays original Incident ---
            c6 = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op6 = f"op-f6-{uuid4().hex}"
            with pytest.raises(RuntimeError, match="lost_commit_receipt"):
                await copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=UUID(c6),
                    actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
                    content=content,
                    available_peers=[],
                    operation_id=op6,
                    tx_fault_point="after_tx2_commit_lost_receipt",
                )
            r6_retry = await client.post(
                f"/api/v1/copilot/conversations/{c6}/messages",
                headers=headers,
                json={"content": content, "operation_id": op6},
            )
            assert r6_retry.status_code == 200, r6_retry.text
            assert r6_retry.json()["idempotent_replay"] is True
            key6 = copilot_service.derive_copilot_incident_idempotency_key(
                team_id="default-sre-team",
                owner_actor_id="sre-lead-01",
                conversation_id=UUID(c6),
                operation_id=op6,
            )
            async with session_factory() as s:
                assert int((await s.execute(select(func.count(Incident.id)).where(Incident.idempotency_key == key6))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_p1_4_two_concurrent_workers_lease_race_and_fencing_blocks_stale_holder(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Two concurrent workers race to take over expired lease; stale fencing token is rejected on ALL writes."""
    _, session_factory = pg_engine_and_factory
    app_w1 = create_app(settings=_make_settings())
    app_w2 = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b2-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    actor = Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team")

    async with LifespanManager(app_w1), LifespanManager(app_w2):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_w1), base_url="http://w1") as c1:
            conv_id = UUID((await c1.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"])

        op_id = f"op-fence-{uuid4().hex}"
        w1_started = asyncio.Event()
        w1_release = asyncio.Event()
        app_w1.state.orchestrator.llm = _SlowMockLLM(started_evt=w1_started, release_evt=w1_release)
        app_w2.state.orchestrator.llm = _SlowMockLLM(delay_s=0.12)

        # Start Worker 1 with short lease and heartbeat disabled (simulating stalled process/GC pause)
        w1_task = asyncio.create_task(
            copilot_service.handle_user_message(
                orch=app_w1.state.orchestrator,
                skill_registry=app_w1.state.skill_registry,
                settings=app_w1.state.settings,
                conversation_id=conv_id,
                actor=actor,
                content=content,
                available_peers=[],
                operation_id=op_id,
                lease_seconds=0.25,
                renew_interval_seconds=0.0,  # simulate hung heartbeat
            )
        )
        await w1_started.wait()
        await asyncio.sleep(0.35)  # wait past Worker 1's lease expiry

        # Two contenders race to take over Worker 1's expired lease -> strictly ONE wins (fencing_token=2)
        async def _contender(worker_app):
            try:
                return (
                    "ok",
                    await copilot_service.handle_user_message(
                        orch=worker_app.state.orchestrator,
                        skill_registry=worker_app.state.skill_registry,
                        settings=worker_app.state.settings,
                        conversation_id=conv_id,
                        actor=actor,
                        content=content,
                        available_peers=[],
                        operation_id=op_id,
                        lease_seconds=5.0,
                        renew_interval_seconds=1.0,
                    ),
                )
            except copilot_service.CopilotOperationConflictError as exc:
                return (exc.code, None)

        res_a, res_b = await asyncio.gather(_contender(app_w2), _contender(app_w2))
        outcomes = sorted([res_a[0], res_b[0]])
        assert outcomes == ["OPERATION_IN_PROGRESS", "ok"], f"Expected 1 winner + 1 409, got {outcomes}"
        winner_res = res_a[1] if res_a[0] == "ok" else res_b[1]
        winner_inc_id = winner_res[3].id

        # Now stale Worker 1 wakes up and tries to commit -> MUST be fenced (rejected on ALL DB writes)
        w1_release.set()
        with pytest.raises(copilot_service.CopilotFencingError):
            await w1_task

        async with session_factory() as s:
            op_row = (
                await s.execute(select(CopilotMessageOperation).where(CopilotMessageOperation.operation_id == op_id))
            ).scalar_one()
            assert op_row.status == "COMPLETED"
            assert op_row.fencing_token == 2
            assert op_row.incident_id == winner_inc_id
            assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 1
            assert int((await s.execute(select(func.count(CopilotMessage.id)).where(CopilotMessage.role == "user"))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_p1_4_long_llm_call_renews_lease_and_prevents_false_takeover(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Active lease heartbeat keeps ownership during long LLM call (>2x lease TTL)."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b2-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    actor = Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team")

    async with LifespanManager(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            conv_id = UUID((await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"])

        op_id = f"op-hb-{uuid4().hex}"
        app.state.orchestrator.llm = _SlowMockLLM(delay_s=0.85)
        w1_task = asyncio.create_task(
            copilot_service.handle_user_message(
                orch=app.state.orchestrator,
                skill_registry=app.state.skill_registry,
                settings=app.state.settings,
                conversation_id=conv_id,
                actor=actor,
                content=content,
                available_peers=[],
                operation_id=op_id,
                lease_seconds=0.35,
                renew_interval_seconds=0.10,
            )
        )
        await asyncio.sleep(0.50)  # strictly past initial 0.35s lease TTL

        with pytest.raises(copilot_service.CopilotOperationConflictError) as exc_info:
            await copilot_service.handle_user_message(
                orch=app.state.orchestrator,
                skill_registry=app.state.skill_registry,
                settings=app.state.settings,
                conversation_id=conv_id,
                actor=actor,
                content=content,
                available_peers=[],
                operation_id=op_id,
                lease_seconds=0.35,
                renew_interval_seconds=0.10,
            )
        assert exc_info.value.code == "OPERATION_IN_PROGRESS"

        res = await w1_task
        assert res[5] == "COMPLETED"
        async with session_factory() as s:
            op_row = (
                await s.execute(select(CopilotMessageOperation).where(CopilotMessageOperation.operation_id == op_id))
            ).scalar_one()
            assert op_row.fencing_token == 1
            assert op_row.status == "COMPLETED"
            assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_p1_4_uncertain_reconcile_paths_and_rbac(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """UNCERTAIN with existing Incident links atomically; without Incident marks FAILED safe_to_retry."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    approver_h = _auth("approver-p90s102-b2-token")
    viewer_h = _auth("viewer-p90s102-b2-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    req_hash = __import__("hashlib").sha256(content.encode("utf-8")).hexdigest()

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # Case A: UNCERTAIN with existing unlinked Incident -> reconcile links & completes (0 duplicate)
            c_a = (await client.post("/api/v1/copilot/conversations", headers=approver_h, json={})).json()["id"]
            op_a = f"op-rec-a-{uuid4().hex}"
            key_a = copilot_service.derive_copilot_incident_idempotency_key(
                team_id="default-sre-team",
                owner_actor_id="sre-lead-01",
                conversation_id=UUID(c_a),
                operation_id=op_a,
            )
            async with session_factory() as s:
                async with s.begin():
                    inc_a = Incident(
                        idempotency_key=key_a,
                        title="[P1] Existing Unlinked Incident",
                        severity="P1",
                        service_name="order-ledger",
                        team_id="default-sre-team",
                        fault_type="slow_sql_lock_contention",
                        status="OPEN",
                        alert_payload={"source": "copilot_readonly"},
                        blackboard={"stage": "OPEN"},
                    )
                    s.add(inc_a)
                    await s.flush()
                    inc_a_id = str(inc_a.id)
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=UUID(c_a),
                            owner_actor_id="sre-lead-01",
                            operation_id=op_a,
                            request_hash=req_hash,
                            status="UNCERTAIN",
                            fencing_token=1,
                            incident_id=inc_a.id,
                            error_code="POST_LAUNCH_FINALIZATION_ERROR",
                        )
                    )

            # Direct message retry stays 409 OPERATION_UNCERTAIN
            r_blk = await client.post(
                f"/api/v1/copilot/conversations/{c_a}/messages",
                headers=approver_h,
                json={"content": content, "operation_id": op_a},
            )
            assert r_blk.status_code == 409
            assert r_blk.json()["detail"]["code"] == "OPERATION_UNCERTAIN"

            # Cross-user VIEWER denied
            r_403 = await client.post(
                f"/api/v1/copilot/conversations/{c_a}/operations/{op_a}/reconcile",
                headers=viewer_h,
            )
            assert r_403.status_code == 403

            # Owner reconciles cleanly -> COMPLETED, linked_existing_incident, 1 Incident
            r_rec_a = await client.post(
                f"/api/v1/copilot/conversations/{c_a}/operations/{op_a}/reconcile",
                headers=approver_h,
            )
            assert r_rec_a.status_code == 200, r_rec_a.text
            body_a = r_rec_a.json()
            assert body_a["operation_status"] == "COMPLETED"
            assert body_a["reconciled_action"] == "linked_existing_incident"
            assert body_a["safe_to_retry"] is False
            assert body_a["incident"]["id"] == inc_a_id

            # Case B: UNCERTAIN without Incident -> reconcile marks FAILED (safe_to_retry=True)
            c_b = (await client.post("/api/v1/copilot/conversations", headers=approver_h, json={})).json()["id"]
            op_b = f"op-rec-b-{uuid4().hex}"
            async with session_factory() as s:
                async with s.begin():
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=UUID(c_b),
                            owner_actor_id="sre-lead-01",
                            operation_id=op_b,
                            request_hash=req_hash,
                            status="UNCERTAIN",
                            fencing_token=1,
                            error_code="UNKNOWN_COMMIT",
                        )
                    )
            r_rec_b = await client.post(
                f"/api/v1/copilot/conversations/{c_b}/operations/{op_b}/reconcile",
                headers=approver_h,
            )
            assert r_rec_b.status_code == 200, r_rec_b.text
            body_b = r_rec_b.json()
            assert body_b["operation_status"] == "FAILED"
            assert body_b["reconciled_action"] == "marked_failed_no_incident"
            assert body_b["safe_to_retry"] is True


@pytest.mark.asyncio
async def test_p1_4_redis_unavailable_preserves_pg16_consistency_and_recovery(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """When Redis fails during Copilot submit, PG16 stays fully consistent and recovers once Redis returns."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b2-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

    async with LifespanManager(app):
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op_id = f"op-redis-down-{uuid4().hex}"

            with (
                patch.object(orch.redis_bus, "set_blackboard_cache", side_effect=RedisError("redis down")),
                patch.object(orch.redis_bus, "publish_trace_event", side_effect=RedisError("redis down")),
            ):
                r = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": content, "operation_id": op_id},
                )
            assert r.status_code == 200, r.text
            assert r.json()["operation_status"] == "COMPLETED"

            async with session_factory() as s:
                assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 1
                assert int((await s.execute(select(func.count(AgentTask.id)).where(AgentTask.status == "QUEUED"))).scalar_one()) == 1
                pending_outbox = int((await s.execute(select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PENDING"))).scalar_one())
                assert pending_outbox >= 1

            # Redis recovers -> OutboxRelay publishes PENDING outbox & Worker runs QUEUED task
            published = await orch.outbox_relay.relay_once()
            assert published >= 1
            worked = await orch.process_one_task(worker_id="post-redis-recovery-w1")
            assert worked is True
            # Drain newly emitted events from process_one_task as well
            await orch.outbox_relay.drain()

        async with session_factory() as s:
            assert int((await s.execute(select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PENDING"))).scalar_one()) == 0
            assert int((await s.execute(select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PUBLISHED"))).scalar_one()) >= 1
