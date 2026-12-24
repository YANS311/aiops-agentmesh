"""Phase 9.0 Stage 1.0.2 Batch 4: P1-1 (conv creation idempotency), P1-2 (server versions), & Special Audit.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path
import subprocess
import sys
from uuid import UUID, uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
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
        auto_init_db=False,
        rbac_viewer_token="viewer-p90s102-b4-token",
        rbac_approver_token="approver-p90s102-b4-token",
    )


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.asyncio
async def test_alembic_0014_conv_idempotency_and_version_upgrade_downgrade() -> None:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s102_b4_{uuid4().hex[:8]}"
    admin_url = parsed.set(database="postgres")
    temp_url = parsed.set(database=temp_db)
    temp_url_str = temp_url.render_as_string(hide_password=False)

    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

        def _run_alembic(*args: str) -> None:
            env = {**__import__("os").environ, "DATABASE_URL": temp_url_str}
            proc = subprocess.run(
                [sys.executable, "-m", "alembic", *args],
                cwd=str(BACKEND_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            assert proc.returncode == 0, f"alembic {args} failed: {proc.stderr}\n{proc.stdout}"

        _run_alembic("upgrade", "0013_copilot_op_lease_fencing")
        _run_alembic("upgrade", "0014_copilot_conv_idem_ver")

        eng = create_async_engine(temp_url)
        try:
            async with eng.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0014_copilot_conv_idem_ver"
                cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT column_name FROM information_schema.columns "
                                "WHERE table_schema='public' AND table_name='copilot_conversations'"
                            )
                        )
                    ).all()
                }
                assert {"creation_idempotency_key", "creation_request_hash", "version"}.issubset(cols)
                idx = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text("SELECT indexname FROM pg_indexes WHERE tablename='copilot_conversations'")
                        )
                    ).all()
                }
                assert "uq_copilot_conversations_owner_team_create_key" in idx
        finally:
            await eng.dispose()

        _run_alembic("downgrade", "0013_copilot_op_lease_fencing")
        eng2 = create_async_engine(temp_url)
        try:
            async with eng2.connect() as conn:
                cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT column_name FROM information_schema.columns "
                                "WHERE table_schema='public' AND table_name='copilot_conversations'"
                            )
                        )
                    ).all()
                }
                assert "creation_idempotency_key" not in cols
                assert "version" not in cols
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
async def test_p1_1_conversation_creation_idempotency_concurrent_and_conflict(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app_w1 = create_app(settings=_make_settings())
    app_w2 = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b4-token")
    op_key = f"op-create-{uuid4().hex}"
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

    async with LifespanManager(app_w1), LifespanManager(app_w2):
        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app_w1), base_url="http://w1") as c1,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app_w2), base_url="http://w2") as c2,
        ):
            # 1. Two concurrent conversation creations with identical Idempotency-Key across 2 app instances
            r1, r2 = await asyncio.gather(
                c1.post(
                    "/api/v1/copilot/conversations",
                    headers={**headers, "Idempotency-Key": op_key},
                    json={"title": "首轮幂等会话"},
                ),
                c2.post(
                    "/api/v1/copilot/conversations",
                    headers={**headers, "Idempotency-Key": op_key},
                    json={"title": "首轮幂等会话"},
                ),
            )
            assert r1.status_code in (200, 201), r1.text
            assert r2.status_code in (200, 201), r2.text
            conv_id = r1.json()["id"]
            assert r2.json()["id"] == conv_id

            # 2. Same Idempotency-Key with different title -> 409 IDEMPOTENCY_KEY_CONFLICT
            r_conf = await c1.post(
                "/api/v1/copilot/conversations",
                headers={**headers, "Idempotency-Key": op_key},
                json={"title": "不同的会话标题"},
            )
            assert r_conf.status_code == 409, r_conf.text
            assert r_conf.json()["detail"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"

            # 3. Body idempotency_key != Header Idempotency-Key -> 400
            r_mm = await c1.post(
                "/api/v1/copilot/conversations",
                headers={**headers, "Idempotency-Key": "op-hdr-11111111"},
                json={"title": "x", "idempotency_key": "op-body-22222222"},
            )
            assert r_mm.status_code == 400, r_mm.text
            assert r_mm.json()["detail"]["code"] == "IDEMPOTENCY_KEY_HEADER_MISMATCH"

            # 4. Simulated lost creation receipt + lost first-message receipt retry with SAME op_key
            r_conv_retry = await c2.post(
                "/api/v1/copilot/conversations",
                headers={**headers, "Idempotency-Key": op_key},
                json={"title": "首轮幂等会话"},
            )
            assert r_conv_retry.status_code in (200, 201)
            assert r_conv_retry.json()["id"] == conv_id

            m1 = await c1.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": op_key},
                json={"content": content, "operation_id": op_key},
            )
            assert m1.status_code == 200
            m2 = await c2.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": op_key},
                json={"content": content, "operation_id": op_key},
            )
            assert m2.status_code == 200
            assert m2.json()["idempotent_replay"] is True
            assert m2.json()["incident"]["id"] == m1.json()["incident"]["id"]

    async with session_factory() as s:
        assert int((await s.execute(select(func.count(CopilotConversation.id)))).scalar_one()) == 1
        assert int((await s.execute(select(func.count(CopilotMessage.id)).where(CopilotMessage.role == "user"))).scalar_one()) == 1
        assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 1
        assert int((await s.execute(select(func.count(AgentTask.id)))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_p1_2_server_authoritative_conversation_version_and_cursors(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b4-token")

    async with LifespanManager(app):
        orch: AIOpsOrchestrator = app.state.orchestrator
        worker = AgentWorker(orch, worker_id="b4-version-worker")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            d0 = (await client.get(f"/api/v1/copilot/conversations/{conv_id}", headers=headers)).json()
            assert d0["conversation_version"] == 1
            assert d0["latest_message_id"] == 0
            assert d0["latest_trace_id"] == 0

            turn = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={
                    "content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                    "operation_id": f"op-ver-{uuid4().hex}",
                },
            )
            assert turn.status_code == 200
            inc_id = UUID(turn.json()["incident"]["id"])

            d1 = (await client.get(f"/api/v1/copilot/conversations/{conv_id}", headers=headers)).json()
            assert d1["conversation_version"] >= 2
            assert d1["latest_message_id"] == max(m["id"] for m in d1["messages"])
            assert d1["latest_trace_id"] > 0

            # Let real Worker drive Incident to terminal/gate state, then sync
            await worker.run_until_quiescent()
            d2 = (await client.post(f"/api/v1/copilot/conversations/{conv_id}/sync", headers=headers)).json()
            assert d2["conversation_version"] > d1["conversation_version"]
            assert d2["latest_message_id"] > d1["latest_message_id"]
            assert d2["latest_trace_id"] > d1["latest_trace_id"]

            async with session_factory() as s:
                max_msg = int((await s.execute(select(func.coalesce(func.max(CopilotMessage.id), 0)).where(CopilotMessage.conversation_id == UUID(conv_id)))).scalar_one())
                max_tr = int((await s.execute(select(func.coalesce(func.max(TraceEvent.id), 0)).where(TraceEvent.incident_id == inc_id))).scalar_one())
                assert d2["latest_message_id"] == max_msg
                assert d2["latest_trace_id"] == max_tr


@pytest.mark.asyncio
async def test_audit_concurrent_reconcile_operation_safe_and_idempotent(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b4-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    req_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()

    async with LifespanManager(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op_id = f"op-concrec-{uuid4().hex}"
            key = copilot_service.derive_copilot_incident_idempotency_key(
                team_id="default-sre-team",
                owner_actor_id="sre-lead-01",
                conversation_id=UUID(conv_id),
                operation_id=op_id,
            )
            async with session_factory() as s:
                async with s.begin():
                    inc = Incident(
                        idempotency_key=key,
                        title="[P1] Concurrent Reconcile Test",
                        severity="P1",
                        service_name="order-ledger",
                        team_id="default-sre-team",
                        fault_type="slow_sql_lock_contention",
                        status="OPEN",
                        alert_payload={"source": "copilot_readonly"},
                        blackboard={"stage": "OPEN"},
                    )
                    s.add(inc)
                    await s.flush()
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=UUID(conv_id),
                            owner_actor_id="sre-lead-01",
                            operation_id=op_id,
                            request_hash=req_hash,
                            status="UNCERTAIN",
                            fencing_token=1,
                            incident_id=inc.id,
                            error_code="POST_LAUNCH_FINALIZATION_ERROR",
                        )
                    )

            r1, r2 = await asyncio.gather(
                client.post(f"/api/v1/copilot/conversations/{conv_id}/operations/{op_id}/reconcile", headers=headers),
                client.post(f"/api/v1/copilot/conversations/{conv_id}/operations/{op_id}/reconcile", headers=headers),
            )
            assert r1.status_code == 200 and r2.status_code == 200
            assert r1.json()["operation_status"] == "COMPLETED"
            assert r2.json()["operation_status"] == "COMPLETED"
            actions = {r1.json()["reconciled_action"], r2.json()["reconciled_action"]}
            assert actions == {"linked_existing_incident", "already_completed"}

    async with session_factory() as s:
        assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 1
        assert int((await s.execute(select(func.count(CopilotMessage.id)).where(CopilotMessage.role == "user"))).scalar_one()) == 1
        assert int((await s.execute(select(func.count(CopilotMessage.id)).where(CopilotMessage.role == "assistant"))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_audit_end_to_end_copilot_pg16_redis7_worker_trajectory_and_outbox(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b4-token")

    async with LifespanManager(app):
        orch: AIOpsOrchestrator = app.state.orchestrator
        worker = AgentWorker(orch, worker_id="b4-e2e-worker")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            turn = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={
                    "content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                    "operation_id": f"op-e2e-{uuid4().hex}",
                },
            )
            assert turn.status_code == 200
            inc_id = UUID(turn.json()["incident"]["id"])

        await worker.run_until_quiescent()
        await orch.outbox_relay.drain()

        async with session_factory() as s:
            pending = int((await s.execute(select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PENDING"))).scalar_one())
            published = int((await s.execute(select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PUBLISHED"))).scalar_one())
            traces = list((await s.execute(select(TraceEvent).where(TraceEvent.incident_id == inc_id).order_by(TraceEvent.id.asc()))).scalars().all())
            exec_tasks = list((await s.execute(select(AgentTask).where(AgentTask.incident_id == inc_id, AgentTask.agent_role == "EXECUTOR"))).scalars().all())
            assert pending == 0
            assert published == len(traces)
            assert len(traces) >= 3
            assert all(t.attempt_count == 0 for t in exec_tasks), "Read-only Copilot must NEVER execute HIGH_RISK_WRITE"
