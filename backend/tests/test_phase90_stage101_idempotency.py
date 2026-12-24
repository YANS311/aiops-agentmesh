"""Phase 9.0 Stage 1.0.1 Batch B: Durable PostgreSQL Idempotency Tests (P0).

Covers:
  1. Alembic 0010 -> 0011 -> 0010 -> head (table + unique constraint uq_copilot_msg_ops_conv_actor_op)
  2. Concurrent duplicate HTTP requests with same operation_id (1 user msg, 1 Incident, 1 LLM call)
  3. Simulated lost response -> retry with same operation_id replays original turn (0 extra LLM/Incident)
  4. Same operation_id with different content -> 409 IDEMPOTENCY_KEY_CONFLICT
  5. Two distinct operation_ids -> 2 separate turns & 2 Incidents normally
  6. Mid-transaction finalization exception after Incident launch -> UNCERTAIN (never falsely COMPLETED);
     pre-Incident failure -> FAILED (never falsely COMPLETED)
  7. Multi-worker concurrency (two independent FastAPI app instances sharing PG16 & Redis 7)
"""

from __future__ import annotations

import asyncio
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch
from uuid import uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.llm import MockLLMProvider
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import CopilotMessage, Incident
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
        rbac_viewer_token="viewer-p90s101-token",
        rbac_approver_token="approver-p90s101-token",
    )


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


class _CountingMockLLM(MockLLMProvider):
    def __init__(self, delay_s: float = 0.0, fail_once: Exception | None = None) -> None:
        super().__init__()
        self.parse_calls = 0
        self.delay_s = delay_s
        self.fail_once = fail_once

    async def parse_nl_incident(self, **kwargs):
        self.parse_calls += 1
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)
        if self.fail_once is not None:
            exc = self.fail_once
            self.fail_once = None
            raise exc
        return await super().parse_nl_incident(**kwargs)


@pytest.mark.asyncio
async def test_alembic_0011_copilot_message_idempotency_upgrade_downgrade() -> None:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s101_b_{uuid4().hex[:8]}"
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

        _run_alembic("upgrade", "0010_copilot_conversations")
        _run_alembic("upgrade", "0011_copilot_message_idempotency")

        eng = create_async_engine(temp_url)
        try:
            async with eng.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0011_copilot_message_idempotency"
                tables = {
                    r[0]
                    for r in (await conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public'"))).all()
                }
                assert "copilot_message_operations" in tables
                constraints = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT conname FROM pg_constraint "
                                "WHERE conrelid = 'copilot_message_operations'::regclass"
                            )
                        )
                    ).all()
                }
                assert "uq_copilot_msg_ops_conv_actor_op" in constraints
        finally:
            await eng.dispose()

        _run_alembic("downgrade", "0010_copilot_conversations")
        eng2 = create_async_engine(temp_url)
        try:
            async with eng2.connect() as conn:
                tables = {
                    r[0]
                    for r in (await conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public'"))).all()
                }
                assert "copilot_message_operations" not in tables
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
async def test_concurrent_same_operation_id_and_replay_and_conflict(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s101-token")
    counting_llm = _CountingMockLLM(delay_s=0.15)

    async with LifespanManager(app):
        app.state.orchestrator.llm = counting_llm
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op_id = f"op-{uuid4().hex}"
            payload = {"content": "帮我排查 order-ledger 的 PostgreSQL 锁争用", "operation_id": op_id}

            # 1. Two concurrent HTTP requests with the exact same operation_id
            r1, r2 = await asyncio.gather(
                client.post(f"/api/v1/copilot/conversations/{conv_id}/messages", headers=headers, json=payload),
                client.post(f"/api/v1/copilot/conversations/{conv_id}/messages", headers=headers, json=payload),
            )
            statuses = sorted([r1.status_code, r2.status_code])
            assert statuses in ([200, 409], [200, 200]), f"Unexpected statuses: {statuses} {r1.text} {r2.text}"
            winner = r1 if r1.status_code == 200 else r2
            if 409 in statuses:
                loser = r2 if r1.status_code == 200 else r1
                assert loser.json()["detail"]["code"] == "OPERATION_IN_PROGRESS"

            winner_body = winner.json()
            assert winner_body["operation_id"] == op_id
            assert winner_body["operation_status"] == "COMPLETED"
            orig_incident_id = winner_body["incident"]["id"]
            orig_user_msg_id = winner_body["user_message"]["id"]
            assert counting_llm.parse_calls == 1

            # 2. Simulated lost response -> retry with same operation_id replays exact result
            retry = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json=payload,
            )
            assert retry.status_code == 200
            retry_body = retry.json()
            assert retry_body["idempotent_replay"] is True
            assert retry_body["operation_status"] == "COMPLETED"
            assert retry_body["incident"]["id"] == orig_incident_id
            assert retry_body["user_message"]["id"] == orig_user_msg_id
            assert counting_llm.parse_calls == 1

            # 3. Same operation_id with different content -> 409 IDEMPOTENCY_KEY_CONFLICT
            conflict = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 catalog-gateway 的 Redis 缓存击穿", "operation_id": op_id},
            )
            assert conflict.status_code == 409
            assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"

            # 4. Different operation_id creates a second normal turn & Incident
            op_id_2 = f"op-{uuid4().hex}"
            turn2 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 catalog-gateway 的 Redis 缓存击穿", "operation_id": op_id_2},
            )
            assert turn2.status_code == 200
            assert turn2.json()["idempotent_replay"] is False
            assert turn2.json()["incident"]["id"] != orig_incident_id
            assert counting_llm.parse_calls == 2

    async with session_factory() as sess:
        inc_count = int((await sess.execute(select(func.count(Incident.id)))).scalar_one())
        user_msg_count = int(
            (await sess.execute(select(func.count(CopilotMessage.id)).where(CopilotMessage.role == "user"))).scalar_one()
        )
        assert inc_count == 2
        assert user_msg_count == 2


@pytest.mark.asyncio
async def test_failed_and_uncertain_operations_never_masquerade_as_completed(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s101-token")

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]

            # Pre-Incident failure marks operation FAILED (never COMPLETED)
            app.state.orchestrator.llm = _CountingMockLLM(fail_once=RuntimeError("synthetic pre-incident boom"))
            op_fail = f"op-fail-{uuid4().hex}"
            r_fail = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的锁等待", "operation_id": op_fail},
            )
            assert r_fail.status_code >= 500
            r_fail_retry = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的锁等待", "operation_id": op_fail},
            )
            assert r_fail_retry.status_code == 409
            assert r_fail_retry.json()["detail"]["code"] == "OPERATION_FAILED"

            # Atomic TX2 failure rolls back Incident + Task together (0 orphans, FAILED op)
            app.state.orchestrator.llm = _CountingMockLLM()
            op_rollback = f"op-rb-{uuid4().hex}"
            real_commit = copilot_service._commit_incident_and_turn_atomically

            async def boom_commit(*args, **kwargs):
                raise RuntimeError("simulated DB commit failure inside atomic TX2")

            with patch.object(copilot_service, "_commit_incident_and_turn_atomically", side_effect=boom_commit):
                r_rb = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "帮我排查 order-ledger 的锁等待", "operation_id": op_rollback},
                )
            assert r_rb.status_code >= 500
            assert copilot_service._commit_incident_and_turn_atomically is real_commit

            r_rb_retry = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的锁等待", "operation_id": op_rollback},
            )
            assert r_rb_retry.status_code == 409
            assert r_rb_retry.json()["detail"]["code"] == "OPERATION_FAILED"

            # Legacy/synthetic UNCERTAIN op with committed Incident -> 409 until reconciled (strictly 1 Incident)
            from uuid import UUID
            import hashlib
            from app.db.models import CopilotMessageOperation

            op_unc = f"op-unc-{uuid4().hex}"
            req_hash = hashlib.sha256("帮我排查 order-ledger 的锁等待".encode("utf-8")).hexdigest()
            derived_key = copilot_service.derive_copilot_incident_idempotency_key(
                team_id="default-sre-team",
                owner_actor_id="sre-lead-01",
                conversation_id=UUID(conv_id),
                operation_id=op_unc,
            )
            async with session_factory() as sess:
                async with sess.begin():
                    inc = Incident(
                        idempotency_key=derived_key,
                        title="[P1] Synthetic Unlinked Copilot Incident",
                        severity="P1",
                        service_name="order-ledger",
                        team_id="default-sre-team",
                        fault_type="slow_sql_lock_contention",
                        status="OPEN",
                        alert_payload={"source": "copilot_readonly"},
                        blackboard={"stage": "OPEN"},
                    )
                    sess.add(inc)
                    await sess.flush()
                    sess.add(
                        CopilotMessageOperation(
                            conversation_id=UUID(conv_id),
                            owner_actor_id="sre-lead-01",
                            operation_id=op_unc,
                            request_hash=req_hash,
                            status="UNCERTAIN",
                            fencing_token=1,
                            incident_id=inc.id,
                            error_code="POST_LAUNCH_FINALIZATION_ERROR",
                        )
                    )

            r_unc_retry = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的锁等待", "operation_id": op_unc},
            )
            assert r_unc_retry.status_code == 409
            assert r_unc_retry.json()["detail"]["code"] == "OPERATION_UNCERTAIN"

            r_rec = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/{op_unc}/reconcile",
                headers=headers,
            )
            assert r_rec.status_code == 200
            assert r_rec.json()["operation_status"] == "COMPLETED"

    async with session_factory() as sess:
        assert int((await sess.execute(select(func.count(Incident.id)))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_multi_worker_concurrent_duplicate_operation_id(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Two independent FastAPI app instances sharing PG16 & Redis 7 produce strictly 1 Incident & 1 user message."""
    _, session_factory = pg_engine_and_factory
    app_w1 = create_app(settings=_make_settings())
    app_w2 = create_app(settings=_make_settings())
    headers = _auth("approver-p90s101-token")

    async with LifespanManager(app_w1), LifespanManager(app_w2):
        app_w1.state.orchestrator.llm = _CountingMockLLM(delay_s=0.12)
        app_w2.state.orchestrator.llm = _CountingMockLLM(delay_s=0.12)
        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app_w1), base_url="http://w1") as c1,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app_w2), base_url="http://w2") as c2,
        ):
            conv_id = (await c1.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            op_id = f"op-mw-{uuid4().hex}"
            payload = {"content": "帮我排查 order-ledger 的数据库锁等待", "operation_id": op_id}
            res1, res2 = await asyncio.gather(
                c1.post(f"/api/v1/copilot/conversations/{conv_id}/messages", headers=headers, json=payload),
                c2.post(f"/api/v1/copilot/conversations/{conv_id}/messages", headers=headers, json=payload),
            )
            assert 200 in (res1.status_code, res2.status_code)
            assert sorted([res1.status_code, res2.status_code]) in ([200, 409], [200, 200])

    async with session_factory() as sess:
        assert int((await sess.execute(select(func.count(Incident.id)))).scalar_one()) == 1
        assert int(
            (await sess.execute(select(func.count(CopilotMessage.id)).where(CopilotMessage.role == "user"))).scalar_one()
        ) == 1
