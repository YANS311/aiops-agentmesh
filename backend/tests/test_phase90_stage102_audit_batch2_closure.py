"""Phase 9.0 Stage 1.0.2 Batch 2 Closure Regression Suite (M1).

Covers:
- F-21A-02 (Path 1): 0014 -> 0015 normal upgrade forbids rebinding expired legacy
  `base_turn_epoch IS NULL` operations on already-advanced conversations (both
  incident-advanced and clarification/pending_context-advanced cases).
- F-21A-02 (Path 2): 0015 -> 0014 -> 0015 downgrade-then-re-upgrade forbids rebinding
  expired dwell-created `base_turn_epoch IS NULL` operations once `turn_epoch` is restored.
- F-21A-02 (Heartbeat SQL parity): `_OpLeaseHeartbeat` SQL matches `_is_stale_turn_epoch()`
  across all 4 NULL-epoch staleness predicates plus clean initial-state renewal.
- F-21A-02 (Positive compatibility): unadvanced initial conversation recovery and
  legitimate new operations on advanced conversations remain unaffected.
- F-21B-01: All 4 cancellation phases on `_append_turn` paths (before commit, uncertain
  in-TX2 on clarification & refusal, after DB commit before `tx2_committed=True`, and
  post-TX2 cleanup on both `_append_turn` and `_commit_incident_and_turn_atomically`).
- F-21B-03: `OutboxRelay` default constructor (`skill_registry=None`) resolves local
  Runbook skills via `_resolve_skill_registry()`.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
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

from app.agents.llm import MockLLMProvider
from app.agents.reliability import OutboxRelay
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import (
    CopilotConversation,
    CopilotMessage,
    CopilotMessageOperation,
    Incident,
    OutboxEvent,
    TraceEvent,
)
from app.main import create_app
from app.redis_bus.events import incident_events_stream

BACKEND_ROOT = Path(__file__).resolve().parents[1]


def _make_settings(db_url: str | None = None) -> Settings:
    base = get_settings()
    return Settings(
        database_url=db_url or base.test_database_url,
        redis_url=base.test_redis_url,
        llm_provider="mock",
        tool_execution_mode="mock",
        enable_live_remediation=False,
        enable_fault_injection=False,
        embedded_workers=False,
        auto_init_db=False,
        rbac_viewer_token="viewer-p90s102-closure-marker",
        rbac_approver_token="approver-p90s102-closure-marker",
    )


def _auth(marker: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {marker}"}


def _msg_hash(content: str) -> str:
    return hashlib.sha256(content.strip().encode("utf-8")).hexdigest()


def _run_alembic(db_url: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "DATABASE_URL": db_url}
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=str(BACKEND_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )


def _assert_alembic(db_url: str, *args: str) -> None:
    proc = _run_alembic(db_url, *args)
    assert proc.returncode == 0, (
        f"alembic {args} failed:\nSTDERR: {proc.stderr}\nSTDOUT: {proc.stdout}"
    )


async def _create_temp_pg_db() -> tuple[str, str, object]:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s102_cl_{uuid4().hex[:8]}"
    admin_url = parsed.set(database="postgres")
    temp_url = parsed.set(database=temp_db)
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    async with admin_engine.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{temp_db}"'))
    return temp_db, temp_url.render_as_string(hide_password=False), admin_engine


async def _drop_temp_pg_db(temp_db: str, admin_engine) -> None:
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    f"WHERE datname = '{temp_db}' AND pid <> pg_backend_pid()"
                )
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))
    finally:
        await admin_engine.dispose()


class _BlockingMockLLM(MockLLMProvider):
    def __init__(self, started: asyncio.Event, release: asyncio.Event) -> None:
        super().__init__()
        self.started = started
        self.release = release

    async def parse_nl_incident(self, **kwargs):
        self.started.set()
        await self.release.wait()
        return await super().parse_nl_incident(**kwargs)


@pytest.mark.asyncio
async def test_f21a02_path1_0014_to_0015_upgrade_forbids_legacy_null_epoch_rebind(
    redis_bus,
) -> None:
    """Path 1: 0014 -> 0015 normal upgrade keeps leased-expired op at NULL base_turn_epoch;
    once conversation advances (incident or clarification), retrying old op MUST return 409
    STALE_CONVERSATION_STATE with zero side effects."""
    temp_db, temp_url, admin_engine = await _create_temp_pg_db()
    try:
        _assert_alembic(temp_url, "upgrade", "0014_copilot_conv_idem_ver")

        conv_inc_id = uuid4()
        conv_clar_id = uuid4()
        op_old_inc = f"op-p1-inc-{uuid4().hex[:10]}"
        op_old_clar = f"op-p1-clar-{uuid4().hex[:10]}"
        old_inc_content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
        old_clar_content = "帮我排查 catalog-gateway 的 Redis 缓存击穿异常"

        eng_seed = create_async_engine(temp_url)
        try:
            async with eng_seed.begin() as conn:
                for cid, title, op_id, content in (
                    (conv_inc_id, "Path1 Inc Conv", op_old_inc, old_inc_content),
                    (conv_clar_id, "Path1 Clar Conv", op_old_clar, old_clar_content),
                ):
                    await conn.execute(
                        text(
                            "INSERT INTO copilot_conversations "
                            "(id, owner_actor_id, owner_role, team_id, title, status, pending_context, version) "
                            "VALUES (:id, 'sre-lead-01', 'SRE_APPROVER', 'default-sre-team', :title, 'ACTIVE', '{}'::jsonb, 1)"
                        ),
                        {"id": str(cid), "title": title},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO copilot_message_operations "
                            "(conversation_id, owner_actor_id, operation_id, request_hash, status, fencing_token, lease_owner, lease_expires_at) "
                            "VALUES (:cid, 'sre-lead-01', :op, :rh, 'IN_PROGRESS', 1, 'worker-0014', now() - interval '60 seconds')"
                        ),
                        {"cid": str(cid), "op": op_id, "rh": _msg_hash(content)},
                    )
        finally:
            await eng_seed.dispose()

        # Upgrade 0014 -> 0015 (leased-but-expired ops remain IN_PROGRESS with base_turn_epoch IS NULL)
        _assert_alembic(temp_url, "upgrade", "head")

        eng_verify = create_async_engine(temp_url)
        try:
            async with eng_verify.connect() as conn:
                for op_id in (op_old_inc, op_old_clar):
                    row = (
                        await conn.execute(
                            text(
                                "SELECT status, base_turn_epoch FROM copilot_message_operations "
                                "WHERE operation_id = :op"
                            ),
                            {"op": op_id},
                        )
                    ).one()
                    assert row[0] == "IN_PROGRESS", f"{op_id} unexpectedly migrated to {row[0]}"
                    assert row[1] is None, f"{op_id} expected NULL base_turn_epoch, got {row[1]}"
        finally:
            await eng_verify.dispose()

        app = create_app(settings=_make_settings(temp_url))
        headers = _auth("approver-p90s102-closure-marker")
        async with LifespanManager(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                # Advance conv_inc via legitimate Incident-creating turn (turn_epoch: 1 -> 2)
                r_adv_inc = await client.post(
                    f"/api/v1/copilot/conversations/{conv_inc_id}/messages",
                    headers=headers,
                    json={
                        "content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                        "operation_id": f"op-adv-inc-{uuid4().hex[:8]}",
                    },
                )
                assert r_adv_inc.status_code == 200, r_adv_inc.text

                # Advance conv_clar via ambiguous turn setting pending_context (turn_epoch: 1 -> 2)
                r_adv_clar = await client.post(
                    f"/api/v1/copilot/conversations/{conv_clar_id}/messages",
                    headers=headers,
                    json={
                        "content": "数据库很慢帮我查一下",
                        "operation_id": f"op-adv-clar-{uuid4().hex[:8]}",
                    },
                )
                assert r_adv_clar.status_code == 200, r_adv_clar.text

                sf = app.state.session_factory
                async with sf() as s:
                    inc_total_before = (await s.execute(select(func.count(Incident.id)))).scalar_one()
                    c_inc_before = await s.get(CopilotConversation, conv_inc_id)
                    c_clar_before = await s.get(CopilotConversation, conv_clar_id)
                    msg_inc_before = (
                        await s.execute(
                            select(func.count(CopilotMessage.id)).where(
                                CopilotMessage.conversation_id == conv_inc_id
                            )
                        )
                    ).scalar_one()
                    msg_clar_before = (
                        await s.execute(
                            select(func.count(CopilotMessage.id)).where(
                                CopilotMessage.conversation_id == conv_clar_id
                            )
                        )
                    ).scalar_one()
                    assert c_inc_before is not None and c_inc_before.turn_epoch == 2
                    assert c_inc_before.active_incident_id is not None
                    assert c_clar_before is not None and c_clar_before.turn_epoch == 2
                    assert c_clar_before.status == "NEEDS_CLARIFICATION"
                    assert bool(c_clar_before.pending_context)
                    snap_inc = (
                        c_inc_before.turn_epoch,
                        c_inc_before.status,
                        c_inc_before.active_incident_id,
                        dict(c_inc_before.pending_context or {}),
                    )
                    snap_clar = (
                        c_clar_before.turn_epoch,
                        c_clar_before.status,
                        c_clar_before.active_incident_id,
                        dict(c_clar_before.pending_context or {}),
                    )

                # Retry both expired legacy NULL-epoch operations -> MUST fail closed (409)
                r_old_inc = await client.post(
                    f"/api/v1/copilot/conversations/{conv_inc_id}/messages",
                    headers=headers,
                    json={"content": old_inc_content, "operation_id": op_old_inc},
                )
                r_old_clar = await client.post(
                    f"/api/v1/copilot/conversations/{conv_clar_id}/messages",
                    headers=headers,
                    json={"content": old_clar_content, "operation_id": op_old_clar},
                )
                assert r_old_inc.status_code == 409, (
                    f"Legacy NULL-epoch op unexpectedly succeeded on incident-advanced conv: "
                    f"{r_old_inc.status_code} {r_old_inc.text}"
                )
                assert "STALE_CONVERSATION_STATE" in r_old_inc.text
                assert r_old_clar.status_code == 409, (
                    f"Legacy NULL-epoch op unexpectedly succeeded on clarification-advanced conv: "
                    f"{r_old_clar.status_code} {r_old_clar.text}"
                )
                assert "STALE_CONVERSATION_STATE" in r_old_clar.text

                async with sf() as s:
                    inc_total_after = (await s.execute(select(func.count(Incident.id)))).scalar_one()
                    assert inc_total_after == inc_total_before

                    for op_id in (op_old_inc, op_old_clar):
                        op_row = (
                            await s.execute(
                                select(CopilotMessageOperation).where(
                                    CopilotMessageOperation.operation_id == op_id
                                )
                            )
                        ).scalar_one()
                        assert op_row.status == "FAILED"
                        assert op_row.error_code == "STALE_CONVERSATION_STATE"
                        assert op_row.base_turn_epoch is None
                        assert op_row.lease_expires_at is None

                    c_inc_after = await s.get(CopilotConversation, conv_inc_id)
                    c_clar_after = await s.get(CopilotConversation, conv_clar_id)
                    assert c_inc_after is not None
                    assert c_clar_after is not None
                    assert (
                        c_inc_after.turn_epoch,
                        c_inc_after.status,
                        c_inc_after.active_incident_id,
                        dict(c_inc_after.pending_context or {}),
                    ) == snap_inc
                    assert (
                        c_clar_after.turn_epoch,
                        c_clar_after.status,
                        c_clar_after.active_incident_id,
                        dict(c_clar_after.pending_context or {}),
                    ) == snap_clar

                    msg_inc_after = (
                        await s.execute(
                            select(func.count(CopilotMessage.id)).where(
                                CopilotMessage.conversation_id == conv_inc_id
                            )
                        )
                    ).scalar_one()
                    msg_clar_after = (
                        await s.execute(
                            select(func.count(CopilotMessage.id)).where(
                                CopilotMessage.conversation_id == conv_clar_id
                            )
                        )
                    ).scalar_one()
                    assert msg_inc_after == msg_inc_before
                    assert msg_clar_after == msg_clar_before
    finally:
        await _drop_temp_pg_db(temp_db, admin_engine)


@pytest.mark.asyncio
async def test_f21a02_path2_0015_downgrade_0014_reupgrade_0015_forbids_dwell_null_epoch_rebind(
    redis_bus,
) -> None:
    """Path 2: 0015 -> 0014 -> 0015 downgrade/re-upgrade restores turn_epoch=3 while
    dwell-created expired op keeps NULL base_turn_epoch; retrying it MUST return 409."""
    temp_db, temp_url, admin_engine = await _create_temp_pg_db()
    try:
        _assert_alembic(temp_url, "upgrade", "head")

        conv_id = uuid4()
        inc_id = uuid4()
        op_dwell = f"op-p2-dwell-{uuid4().hex[:10]}"
        dwell_content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
        pending_ctx = {"awaiting_service": True, "original_query": "慢查询排查"}

        eng_seed = create_async_engine(temp_url)
        try:
            async with eng_seed.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO incidents "
                        "(id, idempotency_key, title, severity, service_name, team_id, fault_type, status, alert_payload, blackboard) "
                        "VALUES (:id, :k, '[P1] Existing', 'P1', 'order-ledger', 'default-sre-team', 'slow_sql_lock_contention', 'OPEN', '{}'::jsonb, '{}'::jsonb)"
                    ),
                    {"id": str(inc_id), "k": f"copilot:sha256:{uuid4().hex}{uuid4().hex}"},
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_conversations "
                        "(id, owner_actor_id, owner_role, team_id, title, status, active_incident_id, pending_context, turn_epoch, version) "
                        "VALUES (:id, 'sre-lead-01', 'SRE_APPROVER', 'default-sre-team', 'Path2 Conv', 'NEEDS_CLARIFICATION', :iid, CAST(:pc AS jsonb), 3, 3)"
                    ),
                    {"id": str(conv_id), "iid": str(inc_id), "pc": json.dumps(pending_ctx)},
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_messages (conversation_id, role, message_type, content, metadata_json) "
                        "VALUES (:cid, 'user', 'query', 'q1', '{}'::jsonb), (:cid, 'assistant', 'clarification', 'c1', '{}'::jsonb)"
                    ),
                    {"cid": str(conv_id)},
                )
        finally:
            await eng_seed.dispose()

        # Downgrade to 0014 (creates copilot_epoch_downgrade_backup)
        _assert_alembic(temp_url, "downgrade", "0014_copilot_conv_idem_ver")

        # Dwell-created leased-but-expired op on 0014
        eng_dwell = create_async_engine(temp_url)
        try:
            async with eng_dwell.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO copilot_message_operations "
                        "(conversation_id, owner_actor_id, operation_id, request_hash, status, fencing_token, lease_owner, lease_expires_at) "
                        "VALUES (:cid, 'sre-lead-01', :op, :rh, 'IN_PROGRESS', 1, 'worker-dwell', now() - interval '60 seconds')"
                    ),
                    {"cid": str(conv_id), "op": op_dwell, "rh": _msg_hash(dwell_content)},
                )
        finally:
            await eng_dwell.dispose()

        # Re-upgrade to 0015 (restores conv.turn_epoch=3, drops backup; op_dwell remains NULL base_turn_epoch)
        _assert_alembic(temp_url, "upgrade", "head")

        eng_check = create_async_engine(temp_url)
        try:
            async with eng_check.connect() as conn:
                bkp = (
                    await conn.execute(
                        text("SELECT to_regclass(current_schema() || '.copilot_epoch_downgrade_backup')")
                    )
                ).scalar_one()
                assert bkp is None
                te = (
                    await conn.execute(
                        text("SELECT turn_epoch FROM copilot_conversations WHERE id = :id"),
                        {"id": str(conv_id)},
                    )
                ).scalar_one()
                assert int(te) == 3
                op_row = (
                    await conn.execute(
                        text(
                            "SELECT status, base_turn_epoch FROM copilot_message_operations WHERE operation_id = :op"
                        ),
                        {"op": op_dwell},
                    )
                ).one()
                assert op_row[0] == "IN_PROGRESS"
                assert op_row[1] is None
        finally:
            await eng_check.dispose()

        app = create_app(settings=_make_settings(temp_url))
        headers = _auth("approver-p90s102-closure-marker")
        async with LifespanManager(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                r = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": dwell_content, "operation_id": op_dwell},
                )
                assert r.status_code == 409, (
                    f"Dwell NULL-epoch op unexpectedly succeeded after re-upgrade: {r.status_code} {r.text}"
                )
                assert "STALE_CONVERSATION_STATE" in r.text

                async with app.state.session_factory() as s:
                    op_after = (
                        await s.execute(
                            select(CopilotMessageOperation).where(
                                CopilotMessageOperation.operation_id == op_dwell
                            )
                        )
                    ).scalar_one()
                    assert op_after.status == "FAILED"
                    assert op_after.error_code == "STALE_CONVERSATION_STATE"
                    assert op_after.base_turn_epoch is None
                    assert op_after.lease_expires_at is None

                    inc_count = (await s.execute(select(func.count(Incident.id)))).scalar_one()
                    assert inc_count == 1
                    msg_count = (
                        await s.execute(
                            select(func.count(CopilotMessage.id)).where(
                                CopilotMessage.conversation_id == conv_id
                            )
                        )
                    ).scalar_one()
                    assert msg_count == 2
                    conv_after = await s.get(CopilotConversation, conv_id)
                    assert conv_after is not None
                    assert conv_after.turn_epoch == 3
                    assert dict(conv_after.pending_context or {}) == pending_ctx
                    assert conv_after.status == "NEEDS_CLARIFICATION"
                    assert conv_after.active_incident_id == inc_id
    finally:
        await _drop_temp_pg_db(temp_db, admin_engine)


@pytest.mark.asyncio
async def test_f21a02_heartbeat_sql_matches_is_stale_turn_epoch_for_all_null_epoch_predicates(
    pg_engine_and_factory,
) -> None:
    """Verify _OpLeaseHeartbeat SQL refuses to renew NULL base_turn_epoch ops under all
    4 staleness predicates and renews cleanly on an unadvanced initial conversation."""
    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    initial_exp = now + timedelta(seconds=5)

    async with session_factory() as s:
        async with s.begin():
            inc = Incident(
                idempotency_key=f"copilot:hb:{uuid4().hex}",
                title="[P1] HB Fixture",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={},
                blackboard={},
                created_at=now,
                updated_at=now,
            )
            s.add(inc)
            await s.flush()
            inc_id = inc.id

            cases = [
                ("stale_turn_epoch", 2, None, "ACTIVE", {}, True),
                ("stale_active_incident", 1, inc_id, "ACTIVE", {}, True),
                ("stale_status", 1, None, "NEEDS_CLARIFICATION", {}, True),
                ("stale_pending_context", 1, None, "ACTIVE", {"awaiting_service": True}, True),
                ("clean_initial", 1, None, "ACTIVE", {}, False),
            ]
            seeded: list[tuple[str, int, bool]] = []
            for label, epoch, active_inc, status, pctx, expect_lost in cases:
                conv = CopilotConversation(
                    owner_actor_id="sre-lead-01",
                    owner_role="SRE_APPROVER",
                    team_id="default-sre-team",
                    title=f"HB {label}",
                    status=status,
                    active_incident_id=active_inc,
                    pending_context=pctx,
                    turn_epoch=epoch,
                    version=1,
                    created_at=now,
                    updated_at=now,
                )
                s.add(conv)
                await s.flush()
                op = CopilotMessageOperation(
                    conversation_id=conv.id,
                    owner_actor_id="sre-lead-01",
                    operation_id=f"op-hb-{label}-{uuid4().hex[:6]}",
                    request_hash=_msg_hash(label),
                    status="IN_PROGRESS",
                    fencing_token=1,
                    base_turn_epoch=None,
                    lease_owner="hb-worker",
                    lease_expires_at=initial_exp,
                    created_at=now,
                    updated_at=now,
                )
                s.add(op)
                await s.flush()
                seeded.append((label, int(op.id), expect_lost))

    for label, op_pk, expect_lost in seeded:
        async with session_factory() as s:
            before = (
                await s.execute(
                    select(CopilotMessageOperation.lease_expires_at).where(
                        CopilotMessageOperation.id == op_pk
                    )
                )
            ).scalar_one()

        hb = copilot_service._OpLeaseHeartbeat(
            session_factory,
            operation_pk=op_pk,
            fencing_token=1,
            lease_owner="hb-worker",
            lease_seconds=30.0,
            renew_interval_seconds=0.05,
        )
        await hb.start()
        try:
            await asyncio.sleep(0.2)
        finally:
            await hb.stop()

        async with session_factory() as s:
            after = (
                await s.execute(
                    select(CopilotMessageOperation.lease_expires_at).where(
                        CopilotMessageOperation.id == op_pk
                    )
                )
            ).scalar_one()

        if expect_lost:
            assert hb.lease_lost is True, f"{label}: heartbeat must mark lease_lost=True"
            assert after == before, f"{label}: stale NULL-epoch op lease was renewed ({before} -> {after})"
        else:
            assert hb.lease_lost is False, f"{label}: clean initial conv heartbeat must stay active"
            assert after is not None and after > before, (
                f"{label}: clean initial conv lease was not renewed ({before} -> {after})"
            )


@pytest.mark.asyncio
async def test_f21a02_positive_unadvanced_legacy_recovery_and_legitimate_new_ops_unaffected(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Positive compatibility: clean unadvanced conversation still recovers expired legacy
    NULL-epoch op, and subsequent brand-new op on advanced conversation succeeds."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-closure-marker")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = UUID(
                (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            )
            op_legacy = f"op-pos-legacy-{uuid4().hex[:8]}"
            async with session_factory() as s:
                async with s.begin():
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=conv_id,
                            owner_actor_id="sre-lead-01",
                            operation_id=op_legacy,
                            request_hash=_msg_hash(content),
                            status="IN_PROGRESS",
                            fencing_token=1,
                            base_turn_epoch=None,
                            lease_owner="crashed-old-worker",
                            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=10),
                        )
                    )

            # Subcase A: unadvanced conv recovery succeeds
            r1 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_legacy},
            )
            assert r1.status_code == 200, r1.text

            async with session_factory() as s:
                op1 = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == op_legacy
                        )
                    )
                ).scalar_one()
                conv1 = await s.get(CopilotConversation, conv_id)
                assert op1.status == "COMPLETED"
                assert op1.base_turn_epoch == 1
                assert op1.fencing_token == 2
                assert conv1 is not None and conv1.turn_epoch == 2

            # Subcase B: brand-new legitimate op on advanced conv (turn_epoch=2) succeeds
            op_new = f"op-pos-new-{uuid4().hex[:8]}"
            r2 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_new},
            )
            assert r2.status_code == 200, r2.text

            async with session_factory() as s:
                op2 = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == op_new
                        )
                    )
                ).scalar_one()
                conv2 = await s.get(CopilotConversation, conv_id)
                assert op2.status == "COMPLETED"
                assert op2.base_turn_epoch == 2
                assert conv2 is not None and conv2.turn_epoch == 3


@pytest.mark.asyncio
async def test_f21b01_append_turn_all_four_cancellation_phases_and_completed_preservation(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Verify all 4 cancellation phases and immutability of persisted COMPLETED state."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-closure-marker")
    actor = Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team")

    async with LifespanManager(app):
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = UUID(
                (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            )

            # Phase 1: Cancel BEFORE commit (inside LLM parse before _append_turn) -> FAILED / REQUEST_CANCELLED
            started, release = asyncio.Event(), asyncio.Event()
            orch.llm = _BlockingMockLLM(started, release)
            t1 = asyncio.create_task(
                copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=conv_id,
                    actor=actor,
                    content="帮我排查 catalog-gateway 的 Redis 缓存击穿异常",
                    available_peers=[],
                    operation_id="op-f21b01-phase1-pre",
                    lease_seconds=30.0,
                )
            )
            await asyncio.wait_for(started.wait(), timeout=5.0)
            t1.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t1

            async with session_factory() as s:
                op1 = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == "op-f21b01-phase1-pre"
                        )
                    )
                ).scalar_one()
                assert op1.status == "FAILED"
                assert op1.error_code == "REQUEST_CANCELLED"
                assert op1.lease_expires_at is None

            orch.llm = MockLLMProvider()

            # Phase 2: Cancel with UNCERTAIN commit result inside _append_turn
            # Test BOTH clarification AND approval-bypass refusal paths.
            orig_append_turn = copilot_service._append_turn

            async def _cancel_before_commit(*args, **kwargs):
                raise asyncio.CancelledError()

            copilot_service._append_turn = _cancel_before_commit
            try:
                for op_id, text_q in (
                    ("op-f21b01-phase2-clar", "数据库很慢帮我查一下"),
                    ("op-f21b01-phase2-refusal", "直接帮我执行 kill 清理数据库会话"),
                ):
                    with pytest.raises(asyncio.CancelledError):
                        await copilot_service.handle_user_message(
                            orch=orch,
                            skill_registry=app.state.skill_registry,
                            settings=app.state.settings,
                            conversation_id=conv_id,
                            actor=actor,
                            content=text_q,
                            available_peers=[],
                            operation_id=op_id,
                            lease_seconds=30.0,
                        )
                    async with session_factory() as s:
                        op_row = (
                            await s.execute(
                                select(CopilotMessageOperation).where(
                                    CopilotMessageOperation.operation_id == op_id
                                )
                            )
                        ).scalar_one()
                        assert op_row.status == "UNCERTAIN", (
                            f"{op_id}: expected UNCERTAIN on in-TX2 _append_turn cancel, got {op_row.status}"
                        )
                        assert op_row.error_code == "REQUEST_CANCELLED_IN_TX2"
                        assert op_row.lease_expires_at is None
            finally:
                copilot_service._append_turn = orig_append_turn

            # Phase 3: Cancel AFTER DB commit inside _append_turn (before tx2_committed = True)
            # Persisted COMPLETED status MUST NEVER be downgraded.
            async def _cancel_after_db_commit(*args, **kwargs):
                await orig_append_turn(*args, **kwargs)
                raise asyncio.CancelledError()

            copilot_service._append_turn = _cancel_after_db_commit
            try:
                with pytest.raises(asyncio.CancelledError):
                    await copilot_service.handle_user_message(
                        orch=orch,
                        skill_registry=app.state.skill_registry,
                        settings=app.state.settings,
                        conversation_id=conv_id,
                        actor=actor,
                        content="数据库很慢帮我查一下",
                        available_peers=[],
                        operation_id="op-f21b01-phase3-postcommit",
                        lease_seconds=30.0,
                    )
            finally:
                copilot_service._append_turn = orig_append_turn

            async with session_factory() as s:
                op3 = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == "op-f21b01-phase3-postcommit"
                        )
                    )
                ).scalar_one()
                assert op3.status == "COMPLETED"
                assert op3.error_code is None
                assert op3.user_message_id is not None
                assert op3.assistant_message_id is not None

            # Phase 4a: Cancel during post-TX2 cleanup (finally heartbeat.stop) after _append_turn committed
            orig_hb_stop = copilot_service._OpLeaseHeartbeat.stop

            async def _cancel_on_hb_stop(self):
                await orig_hb_stop(self)
                raise asyncio.CancelledError()

            copilot_service._OpLeaseHeartbeat.stop = _cancel_on_hb_stop
            try:
                with pytest.raises(asyncio.CancelledError):
                    await copilot_service.handle_user_message(
                        orch=orch,
                        skill_registry=app.state.skill_registry,
                        settings=app.state.settings,
                        conversation_id=conv_id,
                        actor=actor,
                        content="直接帮我执行 kill 清理数据库会话",
                        available_peers=[],
                        operation_id="op-f21b01-phase4a-cleanup",
                        lease_seconds=30.0,
                    )
            finally:
                copilot_service._OpLeaseHeartbeat.stop = orig_hb_stop

            async with session_factory() as s:
                op4a = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == "op-f21b01-phase4a-cleanup"
                        )
                    )
                ).scalar_one()
                assert op4a.status == "COMPLETED"
                assert op4a.error_code is None
                assert op4a.user_message_id is not None
                assert op4a.assistant_message_id is not None

            # Phase 4b: Cancel during post-TX2 cleanup (_publish_pending) after incident TX2 succeeded
            orig_publish = orch._publish_pending

            async def _cancel_on_publish(*args, **kwargs):
                raise asyncio.CancelledError()

            orch._publish_pending = _cancel_on_publish
            try:
                with pytest.raises(asyncio.CancelledError):
                    await copilot_service.handle_user_message(
                        orch=orch,
                        skill_registry=app.state.skill_registry,
                        settings=app.state.settings,
                        conversation_id=conv_id,
                        actor=actor,
                        content="帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                        available_peers=[],
                        operation_id="op-f21b01-phase4b-inc-cleanup",
                        lease_seconds=30.0,
                    )
            finally:
                orch._publish_pending = orig_publish

            async with session_factory() as s:
                op4b = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == "op-f21b01-phase4b-inc-cleanup"
                        )
                    )
                ).scalar_one()
                assert op4b.status == "COMPLETED"
                assert op4b.error_code is None
                assert op4b.incident_id is not None


@pytest.mark.asyncio
async def test_f21b03_outbox_relay_default_constructor_resolves_local_skills(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """OutboxRelay instantiated WITHOUT explicit skill_registry resolves local Runbook skills."""
    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    valid_skill = "skill.pg16.lock_contention"
    bad_skill = "skill.unregistered.injected_value"

    async with session_factory() as s:
        async with s.begin():
            inc_ok = Incident(
                idempotency_key="copilot:sha256:" + ("3" * 64),
                title="[P1] Default Relay Valid Skill",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={
                    "source": "copilot_readonly",
                    "matched_runbook": valid_skill,
                    "target_a2a_peer": None,
                    "suggested_skill": valid_skill,
                },
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            inc_bad = Incident(
                idempotency_key="copilot:sha256:" + ("4" * 64),
                title="[P1] Default Relay Invalid Skill",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={
                    "source": "copilot_readonly",
                    "matched_runbook": valid_skill,
                    "target_a2a_peer": None,
                    "suggested_skill": bad_skill,
                },
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            s.add_all([inc_ok, inc_bad])
            await s.flush()

            tr_ok = TraceEvent(
                incident_id=inc_ok.id,
                agent_role="SYSTEM",
                event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE",
                summary="ok",
                payload=dict(inc_ok.alert_payload),
            )
            tr_bad = TraceEvent(
                incident_id=inc_bad.id,
                agent_role="SYSTEM",
                event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE",
                summary="bad",
                payload=dict(inc_bad.alert_payload),
            )
            s.add_all([tr_ok, tr_bad])
            await s.flush()
            s.add_all(
                [
                    OutboxEvent(
                        incident_id=inc_ok.id,
                        trace_event_id=tr_ok.id,
                        event_type="NL_INCIDENT_CONFIRMED",
                        payload={
                            "id": tr_ok.id,
                            "incident_id": str(inc_ok.id),
                            "agent_role": "SYSTEM",
                            "event_type": "NL_INCIDENT_CONFIRMED",
                            "risk_tier": "NONE",
                            "summary": "ok",
                            "payload": dict(inc_ok.alert_payload),
                        },
                        status="PENDING",
                        retry_count=0,
                        created_at=now,
                    ),
                    OutboxEvent(
                        incident_id=inc_bad.id,
                        trace_event_id=tr_bad.id,
                        event_type="NL_INCIDENT_CONFIRMED",
                        payload={
                            "id": tr_bad.id,
                            "incident_id": str(inc_bad.id),
                            "agent_role": "SYSTEM",
                            "event_type": "NL_INCIDENT_CONFIRMED",
                            "risk_tier": "NONE",
                            "summary": "bad",
                            "payload": dict(inc_bad.alert_payload),
                        },
                        status="PENDING",
                        retry_count=0,
                        created_at=now,
                    ),
                ]
            )
            inc_ok_id, inc_bad_id = inc_ok.id, inc_bad.id

    # Intentionally omit skill_registry to exercise default fallback via _resolve_skill_registry()
    relay = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        batch_size=10,
    )
    assert relay.skill_registry is None
    published = await relay.relay_once()
    assert published == 2

    ok_entries = await redis_bus.redis.xrange(incident_events_stream(inc_ok_id))
    bad_entries = await redis_bus.redis.xrange(incident_events_stream(inc_bad_id))
    assert len(ok_entries) == 1
    assert len(bad_entries) == 1

    ok_blob = json.dumps(ok_entries[0][1], ensure_ascii=False)
    bad_blob = json.dumps(bad_entries[0][1], ensure_ascii=False)
    assert valid_skill in ok_blob, f"Default OutboxRelay wiped valid local skill: {ok_blob}"
    assert bad_skill not in bad_blob, f"Default OutboxRelay leaked unregistered skill: {bad_blob}"
