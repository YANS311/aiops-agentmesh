"""Phase 9.0 Stage 1.0.2 Audit Remediation Batch 2: A-03 & A-04.

- A-03: Historical 0012 -> head migration with seeded business rows, unleased
  IN_PROGRESS -> UNCERTAIN convergence, legacy non-truncated key recovery,
  truncated key collision Fail-Closed (safe_to_retry=False, manual review),
  and legacy shared-record free-text scrub (preserving private copilot_messages).
- A-04: Conversation aggregate state machine separating turn_epoch from version,
  TX1 single-active-turn admission (409 CONVERSATION_TURN_IN_PROGRESS), TX2
  base_turn_epoch CAS (409 STALE_CONVERSATION_STATE prior to Incident creation),
  passive /sync never incrementing turn_epoch, and reconcile never hijacking an
  already-advanced active Incident.
- A-03 <-> A-04 interaction: legacy reconcile after conversation advancement
  links the old op without overwriting conv.active_incident_id or turn_epoch.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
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
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.agents.llm import MockLLMProvider
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import (
    A2APeer,
    AgentTask,
    CopilotConversation,
    CopilotMessage,
    CopilotMessageOperation,
    Incident,
    TraceEvent,
)
from app.main import create_app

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
        rbac_viewer_token="viewer-p90s102-ab2-token",
        rbac_approver_token="approver-p90s102-ab2-token",
    )


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _msg_hash(content: str) -> str:
    return hashlib.sha256(content.strip().encode("utf-8")).hexdigest()


def _run_alembic(db_url: str, *args: str) -> None:
    env = {**os.environ, "DATABASE_URL": db_url}
    proc = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=str(BACKEND_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"alembic {args} failed:\nSTDERR: {proc.stderr}\nSTDOUT: {proc.stdout}"


class _GatedMockLLM(MockLLMProvider):
    def __init__(self, started_evt: asyncio.Event | None = None, release_evt: asyncio.Event | None = None) -> None:
        super().__init__()
        self.started_evt = started_evt
        self.release_evt = release_evt
        self.calls = 0

    async def parse_nl_incident(self, **kwargs):
        self.calls += 1
        if self.calls == 1:
            if self.started_evt is not None:
                self.started_evt.set()
            if self.release_evt is not None:
                await self.release_evt.wait()
        return await super().parse_nl_incident(**kwargs)


async def _create_temp_pg_db() -> tuple[str, str, object]:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s102_ab2_{uuid4().hex[:8]}"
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


@pytest.mark.asyncio
async def test_a03_upgrade_0012_seeded_business_rows_and_legacy_reconcile_real_pg16(
    redis_bus,
) -> None:
    """Seed all 5 legacy 0012 business scenarios + legacy free-text, upgrade to head,
    verify unleased IN_PROGRESS -> UNCERTAIN, unique legacy recovery, truncated key
    collision Fail-Closed (safe_to_retry=False), DB scrub, and downgrade/re-upgrade."""
    temp_db, temp_url, admin_engine = await _create_temp_pg_db()
    try:
        _run_alembic(temp_url, "upgrade", "0012_incident_team_scope")

        conv_id = uuid4()
        inc_done_id = uuid4()
        inc_uniq_ip_id = uuid4()
        inc_uniq_unc_id = uuid4()
        inc_trunc_id = uuid4()

        content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
        req_hash = _msg_hash(content)

        op_completed = "op-0012-completed"
        op_uniq_ip = "op-0012-uniq-ip"
        op_uniq_unc = "op-0012-uniq-unc"
        op_no_inc = "op-0012-no-incident"
        op_trunc_1 = "op-0012-trunc-" + ("a" * 78) + "-TAIL1"
        op_trunc_2 = "op-0012-trunc-" + ("a" * 78) + "-TAIL2"
        assert len(f"copilot:{conv_id}:{op_uniq_ip}") <= 128
        trunc_key_1 = f"copilot:{conv_id}:{op_trunc_1}"[:128]
        trunc_key_2 = f"copilot:{conv_id}:{op_trunc_2}"[:128]
        assert len(f"copilot:{conv_id}:{op_trunc_1}") > 128
        assert trunc_key_1 == trunc_key_2

        legacy_free_text = "LEGACY_0015_SCRUB_SENTINEL"
        private_msg_keep = "PRIVATE_0015_CHAT_KEEP"
        trusted_peer = "http://trusted-0015.internal:8090"

        eng = create_async_engine(temp_url)
        try:
            async with eng.begin() as conn:
                # 1 registered peer to confirm 0015 scrub preserves registered routing
                await conn.execute(
                    text(
                        "INSERT INTO a2a_peers (id, base_url, name, description, version, agent_card, enabled, created_by) "
                        "VALUES (:id, :url, 'Trusted0015', 'desc', '1.0.0', CAST(:card AS jsonb), true, 'seed')"
                    ),
                    {
                        "id": str(uuid4()),
                        "url": trusted_peer,
                        "card": json.dumps({"name": "T", "skills": [{"id": "diagnose_neo4j_cypher"}]}),
                    },
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_conversations "
                        "(id, owner_actor_id, owner_role, team_id, title, status, pending_context) "
                        "VALUES (:id, 'sre-lead-01', 'SRE_APPROVER', 'default-sre-team', 'Legacy0012', 'ACTIVE', '{}'::jsonb)"
                    ),
                    {"id": str(conv_id)},
                )
                # Insert legacy incidents using 0012 format keys
                for inc_id, key, title, ap_extra in (
                    (inc_done_id, f"copilot:{conv_id}:{op_completed}", "[P1] Legacy Done", {"target_a2a_peer": trusted_peer, "suggested_skill": "diagnose_neo4j_cypher"}),
                    (inc_uniq_ip_id, f"copilot:{conv_id}:{op_uniq_ip}", "[P1] Legacy Uniq IP", {"target_a2a_peer": f"http://bad/{legacy_free_text}", "nl_query": legacy_free_text}),
                    (inc_uniq_unc_id, f"copilot:{conv_id}:{op_uniq_unc}", "[P1] Legacy Uniq UNC", {}),
                    (inc_trunc_id, trunc_key_1, "[P1] Legacy Truncated Ambiguous", {}),
                ):
                    ap = {
                        "source": "copilot_readonly",
                        "fault_type": "slow_sql_lock_contention",
                        "service_name": "order-ledger",
                        "severity": "P1",
                        "matched_runbook": "skill.pg16.lock_contention",
                        **ap_extra,
                    }
                    bb = {"stage": "OPEN", "nl_intent": dict(ap)}
                    await conn.execute(
                        text(
                            "INSERT INTO incidents "
                            "(id, idempotency_key, title, severity, service_name, team_id, fault_type, status, alert_payload, blackboard) "
                            "VALUES (:id, :k, :t, 'P1', 'order-ledger', 'default-sre-team', 'slow_sql_lock_contention', 'OPEN', CAST(:ap AS jsonb), CAST(:bb AS jsonb))"
                        ),
                        {"id": str(inc_id), "k": key, "t": title, "ap": json.dumps(ap), "bb": json.dumps(bb)},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO agent_tasks (id, incident_id, agent_role, step_order, action_type, status, input_payload, output_payload) "
                            "VALUES (:tid, :iid, 'COORDINATOR', 10, 'ORCHESTRATE', 'QUEUED', '{}'::jsonb, '{}'::jsonb)"
                        ),
                        {"tid": str(uuid4()), "iid": str(inc_id)},
                    )

                # Legacy TraceEvent with free text to verify 0015 DB scrub
                await conn.execute(
                    text(
                        "INSERT INTO trace_events (incident_id, agent_role, event_type, risk_tier, summary, payload) "
                        "VALUES (:iid, 'SYSTEM', 'NL_INCIDENT_CONFIRMED', 'NONE', :sum, CAST(:pl AS jsonb))"
                    ),
                    {
                        "iid": str(inc_uniq_ip_id),
                        "sum": f"NL confirmed peer=http://bad/{legacy_free_text} query={legacy_free_text}",
                        "pl": json.dumps({"source": "copilot_readonly", "matched_runbook": "skill.pg16.lock_contention", "service_name": "order-ledger", "target_a2a_peer": f"http://bad/{legacy_free_text}", "nl_query": legacy_free_text}),
                    },
                )

                # Messages for Scenario 1 (COMPLETED) + private message keep check
                u_done = (
                    await conn.execute(
                        text(
                            "INSERT INTO copilot_messages (conversation_id, role, message_type, content, incident_id, metadata_json) "
                            "VALUES (:cid, 'user', 'query', :cnt, :iid, '{}'::jsonb) RETURNING id"
                        ),
                        {"cid": str(conv_id), "cnt": private_msg_keep, "iid": str(inc_done_id)},
                    )
                ).scalar_one()
                a_done = (
                    await conn.execute(
                        text(
                            "INSERT INTO copilot_messages (conversation_id, role, message_type, content, incident_id, metadata_json) "
                            "VALUES (:cid, 'assistant', 'plan', 'Legacy done plan', :iid, '{}'::jsonb) RETURNING id"
                        ),
                        {"cid": str(conv_id), "iid": str(inc_done_id)},
                    )
                ).scalar_one()

                # Seed 0012 copilot_message_operations (note: NO lease columns in 0012!)
                await conn.execute(
                    text(
                        "INSERT INTO copilot_message_operations "
                        "(conversation_id, owner_actor_id, operation_id, request_hash, status, user_message_id, assistant_message_id, incident_id) "
                        "VALUES (:cid, 'sre-lead-01', :op, :rh, 'COMPLETED', :u, :a, :iid)"
                    ),
                    {"cid": str(conv_id), "op": op_completed, "rh": req_hash, "u": u_done, "a": a_done, "iid": str(inc_done_id)},
                )
                for op_name, st in (
                    (op_uniq_ip, "IN_PROGRESS"),
                    (op_uniq_unc, "UNCERTAIN"),
                    (op_no_inc, "IN_PROGRESS"),
                    (op_trunc_1, "IN_PROGRESS"),
                    (op_trunc_2, "UNCERTAIN"),
                ):
                    await conn.execute(
                        text(
                            "INSERT INTO copilot_message_operations "
                            "(conversation_id, owner_actor_id, operation_id, request_hash, status) "
                            "VALUES (:cid, 'sre-lead-01', :op, :rh, :st)"
                        ),
                        {"cid": str(conv_id), "op": op_name, "rh": req_hash, "st": st},
                    )
        finally:
            await eng.dispose()

        # Upgrade REAL 0012 DB with business rows to 0015_copilot_legacy_compat
        _run_alembic(temp_url, "upgrade", "0015_copilot_legacy_compat")

        eng_check = create_async_engine(temp_url)
        try:
            async with eng_check.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0015_copilot_legacy_compat"

                # Unleased IN_PROGRESS rows MUST have been converted to UNCERTAIN (never FAILED!)
                for op_name in (op_uniq_ip, op_no_inc, op_trunc_1):
                    row = (
                        await conn.execute(
                            text(
                                "SELECT status, error_code FROM copilot_message_operations WHERE operation_id = :op"
                            ),
                            {"op": op_name},
                        )
                    ).one()
                    assert row[0] == "UNCERTAIN", f"{op_name} expected UNCERTAIN, got {row}"
                    assert row[1] == "LEGACY_UNLEASED_IN_PROGRESS"

                # DB-level scrub removed legacy free text while preserving trusted peer & private chat
                ap_raw = (
                    await conn.execute(
                        text("SELECT alert_payload::text FROM incidents WHERE id = :id"),
                        {"id": str(inc_uniq_ip_id)},
                    )
                ).scalar_one()
                assert legacy_free_text not in ap_raw
                tr_raw = (
                    await conn.execute(
                        text("SELECT summary || ' ' || payload::text FROM trace_events WHERE incident_id = :id"),
                        {"id": str(inc_uniq_ip_id)},
                    )
                ).scalar_one()
                assert legacy_free_text not in tr_raw
                ap_ok = (
                    await conn.execute(
                        text("SELECT alert_payload::text FROM incidents WHERE id = :id"),
                        {"id": str(inc_done_id)},
                    )
                ).scalar_one()
                assert trusted_peer in ap_ok
                priv_msg = (
                    await conn.execute(
                        text("SELECT content FROM copilot_messages WHERE conversation_id = :cid AND role = 'user' LIMIT 1"),
                        {"cid": str(conv_id)},
                    )
                ).scalar_one()
                assert priv_msg == private_msg_keep
        finally:
            await eng_check.dispose()

        # Advance temp DB to current HEAD before launching live FastAPI app
        _run_alembic(temp_url, "upgrade", "head")

        # Exercise all 5 scenarios through real FastAPI app backed by upgraded temp PG16
        app = create_app(settings=_make_settings(temp_url))
        headers = _auth("approver-p90s102-ab2-token")
        async with LifespanManager(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                # 1. Legacy COMPLETED replay
                r1 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": content, "operation_id": op_completed},
                )
                assert r1.status_code == 200, r1.text
                assert r1.json()["idempotent_replay"] is True
                assert r1.json()["incident"]["id"] == str(inc_done_id)

                # 2. Legacy unleased IN_PROGRESS -> UNCERTAIN on retry, then reconcile links unique legacy incident
                r2_retry = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": content, "operation_id": op_uniq_ip},
                )
                assert r2_retry.status_code == 409, r2_retry.text
                assert r2_retry.json()["detail"]["code"] == "OPERATION_UNCERTAIN"

                r2_rec = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/operations/{op_uniq_ip}/reconcile",
                    headers=headers,
                )
                assert r2_rec.status_code == 200, r2_rec.text
                b2 = r2_rec.json()
                assert b2["operation_status"] == "COMPLETED"
                assert b2["reconciled_action"] == "linked_legacy_incident"
                assert b2["safe_to_retry"] is False
                assert b2["incident"]["id"] == str(inc_uniq_ip_id)

                # 3. Legacy UNCERTAIN + unique non-truncated legacy incident
                r3 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/operations/{op_uniq_unc}/reconcile",
                    headers=headers,
                )
                assert r3.status_code == 200, r3.text
                assert r3.json()["operation_status"] == "COMPLETED"
                assert r3.json()["safe_to_retry"] is False
                assert r3.json()["incident"]["id"] == str(inc_uniq_unc_id)

                # 4. Legacy unleased IN_PROGRESS with NO committed incident
                r4 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/operations/{op_no_inc}/reconcile",
                    headers=headers,
                )
                assert r4.status_code == 200, r4.text
                assert r4.json()["operation_status"] == "FAILED"
                assert r4.json()["reconciled_action"] == "marked_failed_no_incident"
                assert r4.json()["safe_to_retry"] is True

                # 5. Ambiguous truncated legacy key collision -> FAIL-CLOSED manual review
                r5 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/operations/{op_trunc_1}/reconcile",
                    headers=headers,
                )
                assert r5.status_code == 200, r5.text
                b5 = r5.json()
                assert b5["operation_status"] == "UNCERTAIN"
                assert b5["reconciled_action"] == "manual_review_required"
                assert b5["safe_to_retry"] is False
                assert b5["incident"] is None

        # Verify Incident & Task counts NEVER increased and truncated op stays UNCERTAIN
        eng_after = create_async_engine(temp_url)
        try:
            async with eng_after.connect() as conn:
                assert int((await conn.execute(text("SELECT COUNT(*) FROM incidents"))).scalar_one()) == 4
                assert int((await conn.execute(text("SELECT COUNT(*) FROM agent_tasks"))).scalar_one()) == 4
                t_row = (
                    await conn.execute(
                        text("SELECT status, incident_id, error_code FROM copilot_message_operations WHERE operation_id = :op"),
                        {"op": op_trunc_1},
                    )
                ).one()
                assert t_row[0] == "UNCERTAIN"
                assert t_row[1] is None
                assert t_row[2] == "LEGACY_KEY_AMBIGUOUS_MANUAL_REVIEW"
        finally:
            await eng_after.dispose()

        # Downgrade -> re-upgrade schema reversibility check
        _run_alembic(temp_url, "downgrade", "0014_copilot_conv_idem_ver")
        eng_down = create_async_engine(temp_url)
        try:
            async with eng_down.connect() as conn:
                conv_cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text("SELECT column_name FROM information_schema.columns WHERE table_name='copilot_conversations'")
                        )
                    ).all()
                }
                assert "turn_epoch" not in conv_cols
                op_cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text("SELECT column_name FROM information_schema.columns WHERE table_name='copilot_message_operations'")
                        )
                    ).all()
                }
                assert "base_turn_epoch" not in op_cols
        finally:
            await eng_down.dispose()

        _run_alembic(temp_url, "upgrade", "head")
    finally:
        await _drop_temp_pg_db(temp_db, admin_engine)


@pytest.mark.asyncio
async def test_a03_a04_interaction_legacy_reconcile_does_not_hijack_advanced_conversation(
    redis_bus,
) -> None:
    """After upgrading from 0012 and advancing the conversation to a newer Incident,
    reconciling an old unleased op links the old Incident WITHOUT hijacking active_incident_id."""
    temp_db, temp_url, admin_engine = await _create_temp_pg_db()
    try:
        _run_alembic(temp_url, "upgrade", "0012_incident_team_scope")
        conv_id = uuid4()
        inc_old_id = uuid4()
        op_old = "op-0012-old-unleased"
        content_old = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

        eng = create_async_engine(temp_url)
        try:
            async with eng.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO copilot_conversations (id, owner_actor_id, owner_role, team_id, title, status, pending_context) "
                        "VALUES (:id, 'sre-lead-01', 'SRE_APPROVER', 'default-sre-team', 'AdvanceTest', 'ACTIVE', '{}'::jsonb)"
                    ),
                    {"id": str(conv_id)},
                )
                await conn.execute(
                    text(
                        "INSERT INTO incidents (id, idempotency_key, title, severity, service_name, team_id, fault_type, status, alert_payload, blackboard) "
                        "VALUES (:id, :k, '[P1] Old Legacy Inc', 'P1', 'order-ledger', 'default-sre-team', 'slow_sql_lock_contention', 'OPEN', '{\"source\":\"copilot_readonly\"}'::jsonb, '{\"stage\":\"OPEN\"}'::jsonb)"
                    ),
                    {"id": str(inc_old_id), "k": f"copilot:{conv_id}:{op_old}"},
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_message_operations (conversation_id, owner_actor_id, operation_id, request_hash, status) "
                        "VALUES (:cid, 'sre-lead-01', :op, :rh, 'IN_PROGRESS')"
                    ),
                    {"cid": str(conv_id), "op": op_old, "rh": _msg_hash(content_old)},
                )
        finally:
            await eng.dispose()

        _run_alembic(temp_url, "upgrade", "head")

        app = create_app(settings=_make_settings(temp_url))
        headers = _auth("approver-p90s102-ab2-token")
        async with LifespanManager(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                # Advance conversation to a brand-new active Incident
                r_new = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "帮我排查 catalog-gateway 的 Redis 缓存击穿异常", "operation_id": "op-new-turn-0001"},
                )
                assert r_new.status_code == 200, r_new.text
                inc_new_id = r_new.json()["incident"]["id"]

                # Reconcile the old legacy op
                r_rec = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/operations/{op_old}/reconcile",
                    headers=headers,
                )
                assert r_rec.status_code == 200, r_rec.text
                body = r_rec.json()
                assert body["operation_status"] == "COMPLETED"
                assert body["reconciled_action"] == "linked_legacy_incident_preserved_active"
                assert body["safe_to_retry"] is False
                assert body["incident"]["id"] == str(inc_old_id)
                assert body["conversation"]["active_incident_id"] == inc_new_id

        eng_chk = create_async_engine(temp_url)
        try:
            async with eng_chk.connect() as conn:
                row = (
                    await conn.execute(
                        text("SELECT active_incident_id, turn_epoch FROM copilot_conversations WHERE id = :id"),
                        {"id": str(conv_id)},
                    )
                ).one()
                assert str(row[0]) == inc_new_id
                assert int(row[1]) == 2  # NOT bumped/rolled back by preserving active
        finally:
            await eng_chk.dispose()
    finally:
        await _drop_temp_pg_db(temp_db, admin_engine)


@pytest.mark.asyncio
async def test_a04_tx1_blocks_concurrent_distinct_operations_on_same_conversation(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    started = asyncio.Event()
    release = asyncio.Event()
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab2-token")

    async with LifespanManager(app):
        app.state.orchestrator.llm = _GatedMockLLM(started_evt=started, release_evt=release)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]

            t1 = asyncio.create_task(
                client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用", "operation_id": "op-a04-turn-1111"},
                )
            )
            try:
                await asyncio.wait_for(started.wait(), timeout=5.0)

                # A distinct operation on the same conversation must be blocked at TX1
                r2 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "帮我排查 catalog-gateway 的 Redis 缓存击穿异常", "operation_id": "op-a04-turn-2222"},
                )
                assert r2.status_code == 409, r2.text
                assert r2.json()["detail"]["code"] == "CONVERSATION_TURN_IN_PROGRESS"
                assert r2.headers.get("retry-after") == "1"
            finally:
                release.set()
                r1 = await asyncio.wait_for(t1, timeout=10.0)
            assert r1.status_code == 200, r1.text

    async with session_factory() as sess:
        conv = (await sess.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(conv_id)))).scalar_one()
        assert conv.turn_epoch == 2
        assert conv.version == 2
        assert int((await sess.execute(select(func.count(Incident.id)))).scalar_one()) == 1


@pytest.mark.asyncio
async def test_a04_tx2_cas_rejects_late_stale_operation_after_conversation_advances(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Slow op1 (short lease expires) tries to commit after fast op2 already advanced
    the conversation; TX2 base_turn_epoch CAS must reject op1 BEFORE creating any Incident
    or overwriting conv state/version."""
    _, session_factory = pg_engine_and_factory
    started = asyncio.Event()
    release = asyncio.Event()
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab2-token")
    actor = Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team")

    async with LifespanManager(app):
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]

            # op_slow claims at base_turn_epoch=1 with very short lease and hangs in LLM
            orch.llm = _GatedMockLLM(started_evt=started, release_evt=release)
            t_slow = asyncio.create_task(
                copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=UUID(conv_id),
                    actor=actor,
                    content="帮我排查 catalog-gateway 的 Redis 缓存击穿异常",
                    available_peers=[],
                    operation_id="op-a04-slow-stale",
                    lease_seconds=0.3,
                    renew_interval_seconds=60.0,  # disable renewal to simulate stalled holder
                )
            )
            try:
                await asyncio.wait_for(started.wait(), timeout=5.0)
                await asyncio.sleep(0.45)  # allow op_slow lease to expire

                # op_fast runs after op_slow lease expired and advances conversation to DIAGNOSING + inc_fast
                orch.llm = MockLLMProvider()
                r_fast = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用", "operation_id": "op-a04-fast-win"},
                )
                assert r_fast.status_code == 200, r_fast.text
                inc_fast_id = r_fast.json()["incident"]["id"]
            finally:
                release.set()

            # Release op_slow -> must be rejected by TX2 base_turn_epoch CAS (NOT overwrite op_fast!)
            with pytest.raises(copilot_service.CopilotOperationConflictError) as exc_info:
                await asyncio.wait_for(t_slow, timeout=10.0)
            assert exc_info.value.code == "STALE_CONVERSATION_STATE"

            # Direct _commit_incident_and_turn_atomically stale CAS check (zero Incident created!)
            op_stale_inc_pk, stale_tok, _, _, _ = await copilot_service._claim_operation(
                session_factory,
                conversation_id=UUID(conv_id),
                actor=actor,
                operation_id="op-a04-direct-stale-inc",
                request_hash=_msg_hash("stale incident launch"),
                lease_owner="stale-direct-owner",
                lease_seconds=30.0,
            )
            async with session_factory() as s:
                async with s.begin():
                    op_row = (
                        await s.execute(
                            select(CopilotMessageOperation).where(CopilotMessageOperation.id == op_stale_inc_pk)
                        )
                    ).scalar_one()
                    op_row.base_turn_epoch = 1  # artificially older epoch while conv is at 2
            with pytest.raises(copilot_service.CopilotOperationConflictError) as exc_info2:
                await copilot_service._commit_incident_and_turn_atomically(
                    orch=orch,
                    conversation_id=UUID(conv_id),
                    actor=actor,
                    user_content="stale incident launch",
                    assistant_content="should never commit",
                    assistant_metadata={},
                    shared_env={
                        "source_channel": "copilot_readonly",
                        "shared_title": "[P1] Stale",
                        "service_name": "order-ledger",
                        "fault_type": "slow_sql_lock_contention",
                        "severity": "P1",
                        "matched_runbook": "skill.pg16.lock_contention",
                        "runbook_title": "PG Lock",
                        "planned_read_only_tools": ["inspect_pg_locks"],
                        "target_a2a_peer": None,
                        "suggested_skill": None,
                        "initiated_by_role": "SRE_APPROVER",
                        "team_id": "default-sre-team",
                    },
                    incident_idem_key=copilot_service.derive_copilot_incident_idempotency_key(
                        team_id="default-sre-team",
                        owner_actor_id="sre-lead-01",
                        conversation_id=UUID(conv_id),
                        operation_id="op-a04-direct-stale-inc",
                    ),
                    new_title=None,
                    operation_pk=op_stale_inc_pk,
                    expected_fencing_token=stale_tok,
                    expected_lease_owner="stale-direct-owner",
                )
            assert exc_info2.value.code == "STALE_CONVERSATION_STATE"

    async with session_factory() as sess:
        conv = (await sess.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(conv_id)))).scalar_one()
        assert conv.status == "DIAGNOSING"
        assert str(conv.active_incident_id) == inc_fast_id
        assert conv.pending_context == {}
        assert conv.turn_epoch == 2
        assert conv.version == 2
        assert int((await sess.execute(select(func.count(Incident.id)))).scalar_one()) == 1
        for op_name in ("op-a04-slow-stale", "op-a04-direct-stale-inc"):
            op_r = (
                await sess.execute(select(CopilotMessageOperation).where(CopilotMessageOperation.operation_id == op_name))
            ).scalar_one()
            assert op_r.status == "FAILED"
            assert op_r.error_code == "STALE_CONVERSATION_STATE"


@pytest.mark.asyncio
async def test_a04_reconcile_preserves_advanced_active_incident_and_passive_sync_does_not_bump_turn_epoch(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    started = asyncio.Event()
    release = asyncio.Event()
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab2-token")

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]

            # Part A: Initial turn launches inc_1 (turn_epoch=2, version=2)
            r1 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用", "operation_id": "op-a04-sync-1"},
            )
            assert r1.status_code == 200, r1.text
            inc_1_id = r1.json()["incident"]["id"]

            # Move inc_1 to PENDING_APPROVAL so passive /sync mutates conv.status & version
            async with session_factory() as s:
                async with s.begin():
                    inc1 = (await s.execute(select(Incident).where(Incident.id == UUID(inc_1_id)))).scalar_one()
                    inc1.status = "PENDING_APPROVAL"

            # Pause next user turn inside slow LLM
            app.state.orchestrator.llm = _GatedMockLLM(started_evt=started, release_evt=release)
            t_next = asyncio.create_task(
                client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "帮我排查 catalog-gateway 的 Redis 缓存击穿异常", "operation_id": "op-a04-sync-2"},
                )
            )
            try:
                await asyncio.wait_for(started.wait(), timeout=5.0)

                # Passive /sync runs while op_next is in-flight -> bumps version (2->3), NOT turn_epoch (stays 2)!
                r_sync = await client.post(f"/api/v1/copilot/conversations/{conv_id}/sync", headers=headers)
                assert r_sync.status_code == 200, r_sync.text
                assert r_sync.json()["conversation_version"] == 3
                async with session_factory() as s:
                    c_mid = (await s.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(conv_id)))).scalar_one()
                    assert c_mid.version == 3
                    assert c_mid.turn_epoch == 2
            finally:
                release.set()
                r_next = await asyncio.wait_for(t_next, timeout=10.0)
            assert r_next.status_code == 200, r_next.text
            inc_latest_id = r_next.json()["incident"]["id"]

            async with session_factory() as s:
                c_post = (await s.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(conv_id)))).scalar_one()
                assert c_post.turn_epoch == 3
                assert c_post.version == 4

            # Part B: Reconcile historical UNCERTAIN op does NOT hijack active_incident_id
            op_hist = "op-a04-hist-uncertain"
            async with session_factory() as s:
                async with s.begin():
                    inc_hist = Incident(
                        idempotency_key=copilot_service.derive_copilot_incident_idempotency_key(
                            team_id="default-sre-team",
                            owner_actor_id="sre-lead-01",
                            conversation_id=UUID(conv_id),
                            operation_id=op_hist,
                        ),
                        title="[P1] Historical Incident",
                        severity="P1",
                        service_name="order-ledger",
                        team_id="default-sre-team",
                        fault_type="slow_sql_lock_contention",
                        status="OPEN",
                        alert_payload={"source": "copilot_readonly"},
                        blackboard={"stage": "OPEN"},
                        created_at=datetime.now(timezone.utc),
                        updated_at=datetime.now(timezone.utc),
                    )
                    s.add(inc_hist)
                    await s.flush()
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=UUID(conv_id),
                            owner_actor_id="sre-lead-01",
                            operation_id=op_hist,
                            request_hash=_msg_hash("hist"),
                            status="UNCERTAIN",
                            fencing_token=1,
                            base_turn_epoch=1,
                        )
                    )
                    inc_hist_id = inc_hist.id

            r_rec = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/{op_hist}/reconcile",
                headers=headers,
            )
            assert r_rec.status_code == 200, r_rec.text
            body = r_rec.json()
            assert body["operation_status"] == "COMPLETED"
            assert body["reconciled_action"] == "linked_historical_incident_preserved_active"
            assert body["safe_to_retry"] is False
            assert body["incident"]["id"] == str(inc_hist_id)
            assert body["conversation"]["active_incident_id"] == inc_latest_id

    async with session_factory() as s:
        c_end = (await s.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(conv_id)))).scalar_one()
        assert str(c_end.active_incident_id) == inc_latest_id
        assert c_end.turn_epoch == 3
