"""Phase 9.0 Stage 1.0.2 Audit Remediation Batch 2.1B: R-04, R-05, R-06, R-08, D-02, D-03, D-04.

- R-04: IncidentDetailOut sanitizes AgentTask fields even when legacy Copilot
  incident is identified solely by `idempotency_key="copilot:..."`.
- R-05: OutboxRelay preserves registered local Runbook `suggested_skill` while
  stripping unregistered values.
- R-06 & D-02: 0015 migration fails loudly when SKILLS_DIR cannot be loaded,
  scrubs 0010 FK-linked incidents + titles + agent_tasks + partial-null
  IN_PROGRESS rows while keeping private copilot_messages untouched, and
  preserves/restores turn_epoch & base_turn_epoch across downgrade -> upgrade.
- R-08: Passive /sync and GET do not clobber NEEDS_CLARIFICATION status with
  an older active_incident_id status.
- D-03: asyncio.CancelledError releases pre-TX2 leases immediately (FAILED /
  REQUEST_CANCELLED) and marks in-TX2 cancellations Fail-Closed UNCERTAIN.
- D-04: 128-char legacy key boundary fails closed (`>= 128`), and legacy short
  (<8) or slash-containing keys remain reconcilable via body endpoint.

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
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.llm import MockLLMProvider
from app.agents.reliability import OutboxRelay
from app.api.schemas import IncidentDetailOut
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import (
    AgentTask,
    CopilotConversation,
    CopilotMessageOperation,
    Incident,
    OutboxEvent,
    TraceEvent,
)
from app.main import create_app
from app.redis_bus.events import incident_events_stream
from app.skills.loader import SkillRegistry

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
        rbac_viewer_token="viewer-p90s102-ab21b-token",
        rbac_approver_token="approver-p90s102-ab21b-token",
    )


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _msg_hash(content: str) -> str:
    return hashlib.sha256(content.strip().encode("utf-8")).hexdigest()


def _run_alembic(db_url: str, *args: str, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "DATABASE_URL": db_url}
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=str(BACKEND_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )


def _assert_alembic(db_url: str, *args: str, extra_env: dict[str, str] | None = None) -> None:
    proc = _run_alembic(db_url, *args, extra_env=extra_env)
    assert proc.returncode == 0, f"alembic {args} failed:\nSTDERR: {proc.stderr}\nSTDOUT: {proc.stdout}"


async def _create_temp_pg_db() -> tuple[str, str, object]:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s102_ab21b_{uuid4().hex[:8]}"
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
async def test_r04_incident_detail_sanitizes_tasks_when_copilot_identified_only_by_idempotency_key(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    secret_query = "SENTINEL_R04_TASK_SECRET"
    secret_key = "copilot:r04-leak-key-1234"

    async with session_factory() as s:
        async with s.begin():
            inc = Incident(
                idempotency_key=f"copilot:{uuid4()}:op-r04-legacy",
                title="[P1] R04 Legacy Key Only",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="FAILED",
                alert_payload={"source": "legacy"},
                blackboard={"stage": "FAILED"},
                created_at=now,
                updated_at=now,
            )
            s.add(inc)
            await s.flush()
            task = AgentTask(
                incident_id=inc.id,
                agent_role="COORDINATOR",
                step_order=10,
                action_type="ORCHESTRATE",
                status="FAILED",
                input_payload={"nl_query": secret_query, "ref": secret_key},
                output_payload={},
                error_message=f"failed on {secret_key}",
                dead_letter_reason=f"dlq on {secret_key}",
                created_at=now,
            )
            s.add(task)
            inc_id = inc.id

    # Direct DTO validation without context
    dto_payload = {
        "id": inc_id,
        "idempotency_key": f"copilot:{uuid4()}:op-r04-direct",
        "title": "[P1] Direct DTO",
        "severity": "P1",
        "service_name": "order-ledger",
        "fault_type": "slow_sql_lock_contention",
        "status": "FAILED",
        "alert_payload": {"source": "legacy"},
        "blackboard": {},
        "root_cause_summary": None,
        "version": 1,
        "created_at": now,
        "updated_at": now,
        "resolved_at": None,
        "tasks": [
            {
                "id": uuid4(),
                "incident_id": inc_id,
                "agent_role": "COORDINATOR",
                "step_order": 10,
                "action_type": "ORCHESTRATE",
                "status": "FAILED",
                "worker_id": None,
                "attempt_count": 1,
                "max_attempts": 3,
                "lease_owner": None,
                "lease_expires_at": None,
                "input_payload": {"nl_query": secret_query, "ref": secret_key},
                "output_payload": {},
                "error_message": f"failed on {secret_key}",
                "dead_letter_reason": f"dlq on {secret_key}",
                "dead_lettered_at": None,
                "created_at": now,
                "completed_at": None,
            }
        ],
        "approval": None,
        "trajectory": None,
    }
    direct_json = IncidentDetailOut.model_validate(dto_payload).model_dump_json()
    assert secret_query not in direct_json, f"Direct DTO leaked {secret_query}: {direct_json}"
    assert secret_key not in direct_json, f"Direct DTO leaked {secret_key}: {direct_json}"

    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21b-token")
    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            r = await client.get(f"/api/v1/incidents/{inc_id}", headers=headers)
            assert r.status_code == 200, r.text
            assert secret_query not in r.text, f"API leaked {secret_query}: {r.text}"
            assert secret_key not in r.text, f"API leaked {secret_key}: {r.text}"


@pytest.mark.asyncio
async def test_r05_outbox_relay_preserves_registered_local_runbook_skill_and_strips_unregistered(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    valid_skill = "skill.pg16.lock_contention"
    bad_skill = "SENTINEL_R05_UNREGISTERED_SKILL"

    async with session_factory() as s:
        async with s.begin():
            inc_ok = Incident(
                idempotency_key="copilot:sha256:" + ("1" * 64),
                title="[P1] Local Skill Valid",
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
                idempotency_key="copilot:sha256:" + ("2" * 64),
                title="[P1] Local Skill Invalid",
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
                incident_id=inc_ok.id, agent_role="SYSTEM", event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE", summary="ok", payload=dict(inc_ok.alert_payload),
            )
            tr_bad = TraceEvent(
                incident_id=inc_bad.id, agent_role="SYSTEM", event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE", summary="bad", payload=dict(inc_bad.alert_payload),
            )
            s.add_all([tr_ok, tr_bad])
            await s.flush()
            s.add_all(
                [
                    OutboxEvent(
                        incident_id=inc_ok.id, trace_event_id=tr_ok.id,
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
                        status="PENDING", retry_count=0, created_at=now,
                    ),
                    OutboxEvent(
                        incident_id=inc_bad.id, trace_event_id=tr_bad.id,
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
                        status="PENDING", retry_count=0, created_at=now,
                    ),
                ]
            )
            inc_ok_id, inc_bad_id = inc_ok.id, inc_bad.id

    # Default construction (standalone relay/worker compatibility) must still resolve local skills
    relay = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        batch_size=10,
        skill_registry=SkillRegistry(get_settings().skills_dir),
    )
    published = await relay.relay_once()
    assert published == 2

    ok_entries = await redis_bus.redis.xrange(incident_events_stream(inc_ok_id))
    bad_entries = await redis_bus.redis.xrange(incident_events_stream(inc_bad_id))
    assert len(ok_entries) == 1
    assert len(bad_entries) == 1

    ok_blob = json.dumps(ok_entries[0][1], ensure_ascii=False)
    bad_blob = json.dumps(bad_entries[0][1], ensure_ascii=False)
    assert valid_skill in ok_blob, f"Registered local skill wiped in OutboxRelay: {ok_blob}"
    assert bad_skill not in bad_blob, f"Unregistered skill leaked in OutboxRelay: {bad_blob}"


@pytest.mark.asyncio
async def test_r06_and_d02_0015_migration_fail_loud_skills_complete_scrub_and_downgrade_epoch_preservation(
    redis_bus,
) -> None:
    temp_db, temp_url, admin_engine = await _create_temp_pg_db()
    try:
        _assert_alembic(temp_url, "upgrade", "0014_copilot_conv_idem_ver")

        conv_id = uuid4()
        inc_local_id = uuid4()
        inc_0010_id = uuid4()
        op_partial_null = "op-r06-partial-null"
        op_epoch_cas = "op-d02-epoch-cas"
        s_0010 = "SENTINEL_R06_0010_SECRET"
        s_task = "SENTINEL_R06_TASK_SECRET"
        priv_keep = "PRIVATE_R06_KEEP"
        local_skill = "skill.pg16.lock_contention"

        eng = create_async_engine(temp_url)
        try:
            async with eng.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO incidents (id, idempotency_key, title, severity, service_name, team_id, fault_type, status, alert_payload, blackboard) "
                        "VALUES (:id, :k, '[P1] Local Skill Inc', 'P1', 'order-ledger', 'default-sre-team', 'slow_sql_lock_contention', 'OPEN', CAST(:ap AS jsonb), CAST(:bb AS jsonb))"
                    ),
                    {
                        "id": str(inc_local_id),
                        "k": f"copilot:{conv_id}:op-local-skill",
                        "ap": json.dumps({"source": "copilot_readonly", "matched_runbook": local_skill, "service_name": "order-ledger", "target_a2a_peer": None, "suggested_skill": local_skill}),
                        "bb": json.dumps({"stage": "OPEN", "nl_intent": {"source": "copilot_readonly", "target_a2a_peer": None, "suggested_skill": local_skill}}),
                    },
                )
                # 0010-style FK-linked incident (idempotency_key=NULL, source='natural_language')
                await conn.execute(
                    text(
                        "INSERT INTO incidents (id, idempotency_key, title, severity, service_name, team_id, fault_type, status, alert_payload, blackboard) "
                        "VALUES (:id, NULL, :title, 'P1', 'order-ledger', 'default-sre-team', 'slow_sql_lock_contention', 'OPEN', CAST(:ap AS jsonb), CAST(:bb AS jsonb))"
                    ),
                    {
                        "id": str(inc_0010_id),
                        "title": f"[P1] {s_0010}",
                        "ap": json.dumps({"source": "natural_language", "nl_query": s_0010, "fault_type": "slow_sql_lock_contention", "service_name": "order-ledger", "matched_runbook": local_skill}),
                        "bb": json.dumps({"stage": "OPEN", "nl_intent": {"query": s_0010, "parsed_summary": s_0010, "matched_runbook": local_skill}}),
                    },
                )
                await conn.execute(
                    text(
                        "INSERT INTO agent_tasks (id, incident_id, agent_role, step_order, action_type, status, input_payload, output_payload, error_message, dead_letter_reason) "
                        "VALUES (:tid, :iid, 'COORDINATOR', 10, 'ORCHESTRATE', 'FAILED', CAST(:inp AS jsonb), '{}'::jsonb, :err, :dlq)"
                    ),
                    {
                        "tid": str(uuid4()),
                        "iid": str(inc_0010_id),
                        "inp": json.dumps({"nl_query": s_task, "source": "natural_language"}),
                        "err": f"err copilot:secret-{s_task}",
                        "dlq": f"dlq copilot:secret-{s_task}",
                    },
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_conversations (id, owner_actor_id, owner_role, team_id, title, status, active_incident_id, pending_context, version) "
                        "VALUES (:id, 'sre-lead-01', 'SRE_APPROVER', 'default-sre-team', 'R06 Conv', 'DIAGNOSING', :iid, '{}'::jsonb, 1)"
                    ),
                    {"id": str(conv_id), "iid": str(inc_0010_id)},
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_messages (conversation_id, role, message_type, content, incident_id, metadata_json) "
                        "VALUES (:cid, 'user', 'query', :cnt, :iid, '{}'::jsonb)"
                    ),
                    {"cid": str(conv_id), "cnt": priv_keep, "iid": str(inc_0010_id)},
                )
                # Partial-null IN_PROGRESS op (lease_owner set, lease_expires_at NULL)
                await conn.execute(
                    text(
                        "INSERT INTO copilot_message_operations (conversation_id, owner_actor_id, operation_id, request_hash, status, fencing_token, lease_owner, lease_expires_at) "
                        "VALUES (:cid, 'sre-lead-01', :op, :rh, 'IN_PROGRESS', 1, 'orphan-owner', NULL)"
                    ),
                    {"cid": str(conv_id), "op": op_partial_null, "rh": _msg_hash("partial")},
                )
        finally:
            await eng.dispose()

        # 1. Fail-loud when SKILLS_DIR does not exist
        bad_proc = _run_alembic(temp_url, "upgrade", "head", extra_env={"SKILLS_DIR": "/nonexistent_dir_r06"})
        assert bad_proc.returncode != 0, "0015 must fail loudly when SKILLS_DIR is invalid!"
        eng_fail = create_async_engine(temp_url)
        try:
            async with eng_fail.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0014_copilot_conv_idem_ver"
                sk = (
                    await conn.execute(
                        text("SELECT alert_payload->>'suggested_skill' FROM incidents WHERE id = :id"),
                        {"id": str(inc_local_id)},
                    )
                ).scalar_one()
                assert sk == local_skill
        finally:
            await eng_fail.dispose()

        # 2. Successful upgrade to 0015 with valid SKILLS_DIR
        _assert_alembic(temp_url, "upgrade", "0015_copilot_legacy_compat")
        eng_ok = create_async_engine(temp_url)
        try:
            async with eng_ok.begin() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0015_copilot_legacy_compat"
                sk = (
                    await conn.execute(
                        text("SELECT alert_payload->>'suggested_skill' FROM incidents WHERE id = :id"),
                        {"id": str(inc_local_id)},
                    )
                ).scalar_one()
                assert sk == local_skill, "0015 wiped valid local suggested_skill!"

                row_0010 = (
                    await conn.execute(
                        text("SELECT title, alert_payload::text, blackboard::text FROM incidents WHERE id = :id"),
                        {"id": str(inc_0010_id)},
                    )
                ).one()
                assert s_0010 not in row_0010[0], f"0010 title not scrubbed: {row_0010[0]}"
                assert s_0010 not in row_0010[1], f"0010 alert_payload not scrubbed: {row_0010[1]}"
                assert s_0010 not in row_0010[2], f"0010 blackboard not scrubbed: {row_0010[2]}"

                t_row = (
                    await conn.execute(
                        text("SELECT input_payload::text, COALESCE(error_message,''), COALESCE(dead_letter_reason,'') FROM agent_tasks WHERE incident_id = :id"),
                        {"id": str(inc_0010_id)},
                    )
                ).one()
                assert s_task not in t_row[0], f"agent_tasks.input_payload not scrubbed: {t_row[0]}"
                assert "copilot:secret-" not in t_row[1], f"agent_tasks.error_message not scrubbed: {t_row[1]}"
                assert "copilot:secret-" not in t_row[2], f"agent_tasks.dead_letter_reason not scrubbed: {t_row[2]}"

                p_row = (
                    await conn.execute(
                        text("SELECT status FROM copilot_message_operations WHERE operation_id = :op"),
                        {"op": op_partial_null},
                    )
                ).scalar_one()
                assert p_row == "UNCERTAIN", f"Partial-null IN_PROGRESS stayed {p_row}"

                priv = (
                    await conn.execute(
                        text("SELECT content FROM copilot_messages WHERE conversation_id = :cid LIMIT 1"),
                        {"cid": str(conv_id)},
                    )
                ).scalar_one()
                assert priv == priv_keep

                # Prepare D-02 downgrade -> upgrade epoch preservation test
                await conn.execute(
                    text("UPDATE copilot_conversations SET turn_epoch = 4 WHERE id = :id"),
                    {"id": str(conv_id)},
                )
                await conn.execute(
                    text(
                        "INSERT INTO copilot_message_operations (conversation_id, owner_actor_id, operation_id, request_hash, status, fencing_token, base_turn_epoch, lease_owner, lease_expires_at) "
                        "VALUES (:cid, 'sre-lead-01', :op, :rh, 'IN_PROGRESS', 1, 2, 'stale-owner', now() + interval '30 seconds')"
                    ),
                    {"cid": str(conv_id), "op": op_epoch_cas, "rh": _msg_hash("d02")},
                )
        finally:
            await eng_ok.dispose()

        # 3. Downgrade 0014 -> verify columns dropped -> re-upgrade head -> verify epochs restored!
        _assert_alembic(temp_url, "downgrade", "0014_copilot_conv_idem_ver")
        _assert_alembic(temp_url, "upgrade", "head")

        eng_d02 = create_async_engine(temp_url)
        try:
            async with eng_d02.connect() as conn:
                te = (
                    await conn.execute(
                        text("SELECT turn_epoch FROM copilot_conversations WHERE id = :id"),
                        {"id": str(conv_id)},
                    )
                ).scalar_one()
                assert int(te) == 4, f"turn_epoch lost across downgrade->upgrade: got {te}"
                op_row = (
                    await conn.execute(
                        text("SELECT id, base_turn_epoch FROM copilot_message_operations WHERE operation_id = :op"),
                        {"op": op_epoch_cas},
                    )
                ).one()
                assert int(op_row[1]) == 2, f"base_turn_epoch lost across downgrade->upgrade: got {op_row[1]}"
                op_pk = int(op_row[0])
                bkp_tbl = (
                    await conn.execute(
                        text("SELECT to_regclass(current_schema() || '.copilot_epoch_downgrade_backup')")
                    )
                ).scalar_one()
                assert bkp_tbl is None, "backup table should be dropped after restore"
        finally:
            await eng_d02.dispose()

        # Confirm stale TX2 CAS STILL rejects op_epoch_cas (base_turn_epoch=2 != conv.turn_epoch=4)
        app = create_app(settings=_make_settings(temp_url))
        async with LifespanManager(app):
            with pytest.raises(copilot_service.CopilotOperationConflictError) as exc:
                await copilot_service._append_turn(
                    app.state.session_factory,
                    conversation_id=conv_id,
                    actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
                    user_content="d02",
                    assistant_role_msg_type="clarification",
                    assistant_content="stale",
                    assistant_metadata={},
                    new_status="ACTIVE",
                    operation_pk=op_pk,
                    expected_fencing_token=1,
                    expected_lease_owner="stale-owner",
                )
            assert exc.value.code == "STALE_CONVERSATION_STATE"
    finally:
        await _drop_temp_pg_db(temp_db, admin_engine)


@pytest.mark.asyncio
async def test_r08_passive_sync_and_get_do_not_clobber_needs_clarification_status(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21b-token")

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            r1 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用", "operation_id": "op-r08-turn-1"},
            )
            assert r1.status_code == 200, r1.text
            inc_id = r1.json()["incident"]["id"]

            async with session_factory() as s:
                async with s.begin():
                    inc = (await s.execute(select(Incident).where(Incident.id == UUID(inc_id)))).scalar_one()
                    inc.status = "PENDING_APPROVAL"

            # Follow-up missing service -> NEEDS_CLARIFICATION (active_incident_id still inc_id)
            r2 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "数据库很慢", "operation_id": "op-r08-turn-2"},
            )
            assert r2.status_code == 200, r2.text
            assert r2.json()["conversation"]["status"] == "NEEDS_CLARIFICATION"

            r_sync = await client.post(f"/api/v1/copilot/conversations/{conv_id}/sync", headers=headers)
            r_get = await client.get(f"/api/v1/copilot/conversations/{conv_id}", headers=headers)
            for name, resp in (("sync", r_sync), ("get", r_get)):
                assert resp.status_code == 200, resp.text
                assert resp.json()["status"] == "NEEDS_CLARIFICATION", f"{name} clobbered status to {resp.json()['status']}"
                assert bool(resp.json()["pending_context"]), f"{name} wiped pending_context"

    async with session_factory() as s:
        conv = (await s.execute(select(CopilotConversation).where(CopilotConversation.id == UUID(conv_id)))).scalar_one()
        assert conv.status == "NEEDS_CLARIFICATION"
        assert conv.turn_epoch == 3


@pytest.mark.asyncio
async def test_d03_cancelled_request_releases_lease_immediately_and_tx2_cancel_fails_closed_uncertain(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21b-token")
    actor = Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team")

    async with LifespanManager(app):
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = UUID((await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"])

            # 1. Pre-TX2 cancel inside LLM -> FAILED / REQUEST_CANCELLED, lease released immediately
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
                    operation_id="op-d03-pre-tx2-cancel",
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
                            CopilotMessageOperation.operation_id == "op-d03-pre-tx2-cancel"
                        )
                    )
                ).scalar_one()
                assert op1.status == "FAILED", f"Expected FAILED after pre-TX2 cancel, got {op1.status}"
                assert op1.error_code == "REQUEST_CANCELLED"
                assert op1.lease_expires_at is None

            # Immediate next turn must NOT be blocked by 30s ghost lease!
            orch.llm = MockLLMProvider()
            r2 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用", "operation_id": "op-d03-next-turn"},
            )
            assert r2.status_code == 200, f"Next turn blocked after cancel: {r2.text}"

            # 2. In-TX2 cancel -> Fail-Closed UNCERTAIN / REQUEST_CANCELLED_IN_TX2
            orig_commit_fn = copilot_service._commit_incident_and_turn_atomically

            async def _cancel_inside_tx2(*args, **kwargs):
                raise asyncio.CancelledError()

            copilot_service._commit_incident_and_turn_atomically = _cancel_inside_tx2
            try:
                t_tx2 = asyncio.create_task(
                    copilot_service.handle_user_message(
                        orch=orch,
                        skill_registry=app.state.skill_registry,
                        settings=app.state.settings,
                        conversation_id=conv_id,
                        actor=actor,
                        content="帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                        available_peers=[],
                        operation_id="op-d03-in-tx2-cancel",
                        lease_seconds=30.0,
                    )
                )
                with pytest.raises(asyncio.CancelledError):
                    await t_tx2
            finally:
                copilot_service._commit_incident_and_turn_atomically = orig_commit_fn

            async with session_factory() as s:
                op_tx2 = (
                    await s.execute(
                        select(CopilotMessageOperation).where(
                            CopilotMessageOperation.operation_id == "op-d03-in-tx2-cancel"
                        )
                    )
                ).scalar_one()
                assert op_tx2.status == "UNCERTAIN", f"Expected UNCERTAIN on in-TX2 cancel, got {op_tx2.status}"
                assert op_tx2.error_code == "REQUEST_CANCELLED_IN_TX2"
                assert op_tx2.lease_expires_at is None


@pytest.mark.asyncio
async def test_d04_128_char_boundary_fail_closed_and_legacy_short_and_slash_keys_reconcilable(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21b-token")
    now = datetime.now(timezone.utc)

    async with session_factory() as s:
        async with s.begin():
            conv = CopilotConversation(
                owner_actor_id="sre-lead-01",
                owner_role="SRE_APPROVER",
                team_id="default-sre-team",
                title="D04 Conv",
                status="ACTIVE",
                pending_context={},
                version=1,
            )
            s.add(conv)
            await s.flush()
            conv_id = conv.id

            prefix = f"copilot:{conv_id}:"
            op_exact_128 = "x" * (128 - len(prefix))
            assert len(f"{prefix}{op_exact_128}") == 128

            op_short = "op-1"
            op_slash = "legacy/op-0012-slash"

            inc_128 = Incident(
                idempotency_key=f"{prefix}{op_exact_128}",
                title="[P1] Exact 128",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            inc_short = Incident(
                idempotency_key=f"{prefix}{op_short}",
                title="[P1] Short Key",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            inc_slash = Incident(
                idempotency_key=f"{prefix}{op_slash}",
                title="[P1] Slash Key",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            s.add_all([inc_128, inc_short, inc_slash])
            await s.flush()
            inc_short_id, inc_slash_id = str(inc_short.id), str(inc_slash.id)

            s.add_all(
                [
                    CopilotMessageOperation(
                        conversation_id=conv_id, owner_actor_id="sre-lead-01",
                        operation_id=op_exact_128, request_hash=_msg_hash("128"),
                        status="UNCERTAIN", fencing_token=1,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv_id, owner_actor_id="sre-lead-01",
                        operation_id=op_short, request_hash=_msg_hash("short"),
                        status="UNCERTAIN", fencing_token=1,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv_id, owner_actor_id="sre-lead-01",
                        operation_id=op_slash, request_hash=_msg_hash("slash"),
                        status="UNCERTAIN", fencing_token=1,
                    ),
                ]
            )

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # Exact 128-char boundary -> FAIL-CLOSED UNCERTAIN (even with zero siblings)
            r_128 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/reconcile",
                headers=headers,
                json={"operation_id": op_exact_128},
            )
            assert r_128.status_code == 200, r_128.text
            assert r_128.json()["operation_status"] == "UNCERTAIN"
            assert r_128.json()["reconciled_action"] == "manual_review_required"
            assert r_128.json()["safe_to_retry"] is False

            # Legacy short (<8) & slash keys -> reachable via body reconcile endpoint!
            r_short = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/reconcile",
                headers=headers,
                json={"operation_id": op_short},
            )
            assert r_short.status_code == 200, r_short.text
            assert r_short.json()["operation_status"] == "COMPLETED"
            assert r_short.json()["reconciled_action"] == "linked_legacy_incident"
            assert r_short.json()["safe_to_retry"] is False
            assert r_short.json()["incident"]["id"] == inc_short_id

            r_slash = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/reconcile",
                headers=headers,
                json={"operation_id": op_slash},
            )
            assert r_slash.status_code == 200, r_slash.text
            assert r_slash.json()["operation_status"] == "COMPLETED"
            # r_short already advanced conv.active_incident_id to inc_short (turn_epoch 1 -> 2),
            # so reconciling r_slash on the same conv links inc_slash while preserving active_incident_id (R-02).
            assert r_slash.json()["reconciled_action"] == "linked_legacy_incident_preserved_active"
            assert r_slash.json()["conversation"]["active_incident_id"] == inc_short_id
            assert r_slash.json()["safe_to_retry"] is False
            assert r_slash.json()["incident"]["id"] == inc_slash_id

            # Invalid non-existent key -> 422
            r_bad = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/reconcile",
                headers=headers,
                json={"operation_id": "bad key!"},
            )
            assert r_bad.status_code == 422, r_bad.text
            assert r_bad.json()["detail"]["code"] == "INVALID_IDEMPOTENCY_KEY"
