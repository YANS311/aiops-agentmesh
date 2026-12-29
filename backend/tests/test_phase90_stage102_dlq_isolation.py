"""Phase 9.0 Stage 1.0.2 Batch 3: P1-6 DLQ Cross-Team Isolation & Fail-Closed Orphan Checks.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

from datetime import datetime, timezone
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
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.db.models import AgentTask, Incident, OutboxEvent, TraceEvent
from app.main import create_app
from app.observability.metrics import render_prometheus_metrics

BACKEND_ROOT = Path(__file__).resolve().parents[1]


def _make_settings(db_url: str | None = None) -> Settings:
    base = get_settings()
    return Settings(
        database_url=db_url or base.test_database_url,
        redis_url=base.test_redis_url,
        llm_provider="mock",
        tool_execution_mode="mock",
        enable_live_remediation=False,
        enable_fault_injection=True,
        embedded_workers=False,
        auto_init_db=False,
        rbac_viewer_token="viewer-p90s102-b3-token",
        rbac_approver_token="alpha-approver-b3-token",
    )


class _DualTeamAuthProvider:
    async def authenticate(self, token: str) -> Actor | None:
        if token == "alpha-approver-b3-token":
            return Actor(actor_id="alpha-lead", role=Role.SRE_APPROVER, team_id="team-alpha")
        if token == "beta-approver-b3-token":
            return Actor(actor_id="beta-lead", role=Role.SRE_APPROVER, team_id="team-beta")
        if token == "viewer-p90s102-b3-token":
            return Actor(actor_id="alpha-viewer", role=Role.VIEWER, team_id="team-alpha")
        return None


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def _seed_incident_with_dlq(
    session_factory,
    *,
    team_id: str,
    title: str,
    dead_letter_task: bool = True,
    dead_letter_outbox: bool = True,
    task_input_payload: dict | None = None,
    alert_payload: dict | None = None,
) -> tuple[UUID, UUID, int, int]:
    now = datetime.now(timezone.utc)
    async with session_factory() as sess:
        async with sess.begin():
            inc = Incident(
                title=title,
                severity="P1",
                service_name="order-ledger",
                team_id=team_id,
                fault_type="slow_sql_lock_contention",
                status="FAILED" if dead_letter_task else "OPEN",
                alert_payload=alert_payload if alert_payload is not None else {"source": "manual"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            sess.add(inc)
            await sess.flush()
            trace = TraceEvent(
                incident_id=inc.id,
                agent_role="SYSTEM",
                event_type="ALERT_INJECTED",
                risk_tier="NONE",
                summary=f"seeded {title}",
                payload={"team": team_id},
            )
            sess.add(trace)
            await sess.flush()
            task = AgentTask(
                incident_id=inc.id,
                agent_role="COORDINATOR",
                step_order=10,
                action_type="ORCHESTRATE",
                status="DEAD_LETTER" if dead_letter_task else "QUEUED",
                input_payload=task_input_payload or {},
                attempt_count=3 if dead_letter_task else 0,
                error_message="boom" if dead_letter_task else None,
                dead_letter_reason="Exhausted retries" if dead_letter_task else None,
                dead_lettered_at=now if dead_letter_task else None,
                created_at=now,
            )
            outbox = OutboxEvent(
                incident_id=inc.id,
                trace_event_id=trace.id,
                event_type="ALERT_INJECTED",
                payload={"event_type": "ALERT_INJECTED"},
                status="DEAD_LETTER" if dead_letter_outbox else "PUBLISHED",
                retry_count=5 if dead_letter_outbox else 0,
                last_error="relay boom" if dead_letter_outbox else None,
                dead_letter_reason="Exhausted retries" if dead_letter_outbox else None,
                dead_lettered_at=now if dead_letter_outbox else None,
                created_at=now,
            )
            sess.add_all([task, outbox])
            await sess.flush()
            return inc.id, task.id, outbox.id, trace.id


@pytest.mark.asyncio
async def test_p1_6_dual_team_same_role_dlq_list_pagination_detail_and_replay_isolation(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    a1_inc, a1_task, a1_outbox, _ = await _seed_incident_with_dlq(
        session_factory, team_id="team-alpha", title="Alpha 1"
    )
    a2_inc, a2_task, a2_outbox, _ = await _seed_incident_with_dlq(
        session_factory, team_id="team-alpha", title="Alpha 2"
    )
    a_live_inc, a_live_task, a_live_outbox, _ = await _seed_incident_with_dlq(
        session_factory,
        team_id="team-alpha",
        title="Alpha Non-DLQ",
        dead_letter_task=False,
        dead_letter_outbox=False,
    )
    b1_inc, b1_task, b1_outbox, _ = await _seed_incident_with_dlq(
        session_factory, team_id="team-beta", title="Beta 1"
    )

    app = create_app(settings=_make_settings())
    alpha_h = _auth("alpha-approver-b3-token")
    beta_h = _auth("beta-approver-b3-token")

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            # 1. List / total / pagination strictly team-scoped
            r_alpha = await client.get("/api/v1/reliability/dlq", headers=alpha_h)
            assert r_alpha.status_code == 200
            alpha_body = r_alpha.json()
            assert alpha_body["total"] == 4
            assert alpha_body["quarantined_orphan_count"] == 0
            assert {it["incident_id"] for it in alpha_body["items"]} == {str(a1_inc), str(a2_inc)}

            p1 = (await client.get("/api/v1/reliability/dlq?limit=2&offset=0", headers=alpha_h)).json()
            p2 = (await client.get("/api/v1/reliability/dlq?limit=2&offset=2", headers=alpha_h)).json()
            assert p1["total"] == 4 and len(p1["items"]) == 2
            assert p2["total"] == 4 and len(p2["items"]) == 2
            assert {i["item_id"] for i in p1["items"]}.isdisjoint({i["item_id"] for i in p2["items"]})

            alpha_tasks = (await client.get("/api/v1/reliability/dlq?item_type=task", headers=alpha_h)).json()
            alpha_outboxes = (await client.get("/api/v1/reliability/dlq?item_type=outbox", headers=alpha_h)).json()
            assert alpha_tasks["total"] == 2 and alpha_outboxes["total"] == 2

            r_beta = await client.get("/api/v1/reliability/dlq", headers=beta_h)
            assert r_beta.status_code == 200
            beta_body = r_beta.json()
            assert beta_body["total"] == 2
            assert beta_body["quarantined_orphan_count"] == 0
            assert {it["incident_id"] for it in beta_body["items"]} == {str(b1_inc)}

            # 2. Detail endpoint: same-team 200, cross-team / non-DLQ / nonexistent identical 404
            assert (await client.get(f"/api/v1/reliability/dlq/task/{a1_task}", headers=alpha_h)).status_code == 200
            assert (await client.get(f"/api/v1/reliability/dlq/outbox/{a1_outbox}", headers=alpha_h)).status_code == 200
            for url in (
                f"/api/v1/reliability/dlq/task/{a1_task}",
                f"/api/v1/reliability/dlq/outbox/{a1_outbox}",
                f"/api/v1/reliability/dlq/task/{a_live_task}",
                f"/api/v1/reliability/dlq/outbox/{a_live_outbox}",
                f"/api/v1/reliability/dlq/task/{uuid4()}",
                "/api/v1/reliability/dlq/outbox/999999999",
            ):
                resp = await client.get(url, headers=beta_h)
                assert resp.status_code == 404, f"Expected 404 for {url}, got {resp.status_code}"
                assert resp.json()["detail"] == "DLQ item not found"

            # 3. Replay endpoint: cross-team / non-DLQ / nonexistent ALL return identical 404 (no enumeration)
            async with session_factory() as sess:
                traces_before_a1 = int(
                    (await sess.execute(select(func.count(TraceEvent.id)).where(TraceEvent.incident_id == a1_inc))).scalar_one()
                )
            for url in (
                f"/api/v1/reliability/dlq/task/{a1_task}/replay",
                f"/api/v1/reliability/dlq/outbox/{a1_outbox}/replay",
                f"/api/v1/reliability/dlq/task/{a_live_task}/replay",
                f"/api/v1/reliability/dlq/outbox/{a_live_outbox}/replay",
                f"/api/v1/reliability/dlq/task/{uuid4()}/replay",
                "/api/v1/reliability/dlq/outbox/999999999/replay",
            ):
                resp = await client.post(url, headers=beta_h)
                assert resp.status_code == 404, f"Expected 404 for {url}, got {resp.status_code}: {resp.text}"
                assert resp.json()["detail"] == "DLQ item not found"

            # Verify team-alpha rows & trace count are 100% UNCHANGED after unauthorized replay attempts
            async with session_factory() as sess:
                t_a1 = (await sess.execute(select(AgentTask).where(AgentTask.id == a1_task))).scalar_one()
                o_a1 = (await sess.execute(select(OutboxEvent).where(OutboxEvent.id == a1_outbox))).scalar_one()
                traces_after_a1 = int(
                    (await sess.execute(select(func.count(TraceEvent.id)).where(TraceEvent.incident_id == a1_inc))).scalar_one()
                )
                assert t_a1.status == "DEAD_LETTER" and t_a1.attempt_count == 3 and t_a1.dead_lettered_at is not None
                assert o_a1.status == "DEAD_LETTER" and o_a1.retry_count == 5 and o_a1.dead_lettered_at is not None
                assert traces_after_a1 == traces_before_a1

            # 4. Authorized same-team replays succeed without touching the other team
            assert (await client.post(f"/api/v1/reliability/dlq/task/{a1_task}/replay", headers=alpha_h)).status_code == 200
            assert (await client.post(f"/api/v1/reliability/dlq/outbox/{a1_outbox}/replay", headers=alpha_h)).status_code == 200
            async with session_factory() as sess:
                t_b1 = (await sess.execute(select(AgentTask).where(AgentTask.id == b1_task))).scalar_one()
                o_b1 = (await sess.execute(select(OutboxEvent).where(OutboxEvent.id == b1_outbox))).scalar_one()
                assert t_b1.status == "DEAD_LETTER" and t_b1.attempt_count == 3
                assert o_b1.status == "DEAD_LETTER" and o_b1.retry_count == 5

            assert (await client.post(f"/api/v1/reliability/dlq/task/{b1_task}/replay", headers=beta_h)).status_code == 200
            assert (await client.post(f"/api/v1/reliability/dlq/outbox/{b1_outbox}/replay", headers=beta_h)).status_code == 200
            async with session_factory() as sess:
                assert (await sess.execute(select(AgentTask).where(AgentTask.id == a2_task))).scalar_one().status == "DEAD_LETTER"
                assert (await sess.execute(select(OutboxEvent).where(OutboxEvent.id == a2_outbox))).scalar_one().status == "DEAD_LETTER"
                assert (await sess.execute(select(AgentTask).where(AgentTask.id == a_live_task))).scalar_one().status == "QUEUED"
                assert (await sess.execute(select(OutboxEvent).where(OutboxEvent.id == a_live_outbox))).scalar_one().status == "PUBLISHED"
                assert (await sess.execute(select(Incident).where(Incident.id == a_live_inc))).scalar_one().team_id == "team-alpha"


@pytest.mark.asyncio
async def test_p1_6_anomalous_empty_team_and_mismatched_linkage_fail_closed_not_masked(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    # Case A: Incident with empty/blank team_id -> 2 anomalous DLQ items (task + outbox)
    _, empty_task, empty_outbox, _ = await _seed_incident_with_dlq(
        session_factory, team_id="", title="Empty Team"
    )
    # Case B: AgentTask on team-alpha Incident with conflicting embedded team_id=team-beta
    _, mismatch_task, _, _ = await _seed_incident_with_dlq(
        session_factory,
        team_id="team-alpha",
        title="Task Payload Team Mismatch",
        dead_letter_task=True,
        dead_letter_outbox=False,
        task_input_payload={"team_id": "team-beta"},
    )
    # Case C: OutboxEvent on team-alpha Incident pointing to a TraceEvent belonging to team-beta Incident!
    beta_inc_c, _, _, _ = await _seed_incident_with_dlq(
        session_factory,
        team_id="team-beta",
        title="Beta Trace Owner",
        dead_letter_task=False,
        dead_letter_outbox=False,
    )
    now = datetime.now(timezone.utc)
    async with session_factory() as sess:
        async with sess.begin():
            unlinked_beta_trace = TraceEvent(
                incident_id=beta_inc_c,
                agent_role="SYSTEM",
                event_type="DIAGNOSIS_STEP",
                risk_tier="NONE",
                summary="beta-owned trace without outbox",
                payload={"team": "team-beta"},
            )
            inc_a = Incident(
                title="Alpha Outbox Mismatch",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "manual"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            sess.add_all([unlinked_beta_trace, inc_a])
            await sess.flush()
            bad_outbox = OutboxEvent(
                incident_id=inc_a.id,
                trace_event_id=unlinked_beta_trace.id,
                event_type="ALERT_INJECTED",
                payload={"event_type": "ALERT_INJECTED"},
                status="DEAD_LETTER",
                retry_count=5,
                dead_letter_reason="Cross-incident trace linkage anomaly",
                dead_lettered_at=now,
                created_at=now,
            )
            sess.add(bad_outbox)
            await sess.flush()
            bad_outbox_id = bad_outbox.id

    app = create_app(settings=_make_settings())
    alpha_h = _auth("alpha-approver-b3-token")
    beta_h = _auth("beta-approver-b3-token")

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            for hdrs in (alpha_h, beta_h):
                r = await client.get("/api/v1/reliability/dlq", headers=hdrs)
                assert r.status_code == 200
                body = r.json()
                assert body["total"] == 0
                assert body["items"] == []
                assert body["quarantined_orphan_count"] >= 4, f"Anomalous DLQ rows were masked: {body}"

            for kind, ident in (
                ("task", str(empty_task)),
                ("outbox", str(empty_outbox)),
                ("task", str(mismatch_task)),
                ("outbox", str(bad_outbox_id)),
            ):
                assert (await client.get(f"/api/v1/reliability/dlq/{kind}/{ident}", headers=alpha_h)).status_code == 404
                rep = await client.post(f"/api/v1/reliability/dlq/{kind}/{ident}/replay", headers=alpha_h)
                assert rep.status_code == 404
                assert rep.json()["detail"] == "DLQ item not found"

    metrics_bytes, _ = render_prometheus_metrics()
    metrics_text = metrics_bytes.decode("utf-8")
    assert 'reason="DLQ_ORPHAN_OR_BROKEN_OWNERSHIP"' in metrics_text

    async with session_factory() as sess:
        assert (await sess.execute(select(AgentTask).where(AgentTask.id == empty_task))).scalar_one().status == "DEAD_LETTER"
        assert (await sess.execute(select(OutboxEvent).where(OutboxEvent.id == empty_outbox))).scalar_one().status == "DEAD_LETTER"
        assert (await sess.execute(select(AgentTask).where(AgentTask.id == mismatch_task))).scalar_one().status == "DEAD_LETTER"
        assert (await sess.execute(select(OutboxEvent).where(OutboxEvent.id == bad_outbox_id))).scalar_one().status == "DEAD_LETTER"


@pytest.mark.asyncio
async def test_p1_6_true_orphan_dlq_without_incident_fail_closed_on_isolated_pg16(
    redis_bus,
) -> None:
    """Drop FKs in an isolated temp PG16 DB to simulate historical orphan DLQ rows with nonexistent Incident."""
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s102_b3_{uuid4().hex[:8]}"
    admin_url = parsed.set(database="postgres")
    temp_url = parsed.set(database=temp_db)
    temp_url_str = temp_url.render_as_string(hide_password=False)

    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

        env = {**__import__("os").environ, "DATABASE_URL": temp_url_str}
        proc = subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=str(BACKEND_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 0, f"alembic upgrade head failed: {proc.stderr}\n{proc.stdout}"

        eng = create_async_engine(temp_url)
        missing_inc_id = uuid4()
        orphan_task_id = uuid4()
        try:
            async with eng.begin() as conn:
                # Drop FKs ONLY in this disposable temp DB to seed true historical orphan rows
                fk_rows = (
                    await conn.execute(
                        text(
                            "SELECT conrelid::regclass::text, conname FROM pg_constraint "
                            "WHERE contype='f' AND conrelid::regclass::text IN ('agent_tasks', 'outbox_events')"
                        )
                    )
                ).all()
                for tbl, cname in fk_rows:
                    await conn.execute(text(f'ALTER TABLE {tbl} DROP CONSTRAINT "{cname}"'))

                await conn.execute(
                    text(
                        "INSERT INTO agent_tasks (id, incident_id, agent_role, step_order, action_type, status, "
                        "input_payload, output_payload, attempt_count, max_attempts, dead_letter_reason, dead_lettered_at) "
                        "VALUES (:id, :inc_id, 'COORDINATOR', 10, 'ORCHESTRATE', 'DEAD_LETTER', "
                        "'{}'::jsonb, '{}'::jsonb, 3, 3, 'historical orphan', now())"
                    ),
                    {"id": str(orphan_task_id), "inc_id": str(missing_inc_id)},
                )
                orphan_outbox_id = (
                    await conn.execute(
                        text(
                            "INSERT INTO outbox_events (incident_id, trace_event_id, event_type, payload, status, "
                            "retry_count, dead_letter_reason, dead_lettered_at) "
                            "VALUES (:inc_id, 99999999, 'ALERT_INJECTED', '{}'::jsonb, 'DEAD_LETTER', "
                            "5, 'historical orphan outbox', now()) RETURNING id"
                        ),
                        {"inc_id": str(missing_inc_id)},
                    )
                ).scalar_one()

            app = create_app(settings=_make_settings(db_url=temp_url_str))
            alpha_h = _auth("alpha-approver-b3-token")
            async with LifespanManager(app):
                app.state.auth_provider = _DualTeamAuthProvider()
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    dlq = await client.get("/api/v1/reliability/dlq", headers=alpha_h)
                    assert dlq.status_code == 200
                    body = dlq.json()
                    assert body["total"] == 0
                    assert body["items"] == []
                    assert body["quarantined_orphan_count"] == 2

                    for url in (
                        f"/api/v1/reliability/dlq/task/{orphan_task_id}",
                        f"/api/v1/reliability/dlq/outbox/{orphan_outbox_id}",
                    ):
                        assert (await client.get(url, headers=alpha_h)).status_code == 404
                        rep = await client.post(f"{url}/replay", headers=alpha_h)
                        assert rep.status_code == 404
                        assert rep.json()["detail"] == "DLQ item not found"

            async with eng.connect() as conn:
                t_st = (
                    await conn.execute(text("SELECT status FROM agent_tasks WHERE id = :id"), {"id": str(orphan_task_id)})
                ).scalar_one()
                o_st = (
                    await conn.execute(text("SELECT status FROM outbox_events WHERE id = :id"), {"id": int(orphan_outbox_id)})
                ).scalar_one()
                assert t_st == "DEAD_LETTER"
                assert o_st == "DEAD_LETTER"
        finally:
            await eng.dispose()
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
async def test_p1_6_phase8_side_effect_and_write_stop_gates_preserved_for_same_team(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    alpha_h = _auth("alpha-approver-b3-token")

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        orch: AIOpsOrchestrator = app.state.orchestrator
        worker = AgentWorker(orch, worker_id="b3-phase8-worker")

        # 1. Executed side-effect gate still returns 409 for same team
        inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted", team_id="team-alpha")
        await worker.run_until_quiescent()
        await orch.approve_remediation(inc.id, approved_by="alpha-lead")
        await worker.run_until_quiescent()
        async with session_factory() as sess:
            async with sess.begin():
                exec_task = (
                    await sess.execute(
                        select(AgentTask).where(
                            AgentTask.incident_id == inc.id,
                            AgentTask.agent_role == "EXECUTOR",
                        )
                    )
                ).scalar_one()
                exec_task.status = "DEAD_LETTER"
                exec_task.dead_lettered_at = datetime.now(timezone.utc)
                exec_task_id = str(exec_task.id)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            r_side = await client.post(
                f"/api/v1/reliability/dlq/task/{exec_task_id}/replay", headers=alpha_h
            )
            assert r_side.status_code == 409
            assert r_side.json()["detail"]["code"] == "REPLAY_BLOCKED_SIDE_EFFECT_EXISTS"

            # 2. emergency_write_stop gate still blocks unexecuted EXECUTOR task replay for same team
            inc2 = await orch.inject_incident(fault_type="db_connection_pool_exhausted", team_id="team-alpha")
            await worker.run_until_quiescent()
            async with session_factory() as sess:
                async with sess.begin():
                    t2 = AgentTask(
                        incident_id=inc2.id,
                        agent_role="EXECUTOR",
                        step_order=99,
                        action_type="HIGH_RISK_WRITE",
                        status="DEAD_LETTER",
                        dead_lettered_at=datetime.now(timezone.utc),
                    )
                    sess.add(t2)
                    await sess.flush()
                    t2_id = str(t2.id)
                    await sess.execute(
                        text(
                            "UPDATE safety_write_controls SET enabled = TRUE, reason = 'b3 test stop', updated_by = 'alpha-lead' "
                            "WHERE control_key = 'emergency_write_stop'"
                        )
                    )

            r_ws = await client.post(
                f"/api/v1/reliability/dlq/task/{t2_id}/replay", headers=alpha_h
            )
            assert r_ws.status_code == 409
            async with session_factory() as sess:
                assert (await sess.execute(select(AgentTask).where(AgentTask.id == UUID(t2_id)))).scalar_one().status == "DEAD_LETTER"
