"""Phase 9.0 Stage 1.0.1 Batch C: Private Conversation / Shared Incident Data Boundary Tests (P0).

Covers:
  1. Alembic 0011 -> 0012 -> 0011 -> head (team_id columns & indexes on incidents and copilot_conversations)
  2. Sentinel leak test: private NL PII/notes stay strictly in private CopilotMessage; ZERO occurrences in
     Incident, AgentTask, TraceEvent, OutboxEvent, or any shared HTTP/SSE endpoint
  3. Same-team cross-user matrix (sre-lead-01 vs viewer-demo-01 in default-sre-team)
  4. Cross-team / cross-tenant negative test (team-beta actor gets 403 CROSS_TEAM_ACCESS_DENIED on all
     default-sre-team resources & empty list responses)
  5. Unauthenticated requests return 401 on every endpoint
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.db.models import AgentTask, CopilotMessage, Incident, OutboxEvent, TraceEvent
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
        rbac_viewer_token="viewer-p90c-token",
        rbac_approver_token="approver-p90c-token",
    )


class _MultiTeamTestAuthProvider:
    """Test-only multi-team token provider for cross-team negative assertions."""

    async def authenticate(self, token: str) -> Actor | None:
        if token == "approver-p90c-token":
            return Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team")
        if token == "viewer-p90c-token":
            return Actor(actor_id="viewer-demo-01", role=Role.VIEWER, team_id="default-sre-team")
        if token == "beta-approver-p90c-token":
            return Actor(actor_id="beta-lead-01", role=Role.SRE_APPROVER, team_id="team-beta")
        return None


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.asyncio
async def test_alembic_0012_incident_team_scope_upgrade_downgrade() -> None:
    base_url = get_settings().test_database_url
    parsed = make_url(base_url)
    temp_db = f"aiops_p90s101_c_{uuid4().hex[:8]}"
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

        _run_alembic("upgrade", "0011_copilot_message_idempotency")
        _run_alembic("upgrade", "0012_incident_team_scope")

        eng = create_async_engine(temp_url)
        try:
            async with eng.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0012_incident_team_scope"
                cols = {
                    (r[0], r[1])
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT table_name, column_name FROM information_schema.columns "
                                "WHERE table_schema='public' AND column_name='team_id'"
                            )
                        )
                    ).all()
                }
                assert ("incidents", "team_id") in cols
                assert ("copilot_conversations", "team_id") in cols
        finally:
            await eng.dispose()

        _run_alembic("downgrade", "0011_copilot_message_idempotency")
        eng2 = create_async_engine(temp_url)
        try:
            async with eng2.connect() as conn:
                cols = {
                    (r[0], r[1])
                    for r in (
                        await conn.execute(
                            text(
                                "SELECT table_name, column_name FROM information_schema.columns "
                                "WHERE table_schema='public' AND column_name='team_id'"
                            )
                        )
                    ).all()
                }
                assert ("incidents", "team_id") not in cols
                assert ("copilot_conversations", "team_id") not in cols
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
async def test_private_nl_sentinels_never_leak_to_shared_resources_and_team_isolation(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    approver_h = _auth("approver-p90c-token")
    viewer_h = _auth("viewer-p90c-token")
    beta_h = _auth("beta-approver-p90c-token")

    sentinels = [
        "SENTINEL_PII_PHONE_13800138000",
        "SENTINEL_PRIVATE_NOTE_ALPHA99",
        "SENTINEL_USER_EMAIL_alice@corp.local",
    ]
    private_query = (
        "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用；"
        f"私密备注: {sentinels[1]} 联系电话: {sentinels[0]} 邮箱: {sentinels[2]}"
    )

    async with LifespanManager(app):
        app.state.auth_provider = _MultiTeamTestAuthProvider()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            conv_id = (await client.post("/api/v1/copilot/conversations", headers=approver_h, json={})).json()["id"]
            turn = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=approver_h,
                json={"content": private_query, "operation_id": f"op-boundary-{uuid4().hex}"},
            )
            assert turn.status_code == 200
            inc_id = turn.json()["incident"]["id"]

            # 1. Sentinels MUST remain ONLY in owner's private CopilotMessage
            async with session_factory() as sess:
                msgs = (await sess.execute(select(CopilotMessage).where(CopilotMessage.role == "user"))).scalars().all()
                assert any(sentinels[0] in m.content for m in msgs)

                inc = (await sess.execute(select(Incident))).scalar_one()
                inc_blob = json.dumps(
                    {
                        "title": inc.title,
                        "alert_payload": inc.alert_payload,
                        "blackboard": inc.blackboard,
                        "root_cause_summary": inc.root_cause_summary,
                    },
                    ensure_ascii=False,
                )
                tasks = (await sess.execute(select(AgentTask))).scalars().all()
                task_blob = json.dumps(
                    [{"in": t.input_payload, "out": t.output_payload} for t in tasks],
                    ensure_ascii=False,
                )
                traces = (await sess.execute(select(TraceEvent))).scalars().all()
                trace_blob = json.dumps(
                    [{"summary": t.summary, "payload": t.payload} for t in traces],
                    ensure_ascii=False,
                )
                outbox = (await sess.execute(select(OutboxEvent))).scalars().all()
                outbox_blob = json.dumps([o.payload for o in outbox], ensure_ascii=False)

                for s in sentinels:
                    assert s not in inc_blob, f"Private sentinel {s} leaked into shared Incident!"
                    assert s not in task_blob, f"Private sentinel {s} leaked into AgentTask!"
                    assert s not in trace_blob, f"Private sentinel {s} leaked into TraceEvent!"
                    assert s not in outbox_blob, f"Private sentinel {s} leaked into OutboxEvent!"
                assert "nl_query" not in (inc.alert_payload or {})
                assert "query" not in ((inc.blackboard or {}).get("nl_intent") or {})

            # 2. Same-team VIEWER: blocked on private conversation (403), allowed on shared Incident/Traces (zero sentinel)
            assert (await client.get(f"/api/v1/copilot/conversations/{conv_id}", headers=viewer_h)).status_code == 403
            assert (await client.post(f"/api/v1/incidents/{inc_id}/approve", headers=viewer_h, json={})).status_code == 403
            v_inc = await client.get(f"/api/v1/incidents/{inc_id}", headers=viewer_h)
            v_traces = await client.get(f"/api/v1/incidents/{inc_id}/traces", headers=viewer_h)
            v_list = await client.get("/api/v1/incidents", headers=viewer_h)
            v_paged = await client.get("/api/v1/incidents/paged", headers=viewer_h)
            v_tpaged = await client.get("/api/v1/traces/paged", headers=viewer_h)
            assert v_inc.status_code == 200
            assert v_traces.status_code == 200
            assert v_list.status_code == 200
            assert v_paged.status_code == 200
            assert v_tpaged.status_code == 200
            for s in sentinels:
                assert s not in v_inc.text
                assert s not in v_traces.text
                assert s not in v_list.text
                assert s not in v_paged.text
                assert s not in v_tpaged.text

            # 3. Cross-team (team-beta SRE_APPROVER): 403 on ALL default-sre-team resources & empty lists
            assert (await client.get(f"/api/v1/copilot/conversations/{conv_id}", headers=beta_h)).status_code == 403
            assert (await client.get(f"/api/v1/incidents/{inc_id}", headers=beta_h)).status_code == 403
            assert (await client.get(f"/api/v1/incidents/{inc_id}/traces", headers=beta_h)).status_code == 403
            assert (await client.get(f"/api/v1/incidents/{inc_id}/events", headers=beta_h)).status_code == 403
            assert (await client.get(f"/api/v1/incidents/{inc_id}/observability", headers=beta_h)).status_code == 403
            assert (await client.get(f"/api/v1/trajectories/{inc_id}", headers=beta_h)).status_code == 403
            assert (await client.post(f"/api/v1/incidents/{inc_id}/approve", headers=beta_h, json={})).status_code == 403
            assert (await client.post(f"/api/v1/incidents/{inc_id}/reject", headers=beta_h, json={})).status_code == 403
            assert (await client.post(f"/api/v1/incidents/{inc_id}/execute", headers=beta_h, json={})).status_code == 403
            assert (await client.get("/api/v1/incidents", headers=beta_h)).json() == []
            assert (await client.get("/api/v1/incidents/paged", headers=beta_h)).json()["total"] == 0
            assert (await client.get("/api/v1/traces/paged", headers=beta_h)).json()["total"] == 0

            # 4. Unauthenticated -> 401
            assert (await client.get(f"/api/v1/copilot/conversations/{conv_id}")).status_code == 401
            assert (await client.get(f"/api/v1/incidents/{inc_id}")).status_code == 401
            assert (await client.get(f"/api/v1/incidents/{inc_id}/traces")).status_code == 401
            assert (await client.get(f"/api/v1/incidents/{inc_id}/events")).status_code == 401
            assert (await client.post(f"/api/v1/incidents/{inc_id}/approve", json={})).status_code == 401
