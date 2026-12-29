"""Phase 9.0 Stage 2.3 Batch C — Multi-Tenant Eval Data Isolation RED/GREEN tests.

Verifies real PG16 isolation across two distinct teams (team-alpha, team-beta) plus
legacy team_id=NULL eval runs:
  1. POST /api/v1/eval/runs derives team_id strictly from authenticated Actor (never client body);
     referencing another team's or NULL-team incident returns 404 (no run created).
  2. GET /api/v1/eval/runs & /runs/paged return ONLY actor.team_id runs with exact per-team totals.
  3. GET /runs/{run_id}, /runs/{run_id}/cases return 404 anti-enumeration for cross-team & NULL-team.
  4. GET /compare returns 404 if either run belongs to another team or has team_id=NULL.
  5. GET /runs/{run_id}/export returns JSON/Markdown for own team and 404 for cross-team & NULL-team.
  6. Worker _execute_eval_run fails closed when tampered EvalRun references another team's Incident.
"""

from __future__ import annotations

from datetime import datetime, timezone
import os
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select

from app.agents.llm import MockLLMProvider
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.db.models import EvalRun, Incident
from app.eval.engine import _execute_eval_run
from app.main import create_app


class _MultiTeamAuthProvider:
    """Deterministic Bearer auth provider returning team-scoped Actors."""

    _TOKENS = {
        "alpha-approver": Actor(actor_id="alpha-lead", role=Role.SRE_APPROVER, team_id="team-alpha"),
        "alpha-viewer": Actor(actor_id="alpha-view", role=Role.VIEWER, team_id="team-alpha"),
        "beta-approver": Actor(actor_id="beta-lead", role=Role.SRE_APPROVER, team_id="team-beta"),
        "beta-viewer": Actor(actor_id="beta-view", role=Role.VIEWER, team_id="team-beta"),
    }

    async def authenticate(self, token: str) -> Actor | None:
        return self._TOKENS.get(token)


async def _seed_inc(session_factory, team_id: str, title: str):
    now = datetime.now(timezone.utc)
    iid = uuid4()
    async with session_factory() as s:
        s.add(
            Incident(
                id=iid,
                team_id=team_id,
                title=title,
                severity="P2",
                service_name="svc",
                fault_type="slow_sql_lock_contention",
                status="AWAITING_APPROVAL",
                alert_payload={},
                blackboard={
                    "effective_execution_mode": "mock",
                    "effective_evidence": {"db_diagnostics": {"evidence_source": "MOCK", "probe_available": True}},
                    "consensus_report": {"status": "CONSENSUS_REACHED", "agreed_root_cause": "slow_sql_lock_contention", "consensus_confidence": 0.9, "disagreement_score": 0.05},
                },
                root_cause_summary="Confirmed slow_sql_lock_contention",
                created_at=now,
                updated_at=now,
            )
        )
        await s.commit()
    return iid


@pytest.mark.asyncio
async def test_eval_multi_tenant_isolation_all_surfaces_real_pg16(pg_engine_and_factory) -> None:
    _, session_factory = pg_engine_and_factory
    settings = get_settings()
    test_db_url = os.environ.get("TEST_DATABASE_URL", settings.test_database_url)
    test_redis_url = os.environ.get("TEST_REDIS_URL", settings.test_redis_url)

    inc_a = await _seed_inc(session_factory, "team-alpha", "alpha-inc")
    inc_b = await _seed_inc(session_factory, "team-beta", "beta-inc")

    # Seed legacy NULL team_id EvalRun (must NEVER be visible to team-alpha or team-beta!)
    legacy_run_id = uuid4()
    async with session_factory() as s:
        s.add(
            EvalRun(
                id=legacy_run_id,
                team_id=None,
                name="legacy-null-team-run",
                model_tag="mock",
                prompt_version="v1.0",
                status="COMPLETED",
                incident_ids=[str(inc_a)],
                ground_truths={},
                summary_metrics={},
            )
        )
        await s.commit()

    app = create_app(
        settings=Settings(rbac_viewer_token="alpha-viewer", rbac_approver_token="alpha-approver"),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        app.state.auth_provider = _MultiTeamAuthProvider()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            h_a = {"Authorization": "Bearer alpha-approver"}
            h_av = {"Authorization": "Bearer alpha-viewer"}
            h_b = {"Authorization": "Bearer beta-approver"}

            # 1. Create ignores spoofed client team_id="team-beta"; binds strictly to Actor team-alpha
            r_a = await client.post(
                "/api/v1/eval/runs",
                headers=h_a,
                json={
                    "name": "alpha-run",
                    "team_id": "team-beta",  # spoof attempt!
                    "incident_ids": [str(inc_a)],
                    "ground_truths": {str(inc_a): "slow_sql_lock_contention"},
                    "execute_inline": True,
                },
            )
            assert r_a.status_code == 201, r_a.text
            run_a_id = r_a.json()["id"]
            async with session_factory() as s:
                db_ra = (await s.execute(select(EvalRun).where(EvalRun.id == run_a_id))).scalar_one()
                assert db_ra.team_id == "team-alpha"

            # Cross-team incident reference rejected 404
            r_spoof = await client.post(
                "/api/v1/eval/runs",
                headers=h_a,
                json={"name": "spoof-inc", "incident_ids": [str(inc_b)], "execute_inline": True},
            )
            assert r_spoof.status_code == 404

            # Create legitimate team-beta run
            r_b = await client.post(
                "/api/v1/eval/runs",
                headers=h_b,
                json={
                    "name": "beta-run",
                    "incident_ids": [str(inc_b)],
                    "ground_truths": {str(inc_b): "slow_sql_lock_contention"},
                    "execute_inline": True,
                },
            )
            assert r_b.status_code == 201, r_b.text
            run_b_id = r_b.json()["id"]

            # 2. List & paged list isolate strictly by team and hide NULL legacy run
            r_list_a = await client.get("/api/v1/eval/runs", headers=h_av)
            assert r_list_a.status_code == 200
            ids_a = [item["id"] for item in r_list_a.json()]
            assert ids_a == [run_a_id]

            r_paged_a = await client.get("/api/v1/eval/runs/paged?page=1&page_size=10", headers=h_av)
            assert r_paged_a.status_code == 200
            assert r_paged_a.json()["total"] == 1
            assert r_paged_a.json()["items"][0]["id"] == run_a_id

            # 3. Detail & cases return 404 anti-enumeration for cross-team & NULL-team
            for forbidden_id in (run_b_id, str(legacy_run_id)):
                assert (await client.get(f"/api/v1/eval/runs/{forbidden_id}", headers=h_av)).status_code == 404
                assert (await client.get(f"/api/v1/eval/runs/{forbidden_id}/cases", headers=h_av)).status_code == 404
                assert (await client.get(f"/api/v1/eval/runs/{forbidden_id}/export", headers=h_av)).status_code == 404

            # 4. Cross-team & NULL-team compare return 404
            assert (
                await client.get(f"/api/v1/eval/compare?base_run_id={run_a_id}&target_run_id={run_b_id}", headers=h_av)
            ).status_code == 404
            assert (
                await client.get(f"/api/v1/eval/compare?base_run_id={run_a_id}&target_run_id={legacy_run_id}", headers=h_av)
            ).status_code == 404

            # 5. Export succeeds for own team (both JSON and Markdown)
            r_exp_json = await client.get(f"/api/v1/eval/runs/{run_a_id}/export?format=json", headers=h_av)
            assert r_exp_json.status_code == 200
            assert r_exp_json.json()["id"] == run_a_id

            r_exp_md = await client.get(f"/api/v1/eval/runs/{run_a_id}/export?format=markdown", headers=h_av)
            assert r_exp_md.status_code == 200
            assert "alpha-run" in r_exp_md.text

    # 6. Worker fails closed if DB-tampered EvalRun references cross-team Incident
    tampered_id = uuid4()
    async with session_factory() as s:
        s.add(
            EvalRun(
                id=tampered_id,
                team_id="team-alpha",
                name="tampered-cross-team",
                model_tag="mock",
                prompt_version="v1.0",
                status="RUNNING",
                incident_ids=[str(inc_b)],
                ground_truths={},
                summary_metrics={},
            )
        )
        await s.commit()

    with pytest.raises(PermissionError, match="team"):
        await _execute_eval_run(session_factory, tampered_id, llm_provider=MockLLMProvider())
