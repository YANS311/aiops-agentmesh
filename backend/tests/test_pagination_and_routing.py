"""Server-side pagination, boundary, empty-data, sorting, search, and RBAC tests."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from uuid import uuid4

import httpx
import pytest

from app.agents.llm import MockLLMProvider
from app.config import Settings, get_settings
from app.db.models import EvalCaseResult, EvalRun, Incident, TraceEvent
from app.main import create_app


def _test_urls() -> tuple[str, str]:
    settings = get_settings()
    return (
        os.environ.get("TEST_DATABASE_URL", settings.test_database_url),
        os.environ.get("TEST_REDIS_URL", settings.test_redis_url),
    )


def _test_settings() -> Settings:
    return Settings(
        rbac_viewer_token="viewer-demo-token",
        rbac_approver_token="sre-approver-demo-token",
    )


@pytest.mark.asyncio
async def test_paged_endpoints_require_auth_and_handle_empty_and_invalid_bounds(
    pg_engine_and_factory,
) -> None:
    """① 401 on anonymous, empty DB returns total=0/items=[], invalid page/page_size returns 422."""
    test_db_url, test_redis_url = _test_urls()
    app = create_app(
        settings=_test_settings(),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for path in (
                "/api/v1/incidents/paged",
                "/api/v1/traces/paged",
                "/api/v1/eval/runs/paged",
                f"/api/v1/eval/runs/{uuid4()}/cases",
            ):
                r_anon = await client.get(path)
                assert r_anon.status_code == 401

            headers = {"Authorization": "Bearer viewer-demo-token"}
            for path in (
                "/api/v1/incidents/paged",
                "/api/v1/traces/paged",
                "/api/v1/eval/runs/paged",
            ):
                r_empty = await client.get(path, headers=headers)
                assert r_empty.status_code == 200
                body = r_empty.json()
                assert body == {
                    "items": [],
                    "total": 0,
                    "page": 1,
                    "page_size": body["page_size"],
                    "total_pages": 0,
                }

            # Invalid bounds -> 422
            assert (
                await client.get("/api/v1/incidents/paged?page=0", headers=headers)
            ).status_code == 422
            assert (
                await client.get("/api/v1/incidents/paged?page_size=200", headers=headers)
            ).status_code == 422
            # Nonexistent EvalRun -> 404
            assert (
                await client.get(f"/api/v1/eval/runs/{uuid4()}/cases", headers=headers)
            ).status_code == 404


@pytest.mark.asyncio
async def test_incidents_and_traces_server_side_pagination_search_and_stable_sort(
    pg_engine_and_factory,
) -> None:
    """② Incidents & TraceEvents server-side pagination, search, status filter, and out-of-range page."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()

    base_ts = datetime.now(timezone.utc) - timedelta(minutes=10)
    inc_ids = []
    async with session_factory() as sess:
        for i in range(5):
            inc = Incident(
                title=f"paginated-inc-{i}",
                severity="critical" if i % 2 == 0 else "warning",
                service_name="billing-svc" if i < 2 else "order-svc",
                fault_type="db_lock",
                status="RESOLVED" if i < 3 else "OPEN",
                created_at=base_ts + timedelta(seconds=i),
            )
            sess.add(inc)
            await sess.flush()
            inc_ids.append(inc.id)
            sess.add(
                TraceEvent(
                    incident_id=inc.id,
                    agent_role="COORDINATOR",
                    event_type="DIAGNOSIS_COMPLETE" if i % 2 == 0 else "APPROVAL_GRANTED",
                    risk_tier="NONE",
                    summary=f"trace-summary-{i}",
                    payload={},
                    created_at=base_ts + timedelta(seconds=i),
                )
            )
        await sess.commit()

    app = create_app(
        settings=_test_settings(),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = {"Authorization": "Bearer viewer-demo-token"}
            # Page 1 & Page 2 (page_size=2, total=5 -> 3 pages)
            p1 = (
                await client.get("/api/v1/incidents/paged?page=1&page_size=2", headers=headers)
            ).json()
            p2 = (
                await client.get("/api/v1/incidents/paged?page=2&page_size=2", headers=headers)
            ).json()
            p3 = (
                await client.get("/api/v1/incidents/paged?page=3&page_size=2", headers=headers)
            ).json()
            p9 = (
                await client.get("/api/v1/incidents/paged?page=9&page_size=2", headers=headers)
            ).json()

            assert p1["total"] == 5 and p1["total_pages"] == 3 and len(p1["items"]) == 2
            assert len(p2["items"]) == 2 and len(p3["items"]) == 1
            assert p9["items"] == [] and p9["total"] == 5

            # No overlap across pages and newest first
            seen_ids = [x["id"] for x in p1["items"] + p2["items"] + p3["items"]]
            assert len(set(seen_ids)) == 5
            assert p1["items"][0]["title"] == "paginated-inc-4"

            # Search + status filter
            filtered = (
                await client.get(
                    "/api/v1/incidents/paged?q=billing&status=RESOLVED", headers=headers
                )
            ).json()
            assert filtered["total"] == 2

            # Trace events paged + event_type filter
            tr_page = (
                await client.get(
                    "/api/v1/traces/paged?page=1&page_size=2&event_type=APPROVAL_GRANTED",
                    headers=headers,
                )
            ).json()
            assert tr_page["total"] == 2
            assert all(ev["event_type"] == "APPROVAL_GRANTED" for ev in tr_page["items"])


@pytest.mark.asyncio
async def test_eval_runs_and_cases_server_side_pagination_and_sorting(
    pg_engine_and_factory,
) -> None:
    """③ EvalRuns & EvalCaseResults server-side pagination, category filter, and score sorting."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()

    async with session_factory() as sess:
        incs = []
        for idx in range(3):
            inc = Incident(
                team_id="default-sre-team",
                title=f"eval-paged-inc-{idx}",
                severity="warning",
                service_name="order-svc",
                fault_type="db_lock",
                status="RESOLVED",
            )
            sess.add(inc)
            incs.append(inc)
        await sess.flush()

        run_ids = []
        for idx in range(3):
            run = EvalRun(
                team_id="default-sre-team",
                name=f"eval-batch-{idx}",
                model_tag="mock",
                prompt_version=f"v1.{idx}",
                status="COMPLETED",
                incident_ids=[str(incs[idx].id)],
                summary_metrics={"total_cases": 3},
            )
            sess.add(run)
            await sess.flush()
            run_ids.append(run.id)

        target_run_id = run_ids[0]
        for inc_item, (score, cat) in zip(
            incs,
            (
                (55.0, "EVIDENCE_UNAVAILABLE"),
                (92.0, "PASS"),
                (65.0, "DIAGNOSIS_LOW_QUALITY"),
            ),
        ):
            sess.add(
                EvalCaseResult(
                    run_id=target_run_id,
                    incident_id=inc_item.id,
                    team_id="default-sre-team",
                    rule_score=score,
                    judge_score=score,
                    overall_score=score,
                    qcp_metrics={},
                    failure_category=cat,
                    rule_breakdown={},
                    judge_rationale={},
                )
            )
        await sess.commit()

    app = create_app(
        settings=_test_settings(),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = {"Authorization": "Bearer viewer-demo-token"}
            runs_p1 = (
                await client.get("/api/v1/eval/runs/paged?page=1&page_size=2", headers=headers)
            ).json()
            assert runs_p1["total"] == 3 and runs_p1["total_pages"] == 2 and len(runs_p1["items"]) == 2

            cases_sorted = (
                await client.get(
                    f"/api/v1/eval/runs/{target_run_id}/cases?page=1&page_size=2&sort_by=overall_score&sort_order=desc",
                    headers=headers,
                )
            ).json()
            assert cases_sorted["total"] == 3 and cases_sorted["total_pages"] == 2
            assert cases_sorted["items"][0]["overall_score"] == 92.0
            assert cases_sorted["items"][1]["overall_score"] == 65.0

            cases_filtered = (
                await client.get(
                    f"/api/v1/eval/runs/{target_run_id}/cases?failure_category=PASS",
                    headers=headers,
                )
            ).json()
            assert cases_filtered["total"] == 1
            assert cases_filtered["items"][0]["failure_category"] == "PASS"
