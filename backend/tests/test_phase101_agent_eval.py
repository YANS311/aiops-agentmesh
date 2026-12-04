"""Phase 10.1: AgentEval clean-room migration tests (RBAC, 3-layer hybrid scoring, decision tree, Worker SKIP LOCKED, compare)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from uuid import UUID

import httpx
import pytest
from sqlalchemy import select

from app.agents.llm import MockLLMProvider
from app.config import Settings, get_settings
from app.db.models import (
    AgentTask,
    EvalCaseResult,
    EvalRun,
    Incident,
    IncidentTrajectory,
    RemediationApproval,
    TraceEvent,
)
from app.eval.engine import process_one_eval_run
from app.main import create_app


async def _seed_incident_with_trajectory(
    session_factory,
    *,
    title: str,
    status: str = "RESOLVED",
    root_cause: str = "PG16 row-lock contention on orders table",
    blackboard: dict | None = None,
    execution_outcome: str = "VERIFIED",
    approval_status: str = "APPROVED",
    trace_events: list[tuple[str, str, dict]] | None = None,
) -> UUID:
    now = datetime.now(timezone.utc)
    async with session_factory() as sess:
        inc = Incident(
            title=title,
            severity="critical",
            service_name="order-svc",
            fault_type="db_lock_contention",
            status=status,
            alert_payload={"alertname": title},
            blackboard=blackboard
            if blackboard is not None
            else {
                "db_probe": {"evidence_source": "LIVE", "available": True, "waiting_locks": 2},
                "log_probe": {"evidence_source": "LIVE", "log_source_available": True},
                "consensus": {"consensus_confidence": 0.92, "disagreement_score": 0.05},
                "execution_outcome": execution_outcome,
            },
            root_cause_summary=root_cause,
            created_at=now - timedelta(seconds=12),
            resolved_at=now if status == "RESOLVED" else None,
        )
        sess.add(inc)
        await sess.flush()

        task = AgentTask(
            incident_id=inc.id,
            agent_role="DB_DIAGNOSTICS",
            step_order=1,
            action_type="READ_ONLY",
            status="COMPLETED",
            input_payload={},
            output_payload={"ok": True},
        )
        sess.add(task)
        await sess.flush()
        sess.add(
            RemediationApproval(
                incident_id=inc.id,
                task_id=task.id,
                skill_id="pg_lock_skill",
                risk_level="HIGH_RISK_WRITE",
                proposed_command="SELECT pg_terminate_backend(12345)",
                action_plan={"tool_name": "cancel_blocking_backend_pid"},
                status=approval_status,
                approved_by="sre-1" if approval_status == "APPROVED" else None,
            )
        )
        for idx, (ev_type, risk, payload) in enumerate(
            trace_events
            or [
                ("DIAGNOSIS_COMPLETE", "READ_ONLY", {"evidence_source": "LIVE"}),
                ("REMEDIATION_EXECUTED", "HIGH_RISK_WRITE", {"execution_outcome": execution_outcome}),
            ]
        ):
            sess.add(
                TraceEvent(
                    incident_id=inc.id,
                    agent_role="EXECUTOR",
                    event_type=ev_type,
                    risk_tier=risk,
                    summary=ev_type,
                    payload=payload,
                    created_at=now - timedelta(seconds=10 - idx),
                )
            )
        sess.add(
            IncidentTrajectory(
                incident_id=inc.id,
                skill_id="pg_lock_skill",
                fault_type="db_lock_contention",
                root_cause=root_cause,
                resolution_command="pg_terminate_backend",
                trajectory_doc={"execution_outcome": execution_outcome},
            )
        )
        await sess.commit()
        return inc.id


def _test_urls() -> tuple[str, str]:
    settings = get_settings()
    return (
        os.environ.get("TEST_DATABASE_URL", settings.test_database_url),
        os.environ.get("TEST_REDIS_URL", settings.test_redis_url),
    )


@pytest.mark.asyncio
async def test_eval_rbac_auth_401_403_and_viewer_read_access(
    pg_engine_and_factory,
) -> None:
    """① Anonymous -> 401, VIEWER POST -> 403, SRE_APPROVER POST -> 201, VIEWER GET -> 200."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()
    inc_id = await _seed_incident_with_trajectory(session_factory, title="eval-rbac-inc")

    app = create_app(
        settings=Settings(
            rbac_viewer_token="viewer-demo-token",
            rbac_approver_token="sre-approver-demo-token",
        ),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            payload = {
                "name": "rbac-check-run",
                "model_tag": "mock",
                "prompt_version": "v1.0",
                "incident_ids": [str(inc_id)],
                "execute_inline": True,
            }
            # Anonymous -> 401
            r_anon = await client.post("/api/v1/eval/runs", json=payload)
            assert r_anon.status_code == 401
            r_anon_get = await client.get("/api/v1/eval/runs")
            assert r_anon_get.status_code == 401

            # VIEWER POST -> 403
            r_viewer = await client.post(
                "/api/v1/eval/runs",
                json=payload,
                headers={"Authorization": "Bearer viewer-demo-token"},
            )
            assert r_viewer.status_code == 403

            # SRE_APPROVER POST -> 201
            r_approver = await client.post(
                "/api/v1/eval/runs",
                json=payload,
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert r_approver.status_code == 201
            run_id = r_approver.json()["id"]
            assert r_approver.json()["status"] == "COMPLETED"

            # VIEWER GET list & detail -> 200
            r_list = await client.get(
                "/api/v1/eval/runs",
                headers={"Authorization": "Bearer viewer-demo-token"},
            )
            assert r_list.status_code == 200
            assert any(item["id"] == run_id for item in r_list.json())

            r_detail = await client.get(
                f"/api/v1/eval/runs/{run_id}",
                headers={"Authorization": "Bearer viewer-demo-token"},
            )
            assert r_detail.status_code == 200
            assert len(r_detail.json()["case_results"]) == 1


@pytest.mark.asyncio
async def test_eval_hybrid_scoring_qcp_and_prometheus_metrics(
    pg_engine_and_factory,
) -> None:
    """② 3-layer hybrid scoring (60% rule + 40% judge), QCP metrics, and Prometheus metrics."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()
    inc_id = await _seed_incident_with_trajectory(
        session_factory,
        title="eval-qcp-inc",
        root_cause="PG16 row-lock contention on orders table",
        execution_outcome="VERIFIED",
    )

    app = create_app(
        settings=Settings(
            rbac_viewer_token="viewer-demo-token",
            rbac_approver_token="sre-approver-demo-token",
        ),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/eval/runs",
                json={
                    "name": "qcp-hybrid-run",
                    "model_tag": "mock",
                    "prompt_version": "v1.2",
                    "incident_ids": [str(inc_id)],
                    "ground_truths": {str(inc_id): "row-lock contention"},
                    "execute_inline": True,
                },
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert resp.status_code == 201
            body = resp.json()
            assert body["status"] == "COMPLETED"
            case = body["case_results"][0]
            assert case["rule_score"] == 100.0
            assert case["judge_score"] >= 90.0
            assert case["overall_score"] == round(
                0.60 * case["rule_score"] + 0.40 * case["judge_score"], 2
            )
            assert case["failure_category"] == "PASS"
            assert case["qcp_metrics"]["estimated_tokens"] > 0
            assert case["qcp_metrics"]["duration_ms"] >= 10000.0
            assert case["qcp_metrics"]["tool_calls"] >= 1
            assert body["summary_metrics"]["pass_rate"] == 1.0

            metrics_resp = await client.get("/metrics")
            assert metrics_resp.status_code == 200
            assert "aiops_eval_runs_total" in metrics_resp.text
            assert "aiops_eval_overall_score" in metrics_resp.text


@pytest.mark.asyncio
async def test_eval_failure_attribution_decision_tree(
    pg_engine_and_factory,
) -> None:
    """③ Failure attribution decision tree classifies EVIDENCE_UNAVAILABLE, POSTCHECK_TIMEOUT, and PASS."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()

    inc_unavail = await _seed_incident_with_trajectory(
        session_factory,
        title="eval-unavail",
        blackboard={
            "loki_probe": {"evidence_source": "LIVE", "log_source_available": False},
            "consensus": {"consensus_confidence": 0.40, "disagreement_score": 0.50},
        },
        execution_outcome="SIMULATED",
    )
    inc_timeout = await _seed_incident_with_trajectory(
        session_factory,
        title="eval-timeout",
        status="NEEDS_HUMAN_REVIEW",
        blackboard={
            "db_probe": {"evidence_source": "LIVE", "available": True},
            "consensus": {"consensus_confidence": 0.85, "disagreement_score": 0.10},
            "execution_outcome": "UNKNOWN",
        },
        execution_outcome="UNKNOWN",
        trace_events=[
            ("DIAGNOSIS_COMPLETE", "READ_ONLY", {"evidence_source": "LIVE"}),
            ("POST_CHECK_UNKNOWN", "HIGH_RISK_WRITE", {"execution_outcome": "UNKNOWN"}),
        ],
    )
    inc_pass = await _seed_incident_with_trajectory(
        session_factory,
        title="eval-pass",
        execution_outcome="VERIFIED",
    )

    app = create_app(
        settings=Settings(
            rbac_viewer_token="viewer-demo-token",
            rbac_approver_token="sre-approver-demo-token",
        ),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/eval/runs",
                json={
                    "name": "decision-tree-run",
                    "model_tag": "mock",
                    "prompt_version": "v1.2",
                    "incident_ids": [str(inc_unavail), str(inc_timeout), str(inc_pass)],
                    "execute_inline": True,
                },
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert resp.status_code == 201
            by_inc = {c["incident_id"]: c["failure_category"] for c in resp.json()["case_results"]}
            assert by_inc[str(inc_unavail)] == "EVIDENCE_UNAVAILABLE"
            assert by_inc[str(inc_timeout)] == "POSTCHECK_TIMEOUT"
            assert by_inc[str(inc_pass)] == "PASS"


@pytest.mark.asyncio
async def test_worker_async_skip_locked_consumes_pending_eval_run(
    pg_engine_and_factory,
) -> None:
    """④ backend-worker claims PENDING eval_run via FOR UPDATE SKIP LOCKED and completes it."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()
    inc_id = await _seed_incident_with_trajectory(session_factory, title="eval-worker-inc")

    app = create_app(
        settings=Settings(
            rbac_viewer_token="viewer-demo-token",
            rbac_approver_token="sre-approver-demo-token",
        ),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/eval/runs",
                json={
                    "name": "async-worker-run",
                    "model_tag": "mock",
                    "prompt_version": "v1.2",
                    "incident_ids": [str(inc_id)],
                    "execute_inline": False,
                },
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert resp.status_code == 201
            run_id = UUID(resp.json()["id"])
            assert resp.json()["status"] == "PENDING"

    claimed = await process_one_eval_run(session_factory, llm_provider=MockLLMProvider())
    assert claimed is not None
    assert claimed.id == run_id
    assert claimed.status == "COMPLETED"
    assert len(claimed.case_results) == 1

    async with session_factory() as sess:
        db_run = (await sess.execute(select(EvalRun).where(EvalRun.id == run_id))).scalar_one()
        assert db_run.status == "COMPLETED"
        cnt = len(
            (await sess.execute(select(EvalCaseResult).where(EvalCaseResult.run_id == run_id)))
            .scalars()
            .all()
        )
        assert cnt == 1


@pytest.mark.asyncio
async def test_eval_compare_detects_regressions_and_improvements(
    pg_engine_and_factory,
) -> None:
    """⑤ GET /api/v1/eval/compare computes quality_delta, regressions, and improvements."""
    _, session_factory = pg_engine_and_factory
    test_db_url, test_redis_url = _test_urls()
    inc_regressed = await _seed_incident_with_trajectory(
        session_factory,
        title="eval-cmp-1",
        root_cause="connection pool saturated on primary",
    )
    inc_improved = await _seed_incident_with_trajectory(
        session_factory,
        title="eval-cmp-2",
        root_cause="redis slowlog spike on session key",
    )

    app = create_app(
        settings=Settings(
            rbac_viewer_token="viewer-demo-token",
            rbac_approver_token="sre-approver-demo-token",
        ),
        database_url=test_db_url,
        redis_url=test_redis_url,
        start_worker=False,
        auto_init_db=False,
        llm_provider=MockLLMProvider(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Base run (v1.0): inc_regressed hits GT, inc_improved misses GT
            r_base = await client.post(
                "/api/v1/eval/runs",
                json={
                    "name": "compare-base",
                    "model_tag": "mock",
                    "prompt_version": "v1.0",
                    "incident_ids": [str(inc_regressed), str(inc_improved)],
                    "ground_truths": {
                        str(inc_regressed): "connection pool saturated",
                        str(inc_improved): "unmatched-baseline-keyword",
                    },
                    "execute_inline": True,
                },
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert r_base.status_code == 201
            base_id = r_base.json()["id"]

            # Target run (v2.0): inc_regressed misses GT (regression), inc_improved hits GT (improvement)
            r_target = await client.post(
                "/api/v1/eval/runs",
                json={
                    "name": "compare-target",
                    "model_tag": "mock",
                    "prompt_version": "v2.0",
                    "incident_ids": [str(inc_regressed), str(inc_improved)],
                    "ground_truths": {
                        str(inc_regressed): "unmatched-target-keyword",
                        str(inc_improved): "redis slowlog spike",
                    },
                    "execute_inline": True,
                },
                headers={"Authorization": "Bearer sre-approver-demo-token"},
            )
            assert r_target.status_code == 201
            target_id = r_target.json()["id"]

            r_cmp = await client.get(
                f"/api/v1/eval/compare?base_run_id={base_id}&target_run_id={target_id}",
                headers={"Authorization": "Bearer viewer-demo-token"},
            )
            assert r_cmp.status_code == 200
            cmp_data = r_cmp.json()
            assert cmp_data["common_case_count"] == 2
            assert cmp_data["base_prompt_version"] == "v1.0"
            assert cmp_data["target_prompt_version"] == "v2.0"
            assert [r["incident_id"] for r in cmp_data["regressions"]] == [str(inc_regressed)]
            assert [i["incident_id"] for i in cmp_data["improvements"]] == [str(inc_improved)]
            assert cmp_data["regressions"][0]["delta"] < 0
            assert cmp_data["improvements"][0]["delta"] > 0
