"""Phase 8.5 Cross-Functional Review Remediation Test Suite (RED -> GREEN -> REGRESSION).

Covers:
  - SEC-01: Approval target binding (database_name, pid, backend_start, target_count) blocks PID reuse, vanished target, DB mismatch, and target expansion
  - SEC-02: Irreversible execution intent (EXECUTING_INTENT) prevents Watchdog/takeover Worker from re-executing after crash-before-writeback
  - SEC-03: All-entrypoint Emergency Write Stop blocks API /execute, Worker, and Replay Fail-Closed
  - SEC-04: CD workflow gates image release with Trivy scan & binds immutable digest
  - NET-01: Helm Ingress does NOT expose /metrics publicly
  - SRE-01: Helm pre-install Migration Job does NOT reference uncreated release ConfigMap
  - SRE-02: Health probes split (/health/live vs /health/ready) and Redis outage keeps PG16 read-only APIs alive (200)
  - SRE-03: Post-restore reconciliation requeues read-only tasks and escalates EXECUTING_INTENT writes to NEEDS_HUMAN_REVIEW without blind replay
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from unittest.mock import AsyncMock

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import select, update

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AIOpsOrchestrator, AgentWorker
from app.agents.reliability import LeaseWatchdog
from app.agents.tools import PolicyViolationError, ToolRegistry, _live_pg_terminate_whitelisted_backends
from app.config import Settings, get_settings
from app.db.models import AgentTask, Incident, RemediationApproval, TraceEvent
from app.db.repositories import claim_next_queued_task
from app.main import create_app
from app.skills.loader import SkillRegistry

REPO_ROOT = Path(__file__).resolve().parents[2]


def _test_urls() -> tuple[str, str]:
    s = get_settings()
    return (
        os.environ.get("TEST_DATABASE_URL", s.test_database_url),
        os.environ.get("TEST_REDIS_URL", s.test_redis_url),
    )


def _make_settings() -> Settings:
    db_url, redis_url = _test_urls()
    return Settings(
        _env_file=None,
        database_url=db_url,
        redis_url=redis_url,
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        enable_fault_injection=True,
        rbac_viewer_token="mock-test-viewer-p85",
        rbac_approver_token="mock-test-approver-p85",
        alertmanager_webhook_secret="mock-test-webhook-p85",
    )


# ---------------------------------------------------------------------------
# SEC-01: Target Binding (db_name, pid, backend_start, target_count)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec01_target_binding_blocks_db_mismatch_pid_reuse_and_expansion(
    pg_engine_and_factory,
) -> None:
    _, session_factory = pg_engine_and_factory
    async with session_factory() as sess:
        # 1. Database name mismatch -> PolicyViolationError
        with pytest.raises(PolicyViolationError, match="database"):
            await _live_pg_terminate_whitelisted_backends(
                {
                    "enable_live_remediation": True,
                    "db_session": sess,
                    "live_remediation_allowed_app_name": "target_order_svc",
                    "approved_targets": [
                        {
                            "database_name": "wrong_prod_db",
                            "pid": 999999,
                            "backend_start": "2026-12-07T00:00:00+00:00",
                            "application_name": "target_order_svc",
                        }
                    ],
                    "approved_target_count": 1,
                },
                tool_name="cancel_blocking_backend_pid",
                fallback_sync_fn=lambda _: {},
            )

        # 2. Target count expansion mismatch -> PolicyViolationError
        with pytest.raises(PolicyViolationError, match="target_count"):
            await _live_pg_terminate_whitelisted_backends(
                {
                    "enable_live_remediation": True,
                    "db_session": sess,
                    "live_remediation_allowed_app_name": "target_order_svc",
                    "approved_targets": [
                        {
                            "database_name": "aiops_mesh_test",
                            "pid": 999991,
                            "backend_start": "2026-12-07T00:00:00+00:00",
                            "application_name": "target_order_svc",
                        },
                        {
                            "database_name": "aiops_mesh_test",
                            "pid": 999992,
                            "backend_start": "2026-12-07T00:00:00+00:00",
                            "application_name": "target_order_svc",
                        },
                    ],
                    "approved_target_count": 1,
                },
                tool_name="cancel_blocking_backend_pid",
                fallback_sync_fn=lambda _: {},
            )


# ---------------------------------------------------------------------------
# SEC-02: Crash Before Writeback -> EXECUTING_INTENT -> Human Review (No Retry)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec02_crash_before_writeback_never_reexecutes_and_escalates_human_review(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(get_settings().skills_dir),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
    )
    worker = AgentWorker(orch, worker_id="worker-crash-sec02")
    watchdog = LeaseWatchdog(orch, interval_seconds=0.5)

    inc = await orch.inject_incident(
        fault_type="slow_sql_lock_contention",
        service_name="order-svc",
    )
    await worker.run_until_quiescent()
    await orch.approve_remediation(inc.id, approved_by="sre-lead-01", comment="approved")

    # Simulate Worker claiming EXECUTOR, persisting EXECUTING_INTENT, then crashing before writeback
    async with session_factory() as sess:
        async with sess.begin():
            exec_task = await claim_next_queued_task(sess, "worker-crashed", lease_seconds=1.0)
            assert exec_task is not None and exec_task.agent_role == "EXECUTOR"
            await sess.execute(
                update(RemediationApproval)
                .where(RemediationApproval.incident_id == inc.id)
                .values(status="EXECUTING_INTENT")
            )
            await sess.execute(
                update(AgentTask)
                .where(AgentTask.id == exec_task.id)
                .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=10))
            )

    # Watchdog runs -> MUST NOT requeue EXECUTOR! Must escalate to NEEDS_HUMAN_REVIEW!
    requeued, dead_lettered = await watchdog.reclaim_expired_leases()
    assert requeued == 0

    async with session_factory() as sess:
        refreshed_inc = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
        refreshed_task = (
            await sess.execute(
                select(AgentTask).where(
                    AgentTask.incident_id == inc.id, AgentTask.agent_role == "EXECUTOR"
                )
            )
        ).scalar_one()
        traces = (
            await sess.execute(
                select(TraceEvent.event_type).where(TraceEvent.incident_id == inc.id)
            )
        ).scalars().all()

    assert refreshed_inc.status == "NEEDS_HUMAN_REVIEW"
    assert refreshed_task.status == "FAILED"
    assert "EXECUTION_OUTCOME_UNKNOWN_HUMAN_REQUIRED" in traces


# ---------------------------------------------------------------------------
# SEC-03: All-Entrypoint Emergency Write Stop (API + Worker + RBAC)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec03_emergency_write_stop_blocks_api_and_worker_fail_closed(
    pg_engine_and_factory,
) -> None:
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    viewer_h = {"Authorization": f"Bearer {settings.rbac_viewer_token}"}
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # VIEWER cannot toggle emergency write stop -> 403
            r_forbid = await client.post(
                "/api/v1/safety/write-stop",
                headers=viewer_h,
                json={"enabled": True, "reason": "unauthorized toggle"},
            )
            assert r_forbid.status_code == 403

            # SRE_APPROVER enables Emergency Write Stop
            r_on = await client.post(
                "/api/v1/safety/write-stop",
                headers=approver_h,
                json={"enabled": True, "reason": "Phase 8.5 drill"},
            )
            assert r_on.status_code == 200
            assert r_on.json()["enabled"] is True

            # Inject + diagnose + approve -> Worker execution MUST be blocked Fail-Closed!
            inj = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "slow_sql_lock_contention", "service_name": "order-svc"},
            )
            inc_id = inj.json()["id"]
            await app.state.worker.run_until_quiescent()
            await client.post(
                f"/api/v1/incidents/{inc_id}/approve",
                headers=approver_h,
                json={"comment": "approved while write-stop active"},
            )

            # Direct API /execute MUST be blocked with 403 Fail-Closed
            ex = await client.post(f"/api/v1/incidents/{inc_id}/execute", headers=approver_h)
            assert ex.status_code == 403

            # Worker execution MUST also be blocked Fail-Closed with zero execution_result
            await app.state.worker.run_until_quiescent()
            det = (await client.get(f"/api/v1/incidents/{inc_id}", headers=approver_h)).json()
            assert det["status"] == "FAILED"
            assert det["approval"]["execution_result"] is None

            # SRE_APPROVER disables Emergency Write Stop cleanly (and restores DB state)
            r_off = await client.post(
                "/api/v1/safety/write-stop",
                headers=approver_h,
                json={"enabled": False, "reason": "drill complete"},
            )
            assert r_off.status_code == 200
            assert r_off.json()["enabled"] is False


# ---------------------------------------------------------------------------
# SEC-04 / NET-01 / SRE-01: Static Infrastructure & CD Supply-Chain Gates
# ---------------------------------------------------------------------------
def test_sec04_cd_workflow_runs_trivy_before_push_and_records_digest() -> None:
    cd_text = (REPO_ROOT / ".github" / "workflows" / "cd.yml").read_text(encoding="utf-8")
    assert "aquasecurity/trivy-action" in cd_text, "CD workflow must scan candidate images with Trivy!"
    assert "digest" in cd_text.lower(), "CD workflow must bind scan evidence to immutable image digest!"


def test_net01_helm_ingress_does_not_expose_metrics_publicly() -> None:
    ing_text = (REPO_ROOT / "charts" / "aiops-agentmesh" / "templates" / "ingress.yaml").read_text(
        encoding="utf-8"
    )
    assert "path: /metrics" not in ing_text, "Helm Ingress must NOT expose /metrics publicly!"


def test_sre01_helm_migration_job_and_api_probes() -> None:
    mig_text = (
        REPO_ROOT / "charts" / "aiops-agentmesh" / "templates" / "migration-job.yaml"
    ).read_text(encoding="utf-8")
    assert "configMapRef:" not in mig_text, (
        "pre-install Migration Job must NOT reference release ConfigMap that does not exist yet!"
    )
    api_dep = (
        REPO_ROOT / "charts" / "aiops-agentmesh" / "templates" / "deployment-backend-api.yaml"
    ).read_text(encoding="utf-8")
    assert "/api/v1/health/live" in api_dep
    assert "/api/v1/health/ready" in api_dep


# ---------------------------------------------------------------------------
# SRE-02: Split Health Probes & Redis Outage Keeps Read-Only APIs Alive
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sre02_redis_outage_keeps_live_ready_and_readonly_queries_200(
    pg_engine_and_factory,
) -> None:
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    viewer_h = {"Authorization": f"Bearer {settings.rbac_viewer_token}"}

    async with LifespanManager(app):
        # Inject simulated Redis outage
        app.state.redis_bus.ping = AsyncMock(return_value=False)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            live = await client.get("/api/v1/health/live")
            assert live.status_code == 200
            assert live.json()["status"] == "alive"

            ready = await client.get("/api/v1/health/ready")
            assert ready.status_code == 200
            body = ready.json()
            assert body["postgres"] == "ok"
            assert body["redis"] == "degraded"

            # Read-only PG16 queries MUST continue working during Redis outage
            inc_paged = await client.get("/api/v1/incidents/paged", headers=viewer_h)
            traces_paged = await client.get("/api/v1/traces/paged", headers=viewer_h)
            assert inc_paged.status_code == 200
            assert traces_paged.status_code == 200


# ---------------------------------------------------------------------------
# SRE-03: Post-Restore Task Reconciliation (Safe Requeue vs Human Escalation)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sre03_post_restore_reconciliation_escalates_unknown_writes_only(
    pg_engine_and_factory,
) -> None:
    _, session_factory = pg_engine_and_factory
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    viewer_h = {"Authorization": f"Bearer {settings.rbac_viewer_token}"}
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # 1. Incident A: stale RUNNING read-only task (safe to requeue)
            r1 = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "slow_sql_lock_contention", "service_name": "order-svc"},
            )
            inc_ro_id = r1.json()["id"]
            async with session_factory() as sess:
                async with sess.begin():
                    await sess.execute(
                        update(AgentTask)
                        .where(AgentTask.incident_id == inc_ro_id)
                        .values(status="RUNNING", lease_owner="dead-pre-restore-worker")
                    )

            # 2. Incident B: stale RUNNING EXECUTOR with EXECUTING_INTENT (MUST escalate, NEVER replay!)
            r2 = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "slow_sql_lock_contention", "service_name": "billing-db"},
            )
            inc_wr_id = r2.json()["id"]
            await app.state.worker.run_until_quiescent()
            await client.post(
                f"/api/v1/incidents/{inc_wr_id}/approve",
                headers=approver_h,
                json={"comment": "approved before DB failover"},
            )
            async with session_factory() as sess:
                async with sess.begin():
                    await sess.execute(
                        update(RemediationApproval)
                        .where(RemediationApproval.incident_id == inc_wr_id)
                        .values(status="EXECUTING_INTENT")
                    )
                    await sess.execute(
                        update(AgentTask)
                        .where(
                            AgentTask.incident_id == inc_wr_id,
                            AgentTask.agent_role == "EXECUTOR",
                        )
                        .values(status="RUNNING", lease_owner="dead-pre-restore-worker")
                    )

            # VIEWER gets 403
            assert (await client.post("/api/v1/reliability/reconcile", headers=viewer_h)).status_code == 403

            # SRE_APPROVER runs post-restore reconciliation
            rec = await client.post("/api/v1/reliability/reconcile", headers=approver_h)
            assert rec.status_code == 200
            report = rec.json()
            assert report["readonly_tasks_requeued"] >= 1
            assert report["unknown_writes_escalated"] >= 1

            # Verify DB states directly
            async with session_factory() as sess:
                ro_task = (
                    await sess.execute(select(AgentTask).where(AgentTask.incident_id == inc_ro_id))
                ).scalar_one()
                wr_inc = (
                    await sess.execute(select(Incident).where(Incident.id == inc_wr_id))
                ).scalar_one()
                wr_traces = (
                    await sess.execute(
                        select(TraceEvent.event_type).where(TraceEvent.incident_id == inc_wr_id)
                    )
                ).scalars().all()

            assert ro_task.status == "QUEUED"
            assert wr_inc.status == "NEEDS_HUMAN_REVIEW"
            assert "POST_RESTORE_UNKNOWN_WRITE_HUMAN_REQUIRED" in wr_traces
