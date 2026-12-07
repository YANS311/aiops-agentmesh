"""Phase 8.1 Audit & Security Hardening Test Suite (RED -> GREEN -> REGRESSION).

Covers:
  - TC-LIVE-01: LIVE read-only probes never fabricate mock_fallback data when deps are missing/erroring
  - TC-LIVE-02: Post-Check never falsely reports VERIFIED on NO_MATCHING_TARGET, unavailable probe, or persisting locks
  - TC-SEC-01: Worker async execution path enforces execution_plan_hash & tool_name consistency (no retries on tamper)
  - TC-SEC-02: Worker async execution path enforces approval TTL expiration (TOCTOU protection)
  - TC-SEC-03: A2A SSRF allowlist & port guard (blocks metadata/DB/unauthorized hosts; allows authorized internal peer)
  - TC-SEC-04: Alertmanager Webhook native Basic Auth + Bearer + HMAC + rate limit (429)
  - TC-SEC-05: /metrics public exposure blocked in frontend/nginx.conf, optional METRICS_AUTH_TOKEN, and aiops_pg_waiting_locks gauge
  - TC-SEC-06: Live PG remediation parameter validation (invalid PIDs rejected)
"""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from unittest.mock import AsyncMock

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import select, update

from app.a2a.client import A2AClient
from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AIOpsOrchestrator, AgentWorker
from app.agents.tools import (
    PolicyViolationError,
    ToolRegistry,
    _live_inspect_pg_locks,
    _live_inspect_pg_stat_activity,
    _live_inspect_redis_hotkeys,
    _live_pg_terminate_whitelisted_backends,
    run_remediation_post_check,
)
from app.config import Settings, get_settings
from app.db.models import AgentTask, Incident, RemediationApproval, TraceEvent
from app.main import create_app
from app.skills.loader import SkillRegistry


def _test_urls() -> tuple[str, str]:
    s = get_settings()
    return (
        os.environ.get("TEST_DATABASE_URL", s.test_database_url),
        os.environ.get("TEST_REDIS_URL", s.test_redis_url),
    )


def _build_orchestrator_and_worker(session_factory, redis_bus):
    skills_dir = get_settings().skills_dir
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(skills_dir),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
    )
    worker = AgentWorker(orch, worker_id="worker-phase81-test")
    return orch, worker


# ---------------------------------------------------------------------------
# TC-LIVE-01: LIVE probes must NEVER return mock_fallback / fabricated values
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_live_01_live_probes_never_fabricate_mock_fallback() -> None:
    pg_act = await _live_inspect_pg_stat_activity({"service_name": "order-svc"})
    pg_locks = await _live_inspect_pg_locks({"service_name": "order-svc"})
    redis_hk = await _live_inspect_redis_hotkeys({"service_name": "order-svc"})

    for name, res in [
        ("pg_stat_activity", pg_act),
        ("pg_locks", pg_locks),
        ("redis_hotkeys", redis_hk),
    ]:
        assert res.get("mode") != "mock_fallback", f"{name} illegally fell back to mock_fallback"
        assert res.get("evidence_source") == "LIVE", f"{name} must preserve LIVE evidence_source"
        assert res.get("running_mode") == "LIVE", f"{name} must expose running_mode=LIVE"
        assert res.get("execution_status") == "EVIDENCE_UNAVAILABLE", (
            f"{name} must report execution_status=EVIDENCE_UNAVAILABLE"
        )
        assert res.get("verification_result") == "UNKNOWN", (
            f"{name} must report verification_result=UNKNOWN"
        )
        assert res.get("probe_available") is False, f"{name} must report probe_available=False"

    assert pg_act.get("suspect_pids") == []
    assert pg_act.get("total_connections") is None
    assert pg_locks.get("blocking_pids") == []
    assert pg_locks.get("waiting_locks") is None
    assert "catalog:flash_sale:top100" not in str(redis_hk)


# ---------------------------------------------------------------------------
# TC-LIVE-02: Post-Check must NEVER return false-positive VERIFIED
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_live_02_post_check_rejects_false_positive_verified(
    pg_engine_and_factory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, session_factory = pg_engine_and_factory
    incident = Incident(
        title="PG lock contention",
        severity="P0",
        service_name="order-svc",
        fault_type="slow_sql_lock_contention",
        status="EXECUTING_REMEDIATION",
        alert_payload={},
        blackboard={},
    )

    # Case A: NO_MATCHING_TARGET with a LIVE healthy DB session must STILL NEVER be VERIFIED
    async with session_factory() as live_sess:
        pc_no_target = await run_remediation_post_check(
            incident,
            {
                "executed_tool": "cancel_blocking_backend_pid",
                "simulated": False,
                "status": "NO_MATCHING_TARGET",
                "terminated_pids": [],
            },
            {"db_session": live_sess},
        )
    assert pc_no_target["outcome"] == "UNKNOWN"
    assert pc_no_target["verification_result"] == "UNKNOWN"

    # Case B: Missing db_session -> probe unavailable -> UNKNOWN (never VERIFIED)
    pc_unavail = await run_remediation_post_check(
        incident,
        {"executed_tool": "cancel_blocking_backend_pid", "simulated": False, "status": "EXECUTED"},
        {},
    )
    assert pc_unavail["outcome"] == "UNKNOWN"

    # Case C: Live lock probe reports waiting_locks > 0 -> FAILED (fault persists!)
    monkeypatch.setattr(
        "app.agents.tools._live_inspect_pg_locks",
        AsyncMock(
            return_value={
                "mode": "live",
                "running_mode": "LIVE",
                "execution_status": "EXECUTED",
                "verification_result": "NOT_APPLICABLE",
                "evidence_source": "LIVE",
                "probe_available": True,
                "source": "pg16-live:pg_locks",
                "total_locks": 10,
                "waiting_locks": 2,
                "blocking_pids": [9911],
            }
        ),
    )
    pc_persists = await run_remediation_post_check(
        incident,
        {"executed_tool": "cancel_blocking_backend_pid", "simulated": False, "status": "EXECUTED"},
        {"db_session": object()},
    )
    assert pc_persists["outcome"] == "FAILED"
    assert pc_persists["verification_result"] == "FAILED"


# ---------------------------------------------------------------------------
# TC-SEC-01 & TC-SEC-02: Worker async path enforces plan hash & TTL (TOCTOU)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_sec_01_worker_blocks_tampered_plan_hash_after_approval(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    orchestrator, worker = _build_orchestrator_and_worker(session_factory, redis_bus)

    incident = await orchestrator.inject_incident(
        fault_type="slow_sql_lock_contention",
        service_name="order-svc",
    )
    await worker.run_until_quiescent()

    # Approve normally (puts EXECUTOR task in QUEUED)
    await orchestrator.approve_remediation(
        incident.id, approved_by="sre-lead-01", comment="approved for tamper test"
    )

    # Simulate TOCTOU tampering of action_plan in DB AFTER approval but BEFORE worker executes
    async with session_factory() as sess:
        async with sess.begin():
            approval = (
                await sess.execute(
                    select(RemediationApproval).where(RemediationApproval.incident_id == incident.id)
                )
            ).scalar_one()
            tampered_plan = dict(approval.action_plan or {})
            tampered_plan["target_resource"] = "production-billing-db-tampered"
            approval.action_plan = tampered_plan

    # Worker attempts to execute queued EXECUTOR task -> MUST fail closed!
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        refreshed_inc = (
            await sess.execute(select(Incident).where(Incident.id == incident.id))
        ).scalar_one()
        refreshed_app = (
            await sess.execute(
                select(RemediationApproval).where(RemediationApproval.incident_id == incident.id)
            )
        ).scalar_one()
        exec_task = (
            await sess.execute(
                select(AgentTask).where(
                    AgentTask.incident_id == incident.id,
                    AgentTask.agent_role == "EXECUTOR",
                )
            )
        ).scalar_one()
        traces = (
            await sess.execute(
                select(TraceEvent.event_type).where(TraceEvent.incident_id == incident.id)
            )
        ).scalars().all()

    assert refreshed_inc.status == "FAILED"
    assert refreshed_app.status != "EXECUTED"
    assert refreshed_app.execution_result is None
    assert exec_task.status == "FAILED"
    assert exec_task.max_attempts == exec_task.attempt_count  # No dangerous retry!
    assert "PLAN_HASH_MISMATCH" in traces


@pytest.mark.asyncio
async def test_tc_sec_02_worker_blocks_expired_approval_before_execution(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    orchestrator, worker = _build_orchestrator_and_worker(session_factory, redis_bus)

    incident = await orchestrator.inject_incident(
        fault_type="slow_sql_lock_contention",
        service_name="order-svc",
    )
    await worker.run_until_quiescent()

    await orchestrator.approve_remediation(
        incident.id, approved_by="sre-lead-01", comment="approved before TTL expiry"
    )

    # Simulate approval TTL expiring while task waited in worker queue
    past = datetime.now(timezone.utc) - timedelta(seconds=60)
    async with session_factory() as sess:
        async with sess.begin():
            await sess.execute(
                update(RemediationApproval)
                .where(RemediationApproval.incident_id == incident.id)
                .values(expires_at=past)
            )

    await worker.run_until_quiescent()

    async with session_factory() as sess:
        refreshed_inc = (
            await sess.execute(select(Incident).where(Incident.id == incident.id))
        ).scalar_one()
        refreshed_app = (
            await sess.execute(
                select(RemediationApproval).where(RemediationApproval.incident_id == incident.id)
            )
        ).scalar_one()
        traces = (
            await sess.execute(
                select(TraceEvent.event_type).where(TraceEvent.incident_id == incident.id)
            )
        ).scalars().all()

    assert refreshed_inc.status == "EXPIRED"
    assert refreshed_app.status == "EXPIRED"
    assert refreshed_app.execution_result is None
    assert "APPROVAL_EXPIRED" in traces


# ---------------------------------------------------------------------------
# TC-SEC-03: A2A SSRF Allowlist & Port Guard
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_sec_03_a2a_ssrf_guard_blocks_unauthorized_targets(
    pg_engine_and_factory,
) -> None:
    test_db_url, test_redis_url = _test_urls()
    settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        redis_url=test_redis_url,
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        rbac_viewer_token="viewer-ssrf-test-token",
        rbac_approver_token="approver-ssrf-test-token",
        alertmanager_webhook_secret="webhook-ssrf-test-secret",
    )

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/.well-known/agent.json":
            return httpx.Response(
                200,
                json={
                    "name": "guidance-rag-neo4j-agent",
                    "description": "Authorized internal peer",
                    "url": "http://guidance-a2a-adapter:8020",
                    "version": "1.0.0",
                    "capabilities": {"readOnlyDiagnosticsOnly": True},
                    "skills": [
                        {
                            "id": "diagnose_neo4j_cypher",
                            "name": "Neo4j Probe",
                            "description": "Read-only",
                            "permission": "READ_ONLY",
                        }
                    ],
                },
            )
        return httpx.Response(404)

    a2a_client = A2AClient(transport=httpx.MockTransport(_mock_handler))
    app = create_app(
        settings=settings,
        start_worker=False,
        auto_init_db=False,
        a2a_client=a2a_client,
        a2a_peer_urls=[],
    )
    approver_headers = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    blocked_urls = [
        "http://169.254.169.254/latest/meta-data",
        "http://metadata.google.internal/computeMetadata/v1/",
        "http://postgres:5432",
        "http://redis:6379",
        "http://backend-api:8016",
        "http://127.0.0.1:22",
        "http://evil.example.com:8020",
        "http://user:pass@guidance-a2a-adapter:8020",
    ]

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            for bad_url in blocked_urls:
                r1 = await client.post(
                    "/api/v1/a2a/peers/discover",
                    headers=approver_headers,
                    json={"base_url": bad_url},
                )
                assert r1.status_code in {400, 403}, f"discover must block SSRF target {bad_url}, got {r1.status_code}"

                r2 = await client.post(
                    "/api/v1/a2a/peers",
                    headers=approver_headers,
                    json={"base_url": bad_url},
                )
                assert r2.status_code in {400, 403}, f"register must block SSRF target {bad_url}, got {r2.status_code}"

            # Legitimate authorized internal peer MUST still succeed
            ok = await client.post(
                "/api/v1/a2a/peers/discover",
                headers=approver_headers,
                json={"base_url": "http://guidance-a2a-adapter:8020"},
            )
            assert ok.status_code == 200


# ---------------------------------------------------------------------------
# TC-SEC-04: Alertmanager Webhook Native Basic Auth + Rate Limiting
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_sec_04_webhook_basic_auth_and_rate_limit(
    pg_engine_and_factory,
) -> None:
    test_db_url, test_redis_url = _test_urls()
    settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        redis_url=test_redis_url,
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        alertmanager_webhook_secret="am-native-secret-999",
        webhook_rate_limit_per_minute=2,
    )
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    payload = {
        "receiver": "aiops-agentmesh-webhook",
        "status": "firing",
        "alerts": [
            {
                "status": "firing",
                "fingerprint": "fp-basic-auth-01",
                "labels": {
                    "alertname": "PgLockContention",
                    "service": "order-svc",
                    "severity": "critical",
                    "fault_type": "slow_sql_lock_contention",
                },
                "annotations": {"summary": "PG lock test"},
            }
        ],
    }
    basic_good = base64.b64encode(b"alertmanager:am-native-secret-999").decode("ascii")
    basic_bad = base64.b64encode(b"alertmanager:wrong-secret").decode("ascii")

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_bad = await client.post(
                "/api/v1/webhooks/alertmanager",
                headers={"Authorization": f"Basic {basic_bad}"},
                json=payload,
            )
            assert r_bad.status_code == 403

            r1 = await client.post(
                "/api/v1/webhooks/alertmanager",
                headers={"Authorization": f"Basic {basic_good}"},
                json=payload,
            )
            assert r1.status_code == 200
            r2 = await client.post(
                "/api/v1/webhooks/alertmanager",
                headers={"Authorization": f"Basic {basic_good}"},
                json=payload,
            )
            assert r2.status_code == 200

            r3 = await client.post(
                "/api/v1/webhooks/alertmanager",
                headers={"Authorization": f"Basic {basic_good}"},
                json=payload,
            )
            assert r3.status_code == 429


# ---------------------------------------------------------------------------
# TC-SEC-05: /metrics public exposure blocked + PG lock gauge + optional token
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_sec_05_metrics_exposure_and_pg_lock_gauge(
    pg_engine_and_factory,
) -> None:
    nginx_conf = (Path(__file__).resolve().parents[2] / "frontend" / "nginx.conf").read_text(
        encoding="utf-8"
    )
    assert "proxy_pass http://backend-api:8016/metrics" not in nginx_conf, (
        "frontend/nginx.conf must NOT publicly proxy /metrics!"
    )

    test_db_url, test_redis_url = _test_urls()
    settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        redis_url=test_redis_url,
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        metrics_auth_token="prom-scrape-secret-88",
    )
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            assert (await client.get("/metrics")).status_code == 401
            ok = await client.get(
                "/metrics", headers={"Authorization": "Bearer prom-scrape-secret-88"}
            )
            assert ok.status_code == 200
            assert "aiops_pg_waiting_locks" in ok.text


# ---------------------------------------------------------------------------
# TC-SEC-06: Live PG remediation parameter validation (invalid PIDs blocked)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_tc_sec_06_live_pg_remediation_rejects_invalid_target_pids(
    pg_engine_and_factory,
) -> None:
    _, session_factory = pg_engine_and_factory
    async with session_factory() as sess:
        for bad_pids in ([-1], [0], ["not-an-int"], [1, -99]):
            with pytest.raises(PolicyViolationError):
                await _live_pg_terminate_whitelisted_backends(
                    {
                        "enable_live_remediation": True,
                        "db_session": sess,
                        "live_remediation_allowed_app_name": "target_order_svc",
                        "target_pids": bad_pids,
                    },
                    tool_name="cancel_blocking_backend_pid",
                    fallback_sync_fn=lambda _: {},
                )
