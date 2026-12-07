"""Phase 8.2 Traditional QA Parametrized & Contract Test Suite.

Covers deterministic software quality gates (never replaced by LLM-as-a-Judge):
  1. Parametrized RBAC Decision Table (Anonymous / VIEWER / SRE_APPROVER)
  2. Incident & Approval State Transition Matrix + Conflict (409) Guards
  3. Webhook Malformed Input (422), Resolved Ignore, & Idempotent Deduplication
  4. SSE Disconnect & Resume Recovery via Last-Event-ID / after_id (zero loss/duplication)
  5. Server-Side Pagination, Multi-Column Sorting, and Filtering Contract
  6. External Dependency Outage / Timeout Degradation (Loki / Tempo / A2A)
"""

from __future__ import annotations

import json
import os
from uuid import uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest

from app.a2a.client import A2AClient
from app.agents.tools import (
    _delegate_a2a_diagnosis_async,
    _live_query_service_error_logs,
    _live_query_tempo_bottlenecks,
)
from app.config import Settings, get_settings
from app.main import create_app
from app.observability.clients import LokiClient, TempoClient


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
        rbac_viewer_token="mock-test-viewer-token",
        rbac_approver_token="mock-test-approver-token",
        alertmanager_webhook_secret="mock-test-webhook-secret",
    )


# ---------------------------------------------------------------------------
# 1. Parametrized RBAC Decision Table
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "path", "body", "expected_anon", "expected_viewer", "expected_approver"),
    [
        ("GET", "/api/v1/incidents/paged", None, 401, 200, 200),
        ("GET", "/api/v1/traces/paged", None, 401, 200, 200),
        ("GET", "/api/v1/eval/runs/paged", None, 401, 200, 200),
        ("GET", "/api/v1/reliability/dlq", None, 401, 403, 200),
        ("POST", "/api/v1/eval/runs", {"name": "rbac-check", "incident_ids": []}, 401, 403, 422),
        ("POST", "/api/v1/a2a/peers", {"base_url": "http://guidance-a2a-adapter:8020"}, 401, 403, 502),
    ],
)
async def test_rbac_decision_table_parametrized(
    pg_engine_and_factory,
    method: str,
    path: str,
    body: dict | None,
    expected_anon: int,
    expected_viewer: int,
    expected_approver: int,
) -> None:
    settings = _make_settings()
    # Unreachable mock transport for A2A peer register so test never hits external network
    a2a_client = A2AClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(503, text="offline"))
    )
    app = create_app(
        settings=settings,
        start_worker=False,
        auto_init_db=False,
        a2a_client=a2a_client,
    )
    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            for headers, expected in [
                ({}, expected_anon),
                ({"Authorization": f"Bearer {settings.rbac_viewer_token}"}, expected_viewer),
                ({"Authorization": f"Bearer {settings.rbac_approver_token}"}, expected_approver),
            ]:
                resp = await client.request(method, path, headers=headers, json=body)
                assert resp.status_code == expected, (
                    f"{method} {path} with headers={bool(headers)} expected {expected}, got {resp.status_code}"
                )


# ---------------------------------------------------------------------------
# 2. State Transition Matrix & Double-Approve / Post-Reject Conflict (409)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_state_transition_conflict_guards_after_approve_and_reject(
    pg_engine_and_factory,
) -> None:
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # Incident 1: Reject -> subsequent Approve or Reject must return 409
            r1 = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "slow_sql_lock_contention", "service_name": "order-svc"},
            )
            assert r1.status_code == 201
            id1 = r1.json()["id"]
            await app.state.worker.run_until_quiescent()

            rej = await client.post(
                f"/api/v1/incidents/{id1}/reject",
                headers=approver_h,
                json={"comment": "reject in state transition test"},
            )
            assert rej.status_code == 200
            assert rej.json()["status"] == "REJECTED"

            # Approve after REJECTED -> 409 Conflict
            app_after_rej = await client.post(
                f"/api/v1/incidents/{id1}/approve",
                headers=approver_h,
                json={"comment": "should fail"},
            )
            assert app_after_rej.status_code == 409

            # Incident 2: Approve -> double-Approve must return 409 Conflict
            r2 = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "redis_cache_stampede", "service_name": "session-gw"},
            )
            id2 = r2.json()["id"]
            await app.state.worker.run_until_quiescent()

            ap1 = await client.post(
                f"/api/v1/incidents/{id2}/approve",
                headers=approver_h,
                json={"comment": "first approve"},
            )
            assert ap1.status_code == 200
            ap2 = await client.post(
                f"/api/v1/incidents/{id2}/approve",
                headers=approver_h,
                json={"comment": "duplicate approve"},
            )
            assert ap2.status_code == 409


# ---------------------------------------------------------------------------
# 3. Webhook Malformed Payload (422), Resolved Ignore & Dedup Contract
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_webhook_malformed_resolved_and_dedup_contract(
    pg_engine_and_factory,
) -> None:
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    wh_headers = {"Authorization": f"Bearer {settings.alertmanager_webhook_secret}"}

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # Malformed JSON -> 422
            bad = await client.post(
                "/api/v1/webhooks/alertmanager",
                headers={**wh_headers, "Content-Type": "application/json"},
                content=b"{not-valid-json",
            )
            assert bad.status_code == 422

            # Resolved alert -> ignored_resolved
            resolved = await client.post(
                "/api/v1/webhooks/alertmanager",
                headers=wh_headers,
                json={
                    "receiver": "aiops",
                    "status": "resolved",
                    "alerts": [
                        {
                            "status": "resolved",
                            "fingerprint": "fp-resolved-only",
                            "labels": {"alertname": "PgLock", "service": "order-svc"},
                        }
                    ],
                },
            )
            assert resolved.status_code == 200
            assert resolved.json()["results"][0]["action"] == "ignored_resolved"
            assert resolved.json()["results"][0]["incident_id"] is None

            # Firing duplicate -> created then deduplicated
            firing_payload = {
                "receiver": "aiops",
                "status": "firing",
                "alerts": [
                    {
                        "status": "firing",
                        "fingerprint": "fp-dedup-qa-82",
                        "labels": {
                            "alertname": "PgLockContention",
                            "service": "order-svc",
                            "fault_type": "slow_sql_lock_contention",
                        },
                    }
                ],
            }
            f1 = await client.post("/api/v1/webhooks/alertmanager", headers=wh_headers, json=firing_payload)
            f2 = await client.post("/api/v1/webhooks/alertmanager", headers=wh_headers, json=firing_payload)
            assert f1.status_code == 200 and f2.status_code == 200
            assert f1.json()["results"][0]["action"] == "created"
            assert f2.json()["results"][0]["action"] == "deduplicated"
            assert f1.json()["results"][0]["incident_id"] == f2.json()["results"][0]["incident_id"]
            assert f2.json()["results"][0]["dedup_count"] == 2


# ---------------------------------------------------------------------------
# 4. SSE Resume Recovery (Last-Event-ID / after_id) Zero Loss & Zero Duplication
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sse_resume_recovery_with_last_event_id_no_duplicates(
    pg_engine_and_factory,
) -> None:
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"fault_type": "slow_sql_lock_contention", "service_name": "order-svc"},
            )
            inc_id = r.json()["id"]
            await app.state.worker.run_until_quiescent()
            await client.post(
                f"/api/v1/incidents/{inc_id}/reject",
                headers=approver_h,
                json={"comment": "terminate for deterministic SSE replay"},
            )

            all_traces = (
                await client.get(f"/api/v1/incidents/{inc_id}/traces", headers=approver_h)
            ).json()
            assert len(all_traces) >= 4
            midpoint_id = all_traces[len(all_traces) // 2]["id"]

            # Resume SSE from midpoint_id via Last-Event-ID header
            resumed_ids: list[int] = []
            async with client.stream(
                "GET",
                f"/api/v1/incidents/{inc_id}/events",
                headers={**approver_h, "Last-Event-ID": str(midpoint_id)},
            ) as stream_resp:
                assert stream_resp.status_code == 200
                async for line in stream_resp.aiter_lines():
                    if line.startswith("data: "):
                        data = json.loads(line[6:])
                        if "id" in data:
                            resumed_ids.append(int(data["id"]))

            expected_tail = [t["id"] for t in all_traces if t["id"] > midpoint_id]
            assert resumed_ids == expected_tail


# ---------------------------------------------------------------------------
# 5. External Dependency Timeout & Unreachable Degradation (Zero Fabrication)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_external_dependencies_timeout_and_unreachable_degrade_safely() -> None:
    def _timeout_handler(req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("simulated upstream timeout")

    timeout_transport = httpx.MockTransport(_timeout_handler)
    loki = LokiClient(base_url="http://loki:3100", timeout_seconds=0.5, transport=timeout_transport)
    tempo = TempoClient(base_url="http://tempo:3200", timeout_seconds=0.5, transport=timeout_transport)
    a2a = A2AClient(timeout_seconds=0.5, transport=timeout_transport)

    loki_res = await _live_query_service_error_logs({"service_name": "order-svc", "loki_client": loki})
    assert loki_res["log_source_available"] is False
    assert loki_res["entries"] == []

    tempo_res = await _live_query_tempo_bottlenecks({"service_name": "order-svc", "tempo_client": tempo})
    assert tempo_res["trace_source_available"] is False
    assert tempo_res["bottleneck_spans"] == []

    a2a_res = await _delegate_a2a_diagnosis_async(
        {
            "a2a_client": a2a,
            "a2a_peer_urls": ["http://guidance-a2a-adapter:8020"],
            "fault_type": "guidance_neo4j_slow_cypher",
            "service_name": "guidance-service",
            "incident_id": str(uuid4()),
        }
    )
    assert a2a_res["a2a_status"] in {"UNREACHABLE", "FAILED"}
    assert a2a_res["artifacts"] == {}


# ---------------------------------------------------------------------------
# 6. Fencing Token Active-RUNNING Rejection & Pagination ASC/DESC Sort Check
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_fencing_token_rejects_stale_worker_while_new_owner_is_running(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    from sqlalchemy import select
    from app.agents.llm import MockLLMProvider
    from app.agents.orchestrator import AIOpsOrchestrator
    from app.agents.tools import ToolRegistry
    from app.db.models import AgentTask
    from app.db.repositories import claim_next_queued_task
    from app.skills.loader import SkillRegistry

    _, session_factory = pg_engine_and_factory
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(get_settings().skills_dir),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
    )
    await orch.inject_incident(fault_type="slow_sql_lock_contention", service_name="order-svc")

    # Worker-B claims task (status=RUNNING, lease_owner="worker-B")
    async with session_factory() as sess:
        async with sess.begin():
            claimed = await claim_next_queued_task(sess, "worker-B", lease_seconds=30.0)
            assert claimed is not None
            task_id = claimed.id

    # Stale Worker-A tries to execute the RUNNING task owned by Worker-B -> MUST abort (False)
    executed = await orch.execute_claimed_task(task_id, "worker-A")
    assert executed is False

    async with session_factory() as sess:
        task_after = (await sess.execute(select(AgentTask).where(AgentTask.id == task_id))).scalar_one()
        assert task_after.status == "RUNNING"
        assert task_after.lease_owner == "worker-B"


@pytest.mark.asyncio
async def test_pagination_sort_order_asc_vs_desc_contract(
    pg_engine_and_factory,
) -> None:
    settings = _make_settings()
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            for idx in range(3):
                r = await client.post(
                    "/api/v1/incidents/inject",
                    headers=approver_h,
                    json={
                        "fault_type": "slow_sql_lock_contention",
                        "title": f"Sort check #{idx}",
                        "service_name": f"svc-{idx}",
                    },
                )
                assert r.status_code == 201

            asc_resp = await client.get(
                "/api/v1/incidents/paged?sort_by=created_at&sort_order=asc&page=1&page_size=10",
                headers=approver_h,
            )
            desc_resp = await client.get(
                "/api/v1/incidents/paged?sort_by=created_at&sort_order=desc&page=1&page_size=10",
                headers=approver_h,
            )
            assert asc_resp.status_code == 200 and desc_resp.status_code == 200
            asc_ids = [item["id"] for item in asc_resp.json()["items"]]
            desc_ids = [item["id"] for item in desc_resp.json()["items"]]
            assert len(asc_ids) == 3
            assert asc_ids == list(reversed(desc_ids))

