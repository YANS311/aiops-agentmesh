"""Phase 7.3 tests: LIVE Loki/Tempo diagnostic probes, graceful degradation, and Alertmanager Bearer/HMAC auth."""

from __future__ import annotations

import hashlib
import hmac
import json
from pathlib import Path
import time

from asgi_lifespan import LifespanManager
import httpx
import pytest

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.semantics import EvidenceSource
from app.agents.tools import PolicyGuard, ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.config import Settings
from app.db.repositories import get_incident_full
from app.main import create_app
from app.observability.clients import LokiClient, TempoClient
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"
TRACE_ID = "cd02e769552af10d2d404fe3470a9999"


def _mock_loki_error_response() -> dict:
    ts_ns = str(time.time_ns())
    line = json.dumps(
        {
            "ts": "2026-11-29T12:30:00Z",
            "level": "ERROR",
            "msg": "LIVE Loki error: asyncpg connection pool timeout on payment-core",
            "trace_id": TRACE_ID,
            "span_id": "2233445566778899",
        }
    )
    return {
        "status": "success",
        "data": {
            "resultType": "streams",
            "result": [
                {
                    "stream": {"service_name": "payment-core"},
                    "values": [[ts_ns, line]],
                }
            ],
        },
    }


def _mock_tempo_transport() -> httpx.MockTransport:
    base_ns = 1_700_000_000_000_000_000

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/search":
            return httpx.Response(
                200,
                json={
                    "traces": [
                        {
                            "traceID": TRACE_ID,
                            "rootServiceName": "payment-core",
                            "rootTraceName": "POST /api/v1/charge",
                            "durationMs": 1850,
                        }
                    ]
                },
            )
        if req.url.path == f"/api/traces/{TRACE_ID}":
            return httpx.Response(
                200,
                json={
                    "batches": [
                        {
                            "resource": {
                                "attributes": [
                                    {"key": "service.name", "value": {"stringValue": "payment-core"}}
                                ]
                            },
                            "scopeSpans": [
                                {
                                    "spans": [
                                        {
                                            "traceId": TRACE_ID,
                                            "spanId": "1111222233334444",
                                            "name": "pg.pool.acquire",
                                            "startTimeUnixNano": str(base_ns),
                                            "endTimeUnixNano": str(base_ns + 1_650_000_000),
                                            "status": {"code": "STATUS_CODE_ERROR"},
                                            "attributes": [],
                                        }
                                    ]
                                }
                            ],
                        }
                    ]
                },
            )
        return httpx.Response(404)

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_live_mode_loki_and_tempo_probes_populate_blackboard_with_zero_synthetic_mixing(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    loki_client = LokiClient(
        "http://loki.mock",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json=_mock_loki_error_response())
        ),
    )
    tempo_client = TempoClient("http://tempo.mock", transport=_mock_tempo_transport())

    tool_registry = ToolRegistry(
        execution_mode="live",
        loki_client=loki_client,
        tempo_client=tempo_client,
    )
    consumer = TrajectoryStreamConsumer(
        session_factory=session_factory,
        redis_bus=redis_bus,
        consumer_name="phase73-live-archiver",
    )
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=tool_registry,
        llm_provider=MockLLMProvider(),
        trajectory_consumer=consumer,
    )
    worker = AgentWorker(orch, worker_id="phase73-live-worker", trajectory_consumer=consumer)

    incident = await orch.inject_incident(
        fault_type="db_connection_pool_exhausted",
        service_name="payment-core",
    )
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        detail = await get_incident_full(sess, incident.id)

    assert detail is not None
    # Phase 8.8 evidence-sufficiency Fail-Closed: local test PG16 has low connection usage
    # and 0 idle-in-transaction targets, so incident safely routes to NEEDS_HUMAN_REVIEW
    # while still persisting full live Loki & Tempo blackboard evidence.
    assert detail.status == "NEEDS_HUMAN_REVIEW"
    evidence = (detail.blackboard or {}).get("evidence", {})

    log_ev = evidence["log_diagnostics"]
    assert log_ev["evidence_source"] == EvidenceSource.LIVE.value
    assert log_ev["log_source"] == "loki"
    assert log_ev["log_source_available"] is True
    assert len(log_ev["entries"]) == 1
    assert "LIVE Loki error" in log_ev["entries"][0]["message"]
    assert "error_count_5m" not in log_ev  # zero mock synthetic fields

    tempo_ev = evidence["tempo_bottlenecks"]
    assert tempo_ev["evidence_source"] == EvidenceSource.LIVE.value
    assert tempo_ev["trace_source"] == "tempo"
    assert tempo_ev["trace_source_available"] is True
    assert len(tempo_ev["bottleneck_spans"]) == 1
    assert tempo_ev["bottleneck_spans"][0]["span_name"] == "pg.pool.acquire"
    assert tempo_ev["bottleneck_spans"][0]["duration_ms"] == 1650.0
    assert tempo_ev["bottleneck_spans"][0]["status"] == "ERROR"


@pytest.mark.asyncio
async def test_live_mode_unreachable_loki_and_tempo_degrade_cleanly_without_mock_fallback(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory

    def timeout_transport(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("observability backend unreachable")

    tool_registry = ToolRegistry(
        execution_mode="live",
        loki_client=LokiClient("http://loki.down", transport=httpx.MockTransport(timeout_transport)),
        tempo_client=TempoClient("http://tempo.down", transport=httpx.MockTransport(timeout_transport)),
    )
    consumer = TrajectoryStreamConsumer(
        session_factory=session_factory,
        redis_bus=redis_bus,
        consumer_name="phase73-degraded-archiver",
    )
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=tool_registry,
        llm_provider=MockLLMProvider(),
        trajectory_consumer=consumer,
    )
    worker = AgentWorker(orch, worker_id="phase73-degraded-worker", trajectory_consumer=consumer)

    incident = await orch.inject_incident(
        fault_type="db_connection_pool_exhausted",
        service_name="payment-core",
    )
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        detail = await get_incident_full(sess, incident.id)

    # Worker must not crash or hang; incident still progresses safely.
    assert detail is not None
    # Phase 8.8 evidence-sufficiency Fail-Closed: local test PG16 has low connection usage
    # and 0 idle-in-transaction targets, so incident safely routes to NEEDS_HUMAN_REVIEW
    # while still persisting full live Loki & Tempo blackboard evidence.
    assert detail.status == "NEEDS_HUMAN_REVIEW"
    evidence = (detail.blackboard or {}).get("evidence", {})

    log_ev = evidence["log_diagnostics"]
    assert log_ev["evidence_source"] == EvidenceSource.LIVE.value
    assert log_ev["log_source"] == "loki"
    assert log_ev["log_source_available"] is False
    assert log_ev["entries"] == []
    assert log_ev.get("degraded_reason")

    tempo_ev = evidence["tempo_bottlenecks"]
    assert tempo_ev["evidence_source"] == EvidenceSource.LIVE.value
    assert tempo_ev["trace_source"] == "tempo"
    assert tempo_ev["trace_source_available"] is False
    assert tempo_ev["bottleneck_spans"] == []
    assert tempo_ev.get("degraded_reason")


@pytest.mark.asyncio
async def test_alertmanager_webhook_supports_both_hmac_and_bearer_token_and_rejects_invalid(
    pg_engine_and_factory,
    redis_client,
) -> None:
    secret = "phase73-alertmanager-strong-secret"
    settings = Settings(
        alertmanager_webhook_secret=secret,
        auto_init_db=False,
        embedded_workers=False,
    )
    app = create_app(
        settings=settings,
        database_url=settings.test_database_url,
        redis_url=settings.test_redis_url,
    )
    payload_bytes = json.dumps(
        {
            "version": "4",
            "status": "firing",
            "receiver": "aiops-agentmesh-webhook",
            "alerts": [
                {
                    "status": "firing",
                    "fingerprint": "fp-phase73-auth-01",
                    "labels": {
                        "alertname": "AIOpsOutboxBacklogHigh",
                        "severity": "critical",
                        "service": "aiops-relay",
                        "fault_type": "db_connection_pool_exhausted",
                    },
                    "annotations": {"summary": "Outbox backlog exceeded threshold"},
                }
            ],
        }
    ).encode("utf-8")

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            # 1. Missing credentials -> 401
            r_missing = await client.post(
                "/api/v1/webhooks/alertmanager",
                content=payload_bytes,
                headers={"Content-Type": "application/json"},
            )
            assert r_missing.status_code == 401

            # 2. Invalid Bearer token -> 403
            r_bad_bearer = await client.post(
                "/api/v1/webhooks/alertmanager",
                content=payload_bytes,
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer wrong-token",
                },
            )
            assert r_bad_bearer.status_code == 403

            # 3. Invalid HMAC signature -> 403
            r_bad_hmac = await client.post(
                "/api/v1/webhooks/alertmanager",
                content=payload_bytes,
                headers={
                    "Content-Type": "application/json",
                    "X-Alertmanager-Signature": "sha256=deadbeef",
                },
            )
            assert r_bad_hmac.status_code == 403

            # 4. Valid HMAC-SHA256 -> 200 (creates incident)
            valid_sig = hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).hexdigest()
            r_ok_hmac = await client.post(
                "/api/v1/webhooks/alertmanager",
                content=payload_bytes,
                headers={
                    "Content-Type": "application/json",
                    "X-Alertmanager-Signature": f"sha256={valid_sig}",
                },
            )
            assert r_ok_hmac.status_code == 200
            assert r_ok_hmac.json()["results"][0]["action"] == "created"

            # 5. Valid native Alertmanager Authorization: Bearer -> 200 (deduplicates same fingerprint)
            r_ok_bearer = await client.post(
                "/api/v1/webhooks/alertmanager",
                content=payload_bytes,
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {secret}",
                },
            )
            assert r_ok_bearer.status_code == 200
            assert r_ok_bearer.json()["results"][0]["action"] == "deduplicated"
            assert r_ok_bearer.json()["results"][0]["dedup_count"] == 2


@pytest.mark.asyncio
async def test_mock_mode_tempo_probe_returns_deterministic_mock_evidence() -> None:
    guard = PolicyGuard(ToolRegistry(execution_mode="mock"))
    from app.db.models import Incident

    inc = Incident(
        title="Mock Tempo probe",
        severity="P1",
        service_name="payment-core",
        fault_type="db_connection_pool_exhausted",
        status="DIAGNOSING",
        alert_payload={},
        blackboard={},
    )
    spec, out = await guard.execute_authorized_async(
        agent_role="LOG_DIAGNOSTICS",
        tool_name="query_tempo_bottlenecks",
        incident=inc,
        context={"service_name": "payment-core"},
        approval=None,
    )
    assert spec.name == "query_tempo_bottlenecks"
    assert out["evidence_source"] == EvidenceSource.MOCK.value
    assert out["trace_source"] == "tempo"
    assert out["trace_source_available"] is True
    assert len(out["bottleneck_spans"]) == 1
