"""Phase 7.2 tests: Reusable TempoClient/LokiClient and /api/v1/incidents/{id}/observability."""

from __future__ import annotations

import json
import time

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import update

from app.config import Settings
from app.db.models import Incident
from app.main import create_app
from app.observability.clients import (
    LokiClient,
    TempoClient,
    build_grafana_trace_url,
    extract_trace_id_from_traceparent,
)

SAMPLE_TRACE_ID = "ab02e769552af10d2d404fe3470a13f8"
SAMPLE_TRACEPARENT = f"00-{SAMPLE_TRACE_ID}-1122334455667788-01"


def _sample_tempo_payload(trace_id: str) -> dict:
    base_ns = 1_700_000_000_000_000_000
    return {
        "batches": [
            {
                "resource": {
                    "attributes": [{"key": "service.name", "value": {"stringValue": "aiops-api"}}]
                },
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": trace_id,
                                "spanId": "1122334455667788",
                                "name": "POST /api/v1/incidents/nl/confirm",
                                "startTimeUnixNano": str(base_ns),
                                "endTimeUnixNano": str(base_ns + 50_000_000),
                                "attributes": [],
                            },
                            {
                                "traceId": trace_id,
                                "spanId": "aaaaaaaaaaaaaaaa",
                                "parentSpanId": "1122334455667788",
                                "name": "SELECT",
                                "startTimeUnixNano": str(base_ns + 5_000_000),
                                "endTimeUnixNano": str(base_ns + 8_000_000),
                                "attributes": [
                                    {"key": "db.system", "value": {"stringValue": "postgresql"}}
                                ],
                            },
                        ]
                    }
                ],
            },
            {
                "resource": {
                    "attributes": [{"key": "service.name", "value": {"stringValue": "aiops-worker"}}]
                },
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": trace_id,
                                "spanId": "2233445566778899",
                                "parentSpanId": "1122334455667788",
                                "name": "worker.task.execute",
                                "startTimeUnixNano": str(base_ns + 60_000_000),
                                "endTimeUnixNano": str(base_ns + 120_000_000),
                                "attributes": [
                                    {"key": "aiops.stage", "value": {"boolValue": True}},
                                    {
                                        "key": "aiops.stage_name",
                                        "value": {"stringValue": "Agent 执行 (COORDINATOR)"},
                                    },
                                ],
                            },
                            {
                                "traceId": trace_id,
                                "spanId": "bbbbbbbbbbbbbbbb",
                                "parentSpanId": "2233445566778899",
                                "name": "COMMIT",
                                "startTimeUnixNano": str(base_ns + 115_000_000),
                                "endTimeUnixNano": str(base_ns + 118_000_000),
                                "attributes": [],
                            },
                        ]
                    }
                ],
            },
            {
                "resource": {
                    "attributes": [{"key": "service.name", "value": {"stringValue": "aiops-relay"}}]
                },
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": trace_id,
                                "spanId": "3344556677889900",
                                "parentSpanId": "1122334455667788",
                                "name": "outbox.relay.publish",
                                "startTimeUnixNano": str(base_ns + 130_000_000),
                                "endTimeUnixNano": str(base_ns + 145_000_000),
                                "attributes": [
                                    {"key": "aiops.stage", "value": {"boolValue": True}},
                                    {
                                        "key": "aiops.stage_name",
                                        "value": {"stringValue": "Outbox 异步投递 (ALERT_INJECTED)"},
                                    },
                                ],
                            },
                        ]
                    }
                ],
            },
        ]
    }


def _sample_loki_payload(trace_id: str) -> dict:
    ts_ns = str(time.time_ns())
    line = json.dumps(
        {
            "ts": "2026-11-29T12:00:00Z",
            "level": "INFO",
            "msg": "Completed agent task role=COORDINATOR status=COMPLETED",
            "trace_id": trace_id,
            "span_id": "2233445566778899",
        }
    )
    return {
        "status": "success",
        "data": {
            "resultType": "streams",
            "result": [
                {
                    "stream": {"service_name": "aiops-worker"},
                    "values": [[ts_ns, line]],
                }
            ],
        },
    }


@pytest.mark.asyncio
async def test_tempo_and_loki_clients_parse_and_degrade_gracefully() -> None:
    assert extract_trace_id_from_traceparent(SAMPLE_TRACEPARENT) == SAMPLE_TRACE_ID
    assert extract_trace_id_from_traceparent("invalid") is None
    url = build_grafana_trace_url("http://127.0.0.1:3000", SAMPLE_TRACE_ID)
    assert url.startswith("http://127.0.0.1:3000/explore?")
    assert SAMPLE_TRACE_ID in url

    tempo_ok = TempoClient(
        "http://tempo.local",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json=_sample_tempo_payload(SAMPLE_TRACE_ID))
        ),
    )
    t_res = await tempo_ok.get_trace(SAMPLE_TRACE_ID)
    assert t_res.available is True
    assert t_res.total_spans == 5
    biz = [s for s in t_res.spans if s.is_business_stage]
    assert len(biz) == 3
    assert {s.service_name for s in biz} == {"aiops-api", "aiops-worker", "aiops-relay"}

    loki_ok = LokiClient(
        "http://loki.local",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json=_sample_loki_payload(SAMPLE_TRACE_ID))
        ),
    )
    l_res = await loki_ok.query_by_trace_id(SAMPLE_TRACE_ID)
    assert l_res.available is True
    assert len(l_res.entries) == 1
    assert l_res.entries[0].trace_id == SAMPLE_TRACE_ID
    assert l_res.entries[0].service_name == "aiops-worker"

    # Unreachable / timeout degradation
    def fail_transport(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timed out")

    t_down = TempoClient("http://tempo.down", transport=httpx.MockTransport(fail_transport))
    l_down = LokiClient("http://loki.down", transport=httpx.MockTransport(fail_transport))
    assert (await t_down.get_trace(SAMPLE_TRACE_ID)).available is False
    assert (await l_down.query_by_trace_id(SAMPLE_TRACE_ID)).available is False


@pytest.mark.asyncio
async def test_incident_observability_endpoint_auth_filtering_and_degradation(
    pg_engine_and_factory,
    redis_client,
) -> None:
    _, session_factory = pg_engine_and_factory
    settings = Settings(
        enable_fault_injection=True,
        auto_init_db=False,
        embedded_workers=False,
        grafana_public_url="http://127.0.0.1:3000",
    )
    app = create_app(
        settings=settings,
        database_url=settings.test_database_url,
        redis_url=settings.test_redis_url,
    )

    async with LifespanManager(app):
        # Inject mock Tempo & Loki clients returning 3 business spans + 2 low-level SQL spans.
        app.state.tempo_client = TempoClient(
            "http://tempo.mock",
            transport=httpx.MockTransport(
                lambda req: httpx.Response(200, json=_sample_tempo_payload(SAMPLE_TRACE_ID))
            ),
        )
        app.state.loki_client = LokiClient(
            "http://loki.mock",
            transport=httpx.MockTransport(
                lambda req: httpx.Response(200, json=_sample_loki_payload(SAMPLE_TRACE_ID))
            ),
        )

        viewer_headers = {"Authorization": f"Bearer {settings.rbac_viewer_token}"}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            created = await client.post(
                "/api/v1/incidents/inject",
                json={"fault_type": "db_connection_pool_exhausted"},
                headers=viewer_headers,
            )
            assert created.status_code == 201
            incident_id = created.json()["id"]

            # Seed deterministic _trace_context into incident.blackboard
            async with session_factory() as sess:
                async with sess.begin():
                    await sess.execute(
                        update(Incident)
                        .where(Incident.id == incident_id)
                        .values(
                            blackboard={
                                "stage": "OPEN",
                                "evidence": {},
                                "_trace_context": {"traceparent": SAMPLE_TRACEPARENT},
                            }
                        )
                    )

            # 1. Unauthenticated -> 401 AUTH_REQUIRED
            unauth = await client.get(f"/api/v1/incidents/{incident_id}/observability")
            assert unauth.status_code == 401

            # 2. VIEWER default (include_low_level=false) -> hides SQL noise spans
            resp_filtered = await client.get(
                f"/api/v1/incidents/{incident_id}/observability",
                headers=viewer_headers,
            )
            assert resp_filtered.status_code == 200
            body = resp_filtered.json()
            assert body["trace_id"] == SAMPLE_TRACE_ID
            assert SAMPLE_TRACE_ID in body["grafana_trace_url"]
            assert body["tempo_available"] is True
            assert body["loki_available"] is True
            assert body["total_spans"] == 5
            assert body["business_span_count"] == 3
            assert body["hidden_low_level_spans"] == 2
            assert len(body["spans"]) == 3
            assert all(sp["is_business_stage"] is True for sp in body["spans"])
            assert len(body["logs"]) == 1

            # 3. include_low_level=true -> returns all 5 spans including SQL spans
            resp_all = await client.get(
                f"/api/v1/incidents/{incident_id}/observability?include_low_level=true",
                headers=viewer_headers,
            )
            assert resp_all.status_code == 200
            assert len(resp_all.json()["spans"]) == 5

            # 4. Tempo & Loki unreachable -> graceful 200 degradation (never 500)
            def err_transport(req: httpx.Request) -> httpx.Response:
                raise httpx.ConnectError("connection refused")

            app.state.tempo_client = TempoClient(
                "http://tempo.down", transport=httpx.MockTransport(err_transport)
            )
            app.state.loki_client = LokiClient(
                "http://loki.down", transport=httpx.MockTransport(err_transport)
            )
            resp_degraded = await client.get(
                f"/api/v1/incidents/{incident_id}/observability",
                headers=viewer_headers,
            )
            assert resp_degraded.status_code == 200
            deg = resp_degraded.json()
            assert deg["tempo_available"] is False
            assert deg["loki_available"] is False
            assert deg["tempo_error"]
            assert deg["loki_error"]
            assert deg["spans"] == []
            assert deg["logs"] == []
            assert SAMPLE_TRACE_ID in deg["grafana_trace_url"]
