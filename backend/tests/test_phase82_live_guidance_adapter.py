"""Phase 8.2 Track B tests: Academy Guidance A2A Adapter LIVE Neo4j + eie-advisor probes."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
from typing import Any

from asgi_lifespan import LifespanManager
import httpx
import pytest

from app.a2a.client import A2AClient
from app.a2a.models import A2ATaskRequest
from app.agents.semantics import EvidenceSource
from app.agents.tools import PolicyGuard, ToolRegistry
from app.config import Settings
from app.db.models import Incident
from app.main import create_app

REPO_ROOT = Path(__file__).resolve().parents[2]
ADAPTER_APP_PATH = REPO_ROOT / "adapters" / "guidance_a2a_adapter" / "app.py"


def _load_adapter_module():
    mod_name = "guidance_a2a_adapter_phase82"
    if mod_name in sys.modules:
        return sys.modules[mod_name]
    spec = importlib.util.spec_from_file_location(mod_name, ADAPTER_APP_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakeNeo4jResult:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    async def data(self) -> list[dict[str, Any]]:
        return list(self._rows)


class _FakeNeo4jSession:
    def __init__(self, access_mode: str, query_log: list[tuple[str, str]]) -> None:
        self.access_mode = access_mode
        self.query_log = query_log

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def run(self, cypher: str) -> _FakeNeo4jResult:
        self.query_log.append((self.access_mode, cypher))
        if cypher.startswith("RETURN 1"):
            return _FakeNeo4jResult([{"ok": 1}])
        if cypher.startswith("SHOW TRANSACTIONS"):
            return _FakeNeo4jResult(
                [
                    {
                        "transactionId": "neo4j-tx-101",
                        "currentQuery": "MATCH (c:Concept)-[:PREREQ*1..4]->(p) RETURN p",
                        "status": "Running",
                        "elapsedTime": 2450,
                    },
                    {
                        "transactionId": "neo4j-tx-102",
                        "currentQuery": "RETURN 1",
                        "status": "Running",
                        "elapsedTime": 15,
                    },
                ]
            )
        if cypher.startswith("SHOW INDEXES"):
            return _FakeNeo4jResult(
                [
                    {
                        "name": "idx_concept_id",
                        "state": "ONLINE",
                        "type": "RANGE",
                        "labelsOrTypes": ["Concept"],
                        "properties": ["id"],
                    },
                    {
                        "name": "idx_course_code",
                        "state": "POPULATING",
                        "type": "RANGE",
                        "labelsOrTypes": ["Course"],
                        "properties": ["code"],
                    },
                ]
            )
        if "count(n)" in cypher:
            return _FakeNeo4jResult([{"node_count": 4820}])
        if "count(r)" in cypher:
            return _FakeNeo4jResult([{"rel_count": 12940}])
        return _FakeNeo4jResult([])


class _FakeNeo4jDriver:
    def __init__(self, query_log: list[tuple[str, str]]) -> None:
        self.query_log = query_log
        self.closed = False

    def session(self, *, default_access_mode: str = "WRITE") -> _FakeNeo4jSession:
        return _FakeNeo4jSession(default_access_mode, self.query_log)

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_live_neo4j_probe_strict_read_only_and_zero_synthetic_mixing() -> None:
    """① ADAPTER_MODE=live Neo4j probe uses default_access_mode=READ, returns real LIVE metrics with zero mock fields."""
    adapter_mod = _load_adapter_module()
    query_log: list[tuple[str, str]] = []
    fake_driver = _FakeNeo4jDriver(query_log)

    adapter_app = adapter_mod.create_adapter_app(
        adapter_mode="live",
        neo4j_uri="bolt://eie-neo4j:7687",
        neo4j_user="neo4j",
        neo4j_password="super-secret-neo4j-password",
        neo4j_driver_factory=lambda uri, user, pwd, timeout: fake_driver,
    )
    client = A2AClient(transport=httpx.ASGITransport(app=adapter_app))
    resp = await client.send_task(
        "http://guidance.local",
        A2ATaskRequest(
            task_id="t-neo4j-live",
            skill_id="diagnose_neo4j_cypher",
            input={"service_name": "eie-neo4j"},
            metadata={"incident_id": "inc-live-neo4j"},
        ),
    )

    assert resp.state == "COMPLETED"
    art = resp.artifacts
    assert art["evidence_source"] == "LIVE"
    assert art["source"] == "neo4j"
    assert art["available"] is True
    assert art["active_transactions"] == 2
    assert art["slow_cypher_count"] == 1
    assert art["total_indexes"] == 2
    assert art["online_indexes"] == 1
    assert len(art["unhealthy_indexes"]) == 1
    assert art["unhealthy_indexes"][0]["state"] == "POPULATING"
    assert art["node_count"] == 4820
    assert art["relationship_count"] == 12940
    assert "slow_cypher_count_5m" not in art  # zero mock field mixing
    assert fake_driver.closed is True
    assert all(mode == "READ" for mode, _ in query_log)


@pytest.mark.asyncio
async def test_live_rag_probe_eie_advisor_health_and_prometheus_metrics() -> None:
    """② ADAPTER_MODE=live RAG probe collects real eie-advisor health + Prometheus metrics with evidence_source=LIVE."""
    adapter_mod = _load_adapter_module()

    def rag_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/health":
            return httpx.Response(200, json={"status": "healthy", "vector_db": "connected"})
        if req.url.path == "/metrics":
            prom_text = (
                "# HELP rag_retrieval_latency_ms RAG retrieval latency\n"
                'rag_retrieval_latency_ms{quantile="0.99"} 642.5\n'
                'http_requests_error_total{service="eie-advisor"} 3\n'
            )
            return httpx.Response(200, text=prom_text, headers={"Content-Type": "text/plain"})
        return httpx.Response(404)

    adapter_app = adapter_mod.create_adapter_app(
        adapter_mode="live",
        rag_health_url="http://eie-advisor:8000/health",
        rag_metrics_url="http://eie-advisor:8000/metrics",
        rag_transport=httpx.MockTransport(rag_handler),
    )
    client = A2AClient(transport=httpx.ASGITransport(app=adapter_app))
    resp = await client.send_task(
        "http://guidance.local",
        A2ATaskRequest(
            task_id="t-rag-live",
            skill_id="diagnose_rag_pipeline",
            input={"service_name": "eie-advisor"},
            metadata={"incident_id": "inc-live-rag"},
        ),
    )

    assert resp.state == "COMPLETED"
    art = resp.artifacts
    assert art["evidence_source"] == "LIVE"
    assert art["source"] == "eie-advisor"
    assert art["available"] is True
    assert art["health_http_status"] == 200
    assert art["metrics_http_status"] == 200
    assert art["health_summary"]["vector_db"] == "connected"
    assert art["prometheus_metrics"]['rag_retrieval_latency_ms{quantile="0.99"}'] == 642.5
    assert "empty_recall_rate" not in art  # zero mock field mixing


@pytest.mark.asyncio
async def test_live_mode_unreachable_or_auth_error_degrades_without_credential_leak_or_mock_fallback() -> None:
    """③ Unreachable / auth failure in ADAPTER_MODE=live MUST return available=False, redact passwords, and NEVER fall back to Mock."""
    adapter_mod = _load_adapter_module()
    secret_pwd = "TopSecretNeo4jPwd991!"

    def failing_driver(uri: str, user: str, pwd: str, timeout: float):
        raise RuntimeError(f"AuthError connecting to bolt://{user}:{secret_pwd}@eie-neo4j:7687")

    def failing_rag(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("eie-advisor connection timed out")

    adapter_app = adapter_mod.create_adapter_app(
        adapter_mode="live",
        neo4j_uri="bolt://eie-neo4j:7687",
        neo4j_user="neo4j",
        neo4j_password=secret_pwd,
        rag_health_url="http://eie-advisor:8000/health",
        rag_metrics_url="http://eie-advisor:8000/metrics",
        neo4j_driver_factory=failing_driver,
        rag_transport=httpx.MockTransport(failing_rag),
    )
    client = A2AClient(transport=httpx.ASGITransport(app=adapter_app))

    neo4j_resp = await client.send_task(
        "http://guidance.local",
        A2ATaskRequest(task_id="t-n-down", skill_id="diagnose_neo4j_cypher", input={}),
    )
    assert neo4j_resp.state == "COMPLETED"
    assert neo4j_resp.artifacts["evidence_source"] == "LIVE"
    assert neo4j_resp.artifacts["available"] is False
    assert secret_pwd not in (neo4j_resp.artifacts.get("error") or "")
    assert "***" in (neo4j_resp.artifacts.get("error") or "")
    assert "slow_cypher_count_5m" not in neo4j_resp.artifacts

    rag_resp = await client.send_task(
        "http://guidance.local",
        A2ATaskRequest(task_id="t-r-down", skill_id="diagnose_rag_pipeline", input={}),
    )
    assert rag_resp.state == "COMPLETED"
    assert rag_resp.artifacts["evidence_source"] == "LIVE"
    assert rag_resp.artifacts["available"] is False
    assert "empty_recall_rate" not in rag_resp.artifacts


@pytest.mark.asyncio
async def test_undeclared_or_write_skill_rejected_fail_closed_and_a2a_blackboard_live_tag() -> None:
    """④ Undeclared/write skill returns REJECTED; delegate_a2a_diagnosis preserves evidence_source=LIVE."""
    adapter_mod = _load_adapter_module()
    query_log: list[tuple[str, str]] = []
    adapter_app = adapter_mod.create_adapter_app(
        adapter_mode="live",
        neo4j_uri="bolt://eie-neo4j:7687",
        neo4j_driver_factory=lambda uri, user, pwd, timeout: _FakeNeo4jDriver(query_log),
    )
    a2a_client = A2AClient(transport=httpx.ASGITransport(app=adapter_app))

    # Undeclared write skill -> REJECTED
    rej = await a2a_client.send_task(
        "http://guidance.local",
        A2ATaskRequest(task_id="t-write-reject", skill_id="execute_cypher_write", input={}),
    )
    assert rej.state == "REJECTED"
    assert "Fail-Closed" in (rej.error or "")

    # delegate_a2a_diagnosis preserves LIVE evidence_source
    guard = PolicyGuard(ToolRegistry(execution_mode="live"))
    inc = Incident(
        title="Live A2A Neo4j check",
        severity="P1",
        service_name="eie-neo4j",
        fault_type="guidance_neo4j_slow_cypher",
        status="DIAGNOSING",
        alert_payload={},
        blackboard={},
    )
    _, out = await guard.execute_authorized_async(
        agent_role="DB_DIAGNOSTICS",
        tool_name="delegate_a2a_diagnosis",
        incident=inc,
        context={
            "incident_id": str(inc.id),
            "fault_type": inc.fault_type,
            "service_name": inc.service_name,
            "a2a_client": a2a_client,
            "a2a_peer_urls": ["http://guidance.local"],
        },
        approval=None,
    )
    assert out["a2a_status"] == "COMPLETED"
    assert out["evidence_source"] == EvidenceSource.LIVE.value
    assert out["artifacts"]["source"] == "neo4j"
    assert out["artifacts"]["available"] is True


@pytest.mark.asyncio
async def test_guidance_test_connection_endpoint_auth_and_zero_credential_leakage(
    pg_engine_and_factory,
    redis_client,
) -> None:
    """⑤ POST /api/v1/a2a/guidance/test-connection enforces VIEWER+ auth and NEVER leaks Neo4j credentials."""
    adapter_mod = _load_adapter_module()
    secret_pwd = "UltraSecretNeo4jPass_82B!"
    secret_uri = f"bolt://neo4j:{secret_pwd}@127.0.0.1:7687"

    def failing_neo4j(uri: str, user: str, pwd: str, timeout: float):
        raise RuntimeError(f"Unauthorized for {secret_uri} with password={secret_pwd}")

    def healthy_advisor(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/health":
            return httpx.Response(200, json={"status": "healthy"})
        return httpx.Response(200, json={"rag": {"bm25_docs": 227}})

    adapter_app = adapter_mod.create_adapter_app(
        adapter_mode="live",
        neo4j_uri=secret_uri,
        neo4j_user="neo4j",
        neo4j_password=secret_pwd,
        rag_health_url="http://127.0.0.1:8008/api/health",
        rag_metrics_url="http://127.0.0.1:8008/api/metrics",
        neo4j_driver_factory=failing_neo4j,
        rag_transport=httpx.MockTransport(healthy_advisor),
    )
    a2a_client = A2AClient(transport=httpx.ASGITransport(app=adapter_app))

    settings = Settings(auto_init_db=False, embedded_workers=False)
    app = create_app(
        settings=settings,
        database_url=settings.test_database_url,
        redis_url=settings.test_redis_url,
        a2a_client=a2a_client,
        a2a_peer_urls=["http://guidance-live.local"],
    )

    viewer_headers = {"Authorization": f"Bearer {settings.rbac_viewer_token}"}
    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            # 1. Anonymous -> 401 AUTH_REQUIRED
            r_unauth = await client.post("/api/v1/a2a/guidance/test-connection")
            assert r_unauth.status_code == 401

            # 2. VIEWER -> 200 OK with live probe status and ZERO password/URI leakage
            r_ok = await client.post(
                "/api/v1/a2a/guidance/test-connection",
                headers=viewer_headers,
            )
            assert r_ok.status_code == 200
            raw_text = r_ok.text
            assert secret_pwd not in raw_text
            assert secret_uri not in raw_text

            body = r_ok.json()
            assert body["peer_found"] is True
            assert body["adapter_mode"] == "live"
            assert body["neo4j"]["configured"] is True
            assert body["neo4j_password_configured"] is True
            assert body["neo4j"]["available"] is False
            assert "***" in (body["neo4j"]["error"] or "")
            assert body["advisor"]["configured"] is True
            assert body["advisor"]["available"] is True
            assert body["advisor"]["rtt_ms"] is not None
