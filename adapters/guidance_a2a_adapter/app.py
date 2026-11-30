"""Lightweight A2A Adapter for the Academy Intelligent Guidance Agent (Neo4j + RAG)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import os
import re
import time
from typing import Any, Literal

from fastapi import FastAPI, Request
import httpx
from pydantic import BaseModel, Field

ADAPTER_MODE = os.environ.get("ADAPTER_MODE", "mock").strip().lower()
GUIDANCE_NEO4J_URI = os.environ.get("GUIDANCE_NEO4J_URI", "").strip()
GUIDANCE_NEO4J_USER = os.environ.get("GUIDANCE_NEO4J_USER", "neo4j").strip()
GUIDANCE_NEO4J_PASSWORD = os.environ.get("GUIDANCE_NEO4J_PASSWORD", "")
GUIDANCE_NEO4J_SLOW_THRESHOLD_MS = float(
    os.environ.get("GUIDANCE_NEO4J_SLOW_THRESHOLD_MS", "1000")
)
GUIDANCE_RAG_HEALTH_URL = os.environ.get("GUIDANCE_RAG_HEALTH_URL", "").strip()
GUIDANCE_RAG_METRICS_URL = os.environ.get("GUIDANCE_RAG_METRICS_URL", "").strip()

DECLARED_READ_ONLY_SKILLS: frozenset[str] = frozenset(
    {"diagnose_neo4j_cypher", "diagnose_rag_pipeline"}
)

_CRED_URL_RE = re.compile(r"(://[^:/@\s]+:)([^@\s]+)(@)")
_PROM_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*(?:\{[^}]*\})?)\s+([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)"
)


def sanitize_error_message(exc: Exception | str, secrets: Sequence[str] = ()) -> str:
    """Redact passwords and URL userinfo credentials from error strings."""
    msg = str(exc)
    msg = _CRED_URL_RE.sub(r"\1***\3", msg)
    for sec in secrets:
        if sec and len(sec) >= 2:
            msg = msg.replace(sec, "***")
    return msg[:400]


def _elapsed_ms_from_value(raw: Any) -> float:
    """Convert Neo4j elapsedTime (Duration / int ms / ISO string) to milliseconds."""
    if raw is None:
        return 0.0
    if isinstance(raw, (int, float)):
        return float(raw)
    # neo4j.time.Duration exposes seconds & nanoseconds (or milliseconds attribute)
    if hasattr(raw, "seconds") and hasattr(raw, "nanoseconds"):
        return round(float(raw.seconds) * 1000.0 + float(raw.nanoseconds) / 1_000_000.0, 2)
    text = str(raw).strip()
    m = re.search(r"(\d+(?:\.\d+)?)\s*ms", text, re.IGNORECASE)
    if m:
        return float(m.group(1))
    m_iso = re.search(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?", text)
    if m_iso and any(m_iso.groups()):
        h = float(m_iso.group(1) or 0)
        mn = float(m_iso.group(2) or 0)
        s = float(m_iso.group(3) or 0)
        return round((h * 3600 + mn * 60 + s) * 1000.0, 2)
    return 0.0


def _parse_prometheus_highlights(text: str, limit: int = 12) -> dict[str, float]:
    """Extract key RAG / HTTP / latency / error metrics from Prometheus exposition text."""
    highlights: dict[str, float] = {}
    keywords = ("rag", "retrieval", "llm", "http", "latency", "duration", "error", "timeout", "vector")
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        m = _PROM_LINE_RE.match(s)
        if not m:
            continue
        name, raw_val = m.group(1), m.group(2)
        lowered = name.lower()
        if any(kw in lowered for kw in keywords):
            try:
                highlights[name] = float(raw_val)
            except ValueError:
                continue
            if len(highlights) >= limit:
                break
    return highlights


class AgentSkillCard(BaseModel):
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    permission: Literal["READ_ONLY"] = "READ_ONLY"
    input_schema: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)


class AgentCapabilities(BaseModel):
    streaming: bool = False
    pushNotifications: bool = False
    stateTransitionHistory: bool = False
    readOnlyDiagnosticsOnly: bool = True


class AgentCard(BaseModel):
    name: str
    description: str
    url: str
    version: str = "1.1.0"
    capabilities: AgentCapabilities = Field(default_factory=AgentCapabilities)
    skills: list[AgentSkillCard]


class A2ATaskRequest(BaseModel):
    task_id: str = Field(min_length=1)
    skill_id: str = Field(min_length=1)
    input: dict[str, Any] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)


class A2ATaskResponse(BaseModel):
    task_id: str = Field(min_length=1)
    state: Literal["COMPLETED", "FAILED", "REJECTED"]
    artifacts: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None


def _default_neo4j_driver_factory(uri: str, user: str, password: str, timeout: float) -> Any:
    from neo4j import AsyncGraphDatabase

    auth = (user, password) if user or password else None
    return AsyncGraphDatabase.driver(
        uri,
        auth=auth,
        connection_timeout=timeout,
        max_connection_lifetime=30,
    )


async def _run_read_query(session: Any, cypher: str) -> list[dict[str, Any]]:
    result = await session.run(cypher)
    if hasattr(result, "data"):
        return list(await result.data())
    rows: list[dict[str, Any]] = []
    async for record in result:
        rows.append(dict(record))
    return rows


async def _live_diagnose_neo4j_cypher(
    *,
    service: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    slow_threshold_ms: float = 1000.0,
    timeout_seconds: float = 3.0,
    driver_factory: Callable[[str, str, str, float], Any] | None = None,
) -> dict[str, Any]:
    """Strictly read-only LIVE Neo4j probe; zero synthetic fallback on failure."""
    if not neo4j_uri:
        return {
            "adapter_mode": "live",
            "evidence_source": "LIVE",
            "source": "neo4j",
            "service": service,
            "available": False,
            "error": "GUIDANCE_NEO4J_URI is not configured.",
        }

    factory = driver_factory or _default_neo4j_driver_factory
    driver: Any = None
    try:
        driver = factory(neo4j_uri, neo4j_user, neo4j_password, timeout_seconds)
        t0 = time.perf_counter()
        async with driver.session(default_access_mode="READ") as session:
            await _run_read_query(session, "RETURN 1 AS ok")
            rtt_ms = round((time.perf_counter() - t0) * 1000.0, 2)

            # 1. Active transactions & slow Cypher queries (Neo4j 5 SHOW TRANSACTIONS + legacy fallback)
            tx_rows: list[dict[str, Any]] = []
            try:
                tx_rows = await _run_read_query(
                    session,
                    "SHOW TRANSACTIONS YIELD transactionId, currentQuery, status, elapsedTime",
                )
            except Exception:
                try:
                    tx_rows = await _run_read_query(
                        session,
                        "CALL dbms.listTransactions() YIELD transactionId, currentQuery, status, elapsedTimeMillis",
                    )
                except Exception:
                    tx_rows = []

            slow_queries: list[dict[str, Any]] = []
            for tx in tx_rows:
                raw_elapsed = tx.get("elapsedTime")
                if raw_elapsed is None:
                    raw_elapsed = tx.get("elapsedTimeMillis")
                elapsed = _elapsed_ms_from_value(raw_elapsed)
                if elapsed >= slow_threshold_ms:
                    slow_queries.append(
                        {
                            "transaction_id": str(tx.get("transactionId", "")),
                            "status": str(tx.get("status", "")),
                            "elapsed_ms": elapsed,
                            "query": str(tx.get("currentQuery", ""))[:180],
                        }
                    )

            # 2. Index health (SHOW INDEXES + legacy fallback)
            idx_rows: list[dict[str, Any]] = []
            try:
                idx_rows = await _run_read_query(
                    session,
                    "SHOW INDEXES YIELD name, state, type, labelsOrTypes, properties",
                )
            except Exception:
                try:
                    idx_rows = await _run_read_query(session, "CALL db.indexes()")
                except Exception:
                    idx_rows = []

            unhealthy_indexes: list[dict[str, Any]] = []
            online_indexes = 0
            for idx in idx_rows:
                st = str(idx.get("state", "ONLINE")).upper()
                if st == "ONLINE":
                    online_indexes += 1
                elif st in {"POPULATING", "FAILED", "OFFLINE"}:
                    unhealthy_indexes.append(
                        {
                            "name": str(idx.get("name", "")),
                            "state": st,
                            "type": str(idx.get("type", "")),
                            "labels": idx.get("labelsOrTypes"),
                            "properties": idx.get("properties"),
                        }
                    )

            # 3. Graph scale overview (best-effort read-only count)
            node_count: int | None = None
            rel_count: int | None = None
            try:
                nc = await _run_read_query(session, "MATCH (n) RETURN count(n) AS node_count")
                if nc:
                    node_count = int(nc[0].get("node_count", 0))
                rc = await _run_read_query(session, "MATCH ()-[r]->() RETURN count(r) AS rel_count")
                if rc:
                    rel_count = int(rc[0].get("rel_count", 0))
            except Exception:
                pass

        return {
            "adapter_mode": "live",
            "evidence_source": "LIVE",
            "source": "neo4j",
            "service": service,
            "available": True,
            "rtt_ms": rtt_ms,
            "active_transactions": len(tx_rows),
            "slow_cypher_count": len(slow_queries),
            "slow_queries": slow_queries[:5],
            "total_indexes": len(idx_rows),
            "online_indexes": online_indexes,
            "unhealthy_indexes": unhealthy_indexes,
            "node_count": node_count,
            "relationship_count": rel_count,
        }
    except Exception as exc:
        return {
            "adapter_mode": "live",
            "evidence_source": "LIVE",
            "source": "neo4j",
            "service": service,
            "available": False,
            "error": sanitize_error_message(exc, [neo4j_password]),
        }
    finally:
        if driver is not None and hasattr(driver, "close"):
            try:
                await driver.close()
            except Exception:
                pass


async def _live_diagnose_rag_pipeline(
    *,
    service: str,
    health_url: str,
    metrics_url: str,
    timeout_seconds: float = 3.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    """Strictly read-only LIVE eie-advisor RAG probe; zero synthetic fallback on failure."""
    if not health_url and not metrics_url:
        return {
            "adapter_mode": "live",
            "evidence_source": "LIVE",
            "source": "eie-advisor",
            "service": service,
            "available": False,
            "error": "Neither GUIDANCE_RAG_HEALTH_URL nor GUIDANCE_RAG_METRICS_URL is configured.",
        }

    health_ok = False
    metrics_ok = False
    health_status: int | None = None
    health_rtt_ms: float | None = None
    health_payload: dict[str, Any] | str | None = None
    metrics_status: int | None = None
    metrics_rtt_ms: float | None = None
    prometheus_metrics: dict[str, float] = {}
    metrics_json_summary: dict[str, Any] | None = None
    errors: list[str] = []

    async with httpx.AsyncClient(timeout=timeout_seconds, transport=transport) as client:
        if health_url:
            t0 = time.perf_counter()
            try:
                resp = await client.get(health_url)
                health_rtt_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                health_status = resp.status_code
                health_ok = resp.status_code < 500
                try:
                    health_payload = resp.json()
                except ValueError:
                    health_payload = resp.text[:300]
            except Exception as exc:
                errors.append(f"health probe failed: {sanitize_error_message(exc)}")

        if metrics_url:
            t0 = time.perf_counter()
            try:
                resp = await client.get(metrics_url)
                metrics_rtt_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                metrics_status = resp.status_code
                if resp.status_code == 200:
                    metrics_ok = True
                    content_type = resp.headers.get("content-type", "").lower()
                    if "application/json" in content_type:
                        try:
                            parsed = resp.json()
                            if isinstance(parsed, dict):
                                metrics_json_summary = parsed
                        except ValueError:
                            pass
                    else:
                        prometheus_metrics = _parse_prometheus_highlights(resp.text)
                else:
                    errors.append(f"metrics endpoint returned HTTP {resp.status_code}")
            except Exception as exc:
                errors.append(f"metrics probe failed: {sanitize_error_message(exc)}")

    any_available = health_ok or metrics_ok
    result: dict[str, Any] = {
        "adapter_mode": "live",
        "evidence_source": "LIVE",
        "source": "eie-advisor",
        "service": service,
        "available": any_available,
        "health_http_status": health_status,
        "health_rtt_ms": health_rtt_ms,
        "health_summary": health_payload,
        "metrics_http_status": metrics_status,
        "metrics_rtt_ms": metrics_rtt_ms,
        "prometheus_metrics": prometheus_metrics,
        "metrics_json_summary": metrics_json_summary,
    }
    if errors:
        result["error"] = "; ".join(errors)
    return result


async def _probe_connectivity(
    *,
    adapter_mode: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    rag_health_url: str,
    rag_metrics_url: str,
    neo4j_driver_factory: Callable[[str, str, str, float], Any] | None,
    rag_transport: httpx.AsyncBaseTransport | None,
    timeout_seconds: float = 3.0,
) -> dict[str, Any]:
    """Read-only connectivity probe. NEVER returns URIs, usernames-with-secrets or passwords."""
    result: dict[str, Any] = {
        "adapter_mode": adapter_mode,
        "neo4j_configured": bool(neo4j_uri),
        "neo4j_password_configured": bool(neo4j_password),
        "rag_health_configured": bool(rag_health_url),
        "rag_metrics_configured": bool(rag_metrics_url),
        "neo4j": {"probed": False, "available": None, "rtt_ms": None, "error": None},
        "advisor": {"probed": False, "available": None, "rtt_ms": None, "error": None},
    }
    if adapter_mode != "live":
        result["note"] = "ADAPTER_MODE=mock: no live dependency probed."
        return result

    # eie-neo4j: strict READ session, single `RETURN 1` round trip.
    neo4j_state = result["neo4j"]
    if not neo4j_uri:
        neo4j_state.update(probed=True, available=False, error="GUIDANCE_NEO4J_URI is not configured.")
    else:
        factory = neo4j_driver_factory or _default_neo4j_driver_factory
        driver: Any = None
        try:
            driver = factory(neo4j_uri, neo4j_user, neo4j_password, timeout_seconds)
            t0 = time.perf_counter()
            async with driver.session(default_access_mode="READ") as session:
                await _run_read_query(session, "RETURN 1 AS ok")
            neo4j_state.update(
                probed=True,
                available=True,
                rtt_ms=round((time.perf_counter() - t0) * 1000.0, 2),
            )
        except Exception as exc:
            neo4j_state.update(
                probed=True,
                available=False,
                error=sanitize_error_message(exc, [neo4j_password, neo4j_user]),
            )
        finally:
            if driver is not None and hasattr(driver, "close"):
                try:
                    await driver.close()
                except Exception:
                    pass

    # eie-advisor: reuse the read-only HTTP probe.
    rag = await _live_diagnose_rag_pipeline(
        service="eie-advisor",
        health_url=rag_health_url,
        metrics_url=rag_metrics_url,
        timeout_seconds=timeout_seconds,
        transport=rag_transport,
    )
    result["advisor"] = {
        "probed": True,
        "available": bool(rag.get("available")),
        "rtt_ms": rag.get("health_rtt_ms") if rag.get("health_rtt_ms") is not None else rag.get("metrics_rtt_ms"),
        "error": rag.get("error"),
    }
    return result


def _mock_diagnose_neo4j_cypher(service: str) -> dict[str, Any]:
    return {
        "adapter_mode": "mock",
        "evidence_source": "MOCK",
        "source": "guidance-neo4j-diagnostics",
        "service": service,
        "available": True,
        "slow_cypher_count_5m": 27,
        "p99_cypher_ms": 4820,
        "active_transactions": 58,
        "connection_pool_utilization": 0.94,
        "top_slow_cypher": (
            "MATCH (s:Student)-[:STUDIED]->(c:Concept)-[:PREREQ*1..4]->(p:Concept) "
            "WHERE c.course_id = $course_id RETURN p LIMIT 50"
        ),
        "missing_index_hints": [
            "CREATE INDEX idx_concept_course_id FOR (c:Concept) ON (c.course_id)",
            "CREATE INDEX idx_student_id FOR (s:Student) ON (s.student_id)",
        ],
    }


def _mock_diagnose_rag_pipeline(service: str) -> dict[str, Any]:
    return {
        "adapter_mode": "mock",
        "evidence_source": "MOCK",
        "source": "guidance-rag-telemetry",
        "service": service,
        "available": True,
        "rag_p95_ms": 2340,
        "rag_p99_ms": 4910,
        "empty_recall_rate": 0.31,
        "vector_store_status": "HIGH_HNSW_EF_CONTENTION",
        "embedding_queue_depth": 146,
        "recent_timeout_logs": (
            "TimeoutError: HybridMilvusRetriever timed out after 3000ms "
            "(collection=academy_syllabus_v3, efSearch=512)"
        ),
    }


def create_adapter_app(
    *,
    adapter_mode: str | None = None,
    neo4j_uri: str | None = None,
    neo4j_user: str | None = None,
    neo4j_password: str | None = None,
    rag_health_url: str | None = None,
    rag_metrics_url: str | None = None,
    neo4j_driver_factory: Callable[[str, str, str, float], Any] | None = None,
    rag_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    resolved_mode = (adapter_mode if adapter_mode is not None else ADAPTER_MODE).strip().lower()
    resolved_neo4j_uri = (neo4j_uri if neo4j_uri is not None else GUIDANCE_NEO4J_URI).strip()
    resolved_neo4j_user = (neo4j_user if neo4j_user is not None else GUIDANCE_NEO4J_USER).strip()
    resolved_neo4j_password = (
        neo4j_password if neo4j_password is not None else GUIDANCE_NEO4J_PASSWORD
    )
    resolved_rag_health = (
        rag_health_url if rag_health_url is not None else GUIDANCE_RAG_HEALTH_URL
    ).strip()
    resolved_rag_metrics = (
        rag_metrics_url if rag_metrics_url is not None else GUIDANCE_RAG_METRICS_URL
    ).strip()

    app = FastAPI(title="Academy Guidance A2A Adapter", version="1.1.0")

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "adapter_mode": resolved_mode}

    @app.get("/connectivity")
    async def connectivity() -> dict[str, Any]:
        return await _probe_connectivity(
            adapter_mode=resolved_mode,
            neo4j_uri=resolved_neo4j_uri,
            neo4j_user=resolved_neo4j_user,
            neo4j_password=resolved_neo4j_password,
            rag_health_url=resolved_rag_health,
            rag_metrics_url=resolved_rag_metrics,
            neo4j_driver_factory=neo4j_driver_factory,
            rag_transport=rag_transport,
        )

    @app.get("/.well-known/agent.json", response_model=AgentCard)
    async def agent_card(request: Request) -> AgentCard:
        base_url = str(request.base_url).rstrip("/")
        return AgentCard(
            name="guidance-rag-neo4j-agent",
            description=(
                "Read-only A2A diagnostic adapter for the Academy Intelligent Guidance Agent "
                "(Neo4j Knowledge Graph & Hybrid RAG Retrieval Pipeline)."
            ),
            url=base_url,
            version="1.1.0",
            capabilities=AgentCapabilities(
                streaming=False,
                pushNotifications=False,
                stateTransitionHistory=False,
                readOnlyDiagnosticsOnly=True,
            ),
            skills=[
                AgentSkillCard(
                    id="diagnose_neo4j_cypher",
                    name="Diagnose Neo4j Cypher & Indexes",
                    description="Read-only probe for Neo4j active transactions, slow Cypher queries, index health, and graph scale.",
                    permission="READ_ONLY",
                    input_schema={"type": "object", "properties": {"service_name": {"type": "string"}}},
                    tags=["neo4j", "cypher", "read-only"],
                ),
                AgentSkillCard(
                    id="diagnose_rag_pipeline",
                    name="Diagnose RAG Retrieval Pipeline",
                    description="Read-only probe for eie-advisor health, latency, and Prometheus/JSON RAG pipeline diagnostics.",
                    permission="READ_ONLY",
                    input_schema={"type": "object", "properties": {"service_name": {"type": "string"}}},
                    tags=["rag", "eie-advisor", "read-only"],
                ),
            ],
        )

    @app.post("/a2a/tasks/send", response_model=A2ATaskResponse)
    async def handle_task(req: A2ATaskRequest) -> A2ATaskResponse:
        # Strict Fail-Closed gate: only declared READ_ONLY skills are permitted.
        if req.skill_id not in DECLARED_READ_ONLY_SKILLS:
            return A2ATaskResponse(
                task_id=req.task_id,
                state="REJECTED",
                artifacts={},
                error=(
                    f"Fail-Closed A2A rejection: skill {req.skill_id!r} is undeclared or "
                    "non-READ_ONLY on guidance-rag-neo4j-agent."
                ),
            )

        if req.skill_id == "diagnose_neo4j_cypher":
            service = str(req.input.get("service_name", "guidance-knowledge-graph"))
            if resolved_mode == "live":
                artifacts = await _live_diagnose_neo4j_cypher(
                    service=service,
                    neo4j_uri=resolved_neo4j_uri,
                    neo4j_user=resolved_neo4j_user,
                    neo4j_password=resolved_neo4j_password,
                    slow_threshold_ms=GUIDANCE_NEO4J_SLOW_THRESHOLD_MS,
                    driver_factory=neo4j_driver_factory,
                )
            else:
                artifacts = _mock_diagnose_neo4j_cypher(service)
        else:
            service = str(req.input.get("service_name", "guidance-rag-service"))
            if resolved_mode == "live":
                artifacts = await _live_diagnose_rag_pipeline(
                    service=service,
                    health_url=resolved_rag_health,
                    metrics_url=resolved_rag_metrics,
                    transport=rag_transport,
                )
            else:
                artifacts = _mock_diagnose_rag_pipeline(service)

        return A2ATaskResponse(
            task_id=req.task_id,
            state="COMPLETED",
            artifacts={
                **artifacts,
                "incident_id": req.metadata.get("incident_id"),
                "skill_id": req.skill_id,
            },
            error=None,
        )

    return app


app = create_adapter_app()
