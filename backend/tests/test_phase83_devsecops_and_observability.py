"""Phase 8.3 DevSecOps & Observability Verification Suite.

Verifies all 5 required observability scenarios + non-blocking telemetry + zero credential leakage:
  1. End-to-end cross-service trace correlation (API -> Worker -> Tool -> Consensus -> Approval Span Link -> Post-Check)
  2. External A2A service timeout localization in spans & trace events
  3. Worker crash (lease expiry) & Watchdog recovery observability with trace correlation
  4. Agent tool failure JSON log <-> OTel trace_id/span_id correlation
  5. Post-Check FAILED traceability & zero retry
  6. Collector outage / failing SpanExporter never blocks business execution
  7. Credential/secret redaction in JSON logs and OTel span attributes
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import time

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import (
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from sqlalchemy import select, update

from app.a2a.client import A2AClient
from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AIOpsOrchestrator, AgentWorker
from app.agents.reliability import LeaseWatchdog, OutboxRelay
from app.agents.tools import ToolRegistry
from app.config import get_settings
from app.db.models import AgentTask, Incident, TraceEvent
from app.db.repositories import claim_next_queued_task
from app.observability.logging import JsonLogFormatter, bind_log_context, redact_sensitive_text
from app.observability.telemetry import get_tracer, sanitize_span_attributes
from app.skills.loader import SkillRegistry


@pytest.fixture
def in_memory_otel():
    prev_provider = trace._TRACER_PROVIDER  # noqa: SLF001
    prev_done = trace._TRACER_PROVIDER_SET_ONCE._done  # noqa: SLF001

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace._TRACER_PROVIDER_SET_ONCE._done = False  # noqa: SLF001
    trace.set_tracer_provider(provider)
    try:
        yield exporter, provider
    finally:
        provider.shutdown()
        trace._TRACER_PROVIDER = prev_provider  # noqa: SLF001
        trace._TRACER_PROVIDER_SET_ONCE._done = prev_done  # noqa: SLF001


def _build_orch(session_factory, redis_bus, *, a2a_client=None, a2a_peer_urls=None):
    return AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(get_settings().skills_dir),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
        outbox_relay=OutboxRelay(session_factory=session_factory, redis_bus=redis_bus),
        a2a_client=a2a_client,
        a2a_peer_urls=a2a_peer_urls or [],
    )


# ---------------------------------------------------------------------------
# Scenario 1 & 5: Cross-service trace + Approval Span Link + Post-Check FAILED
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_cross_service_trace_approval_span_link_and_post_check_failed(
    pg_engine_and_factory,
    redis_bus,
    in_memory_otel,
) -> None:
    exporter, _ = in_memory_otel
    _, session_factory = pg_engine_and_factory
    orch = _build_orch(session_factory, redis_bus)
    worker = AgentWorker(orch, worker_id="worker-obs-1")

    with get_tracer("aiops.api").start_as_current_span("api.incidents.inject") as root:
        root_trace_id = root.get_span_context().trace_id
        inc = await orch.inject_incident(
            fault_type="slow_sql_lock_contention",
            service_name="order-svc",
            alert_payload={"_mock_real_exec_mode": True, "_mock_post_check_mode": "failed"},
        )

    await worker.run_until_quiescent()
    await orch.approve_remediation(inc.id, approved_by="sre-lead-01", comment="obs trace test")
    await worker.run_until_quiescent()

    spans = exporter.get_finished_spans()
    span_names = {s.name for s in spans}
    assert "api.incidents.inject" in span_names
    assert "worker.task.execute" in span_names
    assert "agent.tool.invoke" in span_names
    assert "agent.consensus.arbiter" in span_names
    assert "incident.remediation.approve" in span_names
    assert "remediation.post_check" in span_names

    # Verify approval span carries W3C Span Link and correlated trace_id
    approve_spans = [s for s in spans if s.name == "incident.remediation.approve"]
    assert len(approve_spans) == 1
    assert approve_spans[0].context.trace_id == root_trace_id
    assert len(approve_spans[0].links) == 1
    assert approve_spans[0].links[0].context.trace_id == root_trace_id

    # Verify Post-Check FAILED recorded and incident transitioned to FAILED
    async with session_factory() as sess:
        refreshed = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
        ev_types = (
            await sess.execute(select(TraceEvent.event_type).where(TraceEvent.incident_id == inc.id))
        ).scalars().all()
    assert refreshed.status == "FAILED"
    assert "POST_CHECK_FAILED" in ev_types
    assert "INCIDENT_FAILED" in ev_types


# ---------------------------------------------------------------------------
# Scenario 2: External A2A Timeout Localization in Span & Trace
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_external_a2a_timeout_localized_in_span_and_trace(
    pg_engine_and_factory,
    redis_bus,
    in_memory_otel,
) -> None:
    exporter, _ = in_memory_otel
    _, session_factory = pg_engine_and_factory

    def _timeout(req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("upstream guidance-a2a-adapter timeout")

    a2a = A2AClient(timeout_seconds=0.5, transport=httpx.MockTransport(_timeout))
    orch = _build_orch(
        session_factory,
        redis_bus,
        a2a_client=a2a,
        a2a_peer_urls=["http://guidance-a2a-adapter:8020"],
    )
    worker = AgentWorker(orch, worker_id="worker-obs-a2a")

    with get_tracer("aiops.api").start_as_current_span("api.a2a.inject") as root:
        root_trace_id = root.get_span_context().trace_id
        inc = await orch.inject_incident(
            fault_type="guidance_neo4j_slow_cypher",
            service_name="guidance-service",
        )

    await worker.run_until_quiescent()

    tool_spans = [
        s for s in exporter.get_finished_spans()
        if s.name == "agent.tool.invoke" and (s.attributes or {}).get("tool.name") == "delegate_a2a_diagnosis"
    ]
    assert len(tool_spans) == 1
    assert tool_spans[0].context.trace_id == root_trace_id
    assert (tool_spans[0].attributes or {}).get("a2a.status") in {"UNREACHABLE", "FAILED"}

    async with session_factory() as sess:
        ev_types = (
            await sess.execute(select(TraceEvent.event_type).where(TraceEvent.incident_id == inc.id))
        ).scalars().all()
    assert "A2A_TASK_FAILED" in ev_types


# ---------------------------------------------------------------------------
# Scenario 3: Worker Crash (Lease Expiry) & Watchdog Recovery Traceability
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_worker_crash_and_watchdog_recovery_traceable(
    pg_engine_and_factory,
    redis_bus,
    in_memory_otel,
) -> None:
    exporter, _ = in_memory_otel
    _, session_factory = pg_engine_and_factory
    orch = _build_orch(session_factory, redis_bus)
    watchdog = LeaseWatchdog(orch, interval_seconds=0.5)

    with get_tracer("aiops.api").start_as_current_span("api.crash.inject") as root:
        root_trace_id = root.get_span_context().trace_id
        inc = await orch.inject_incident(
            fault_type="slow_sql_lock_contention",
            service_name="order-svc",
        )

    # Worker-crashed claims COORDINATOR and dies (lease expires)
    async with session_factory() as sess:
        async with sess.begin():
            task = await claim_next_queued_task(sess, "worker-crashed", lease_seconds=1.0)
            assert task is not None
            task_id = task.id
            await sess.execute(
                update(AgentTask)
                .where(AgentTask.id == task_id)
                .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5))
            )

    requeued, dead_lettered = await watchdog.reclaim_expired_leases()
    assert requeued == 1 and dead_lettered == 0

    # Healthy worker picks up reclaimed task and finishes diagnosis
    worker_b = AgentWorker(orch, worker_id="worker-healthy-b")
    await worker_b.run_until_quiescent()

    worker_spans = [
        s for s in exporter.get_finished_spans()
        if s.name == "worker.task.execute" and (s.attributes or {}).get("worker.id") == "worker-healthy-b"
    ]
    assert len(worker_spans) >= 1
    assert all(s.context.trace_id == root_trace_id for s in worker_spans)


# ---------------------------------------------------------------------------
# Scenario 4 & 7: Tool Failure Log <-> Trace Correlation & Credential Redaction
# ---------------------------------------------------------------------------
def test_json_log_and_span_attribute_redaction_with_trace_correlation(
    in_memory_otel,
) -> None:
    formatter = JsonLogFormatter()
    with get_tracer("aiops.test").start_as_current_span("tool.fail.test") as span:
        sctx = span.get_span_context()
        with bind_log_context(incident_id="inc-redact-1", task_id="task-redact-1", actor_id="sre-01"):
            rec = logging.LogRecord(
                name="aiops.security",
                level=logging.ERROR,
                pathname=__file__,
                lineno=1,
                msg=(
                    "Upstream failed with Authorization: Bearer mock-test-token-999 "
                    "db=postgresql://aiops:mock-test-pwd@pg:5432/db key=sk-mocktest12345678"
                ),
                args=(),
                exc_info=None,
            )
            rendered = json.loads(formatter.format(rec))

    assert rendered["trace_id"] == f"{sctx.trace_id:032x}"
    assert rendered["span_id"] == f"{sctx.span_id:016x}"
    assert rendered["incident_id"] == "inc-redact-1"
    assert "mock-test-token-999" not in rendered["message"]
    assert "mock-test-pwd" not in rendered["message"]
    assert "sk-mocktest12345678" not in rendered["message"]
    assert "***" in rendered["message"]

    sanitized = sanitize_span_attributes(
        {
            "incident.id": "inc-redact-1",
            "api_key": "sk-mocktest87654321",
            "db_password": "mock-test-password",
            "note": "Bearer mock-test-token-xyz",
        }
    )
    assert sanitized["incident.id"] == "inc-redact-1"
    assert sanitized["api_key"] == "[REDACTED]"
    assert sanitized["db_password"] == "[REDACTED]"
    assert "mock-test-token-xyz" not in sanitized["note"]


# ---------------------------------------------------------------------------
# Scenario 6: Unreachable OTel Collector / Failing Exporter Never Blocks Business
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_collector_outage_never_blocks_business_pipeline(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    class _BrokenExporter(SpanExporter):
        def export(self, spans):
            raise ConnectionError("OTel Collector unreachable (simulated outage)")

        def shutdown(self) -> None:
            return None

    prev_provider = trace._TRACER_PROVIDER  # noqa: SLF001
    prev_done = trace._TRACER_PROVIDER_SET_ONCE._done  # noqa: SLF001
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(_BrokenExporter()))
    trace._TRACER_PROVIDER_SET_ONCE._done = False  # noqa: SLF001
    trace.set_tracer_provider(provider)
    try:
        _, session_factory = pg_engine_and_factory
        orch = _build_orch(session_factory, redis_bus)
        worker = AgentWorker(orch, worker_id="worker-broken-otel")

        started = time.perf_counter()
        inc = await orch.inject_incident(
            fault_type="slow_sql_lock_contention",
            service_name="order-svc",
        )
        await worker.run_until_quiescent()
        elapsed = time.perf_counter() - started

        async with session_factory() as sess:
            refreshed = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
        assert refreshed.status == "PENDING_APPROVAL"
        assert elapsed < 5.0
    finally:
        provider.shutdown()
        trace._TRACER_PROVIDER = prev_provider  # noqa: SLF001
        trace._TRACER_PROVIDER_SET_ONCE._done = prev_done  # noqa: SLF001
