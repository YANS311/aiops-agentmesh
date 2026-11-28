"""Phase 7.1 tests: OpenTelemetry W3C TraceContext propagation & JSON log correlation."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from app.a2a.client import A2AClient
from app.a2a.models import A2ATaskRequest
from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AIOpsOrchestrator
from app.agents.reliability import OutboxRelay
from app.agents.tools import ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.db.repositories import get_incident_full
from app.observability.logging import JsonLogFormatter
from app.observability.telemetry import (
    extract_trace_context,
    get_tracer,
    init_telemetry,
    inject_trace_context,
)
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


@pytest.fixture
def in_memory_otel() -> tuple[InMemorySpanExporter, TracerProvider]:
    """Install a fresh in-memory OTel TracerProvider for deterministic span assertions."""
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


def test_trace_context_inject_extract_roundtrip(
    in_memory_otel: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = in_memory_otel
    tracer = get_tracer("test.roundtrip")

    with tracer.start_as_current_span("root.span") as root_span:
        root_ctx = root_span.get_span_context()
        carrier = inject_trace_context({"incident_id": "inc-roundtrip"})

    assert "traceparent" in carrier
    assert carrier["traceparent"].startswith("00-")
    assert f"{root_ctx.trace_id:032x}" in carrier["traceparent"]

    restored_ctx = extract_trace_context(carrier)
    with tracer.start_as_current_span("child.span", context=restored_ctx) as child_span:
        child_ctx = child_span.get_span_context()

    assert child_ctx.trace_id == root_ctx.trace_id
    spans = {s.name: s for s in exporter.get_finished_spans()}
    assert spans["child.span"].parent is not None
    assert spans["child.span"].parent.span_id == root_ctx.span_id


@pytest.mark.asyncio
async def test_full_async_closed_loop_w3c_trace_propagation(
    pg_engine_and_factory,
    redis_bus,
    in_memory_otel: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    exporter, _ = in_memory_otel
    _, session_factory = pg_engine_and_factory

    skill_registry = SkillRegistry(SKILLS_DIR)
    tool_registry = ToolRegistry(execution_mode="mock")

    outbox_relay = OutboxRelay(session_factory=session_factory, redis_bus=redis_bus)
    trajectory_consumer = TrajectoryStreamConsumer(
        session_factory=session_factory,
        redis_bus=redis_bus,
        consumer_name="archiver-otel-test",
    )
    orchestrator = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=skill_registry,
        tool_registry=tool_registry,
        llm_provider=MockLLMProvider(),
        outbox_relay=outbox_relay,
        trajectory_consumer=trajectory_consumer,
    )

    # 1. API ingress span creates Incident + Outbox + COORDINATOR task
    api_tracer = get_tracer("aiops.api")
    with api_tracer.start_as_current_span("api.incidents.inject") as root_span:
        root_trace_id = root_span.get_span_context().trace_id
        incident = await orchestrator.inject_incident(
            fault_type="db_connection_pool_exhausted",
            service_name="payment-core",
            alert_payload={"_mock_real_exec_mode": True, "_mock_post_check_mode": "verified"},
        )

    # 2. Outside root span (simulating decoupled worker + relay processes)
    await outbox_relay.drain()
    for _ in range(10):
        processed = await orchestrator.process_one_task(worker_id="worker-otel-1")
        if not processed:
            break

    # Verify PENDING_APPROVAL reached before human sign-off
    async with session_factory() as sess:
        mid = await get_incident_full(sess, incident.id)
        assert mid is not None
        assert mid.status == "PENDING_APPROVAL"

    # 3. Human SRE approves remediation -> Worker executes EXECUTOR + Post-Check
    await orchestrator.approve_remediation(
        incident.id, approved_by="sre-otel", approved_by_role="SRE_APPROVER"
    )
    assert await orchestrator.process_one_task(worker_id="worker-otel-2") is True

    # 4. OutboxRelay publishes to Redis Streams -> TrajectoryStreamConsumer consumes & archives
    await outbox_relay.drain()
    await trajectory_consumer.drain_until_empty()
    await outbox_relay.drain()

    async with session_factory() as sess:
        final = await get_incident_full(sess, incident.id)
        assert final is not None
        assert final.status == "RESOLVED"
        assert final.trajectory is not None

    spans = exporter.get_finished_spans()
    span_names = {s.name for s in spans}
    required_spans = {
        "api.incidents.inject",
        "worker.task.execute",
        "agent.consensus.arbiter",
        "remediation.post_check",
        "outbox.relay.publish",
        "trajectory.stream.consume",
    }
    assert required_spans.issubset(span_names), f"Missing spans: {required_spans - span_names}"

    # Every required span in the pipeline must share the exact same root trace_id and valid parent link.
    all_span_ids = {s.context.span_id for s in spans}
    relevant = [s for s in spans if s.name in required_spans]
    for sp in relevant:
        assert sp.context.trace_id == root_trace_id, (
            f"Span {sp.name} has trace_id={sp.context.trace_id:032x}, "
            f"expected {root_trace_id:032x}"
        )
        if sp.name != "api.incidents.inject":
            assert sp.parent is not None, f"Span {sp.name} missing parent span"
            assert sp.parent.span_id in all_span_ids, (
                f"Span {sp.name} parent {sp.parent.span_id:016x} not found in trace"
            )

    worker_spans = [s for s in spans if s.name == "worker.task.execute"]
    assert len(worker_spans) >= 5


@pytest.mark.asyncio
async def test_a2a_client_propagates_w3c_traceparent_header(
    in_memory_otel: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    captured_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_headers.append(dict(request.headers))
        if request.url.path == "/.well-known/agent.json":
            return httpx.Response(
                200,
                json={
                    "name": "peer-agent",
                    "description": "Test peer",
                    "url": "http://peer.local",
                    "version": "1.0.0",
                    "capabilities": {"streaming": False},
                    "skills": [],
                },
            )
        return httpx.Response(
            200,
            json={"task_id": "t-1", "state": "COMPLETED", "artifacts": {"ok": True}},
        )

    transport = httpx.MockTransport(handler)
    client = A2AClient(transport=transport)
    tracer = get_tracer("aiops.a2a")

    with tracer.start_as_current_span("a2a.delegate") as span:
        expected_tid = f"{span.get_span_context().trace_id:032x}"
        await client.discover_agent_card("http://peer.local")
        await client.send_task(
            "http://peer.local",
            A2ATaskRequest(task_id="t-1", skill_id="diagnose_neo4j_cypher", input={}),
        )

    assert len(captured_headers) == 2
    for hdrs in captured_headers:
        tp = hdrs.get("traceparent", "")
        assert tp.startswith(f"00-{expected_tid}-")


def test_json_log_formatter_injects_trace_id_and_span_id(
    in_memory_otel: tuple[InMemorySpanExporter, TracerProvider],
) -> None:
    formatter = JsonLogFormatter()
    tracer = get_tracer("aiops.logging")

    with tracer.start_as_current_span("log.span") as span:
        sc = span.get_span_context()
        record = logging.LogRecord(
            name="app.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="structured trace check",
            args=(),
            exc_info=None,
        )
        rendered = json.loads(formatter.format(record))

    assert rendered["trace_id"] == f"{sc.trace_id:032x}"
    assert rendered["span_id"] == f"{sc.span_id:016x}"
    assert len(rendered["trace_id"]) == 32
    assert len(rendered["span_id"]) == 16

    outside_record = logging.LogRecord(
        name="app.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=2,
        msg="outside span",
        args=(),
        exc_info=None,
    )
    outside_rendered = json.loads(formatter.format(outside_record))
    assert "trace_id" not in outside_rendered
    assert "span_id" not in outside_rendered


def test_otel_disabled_zero_network_export() -> None:
    provider = init_telemetry(
        "aiops-disabled-test",
        enabled=False,
        otlp_endpoint="http://127.0.0.1:1",
    )
    assert provider is None
    tracer = get_tracer("aiops.disabled")
    with tracer.start_as_current_span("noop.span"):
        pass
