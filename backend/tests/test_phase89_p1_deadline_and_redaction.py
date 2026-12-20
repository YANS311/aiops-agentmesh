"""Phase 8.9 P1 Fixes: Absolute LLM Total Deadline (P1-1) & External HTTP Error Redaction (P1-2)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import logging
import time
from typing import Any

import httpx
import pytest
from pydantic import BaseModel
from sqlalchemy import func, select

from app.agents.llm import (
    MalformedLLMOutputError,
    OpenAICompatibleLLMProvider,
    build_llm_provider,
)
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.reliability import LeaseWatchdog, OutboxRelay
from app.agents.tools import ApprovalRequiredError, PolicyGuard, ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.config import Settings, get_settings
from app.db.models import AgentTask, OutboxEvent, RemediationApproval, TraceEvent
from app.db.repositories import claim_next_queued_task, get_incident_full
import app.observability.telemetry as telemetry_mod
from app.skills.loader import SkillRegistry


SENSITIVE_BODY_SENTINEL = "SENSITIVE_UPSTREAM_SECRET_503_PAYLOAD_XYZ"
SENSITIVE_KEY_SENTINEL = "sk-leak-upstream-key-987654"
SENSITIVE_PII_SENTINEL = "alice.internal@corp.example"
UNSAFE_REQ_ID = "req bad secret=leak\r\ninjected"
VALID_REQ_ID = "req_safe-503.001"
CALLER_API_KEY_SENTINEL = "sk-caller-api-key-do-not-leak-0001"
USER_PAYLOAD_SECRET_SENTINEL = "USER_PAYLOAD_SECRET_TOKEN_ABC"


class _DummySchema(BaseModel):
    root_cause: str
    confidence: float


class _SlowChunkedByteStream(httpx.AsyncByteStream):
    def __init__(self, body_bytes: bytes, *, chunk_count: int = 20, delay_s: float = 0.1) -> None:
        self._body = body_bytes
        self._chunk_count = chunk_count
        self._delay_s = delay_s
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        size = max(1, (len(self._body) + self._chunk_count - 1) // self._chunk_count)
        for i in range(0, len(self._body), size):
            await asyncio.sleep(self._delay_s)
            yield self._body[i : i + size]

    async def aclose(self) -> None:
        self.closed = True


class _SlowChunkedTransport(httpx.AsyncBaseTransport):
    def __init__(self, payload: dict[str, Any], *, chunk_count: int = 20, delay_s: float = 0.1) -> None:
        self._body = json.dumps(
            {
                "model": "deepseek-chat",
                "choices": [{"message": {"content": json.dumps(payload)}}],
                "usage": {"prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70},
            }
        ).encode("utf-8")
        self._chunk_count = chunk_count
        self._delay_s = delay_s
        self.streams: list[_SlowChunkedByteStream] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        stream = _SlowChunkedByteStream(
            self._body, chunk_count=self._chunk_count, delay_s=self._delay_s
        )
        self.streams.append(stream)
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=stream,
        )


class _RecordingSpan:
    def __init__(self, name: str, attributes: dict[str, Any] | None = None) -> None:
        self.name = name
        self.attributes: dict[str, Any] = dict(attributes or {})

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value


class _RecordingTracer:
    def __init__(self) -> None:
        self.spans: list[_RecordingSpan] = []

    @contextmanager
    def start_as_current_span(self, name: str, context: Any = None, attributes: dict[str, Any] | None = None):
        span = _RecordingSpan(name, attributes)
        self.spans.append(span)
        yield span


def _ok_envelope(payload: dict[str, Any], model: str = "deepseek-chat") -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "model": model,
            "choices": [{"message": {"content": json.dumps(payload)}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 40, "total_tokens": 140},
        },
    )


def _assert_no_sentinels(blob: str) -> None:
    for secret in (
        SENSITIVE_BODY_SENTINEL,
        SENSITIVE_KEY_SENTINEL,
        SENSITIVE_PII_SENTINEL,
        UNSAFE_REQ_ID,
        CALLER_API_KEY_SENTINEL,
        USER_PAYLOAD_SECRET_SENTINEL,
    ):
        assert secret not in blob, f"Sensitive sentinel leaked: {secret!r} in {blob[:300]!r}"


# ---------------------------------------------------------------------------
# P1-1: Absolute Total Deadline Enforcement
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_p1_1_slow_chunked_transport_fails_closed_within_200ms_deadline() -> None:
    """Reproduces P1-1: ~2s slow chunked 200 response under 200ms total deadline MUST Fail-Closed."""
    transport = _SlowChunkedTransport(
        {"root_cause": "late_model_result", "confidence": 0.99},
        chunk_count=20,
        delay_s=0.1,
    )
    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        timeout_seconds=1.0,
        total_deadline_seconds=0.2,
        max_retries=0,
        transport=transport,
    )

    t0 = time.perf_counter()
    with pytest.raises(MalformedLLMOutputError, match="deadline"):
        await provider._complete_json(
            system_prompt="test",
            user_payload={"secret": USER_PAYLOAD_SECRET_SENTINEL},
            schema=_DummySchema,
            stage="specialist:DB_AGENT",
        )
    elapsed = time.perf_counter() - t0
    assert elapsed < 0.6, f"Total deadline breached: took {elapsed:.3f}s for 0.2s budget"
    rec = provider.call_history[-1]
    assert rec["error_class"] == "deadline_exceeded"
    assert rec["structured_ok"] is False
    assert rec["outcome_uncertain"] is True
    assert rec["retries"] == 0


@pytest.mark.asyncio
async def test_p1_1_real_tcp_slow_chunked_http11_fails_closed_within_200ms_deadline() -> None:
    """End-to-end real loopback HTTP/1.1 chunked server (~2s body) must abort under 200ms total deadline."""
    envelope_bytes = json.dumps(
        {
            "model": "deepseek-chat",
            "choices": [
                {
                    "message": {
                        "content": json.dumps({"root_cause": "late_tcp_result", "confidence": 0.99})
                    }
                }
            ],
            "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
        }
    ).encode("utf-8")

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            # Consume request headers and body safely
            header_data = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=2.0)
            content_len = 0
            for line in header_data.decode("latin1").split("\r\n"):
                if line.lower().startswith("content-length:"):
                    content_len = int(line.split(":", 1)[1].strip())
            if content_len > 0:
                await asyncio.wait_for(reader.readexactly(content_len), timeout=2.0)

            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
            )
            await writer.drain()

            chunk_size = max(1, (len(envelope_bytes) + 19) // 20)
            for i in range(0, len(envelope_bytes), chunk_size):
                await asyncio.sleep(0.1)
                part = envelope_bytes[i : i + chunk_size]
                writer.write(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
                await writer.drain()
            writer.write(b"0\r\n\r\n")
            await writer.drain()
        except (asyncio.CancelledError, ConnectionError, TimeoutError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        provider = OpenAICompatibleLLMProvider(
            base_url=f"http://127.0.0.1:{port}/v1",
            api_key=CALLER_API_KEY_SENTINEL,
            model="deepseek-chat",
            timeout_seconds=1.0,
            total_deadline_seconds=0.2,
            max_retries=0,
        )
        t0 = time.perf_counter()
        with pytest.raises(MalformedLLMOutputError, match="deadline"):
            await provider._complete_json(
                system_prompt="test",
                user_payload={"k": "v"},
                schema=_DummySchema,
                stage="triage",
            )
        elapsed = time.perf_counter() - t0
        assert elapsed < 0.6, f"TCP slow chunked breached deadline: {elapsed:.3f}s"
        rec = provider.call_history[-1]
        assert rec["error_class"] == "deadline_exceeded"
        assert rec["structured_ok"] is False
        assert rec["outcome_uncertain"] is True
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_p1_1_connect_timeout_recovers_and_exhausts_deadline() -> None:
    calls = 0

    def recover_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectTimeout(f"connect timed out {USER_PAYLOAD_SECRET_SENTINEL}", request=request)
        return _ok_envelope({"root_cause": "pg_lock_contention", "confidence": 0.9})

    p_recover = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        retry_max_delay_seconds=0.02,
        total_deadline_seconds=2.0,
        transport=httpx.MockTransport(recover_handler),
    )
    res = await p_recover._complete_json(
        system_prompt="test",
        user_payload={"k": "v"},
        schema=_DummySchema,
        stage="triage",
    )
    assert res.root_cause == "pg_lock_contention"
    assert calls == 2
    assert p_recover.call_history[-1]["retries"] == 1
    _assert_no_sentinels(json.dumps(p_recover.call_history[-1], default=str))

    async def slow_connect_timeout(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.12)
        raise httpx.ConnectTimeout(f"connect timed out {SENSITIVE_KEY_SENTINEL}", request=request)

    p_exhaust = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=3,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=0.1,
        total_deadline_seconds=0.18,
        transport=httpx.MockTransport(slow_connect_timeout),
    )
    t0 = time.perf_counter()
    with pytest.raises(MalformedLLMOutputError) as exc_info:
        await p_exhaust._complete_json(
            system_prompt="test",
            user_payload={"secret": USER_PAYLOAD_SECRET_SENTINEL},
            schema=_DummySchema,
            stage="triage",
        )
    elapsed = time.perf_counter() - t0
    assert elapsed < 0.5
    assert p_exhaust.call_history[-1]["error_class"] == "deadline_exceeded"
    _assert_no_sentinels(str(exc_info.value))
    _assert_no_sentinels(json.dumps(p_exhaust.call_history[-1], default=str))


@pytest.mark.asyncio
async def test_p1_1_read_timeout_and_consecutive_retries_respect_total_deadline() -> None:
    calls = 0

    async def slow_503_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.12)
        return httpx.Response(503, text=SENSITIVE_BODY_SENTINEL)

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        timeout_seconds=1.0,
        max_retries=5,
        retry_base_delay_seconds=0.06,
        retry_max_delay_seconds=0.2,
        total_deadline_seconds=0.24,
        transport=httpx.MockTransport(slow_503_handler),
    )

    t0 = time.perf_counter()
    with pytest.raises(MalformedLLMOutputError) as exc_info:
        await provider._complete_json(
            system_prompt="test",
            user_payload={"k": "v"},
            schema=_DummySchema,
            stage="specialist:DB_AGENT",
        )
    elapsed = time.perf_counter() - t0
    assert elapsed < 0.55, f"Consecutive retries breached deadline: {elapsed:.3f}s"
    assert calls < 6, f"Expected deadline cutoff before all 6 attempts, got {calls}"
    rec = provider.call_history[-1]
    assert rec["error_class"] == "deadline_exceeded"
    assert rec["outcome_uncertain"] is True
    _assert_no_sentinels(str(exc_info.value))
    _assert_no_sentinels(json.dumps(rec, default=str))

    # ReadTimeout with total budget remaining marks outcome_uncertain and recovers
    rt_calls = 0

    def rt_handler(request: httpx.Request) -> httpx.Response:
        nonlocal rt_calls
        rt_calls += 1
        if rt_calls == 1:
            raise httpx.ReadTimeout(f"read timeout {SENSITIVE_PII_SENTINEL}", request=request)
        return _ok_envelope({"root_cause": "slow_sql_lock_contention", "confidence": 0.9})

    p_rt = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        timeout_seconds=0.5,
        total_deadline_seconds=2.0,
        max_retries=2,
        retry_base_delay_seconds=0.01,
        transport=httpx.MockTransport(rt_handler),
    )
    out = await p_rt._complete_json(
        system_prompt="test",
        user_payload={"k": "v"},
        schema=_DummySchema,
        stage="proposal",
    )
    assert out.root_cause == "slow_sql_lock_contention"
    assert rt_calls == 2
    assert p_rt.call_history[-1]["outcome_uncertain"] is True
    _assert_no_sentinels(json.dumps(p_rt.call_history[-1], default=str))


@pytest.mark.asyncio
async def test_p1_1_429_retry_after_within_and_beyond_deadline() -> None:
    calls_ok = 0

    def ok_after_429(request: httpx.Request) -> httpx.Response:
        nonlocal calls_ok
        calls_ok += 1
        if calls_ok == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "0.05", "x-request-id": VALID_REQ_ID},
                text=SENSITIVE_BODY_SENTINEL,
            )
        return _ok_envelope({"root_cause": "pg_lock_contention", "confidence": 0.9})

    p_ok = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.001,
        retry_max_delay_seconds=0.005,
        total_deadline_seconds=2.0,
        transport=httpx.MockTransport(ok_after_429),
    )
    res = await p_ok._complete_json(
        system_prompt="test",
        user_payload={"k": "v"},
        schema=_DummySchema,
        stage="triage",
    )
    assert res.root_cause == "pg_lock_contention"
    assert calls_ok == 2
    _assert_no_sentinels(json.dumps(p_ok.call_history[-1], default=str))

    calls_fast = 0

    def long_429(request: httpx.Request) -> httpx.Response:
        nonlocal calls_fast
        calls_fast += 1
        return httpx.Response(
            429,
            headers={"Retry-After": "60", "x-request-id": VALID_REQ_ID},
            text=SENSITIVE_BODY_SENTINEL,
        )

    p_fast = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=2,
        total_deadline_seconds=0.3,
        transport=httpx.MockTransport(long_429),
    )
    t0 = time.perf_counter()
    with pytest.raises(MalformedLLMOutputError, match="deadline exhausted") as exc_info:
        await p_fast._complete_json(
            system_prompt="test",
            user_payload={"k": "v"},
            schema=_DummySchema,
            stage="triage",
        )
    assert time.perf_counter() - t0 < 0.25
    assert calls_fast == 1
    assert p_fast.call_history[-1]["retries"] == 0
    assert p_fast.call_history[-1]["error_class"] == "deadline_exceeded"
    assert p_fast.call_history[-1]["request_id"] == VALID_REQ_ID
    _assert_no_sentinels(str(exc_info.value))
    _assert_no_sentinels(json.dumps(p_fast.call_history[-1], default=str))


# ---------------------------------------------------------------------------
# P1-2: External HTTP Error Body Redaction Across ALL Outputs & Persistence
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_p1_2_503_sensitive_body_redacted_across_direct_paths(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Simulated 503 with secrets/PII/unsafe request ID must NEVER leak in exception, history, logs, or OTel span."""
    rec_tracer = _RecordingTracer()
    monkeypatch.setattr(telemetry_mod, "get_tracer", lambda _name="aiops": rec_tracer)

    sensitive_body = json.dumps(
        {
            "error": {
                "message": f"{SENSITIVE_BODY_SENTINEL} key={SENSITIVE_KEY_SENTINEL} user={SENSITIVE_PII_SENTINEL}",
                "param": USER_PAYLOAD_SECRET_SENTINEL,
            }
        }
    )

    def handler_valid_id(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            503,
            headers={"x-request-id": VALID_REQ_ID, "content-type": "application/json"},
            text=sensitive_body,
        )

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=1,
        retry_base_delay_seconds=0.01,
        total_deadline_seconds=2.0,
        transport=httpx.MockTransport(handler_valid_id),
    )

    with caplog.at_level(logging.DEBUG, logger="app.agents.llm"):
        with pytest.raises(MalformedLLMOutputError) as exc_info:
            await provider._complete_json(
                system_prompt="test",
                user_payload={"prompt_secret": USER_PAYLOAD_SECRET_SENTINEL},
                schema=_DummySchema,
                stage="specialist:LOG_AGENT",
            )

    rec = provider.call_history[-1]
    assert rec["http_status"] == 503
    assert rec["error_class"] == "http_5xx"
    assert rec["request_id"] == VALID_REQ_ID
    assert exc_info.value.__cause__ is None

    combined_blobs = {
        "exception": str(exc_info.value),
        "call_history": json.dumps(rec, default=str),
        "logs": caplog.text,
        "span_attrs": json.dumps(rec_tracer.spans[-1].attributes, default=str),
    }
    for name, blob in combined_blobs.items():
        _assert_no_sentinels(blob)

    assert "503" in str(exc_info.value)
    assert "http_5xx" in str(exc_info.value)
    assert VALID_REQ_ID in str(exc_info.value)
    assert rec_tracer.spans[-1].attributes.get("llm.request_id") == VALID_REQ_ID

    # Unsafe / malformed x-request-id must be discarded (None)
    def handler_unsafe_id(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            headers={"x-request-id": UNSAFE_REQ_ID, "content-type": "text/plain"},
            text=sensitive_body,
        )

    p2 = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=0,
        transport=httpx.MockTransport(handler_unsafe_id),
    )
    with pytest.raises(MalformedLLMOutputError) as exc2:
        await p2._complete_json(
            system_prompt="test",
            user_payload={"prompt_secret": USER_PAYLOAD_SECRET_SENTINEL},
            schema=_DummySchema,
            stage="triage",
        )
    rec2 = p2.call_history[-1]
    assert rec2["http_status"] == 401
    assert rec2["error_class"] == "http_401"
    assert rec2["request_id"] is None
    _assert_no_sentinels(str(exc2.value))
    _assert_no_sentinels(json.dumps(rec2, default=str))


@pytest.mark.asyncio
async def test_p1_2_503_sensitive_body_never_persisted_to_pg_or_outbox(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """End-to-end PG16 + Redis7: 503 body secrets must NOT appear in agent_tasks, trace_events, or outbox_events."""
    _, session_factory = pg_engine_and_factory
    settings = get_settings()

    def sensitive_503(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            503,
            headers={"x-request-id": VALID_REQ_ID},
            text=f"{SENSITIVE_BODY_SENTINEL} {SENSITIVE_KEY_SENTINEL} {SENSITIVE_PII_SENTINEL}",
        )

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        max_retries=1,
        retry_base_delay_seconds=0.01,
        total_deadline_seconds=2.0,
        transport=httpx.MockTransport(sensitive_503),
    )
    relay = OutboxRelay(session_factory=session_factory, redis_bus=redis_bus)
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(settings.skills_dir),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=provider,
        outbox_relay=relay,
    )
    inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted")
    await orch.process_one_task("worker-redaction-test")

    async with session_factory() as sess:
        tasks = (
            await sess.execute(select(AgentTask).where(AgentTask.incident_id == inc.id))
        ).scalars().all()
        traces = (
            await sess.execute(select(TraceEvent).where(TraceEvent.incident_id == inc.id))
        ).scalars().all()
        outbox = (
            await sess.execute(select(OutboxEvent).where(OutboxEvent.incident_id == inc.id))
        ).scalars().all()
        detail = await get_incident_full(sess, inc.id)

    assert detail is not None and detail.status == "FAILED"
    persisted_blob = json.dumps(
        {
            "tasks": [t.error_message for t in tasks],
            "traces": [{"summary": tr.summary, "payload": tr.payload} for tr in traces],
            "outbox": [ob.payload for ob in outbox],
        },
        ensure_ascii=False,
        default=str,
    )
    _assert_no_sentinels(persisted_blob)
    assert "503" in persisted_blob
    assert VALID_REQ_ID in persisted_blob


# ---------------------------------------------------------------------------
# P1-1f: Default Deadline < Lease, Watchdog Reclaim, Fencing Token & PolicyGuard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_p1_1_lease_expiry_watchdog_reclaim_fencing_and_policy_guard(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """Default provider deadline < task lease; expired lease reclaimed; stale worker fenced; PolicyGuard intact."""
    cfg = Settings(llm_provider="deepseek", llm_api_key=CALLER_API_KEY_SENTINEL)
    default_provider = build_llm_provider(cfg)
    assert isinstance(default_provider, OpenAICompatibleLLMProvider)
    assert default_provider.total_deadline_seconds < cfg.task_lease_seconds

    _, session_factory = pg_engine_and_factory

    def ok_openai_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        sys_txt = body["messages"][0]["content"]
        if "Coordinator" in sys_txt or "协调规划" in sys_txt:
            return _ok_envelope(
                {
                    "summary": "PG16 pool triage plan",
                    "log_tool": "query_service_error_logs",
                    "db_tool": "inspect_pg_stat_activity",
                }
            )
        if "LOG_DIAGNOSTICS" in sys_txt:
            return _ok_envelope({"tool_name": "query_service_error_logs", "reasoning": "check logs"})
        if "DB_DIAGNOSTICS" in sys_txt:
            return _ok_envelope({"tool_name": "inspect_pg_stat_activity", "reasoning": "check pg"})
        if "root_cause_label" in sys_txt:
            return _ok_envelope(
                {
                    "root_cause_label": "db_connection_pool_exhausted",
                    "confidence": 0.88,
                    "evidence_summary": "pool exhausted confirmed",
                }
            )
        return _ok_envelope(
            {
                "root_cause_summary": "PG16 pool exhausted",
                "tool_name": "terminate_idle_in_tx_and_recycle_pool",
                "proposed_command": "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = ANY(:approved_pids);",
                "blast_radius": "1 idle session",
                "rollback_command": "SELECT 1;",
                "rationale": "release idle tx",
            }
        )

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key=CALLER_API_KEY_SENTINEL,
        model="deepseek-chat",
        timeout_seconds=1.0,
        total_deadline_seconds=2.0,
        transport=httpx.MockTransport(ok_openai_handler),
    )
    relay = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        base_backoff_seconds=0.01,
        max_backoff_seconds=0.05,
    )
    consumer = TrajectoryStreamConsumer(
        session_factory=session_factory,
        redis_bus=redis_bus,
        consumer_name="p89-lease-archiver",
        outbox_relay=relay,
    )
    tool_registry = ToolRegistry(execution_mode="mock")
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(get_settings().skills_dir),
        tool_registry=tool_registry,
        llm_provider=provider,
        outbox_relay=relay,
        trajectory_consumer=consumer,
        lease_seconds=0.25,
    )
    inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted")

    # Worker 1 claims COORDINATOR and stalls beyond its 0.25s lease
    async with session_factory() as sess:
        async with sess.begin():
            claimed = await claim_next_queued_task(
                sess, worker_id="worker-1", lease_seconds=0.25
            )
            assert claimed is not None and claimed.agent_role == "COORDINATOR"
            task_id = claimed.id

    await asyncio.sleep(0.35)
    watchdog = LeaseWatchdog(orch, interval_seconds=1.0)
    requeued, dead_lettered = await watchdog.reclaim_expired_leases(
        now=datetime.now(timezone.utc) + timedelta(seconds=1.0)
    )
    assert requeued == 1 and dead_lettered == 0

    # Worker 2 takes over and drives the entire incident to PENDING_APPROVAL
    worker2 = AgentWorker(orch, worker_id="worker-2", trajectory_consumer=consumer)
    await worker2.run_until_quiescent()

    # Stale worker-1 attempts to execute the reclaimed task -> Fencing Token MUST reject
    assert await orch.execute_claimed_task(task_id, "worker-1") is False

    async with session_factory() as sess:
        detail = await get_incident_full(sess, inc.id)
        approval_count = int(
            (
                await sess.execute(
                    select(func.count(RemediationApproval.id)).where(
                        RemediationApproval.incident_id == inc.id
                    )
                )
            ).scalar_one()
        )
    assert detail is not None
    assert detail.status == "PENDING_APPROVAL"
    assert approval_count == 1

    # PolicyGuard still rejects unapproved HIGH_RISK_WRITE
    guard = PolicyGuard(tool_registry)
    with pytest.raises(ApprovalRequiredError):
        guard.authorize_tool_call(
            agent_role="EXECUTOR",
            tool_name="terminate_idle_in_tx_and_recycle_pool",
            incident=detail,
            approval=None,
        )
