"""Phase 8.9 Stage 3 Batch 2: Bounded LLM Runtime Reliability & Fail-Closed Tests."""

from __future__ import annotations

import json
import time
from typing import Any

import httpx
import pytest
from pydantic import BaseModel

from app.agents.llm import MalformedLLMOutputError, OpenAICompatibleLLMProvider
from app.observability.metrics import LLM_RETRIES_TOTAL


class _DummySchema(BaseModel):
    root_cause: str
    confidence: float


def _ok_envelope(payload: dict[str, Any], model: str = "deepseek-chat") -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "model": model,
            "choices": [{"message": {"content": json.dumps(payload)}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 40, "total_tokens": 140},
        },
    )


@pytest.mark.asyncio
async def test_transient_connect_error_recovers_within_bound() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("transient tcp reset", request=request)
        return _ok_envelope({"root_cause": "pg_lock_contention", "confidence": 0.85})

    before = LLM_RETRIES_TOTAL.labels(
        model="deepseek-chat", stage="specialist", error_class="connect_error"
    )._value.get()

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key-redacted",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        retry_max_delay_seconds=0.05,
        total_deadline_seconds=5.0,
        transport=httpx.MockTransport(handler),
    )

    result = await provider._complete_json(
        system_prompt="test",
        user_payload={"k": "v"},
        schema=_DummySchema,
        stage="specialist:DB_AGENT",
    )

    assert isinstance(result, _DummySchema)
    assert result.root_cause == "pg_lock_contention"
    assert calls == 2
    rec = provider.call_history[-1]
    assert rec["attempts"] == 2
    assert rec["retries"] == 1
    assert rec["structured_ok"] is True
    assert rec["outcome_uncertain"] is False
    assert rec["total_tokens"] == 140

    after = LLM_RETRIES_TOTAL.labels(
        model="deepseek-chat", stage="specialist", error_class="connect_error"
    )._value.get()
    assert after == before + 1


@pytest.mark.asyncio
async def test_transient_read_timeout_marks_outcome_uncertain_and_recovers() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ReadTimeout("read timed out", request=request)
        return _ok_envelope({"root_cause": "redis_cache_stampede", "confidence": 0.78})

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key-redacted",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        retry_max_delay_seconds=0.05,
        total_deadline_seconds=5.0,
        transport=httpx.MockTransport(handler),
    )

    result = await provider._complete_json(
        system_prompt="test",
        user_payload={"k": "v"},
        schema=_DummySchema,
        stage="proposal",
    )
    assert result.root_cause == "redis_cache_stampede"
    rec = provider.call_history[-1]
    assert rec["attempts"] == 2
    assert rec["retries"] == 1
    assert rec["outcome_uncertain"] is True


@pytest.mark.asyncio
async def test_http_429_respects_retry_after_and_succeeds() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, headers={"Retry-After": "0.05"}, text="rate limited")
        return _ok_envelope({"root_cause": "pg_lock_contention", "confidence": 0.9})

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key-redacted",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.001,
        retry_max_delay_seconds=0.005,
        total_deadline_seconds=5.0,
        transport=httpx.MockTransport(handler),
    )

    t0 = time.perf_counter()
    result = await provider._complete_json(
        system_prompt="test",
        user_payload={"k": "v"},
        schema=_DummySchema,
        stage="triage",
    )
    elapsed = time.perf_counter() - t0
    assert result.root_cause == "pg_lock_contention"
    assert calls == 2
    assert elapsed >= 0.04
    assert provider.call_history[-1]["retries"] == 1


@pytest.mark.asyncio
async def test_http_503_persistent_exhausts_retries_and_fails_closed() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503, text="upstream overloaded")

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key-redacted",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        retry_max_delay_seconds=0.02,
        total_deadline_seconds=5.0,
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(MalformedLLMOutputError, match="transient error after 3 attempt"):
        await provider._complete_json(
            system_prompt="test",
            user_payload={"k": "v"},
            schema=_DummySchema,
            stage="specialist:LOG_AGENT",
        )

    assert calls == 3  # 1 initial + 2 retries
    rec = provider.call_history[-1]
    assert rec["attempts"] == 3
    assert rec["retries"] == 2
    assert rec["structured_ok"] is False
    assert rec["error_class"] == "http_5xx"
    assert rec["outcome_uncertain"] is True


@pytest.mark.asyncio
async def test_retry_after_exceeding_deadline_fails_fast() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(429, headers={"Retry-After": "120"}, text="quota exhausted")

    provider = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key-redacted",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        retry_max_delay_seconds=0.02,
        total_deadline_seconds=0.5,
        transport=httpx.MockTransport(handler),
    )

    t0 = time.perf_counter()
    with pytest.raises(MalformedLLMOutputError, match="deadline exhausted"):
        await provider._complete_json(
            system_prompt="test",
            user_payload={"k": "v"},
            schema=_DummySchema,
            stage="triage",
        )
    elapsed = time.perf_counter() - t0
    assert calls == 1
    assert elapsed < 0.4
    assert provider.call_history[-1]["error_class"] == "deadline_exceeded"
    assert provider.call_history[-1]["retries"] == 0


@pytest.mark.asyncio
async def test_non_retryable_http_401_and_malformed_json_do_not_retry() -> None:
    calls_401 = 0

    def handler_401(request: httpx.Request) -> httpx.Response:
        nonlocal calls_401
        calls_401 += 1
        return httpx.Response(401, text="invalid api key")

    p1 = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="bad-key",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        transport=httpx.MockTransport(handler_401),
    )
    with pytest.raises(MalformedLLMOutputError, match="HTTP 401"):
        await p1._complete_json(
            system_prompt="test",
            user_payload={},
            schema=_DummySchema,
            stage="triage",
        )
    assert calls_401 == 1
    assert p1.call_history[-1]["retries"] == 0
    assert p1.call_history[-1]["error_class"] == "http_401"

    calls_bad_json = 0

    def handler_bad_json(request: httpx.Request) -> httpx.Response:
        nonlocal calls_bad_json
        calls_bad_json += 1
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "{not valid json"}}]},
        )

    p2 = OpenAICompatibleLLMProvider(
        base_url="https://llm.local/v1",
        api_key="test-key",
        model="deepseek-chat",
        max_retries=2,
        retry_base_delay_seconds=0.01,
        transport=httpx.MockTransport(handler_bad_json),
    )
    with pytest.raises(MalformedLLMOutputError, match="invalid JSON"):
        await p2._complete_json(
            system_prompt="test",
            user_payload={},
            schema=_DummySchema,
            stage="proposal",
        )
    assert calls_bad_json == 1
    assert p2.call_history[-1]["retries"] == 0
    assert p2.call_history[-1]["error_class"] == "schema_error"
