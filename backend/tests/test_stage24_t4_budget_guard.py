"""Unit tests for Stage 2.4C concurrency-safe T4BudgetGuard."""

from __future__ import annotations

import asyncio

import pytest

from app.eval.t4_budget_guard import (
    BudgetExhaustedError,
    CircuitBreakerOpenError,
    T4BudgetGuard,
    T4BudgetLimits,
)


@pytest.mark.asyncio
async def test_budget_guard_reserves_concurrently_without_double_spend() -> None:
    guard = T4BudgetGuard(
        limits=T4BudgetLimits(max_cost_usd=10.0, max_requests=2, max_total_tokens=100_000)
    )
    results = await asyncio.gather(
        guard.reserve(stage="s1"),
        guard.reserve(stage="s2"),
        guard.reserve(stage="s3"),
        return_exceptions=True,
    )
    successes = [r for r in results if isinstance(r, str)]
    failures = [r for r in results if isinstance(r, BudgetExhaustedError)]
    assert len(successes) == 2
    assert len(failures) == 1


@pytest.mark.asyncio
async def test_budget_guard_retains_conservative_cost_on_missing_usage_timeout() -> None:
    guard = T4BudgetGuard(
        limits=T4BudgetLimits(
            max_cost_usd=1.0,
            max_requests=10,
            max_total_tokens=100_000,
            est_input_tokens_per_call=4_000,
            est_output_tokens_per_call=1_000,
        )
    )
    rid = await guard.reserve(stage="timeout_case")
    await guard.reconcile(
        rid,
        actual_prompt_tokens=None,
        actual_completion_tokens=None,
        error_class="read_timeout",
        succeeded=False,
    )
    s = guard.summary()
    assert s["requests_with_actual_usage"] == 0
    assert s["requests_retained_conservative"] == 1
    assert s["retained_estimated_tokens"] == 5_000
    assert s["retained_conservative_cost_usd_flash_peak"] > 0.0


@pytest.mark.asyncio
async def test_budget_guard_reconciles_actual_usage_and_trips_circuit_breakers() -> None:
    guard = T4BudgetGuard(
        limits=T4BudgetLimits(max_cost_usd=1.0, max_requests=10, max_total_tokens=100_000)
    )
    rid = await guard.reserve(stage="ok_case")
    await guard.reconcile(
        rid,
        actual_prompt_tokens=1_000,
        actual_completion_tokens=200,
        http_status=200,
        succeeded=True,
    )
    s = guard.summary()
    assert s["actual_total_tokens"] == 1_200
    assert s["retained_estimated_tokens"] == 0
    assert s["actual_usage_coverage"] == 1.0

    # Trip auth breaker after 3 consecutive 401 responses
    for _ in range(3):
        r = await guard.reserve(stage="auth_fail")
        await guard.reconcile(
            r, actual_prompt_tokens=None, actual_completion_tokens=None, http_status=401, succeeded=False
        )
    with pytest.raises(CircuitBreakerOpenError):
        await guard.reserve(stage="after_trip")
