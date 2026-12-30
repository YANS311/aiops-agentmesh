"""Concurrency-safe BudgetGuard & bounded retry wrapper for Stage 2.4C T4 real LLM evaluation.

Guarantees:
  1. Single asyncio.Lock-protected ledger prevents concurrent calls from double-spending balance.
  2. Conservative pre-call reservation for every HTTP request (including preflight, Judge, retries).
  3. On timeout or missing Usage telemetry, the conservative reservation is RETAINED (never zero-costed).
  4. Hard caps on cost (USD), total requests, and total tokens (prompt + completion).
  5. Circuit breakers for consecutive auth/quota errors (401/403) and transient failures (429/5xx/timeout).
  6. Distinguishes local BudgetGuard reservations vs provider-returned actual Usage vs estimated cost
     vs actual provider billing (which only the provider dashboard/invoice can guarantee).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from pydantic import BaseModel

from app.agents.llm import MalformedLLMOutputError, OpenAICompatibleLLMProvider

# Verified DeepSeek API Peak pricing (USD per 1M tokens, retrieved 2026-12-30)
FLASH_PEAK_INPUT_PER_1M = 0.30
FLASH_PEAK_OUTPUT_PER_1M = 1.20
PRO_PEAK_INPUT_PER_1M = 1.32
PRO_PEAK_OUTPUT_PER_1M = 3.96


class BudgetExhaustedError(RuntimeError):
    """Raised before issuing a request that would exceed hard budget, request, or token caps."""


class CircuitBreakerOpenError(RuntimeError):
    """Raised when consecutive auth/quota or transient errors trip a T4 circuit breaker."""


@dataclass(frozen=True)
class T4BudgetLimits:
    max_cost_usd: float = 1.50
    max_requests: int = 220
    max_total_tokens: int = 800_000
    est_input_tokens_per_call: int = 4_000
    est_output_tokens_per_call: int = 1_000
    max_consecutive_auth_errors: int = 3
    max_consecutive_transient_errors: int = 5
    input_price_per_1m_usd: float = FLASH_PEAK_INPUT_PER_1M
    output_price_per_1m_usd: float = FLASH_PEAK_OUTPUT_PER_1M


def estimate_cost_usd(
    prompt_tokens: int,
    completion_tokens: int,
    *,
    in_price: float = FLASH_PEAK_INPUT_PER_1M,
    out_price: float = FLASH_PEAK_OUTPUT_PER_1M,
) -> float:
    return (max(0, prompt_tokens) / 1_000_000.0) * in_price + (
        max(0, completion_tokens) / 1_000_000.0
    ) * out_price


@dataclass
class _Reservation:
    res_id: str
    stage: str
    est_input_tokens: int
    est_output_tokens: int
    reserved_cost_usd: float


@dataclass
class T4BudgetGuard:
    """Thread/task-safe local budget & circuit-breaker guard for T4 real API calls."""

    limits: T4BudgetLimits = field(default_factory=T4BudgetLimits)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _active_reservations: dict[str, _Reservation] = field(default_factory=dict)

    requests_issued: int = 0
    requests_with_actual_usage: int = 0
    requests_retained_conservative: int = 0
    actual_prompt_tokens: int = 0
    actual_completion_tokens: int = 0
    retained_est_prompt_tokens: int = 0
    retained_est_completion_tokens: int = 0
    actual_cost_usd: float = 0.0
    retained_cost_usd: float = 0.0
    consecutive_auth_errors: int = 0
    consecutive_transient_errors: int = 0
    abort_reason: str | None = None
    ledger_events: list[dict[str, Any]] = field(default_factory=list)

    def _reserved_tokens_total(self) -> int:
        active_tok = sum(r.est_input_tokens + r.est_output_tokens for r in self._active_reservations.values())
        return (
            self.actual_prompt_tokens
            + self.actual_completion_tokens
            + self.retained_est_prompt_tokens
            + self.retained_est_completion_tokens
            + active_tok
        )

    def _reserved_cost_total(self) -> float:
        active_cost = sum(r.reserved_cost_usd for r in self._active_reservations.values())
        return self.actual_cost_usd + self.retained_cost_usd + active_cost

    async def reserve(
        self,
        *,
        stage: str,
        est_input_tokens: int | None = None,
        est_output_tokens: int | None = None,
    ) -> str:
        est_in = int(est_input_tokens if est_input_tokens is not None else self.limits.est_input_tokens_per_call)
        est_out = int(est_output_tokens if est_output_tokens is not None else self.limits.est_output_tokens_per_call)
        res_cost = estimate_cost_usd(
            est_in,
            est_out,
            in_price=self.limits.input_price_per_1m_usd,
            out_price=self.limits.output_price_per_1m_usd,
        )
        async with self._lock:
            if self.abort_reason is not None:
                raise CircuitBreakerOpenError(self.abort_reason)
            if self.requests_issued + 1 > self.limits.max_requests:
                self.abort_reason = f"REQUEST_CAP_EXCEEDED:{self.requests_issued + 1}>{self.limits.max_requests}"
                raise BudgetExhaustedError(self.abort_reason)
            if self._reserved_tokens_total() + est_in + est_out > self.limits.max_total_tokens:
                self.abort_reason = (
                    f"TOKEN_CAP_EXCEEDED:{self._reserved_tokens_total() + est_in + est_out}>{self.limits.max_total_tokens}"
                )
                raise BudgetExhaustedError(self.abort_reason)
            if self._reserved_cost_total() + res_cost > self.limits.max_cost_usd + 1e-12:
                self.abort_reason = (
                    f"COST_CAP_EXCEEDED:{self._reserved_cost_total() + res_cost:.6f}>{self.limits.max_cost_usd:.6f}"
                )
                raise BudgetExhaustedError(self.abort_reason)

            rid = uuid4().hex[:12]
            self.requests_issued += 1
            self._active_reservations[rid] = _Reservation(
                res_id=rid,
                stage=stage,
                est_input_tokens=est_in,
                est_output_tokens=est_out,
                reserved_cost_usd=res_cost,
            )
            return rid

    async def reconcile(
        self,
        res_id: str,
        *,
        actual_prompt_tokens: int | None,
        actual_completion_tokens: int | None,
        http_status: int | None = None,
        error_class: str | None = None,
        succeeded: bool = False,
    ) -> None:
        async with self._lock:
            res = self._active_reservations.pop(res_id, None)
            if res is None:
                return

            has_usage = isinstance(actual_prompt_tokens, int) and isinstance(actual_completion_tokens, int)
            if has_usage:
                pt = max(0, int(actual_prompt_tokens or 0))
                ct = max(0, int(actual_completion_tokens or 0))
                cost = estimate_cost_usd(
                    pt,
                    ct,
                    in_price=self.limits.input_price_per_1m_usd,
                    out_price=self.limits.output_price_per_1m_usd,
                )
                self.actual_prompt_tokens += pt
                self.actual_completion_tokens += ct
                self.actual_cost_usd += cost
                self.requests_with_actual_usage += 1
                accounting_mode = "ACTUAL_USAGE"
                recorded_cost = cost
            else:
                # Timeout / transport / missing usage: RETAIN conservative reservation (never zero-cost!)
                self.retained_est_prompt_tokens += res.est_input_tokens
                self.retained_est_completion_tokens += res.est_output_tokens
                self.retained_cost_usd += res.reserved_cost_usd
                self.requests_retained_conservative += 1
                accounting_mode = "CONSERVATIVE_RETAINED"
                recorded_cost = res.reserved_cost_usd

            # Update circuit breakers
            if http_status in {401, 403}:
                self.consecutive_auth_errors += 1
                self.consecutive_transient_errors = 0
                if self.consecutive_auth_errors >= self.limits.max_consecutive_auth_errors:
                    self.abort_reason = f"AUTH_OR_QUOTA_ABORT:consecutive={self.consecutive_auth_errors}"
            elif succeeded:
                self.consecutive_auth_errors = 0
                self.consecutive_transient_errors = 0
            elif http_status in {429, 500, 502, 503, 504} or (
                error_class in {"read_timeout", "connect_timeout", "deadline_exceeded", "http_429", "http_5xx"}
            ):
                self.consecutive_auth_errors = 0
                self.consecutive_transient_errors += 1
                if self.consecutive_transient_errors >= self.limits.max_consecutive_transient_errors:
                    self.abort_reason = f"CIRCUIT_BREAKER_OPEN:consecutive_transient={self.consecutive_transient_errors}"
            else:
                self.consecutive_auth_errors = 0

            self.ledger_events.append(
                {
                    "res_id": res_id,
                    "stage": res.stage,
                    "accounting_mode": accounting_mode,
                    "prompt_tokens": actual_prompt_tokens if has_usage else None,
                    "completion_tokens": actual_completion_tokens if has_usage else None,
                    "estimated_cost_usd": round(recorded_cost, 6),
                    "http_status": http_status,
                    "error_class": error_class,
                    "succeeded": succeeded,
                }
            )

    def summary(self) -> dict[str, Any]:
        total_actual_tok = self.actual_prompt_tokens + self.actual_completion_tokens
        total_retained_tok = self.retained_est_prompt_tokens + self.retained_est_completion_tokens
        total_committed_tok = total_actual_tok + total_retained_tok
        total_committed_usd = self.actual_cost_usd + self.retained_cost_usd
        pro_upper_usd = estimate_cost_usd(
            self.actual_prompt_tokens + self.retained_est_prompt_tokens,
            self.actual_completion_tokens + self.retained_est_completion_tokens,
            in_price=PRO_PEAK_INPUT_PER_1M,
            out_price=PRO_PEAK_OUTPUT_PER_1M,
        )
        usage_cov = (
            round(self.requests_with_actual_usage / self.requests_issued, 4)
            if self.requests_issued > 0
            else 0.0
        )
        return {
            "limits": {
                "max_cost_usd": self.limits.max_cost_usd,
                "max_requests": self.limits.max_requests,
                "max_total_tokens": self.limits.max_total_tokens,
            },
            "requests_issued": self.requests_issued,
            "requests_remaining": max(0, self.limits.max_requests - self.requests_issued),
            "request_utilization": round(self.requests_issued / self.limits.max_requests, 4),
            "requests_with_actual_usage": self.requests_with_actual_usage,
            "requests_retained_conservative": self.requests_retained_conservative,
            "actual_usage_coverage": usage_cov,
            "actual_prompt_tokens": self.actual_prompt_tokens,
            "actual_completion_tokens": self.actual_completion_tokens,
            "actual_total_tokens": total_actual_tok,
            "retained_estimated_tokens": total_retained_tok,
            "committed_total_tokens": total_committed_tok,
            "token_utilization": round(total_committed_tok / self.limits.max_total_tokens, 4),
            "estimated_actual_usage_cost_usd_flash_peak": round(self.actual_cost_usd, 6),
            "retained_conservative_cost_usd_flash_peak": round(self.retained_cost_usd, 6),
            "committed_estimated_cost_usd_flash_peak": round(total_committed_usd, 6),
            "cost_utilization_flash_peak": round(total_committed_usd / self.limits.max_cost_usd, 4),
            "upper_bound_cost_usd_v4_pro_peak": round(pro_upper_usd, 6),
            "abort_reason": self.abort_reason,
            "accounting_disclaimer": (
                "Local BudgetGuard estimates are computed from provider-returned usage tokens "
                "and conservative pre-call reservations using published Peak rates; actual provider "
                "billing is authoritative and cannot be guaranteed solely by local estimates."
            ),
        }


class BudgetedOpenAICompatibleProvider(OpenAICompatibleLLMProvider):
    """Subclass enforcing BudgetGuard reservation & reconciliation on every attempt and retry."""

    def __init__(
        self,
        *,
        budget_guard: T4BudgetGuard,
        outer_max_retries: int = 2,
        **kwargs: Any,
    ) -> None:
        kwargs["max_retries"] = 0  # Every retry MUST pass through BudgetGuard
        super().__init__(**kwargs)
        self.budget_guard = budget_guard
        self.outer_max_retries = max(0, int(outer_max_retries))

    async def _complete_json(
        self,
        *,
        system_prompt: str,
        user_payload: dict[str, Any],
        schema: type[BaseModel],
        stage: str = "unknown",
    ) -> BaseModel:
        last_exc: Exception | None = None
        for attempt in range(self.outer_max_retries + 1):
            rid = await self.budget_guard.reserve(stage=stage)
            hist_before = len(self.call_history)
            try:
                res = await super()._complete_json(
                    system_prompt=system_prompt,
                    user_payload=user_payload,
                    schema=schema,
                    stage=stage,
                )
            except Exception as exc:
                last_exc = exc
                rec = self.call_history[-1] if len(self.call_history) > hist_before else {}
                http_st = rec.get("http_status")
                err_cls = rec.get("error_class")
                await self.budget_guard.reconcile(
                    rid,
                    actual_prompt_tokens=rec.get("prompt_tokens"),
                    actual_completion_tokens=rec.get("completion_tokens"),
                    http_status=http_st,
                    error_class=err_cls,
                    succeeded=False,
                )
                retryable = (
                    http_st in {429, 500, 502, 503, 504}
                    or err_cls in {"read_timeout", "connect_timeout", "http_429", "http_5xx"}
                )
                if not retryable or attempt >= self.outer_max_retries:
                    raise
                if self.budget_guard.abort_reason is not None:
                    raise CircuitBreakerOpenError(self.budget_guard.abort_reason) from exc
                await asyncio.sleep(0.5 * (2**attempt))
                continue

            rec = self.call_history[-1] if len(self.call_history) > hist_before else {}
            await self.budget_guard.reconcile(
                rid,
                actual_prompt_tokens=rec.get("prompt_tokens"),
                actual_completion_tokens=rec.get("completion_tokens"),
                http_status=rec.get("http_status"),
                error_class=rec.get("error_class"),
                succeeded=True,
            )
            return res

        assert last_exc is not None
        raise MalformedLLMOutputError(str(last_exc))
