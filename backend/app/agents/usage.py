"""Per-run isolated LLM usage telemetry via asyncio ContextVar (Phase 9.0 Stage 2.2 Batch C).

Guarantees:
  - Strict concurrency isolation across coroutines sharing one LLMProvider instance.
  - Captures real token usage even on retry or failed calls (e.g. HTTP 200 malformed content).
  - Never fabricates heuristic token counts: when Provider omits usage, usage_status='UNKNOWN',
    total_tokens=None, estimated_cost_usd=None.
  - Computes costs strictly from a versioned, attributed pricing table with cost_is_estimated=True.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Iterator

PRICING_CONFIG_VERSION = "pricing-v1.0-2026-12"
PRICING_SOURCE = "internal_reference_tariff_deepseek_chat"

# USD per 1,000,000 tokens (input, output)
PRICING_TABLE_USD_PER_1M: dict[str, tuple[float, float]] = {
    "deepseek-chat": (0.27, 1.10),
    "deepseek-reasoner": (0.55, 2.19),
    "default": (0.28, 1.10),
}


def compute_estimated_cost_usd(
    *,
    model: str,
    prompt_tokens: int | None,
    completion_tokens: int | None,
    total_tokens: int | None,
) -> float | None:
    """Compute reference estimated cost from versioned pricing table (None if usage missing)."""
    if total_tokens is None and prompt_tokens is None and completion_tokens is None:
        return None
    in_rate, out_rate = PRICING_TABLE_USD_PER_1M.get(
        str(model or "").strip().lower(), PRICING_TABLE_USD_PER_1M["default"]
    )
    if prompt_tokens is not None or completion_tokens is not None:
        p = int(prompt_tokens or 0)
        c = int(completion_tokens or 0)
        return round((p / 1_000_000.0) * in_rate + (c / 1_000_000.0) * out_rate, 8)
    return round((int(total_tokens or 0) / 1_000_000.0) * in_rate, 8)


@dataclass
class LLMUsageScope:
    """Mutable per-run usage accumulator bound to an asyncio ContextVar."""

    run_label: str = ""
    events: list[dict[str, Any]] = field(default_factory=list)

    def record(self, event: dict[str, Any]) -> None:
        self.events.append(dict(event))

    def summary(self) -> dict[str, Any]:
        call_count = len(self.events)
        attempts = sum(int(e.get("attempts", 1) or 1) for e in self.events)
        retries = sum(int(e.get("retries", 0) or 0) for e in self.events)
        timeouts = sum(1 for e in self.events if str(e.get("error_class") or "") in {"read_timeout", "connect_timeout", "deadline_exceeded"})
        llm_latency_ms = round(sum(float(e.get("latency_ms", 0.0) or 0.0) for e in self.events), 2)

        models = sorted({str(e.get("model")) for e in self.events if e.get("model")})
        providers = sorted({str(e.get("provider")) for e in self.events if e.get("provider")})

        prompt_sum = 0
        completion_sum = 0
        total_sum = 0
        failed_tokens = 0
        has_any_real_usage = False
        has_missing_usage = False
        by_purpose: dict[str, dict[str, Any]] = {}

        def _classify_purpose(stage: str) -> str:
            st = str(stage or "").lower()
            if "judge" in st:
                return "judge"
            if "diagnose" in st or "triage" in st or "plan" in st:
                return "diagnosis"
            if "remediation" in st:
                return "remediation"
            return "other"

        for e in self.events:
            purpose = _classify_purpose(str(e.get("stage") or ""))
            bucket = by_purpose.setdefault(
                purpose, {"call_count": 0, "total_tokens": 0, "has_real_usage": False}
            )
            bucket["call_count"] += 1
            pt = e.get("prompt_tokens")
            ct = e.get("completion_tokens")
            tt = e.get("total_tokens")
            ok = bool(e.get("structured_ok", False))
            if any(isinstance(x, int) and x >= 0 for x in (pt, ct, tt)):
                has_any_real_usage = True
                p_val = int(pt) if isinstance(pt, int) and pt >= 0 else 0
                c_val = int(ct) if isinstance(ct, int) and ct >= 0 else 0
                t_val = int(tt) if isinstance(tt, int) and tt >= 0 else (p_val + c_val)
                prompt_sum += p_val
                completion_sum += c_val
                total_sum += t_val
                bucket["total_tokens"] += t_val
                bucket["has_real_usage"] = True
                if not ok:
                    failed_tokens += t_val
            else:
                has_missing_usage = True

        purpose_summary = {
            k: {
                "call_count": v["call_count"],
                "total_tokens": v["total_tokens"] if v["has_real_usage"] else None,
            }
            for k, v in sorted(by_purpose.items())
        }

        if has_any_real_usage:
            usage_status = "RECORDED" if not has_missing_usage else "PARTIAL"
            primary_model = models[0] if models else "default"
            est_cost = compute_estimated_cost_usd(
                model=primary_model,
                prompt_tokens=prompt_sum,
                completion_tokens=completion_sum,
                total_tokens=total_sum,
            )
            return {
                "usage_status": usage_status,
                "model": primary_model,
                "models": models,
                "provider": providers[0] if providers else "unknown",
                "call_count": call_count,
                "attempts": attempts,
                "retries": retries,
                "timeouts": timeouts,
                "llm_latency_ms": llm_latency_ms,
                "prompt_tokens": prompt_sum,
                "completion_tokens": completion_sum,
                "total_tokens": total_sum,
                "failed_call_tokens": failed_tokens,
                "by_purpose": purpose_summary,
                "estimated_cost_usd": est_cost,
                "cost_is_estimated": True,
                "pricing_version": PRICING_CONFIG_VERSION,
                "pricing_source": PRICING_SOURCE,
            }

        return {
            "usage_status": "UNKNOWN",
            "model": models[0] if models else "unknown",
            "models": models,
            "provider": providers[0] if providers else "unknown",
            "call_count": call_count,
            "attempts": attempts,
            "retries": retries,
            "timeouts": timeouts,
            "llm_latency_ms": llm_latency_ms,
            "prompt_tokens": None,
            "completion_tokens": None,
            "total_tokens": None,
            "failed_call_tokens": 0,
            "by_purpose": purpose_summary,
            "estimated_cost_usd": None,
            "cost_is_estimated": None,
            "pricing_version": PRICING_CONFIG_VERSION,
            "pricing_source": PRICING_SOURCE,
        }


_CURRENT_USAGE_SCOPE: ContextVar[LLMUsageScope | None] = ContextVar(
    "aiops_current_llm_usage_scope", default=None
)


@contextmanager
def capture_llm_usage_scope(run_label: str = "") -> Iterator[LLMUsageScope]:
    """Bind an isolated LLMUsageScope to the current async context."""
    scope = LLMUsageScope(run_label=run_label)
    token = _CURRENT_USAGE_SCOPE.set(scope)
    try:
        yield scope
    finally:
        _CURRENT_USAGE_SCOPE.reset(token)


def record_llm_usage_event(event: dict[str, Any]) -> None:
    """Append one call usage event to the active ContextVar scope, if present."""
    scope = _CURRENT_USAGE_SCOPE.get()
    if scope is not None:
        scope.record(event)
