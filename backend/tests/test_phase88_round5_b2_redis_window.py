"""Phase 8.8 Round 5 Batch 2 (P1): Redis same-window evidence governance.

Verifies:
1. Historical cumulative keyspace_misses (90) + current window 60 hits / 0 misses
   + unrelated payment HTTP 504 with "cache hit" -> CONFLICT_FAIL_CLOSED.
2. High current-window misses (80/100) + unrelated business/payment 504 log ->
   CONFLICT_FAIL_CLOSED (standalone HTTP 504 is no longer accepted).
3. Counter reset (Redis restart / negative delta), missing window fields, zero ops,
   or insufficient window samples -> CONFLICT_FAIL_CLOSED.
4. Valid same-window high miss rate + cache/origin-correlated log ->
   CONSENSUS_REACHED, and proposal/summary cite exact window stats (not cumulative).
5. _live_inspect_redis_cache produces same-instance window delta fields and detects
   Redis restart / counter reset.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from app.agents.consensus import (
    evaluate_evidence_sufficiency,
    run_parallel_diagnosis_and_attribution,
)
from app.agents.llm import MockLLMProvider
from app.agents.tools import _live_inspect_redis_hotkeys
from app.skills.loader import SkillRegistry


def _load_redis_skill():
    skills_dir = Path(__file__).resolve().parents[1] / "skills"
    registry = SkillRegistry(skills_dir)
    skill = registry.match_for_fault("redis_cache_stampede")
    assert skill is not None
    return skill


@pytest.mark.asyncio
async def test_r5_b2_cumulative_misses_with_healthy_current_window_and_payment_504_rejected() -> None:
    """Reproduces 4th-round review finding: 90 old misses + 60 current hits + payment 504."""
    skill = _load_redis_skill()
    llm = MockLLMProvider()

    evidence = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "execution_status": "EXECUTED",
            "redis_instance_id": "run-abc:6379",
            "window_start": "2026-12-17T10:00:00+00:00",
            "window_end": "2026-12-17T10:00:05+00:00",
            "window_valid": True,
            "counter_reset_detected": False,
            # Historical cumulative counters look bad (90/150 = 60% miss_rate)
            "keyspace_hits": 60,
            "keyspace_misses": 90,
            "miss_rate": 0.60,
            # Current observation window is 100% healthy (60 hits, 0 misses)
            "window_hits_delta": 60,
            "window_misses_delta": 0,
            "window_total_ops": 60,
            "window_miss_rate": 0.0,
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "log_source_available": True,
            "execution_status": "EXECUTED",
            "entries": [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "message": "HTTP 504 gateway timeout from external payment webhook; cache hit",
                }
            ],
        },
    }

    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede", evidence, execution_mode="live"
    )
    assert verdict.sufficient is False, (
        f"Historical cumulative misses with healthy current window MUST be rejected: {verdict}"
    )

    consensus, _shapley = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="catalog-service",
        alert_payload={"service_name": "catalog-service"},
        evidence=evidence,
        skill=skill,
        execution_mode="live",
    )
    assert consensus.status == "CONFLICT_FAIL_CLOSED"
    assert consensus.agreed_root_cause is None


@pytest.mark.asyncio
async def test_r5_b2_high_window_misses_with_unrelated_payment_504_rejected() -> None:
    """High current-window misses WITHOUT cache/origin-correlated logs must be rejected."""
    skill = _load_redis_skill()
    llm = MockLLMProvider()

    evidence = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "execution_status": "EXECUTED",
            "redis_instance_id": "run-abc:6379",
            "window_start": "2026-12-17T10:00:00+00:00",
            "window_end": "2026-12-17T10:00:05+00:00",
            "window_valid": True,
            "counter_reset_detected": False,
            "keyspace_hits": 20,
            "keyspace_misses": 80,
            "miss_rate": 0.80,
            "window_hits_delta": 20,
            "window_misses_delta": 80,
            "window_total_ops": 100,
            "window_miss_rate": 0.80,
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "log_source_available": True,
            "execution_status": "EXECUTED",
            "http_504_count_1m": 12,
            "entries": [
                {
                    "timestamp": "2026-12-17T10:00:03+00:00",
                    "message": "HTTP 504 upstream payment gateway timeout",
                }
            ],
        },
    }

    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede", evidence, execution_mode="live"
    )
    assert verdict.sufficient is False, (
        "Standalone generic HTTP 504 without cache/origin correlation MUST be rejected"
    )

    consensus, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="catalog-service",
        alert_payload={"service_name": "catalog-service"},
        evidence=evidence,
        skill=skill,
        execution_mode="live",
    )
    assert consensus.status == "CONFLICT_FAIL_CLOSED"


@pytest.mark.parametrize(
    "case_name,db_override",
    [
        (
            "counter_reset_detected",
            {
                "window_valid": False,
                "counter_reset_detected": True,
                "window_hits_delta": None,
                "window_misses_delta": None,
                "window_miss_rate": None,
            },
        ),
        (
            "missing_window_fields_cumulative_only",
            {
                "window_valid": None,
                "window_hits_delta": None,
                "window_misses_delta": None,
                "window_miss_rate": None,
                "window_start": None,
                "window_end": None,
            },
        ),
        (
            "insufficient_window_samples",
            {
                "window_valid": True,
                "counter_reset_detected": False,
                "window_hits_delta": 1,
                "window_misses_delta": 9,
                "window_total_ops": 10,
                "window_miss_rate": 0.90,
            },
        ),
        (
            "zero_window_requests",
            {
                "window_valid": True,
                "counter_reset_detected": False,
                "window_hits_delta": 0,
                "window_misses_delta": 0,
                "window_total_ops": 0,
                "window_miss_rate": None,
            },
        ),
    ],
)
def test_r5_b2_reset_missing_or_insufficient_window_rejected(
    case_name: str, db_override: dict[str, Any]
) -> None:
    db_ev: dict[str, Any] = {
        "mode": "live",
        "evidence_source": "LIVE",
        "probe_available": True,
        "execution_status": "EXECUTED",
        "redis_instance_id": "run-abc:6379",
        "window_start": "2026-12-17T10:00:00+00:00",
        "window_end": "2026-12-17T10:00:05+00:00",
        "keyspace_hits": 10,
        "keyspace_misses": 200,
        "miss_rate": 0.95,
    }
    db_ev.update(db_override)

    evidence = {
        "db_diagnostics": db_ev,
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "log_source_available": True,
            "execution_status": "EXECUTED",
            "entries": [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        },
    }
    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede", evidence, execution_mode="live"
    )
    assert verdict.sufficient is False, f"Case {case_name} MUST fail closed: {verdict}"


@pytest.mark.asyncio
async def test_r5_b2_valid_same_window_stampede_positive_and_summary_alignment() -> None:
    """Positive case: valid same-window high miss delta + cache/origin log -> CONSENSUS_REACHED,
    and proposal/summary use the EXACT window stats rather than cumulative lifetime counts."""
    skill = _load_redis_skill()
    llm = MockLLMProvider()

    evidence = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "execution_status": "EXECUTED",
            "redis_instance_id": "run-xyz:6379",
            "redis_instance_id_start": "run-xyz:6379",
            "redis_instance_id_end": "run-xyz:6379",
            "instance_identity_verified": True,
            "window_start": "2026-12-17T10:00:00+00:00",
            "window_end": "2026-12-17T10:00:05+00:00",
            "window_valid": True,
            "counter_reset_detected": False,
            # Deliberately distinct cumulative stats vs window stats
            "keyspace_hits": 9999,
            "keyspace_misses": 1234,
            "miss_rate": 0.11,
            "window_hits_delta": 20,
            "window_misses_delta": 80,
            "window_total_ops": 100,
            "window_miss_rate": 0.80,
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "log_source_available": True,
            "execution_status": "EXECUTED",
            "entries": [
                {
                    "timestamp": "2026-12-17T10:00:03+00:00",
                    "service": "catalog-service",
                    "message": "catalog-service cache stampede on hotkey flash_sale causing origin fallback",
                }
            ],
        },
    }

    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="catalog-service",
    )
    assert verdict.sufficient is True, f"Valid same-window stampede should pass: {verdict}"

    consensus, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="catalog-service",
        alert_payload={"service_name": "catalog-service"},
        evidence=evidence,
        skill=skill,
        execution_mode="live",
    )
    assert consensus.status == "CONSENSUS_REACHED"
    assert consensus.agreed_root_cause == "redis_cache_stampede"

    proposal = await llm.propose_remediation(
        fault_type="redis_cache_stampede",
        service_name="catalog-service",
        blackboard=evidence,
        alert_payload={"service_name": "catalog-service"},
        skill=skill,
    )
    assert "0.8" in proposal.root_cause_summary
    assert "80" in proposal.root_cause_summary
    assert "run-xyz:6379" in proposal.root_cause_summary
    assert "0.11" not in proposal.root_cause_summary
    assert "1234" not in proposal.root_cause_summary


@pytest.mark.asyncio
async def test_r5_b2_live_redis_probe_computes_window_delta_and_detects_reset() -> None:
    """Verify _live_inspect_redis_cache computes same-window delta and flags counter resets."""

    class _FakeRedisNormal:
        def __init__(self) -> None:
            self._stats_calls = 0

        async def info(self, section: str) -> dict[str, Any]:
            if section == "server":
                return {"run_id": "redis-run-1", "tcp_port": 6379}
            if section == "memory":
                return {"used_memory": 1024, "used_memory_human": "1K"}
            if section == "stats":
                self._stats_calls += 1
                if self._stats_calls == 1:
                    return {
                        "keyspace_hits": 100,
                        "keyspace_misses": 50,
                        "instantaneous_ops_per_sec": 20,
                        "evicted_keys": 0,
                    }
                return {
                    "keyspace_hits": 120,
                    "keyspace_misses": 130,
                    "instantaneous_ops_per_sec": 40,
                    "evicted_keys": 0,
                }
            return {}

        async def slowlog_get(self, count: int) -> list[dict[str, Any]]:
            return []

    res = await _live_inspect_redis_hotkeys(
        {"redis_client": _FakeRedisNormal(), "redis_sample_window_seconds": 0.0}
    )
    assert res["window_valid"] is True
    assert res["counter_reset_detected"] is False
    assert res["redis_instance_id"] == "redis-run-1:6379"
    assert res["window_hits_delta"] == 20
    assert res["window_misses_delta"] == 80
    assert res["window_total_ops"] == 100
    assert res["window_miss_rate"] == 0.8
    assert res["window_start"]
    assert res["window_end"]

    class _FakeRedisRestarted(_FakeRedisNormal):
        def __init__(self) -> None:
            super().__init__()
            self._server_calls = 0

        async def info(self, section: str) -> dict[str, Any]:
            if section == "server":
                self._server_calls += 1
                return {
                    "run_id": "redis-run-1" if self._server_calls == 1 else "redis-run-2",
                    "tcp_port": 6379,
                }
            if section == "stats":
                self._stats_calls += 1
                return {
                    "keyspace_hits": 100 if self._stats_calls == 1 else 5,
                    "keyspace_misses": 90 if self._stats_calls == 1 else 2,
                    "instantaneous_ops_per_sec": 10,
                    "evicted_keys": 0,
                }
            return await super().info(section)

    res_reset = await _live_inspect_redis_hotkeys(
        {"redis_client": _FakeRedisRestarted(), "redis_sample_window_seconds": 0.0}
    )
    assert res_reset["window_valid"] is False
    assert res_reset["counter_reset_detected"] is True
    assert res_reset["window_hits_delta"] is None
    assert res_reset["window_misses_delta"] is None
    assert res_reset["window_miss_rate"] is None
