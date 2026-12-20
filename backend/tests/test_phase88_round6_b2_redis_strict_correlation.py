"""Phase 8.8 Round 6 Batch 2 (P1): Redis strict same-window, service correlation & dual-end instance binding.

Covers all 9 required counterexamples (Fail-Closed -> CONFLICT_FAIL_CLOSED / insufficient)
and the full positive case (same instance, same window, same service, sufficient samples):
1. 65 current misses + log 4 minutes before sampling window -> rejected.
2. 65 current misses + cache error log from another service (cache-b != cache-a) -> rejected.
3. 65 current misses + unparseable log timestamp -> rejected.
4. 65 current misses + log missing service identity (or naive/missing timestamp) -> rejected.
5. First Redis sample missing run_id, second sample valid -> window_valid=False -> rejected.
6. First Redis sample valid, second sample missing run_id -> window_valid=False -> rejected.
7. Two different run_ids -> window_valid=False, counter_reset_detected=True -> rejected.
8. Current window healthy (60 hits, 0 misses) + high historical cumulative misses -> rejected.
9. Current window high misses + unrelated payment 504 -> rejected.
10. Positive case: same Redis instance (both ends verified), same window, same service,
    correlated cache/origin error log -> CONSENSUS_REACHED with aligned gate, Shapley,
    root_cause_summary, and remediation_proposal.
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


def _valid_redis_window_block() -> dict[str, Any]:
    return {
        "mode": "live",
        "evidence_source": "LIVE",
        "probe_available": True,
        "execution_status": "EXECUTED",
        "redis_instance_id": "review-redis-a:6379",
        "redis_instance_id_start": "review-redis-a:6379",
        "redis_instance_id_end": "review-redis-a:6379",
        "instance_identity_verified": True,
        "window_start": "2026-12-17T10:00:00+00:00",
        "window_end": "2026-12-17T10:00:05+00:00",
        "window_valid": True,
        "counter_reset_detected": False,
        "keyspace_hits": 15,
        "keyspace_misses": 145,
        "miss_rate": 0.9062,
        "window_hits_delta": 15,
        "window_misses_delta": 65,
        "window_total_ops": 80,
        "window_miss_rate": 0.8125,
    }


def _make_log_block(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "mode": "live",
        "evidence_source": "LIVE",
        "probe_available": True,
        "log_source_available": True,
        "execution_status": "EXECUTED",
        "service": "cache-a",
        "entries": entries,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case_name,entries",
    [
        (
            "log_4_minutes_before_window",
            [
                {
                    "timestamp": "2026-12-17T09:56:00+00:00",
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        ),
        (
            "other_service_cache_error_via_trace",
            [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "service": "cache-b",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        ),
        (
            "unparseable_log_timestamp",
            [
                {
                    "timestamp": "not-a-valid-timestamp",
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        ),
        (
            "naive_log_timestamp_without_timezone",
            [
                {
                    "timestamp": "2026-12-17T10:00:02",
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        ),
        (
            "missing_log_timestamp",
            [
                {
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        ),
        (
            "missing_log_service_identity",
            [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ],
        ),
        (
            "unrelated_payment_504_same_window_same_service",
            [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "service": "cache-a",
                    "message": "HTTP 504 payment gateway timeout",
                }
            ],
        ),
    ],
)
async def test_r6_b2_strict_log_temporal_and_service_counterexamples_rejected(
    case_name: str, entries: list[dict[str, Any]]
) -> None:
    skill = _load_redis_skill()
    llm = MockLLMProvider()
    evidence = {
        "db_diagnostics": _valid_redis_window_block(),
        "log_diagnostics": _make_log_block(entries),
    }

    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="cache-a",
    )
    assert verdict.sufficient is False, f"Counterexample {case_name} MUST be rejected: {verdict}"

    consensus, _ = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="cache-a",
        alert_payload={"service_name": "cache-a"},
        evidence=evidence,
        skill=skill,
        execution_mode="live",
    )
    assert consensus.status == "CONFLICT_FAIL_CLOSED", (
        f"Counterexample {case_name} MUST fail closed in consensus: {consensus}"
    )
    assert consensus.agreed_root_cause is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case_name,run_id_1,run_id_2",
    [
        ("first_sample_missing_run_id", "", "review-redis-a"),
        ("second_sample_missing_run_id", "review-redis-a", ""),
        ("both_samples_different_run_id", "review-redis-a", "review-redis-b"),
    ],
)
async def test_r6_b2_redis_dual_end_instance_identity_required(
    case_name: str, run_id_1: str, run_id_2: str
) -> None:
    class _FakeRedisIdentity:
        def __init__(self) -> None:
            self._server_calls = 0
            self._stats_calls = 0

        async def info(self, section: str) -> dict[str, Any]:
            if section == "server":
                self._server_calls += 1
                rid = run_id_1 if self._server_calls == 1 else run_id_2
                return {"run_id": rid, "tcp_port": 6379}
            if section == "memory":
                return {"used_memory": 2048, "used_memory_human": "2K"}
            if section == "stats":
                self._stats_calls += 1
                if self._stats_calls == 1:
                    return {
                        "keyspace_hits": 100,
                        "keyspace_misses": 80,
                        "instantaneous_ops_per_sec": 10,
                        "evicted_keys": 0,
                    }
                return {
                    "keyspace_hits": 115,
                    "keyspace_misses": 145,
                    "instantaneous_ops_per_sec": 40,
                    "evicted_keys": 0,
                }
            return {}

        async def slowlog_get(self, count: int) -> list[dict[str, Any]]:
            return []

    probe_out = await _live_inspect_redis_hotkeys(
        {"redis_client": _FakeRedisIdentity(), "redis_sample_window_seconds": 0.0}
    )
    assert probe_out["window_valid"] is False, (
        f"Case {case_name}: window_valid MUST be False, got {probe_out}"
    )
    assert probe_out["window_hits_delta"] is None
    assert probe_out["window_misses_delta"] is None
    assert probe_out["window_miss_rate"] is None
    assert probe_out["instance_identity_verified"] is False
    assert probe_out["redis_instance_id"] is None

    evidence = {
        "db_diagnostics": probe_out,
        "log_diagnostics": _make_log_block(
            [
                {
                    "timestamp": probe_out["window_start"],
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ]
        ),
    }
    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="cache-a",
    )
    assert verdict.sufficient is False, f"Case {case_name} MUST fail sufficiency gate: {verdict}"


@pytest.mark.asyncio
async def test_r6_b2_healthy_current_window_with_high_historical_misses_rejected() -> None:
    db_ev = _valid_redis_window_block()
    db_ev.update(
        {
            "keyspace_hits": 60,
            "keyspace_misses": 90,
            "miss_rate": 0.60,
            "window_hits_delta": 60,
            "window_misses_delta": 0,
            "window_total_ops": 60,
            "window_miss_rate": 0.0,
        }
    )
    evidence = {
        "db_diagnostics": db_ev,
        "log_diagnostics": _make_log_block(
            [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ]
        ),
    }
    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="cache-a",
    )
    assert verdict.sufficient is False


@pytest.mark.asyncio
async def test_r6_b2_valid_same_instance_same_window_same_service_positive_aligned() -> None:
    """Positive case: dual-end verified instance, in-window aware timestamp, matching service."""
    skill = _load_redis_skill()
    llm = MockLLMProvider()

    evidence = {
        "db_diagnostics": _valid_redis_window_block(),
        "log_diagnostics": _make_log_block(
            [
                {
                    "timestamp": "2026-12-17T10:00:03+00:00",
                    "service": "cache-a",
                    "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
                }
            ]
        ),
    }

    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="cache-a",
    )
    assert verdict.sufficient is True, f"Valid positive case should pass: {verdict}"
    assert "review-redis-a:6379" in verdict.reason

    consensus, shapley = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type="redis_cache_stampede",
        service_name="cache-a",
        alert_payload={"service_name": "cache-a"},
        evidence=evidence,
        skill=skill,
        execution_mode="live",
    )
    assert consensus.status == "CONSENSUS_REACHED"
    assert consensus.agreed_root_cause == "redis_cache_stampede"
    assert shapley is not None
    # CACHE_AGENT and LOG_AGENT must both be LIVE voters; DB_AGENT UNAVAILABLE
    votes_by_agent = {h.agent_id: h for h in consensus.hypotheses}
    assert votes_by_agent["CACHE_AGENT"].evidence_source == "LIVE"
    assert votes_by_agent["LOG_AGENT"].evidence_source == "LIVE"
    assert votes_by_agent["DB_AGENT"].evidence_source == "UNAVAILABLE"

    proposal = await llm.propose_remediation(
        fault_type="redis_cache_stampede",
        service_name="cache-a",
        blackboard=evidence,
        alert_payload={"service_name": "cache-a"},
        skill=skill,
    )
    assert "review-redis-a:6379" in proposal.root_cause_summary
    assert "0.8125" in proposal.root_cause_summary
    assert "65" in proposal.root_cause_summary
    assert "1 条" in proposal.root_cause_summary
