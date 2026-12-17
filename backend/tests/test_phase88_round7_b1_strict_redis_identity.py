"""Phase 8.8 Round 7 Batch 1 (P1): Strict dual-end Redis identity on legacy & live blackboards.

Verifies:
1. Round 5 legacy blackboard (only aggregate redis_instance_id, missing start/end/verified)
   -> gate=False, CACHE_AGENT=insufficient_evidence, consensus=CONFLICT_FAIL_CLOSED.
2. instance_identity_verified missing -> rejected.
3. instance_identity_verified explicitly False -> rejected.
4. start == end, but aggregate redis_instance_id differs -> rejected.
5. start != end -> rejected.
6. Complete & identical start/end/aggregate + instance_identity_verified=True -> positive PASS.
7. Freshly probed _live_inspect_redis_hotkeys output passes gate cleanly.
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


def _valid_log_block(ts: str = "2026-12-17T10:00:03+00:00", service: str = "cache-a") -> dict[str, Any]:
    return {
        "mode": "live",
        "evidence_source": "LIVE",
        "probe_available": True,
        "log_source_available": True,
        "execution_status": "EXECUTED",
        "service": service,
        "entries": [
            {
                "timestamp": ts,
                "service": service,
                "message": "cache stampede on hotkey catalog:top100 causing origin fallback",
            }
        ],
    }


def _base_redis_block() -> dict[str, Any]:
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case_name,mutator",
    [
        (
            "round5_legacy_blackboard_missing_start_end_verified",
            lambda d: (
                d.pop("redis_instance_id_start", None),
                d.pop("redis_instance_id_end", None),
                d.pop("instance_identity_verified", None),
            ),
        ),
        (
            "missing_instance_identity_verified",
            lambda d: d.pop("instance_identity_verified", None),
        ),
        (
            "explicit_false_instance_identity_verified",
            lambda d: d.__setitem__("instance_identity_verified", False),
        ),
        (
            "start_end_match_but_aggregate_id_differs",
            lambda d: d.__setitem__("redis_instance_id", "forged-other-instance:6379"),
        ),
        (
            "start_and_end_ids_differ",
            lambda d: d.__setitem__("redis_instance_id_end", "review-redis-b:6379"),
        ),
        (
            "counter_reset_missing_instead_of_explicit_false",
            lambda d: d.pop("counter_reset_detected", None),
        ),
    ],
)
async def test_r7_b1_legacy_or_mismatched_redis_identity_fails_closed(
    case_name: str, mutator
) -> None:
    skill = _load_redis_skill()
    llm = MockLLMProvider()
    db_block = _base_redis_block()
    mutator(db_block)
    evidence = {
        "db_diagnostics": db_block,
        "log_diagnostics": _valid_log_block(),
    }

    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="cache-a",
    )
    assert verdict.sufficient is False, (
        f"Case {case_name} MUST fail sufficiency gate, got {verdict}"
    )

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
        f"Case {case_name} MUST fail closed in consensus, got {consensus}"
    )
    assert consensus.agreed_root_cause is None

    cache_hyp = next(h for h in consensus.hypotheses if h.agent_id == "CACHE_AGENT")
    assert cache_hyp.root_cause_label == "insufficient_evidence", (
        f"CACHE_AGENT must not emit high-confidence stampede when dual-end identity fails: {cache_hyp}"
    )
    assert cache_hyp.confidence <= 0.25


@pytest.mark.asyncio
async def test_r7_b1_complete_dual_end_identity_and_fresh_probe_pass() -> None:
    skill = _load_redis_skill()
    llm = MockLLMProvider()

    # 1. Direct complete dual-end evidence passes
    evidence = {
        "db_diagnostics": _base_redis_block(),
        "log_diagnostics": _valid_log_block(),
    }
    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="cache-a",
    )
    assert verdict.sufficient is True
    consensus, _ = await run_parallel_diagnosis_and_attribution(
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

    # 2. Fresh probe from _live_inspect_redis_hotkeys also passes gate
    class _FakeRedisFresh:
        def __init__(self) -> None:
            self._stats = 0

        async def info(self, section: str) -> dict[str, Any]:
            if section == "server":
                return {"run_id": "fresh-run-1", "tcp_port": 6379}
            if section == "memory":
                return {"used_memory": 4096, "used_memory_human": "4K"}
            if section == "stats":
                self._stats += 1
                if self._stats == 1:
                    return {"keyspace_hits": 100, "keyspace_misses": 100, "instantaneous_ops_per_sec": 10, "evicted_keys": 0}
                return {"keyspace_hits": 115, "keyspace_misses": 165, "instantaneous_ops_per_sec": 50, "evicted_keys": 0}
            return {}

        async def slowlog_get(self, count: int) -> list[dict[str, Any]]:
            return []

    probed = await _live_inspect_redis_hotkeys(
        {"redis_client": _FakeRedisFresh(), "redis_sample_window_seconds": 0.0}
    )
    fresh_ev = {
        "db_diagnostics": probed,
        "log_diagnostics": _valid_log_block(ts=probed["window_start"], service="cache-a"),
    }
    fresh_verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        fresh_ev,
        execution_mode="live",
        service_name="cache-a",
    )
    assert fresh_verdict.sufficient is True, f"Fresh probe must pass gate: {fresh_verdict}"
