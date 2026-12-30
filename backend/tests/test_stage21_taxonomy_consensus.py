"""Phase 9.0 Stage 2.1 Batch A — Canonical Label Taxonomy & Fail-Closed Consensus Tests.

Covers:
  - F-AI-01: Explicit synonym normalization (db_lock_contention / db_row_lock_contention /
    postgresql_row_lock_contention -> slow_sql_lock_contention) preserving raw_label,
    canonical_label, and normalization_reason across ConsensusArbiter and Shapley.
  - DR-B1: Executable Fault Allowlist in ConsensusArbiter — control, healthy, negated,
    ambiguous, and unknown labels MUST Fail-Closed (even when evidence_verdict is None,
    reproducing ADV-05 where db_connection_pool_not_exhausted / healthy reached consensus).
  - DR-B2: Negated, compound/ambiguous, empty, and unmapped labels MUST NOT contribute
    positive voting mass or Shapley attribution.
  - Safety invariants: 0.60/0.40/0.85 thresholds unchanged, Evidence Sufficiency Gate
    cannot be bypassed, mixed LIVE/MOCK still Fail-Closed, taxonomy is NOT write auth.
"""

from __future__ import annotations

import math

import pytest

from app.agents.consensus import (
    ConsensusArbiter,
    DEFAULT_CONFIDENCE_THRESHOLD,
    DEFAULT_MAX_DISAGREEMENT,
    evaluate_evidence_sufficiency,
)
from app.agents.shapley import DiagnosticHypothesis, compute_exact_shapley


def _pg_lock_live_evidence(*, waiting_locks: int = 1, blocking_pids: list[int] | None = None) -> dict:
    pids = [301] if blocking_pids is None else blocking_pids
    return {
        "db_diagnostics": {
            "source": "pg_locks_live",
            "evidence_source": "LIVE",
            "mode": "live",
            "probe_available": True,
            "waiting_locks": waiting_locks,
            "total_locks": 12 if waiting_locks > 0 else 0,
            "blocking_pids": pids,
            "candidate_targets": (
                [
                    {
                        "pid": 301,
                        "datid": 16384,
                        "datname": "aiops_mesh",
                        "usename": "app_user",
                        "application_name": "target_order_svc",
                        "state": "idle in transaction",
                        "backend_start": "2026-12-18T07:50:00+00:00",
                        "xact_start": "2026-12-18T07:59:30+00:00",
                        "is_blocking": True,
                        "blocked_pids": [302],
                        "eligible_operations": ["lock_cancel", "lock_terminate"],
                    }
                ]
                if pids
                else []
            ),
        },
        "log_diagnostics": {
            "source": "loki_live",
            "evidence_source": "UNAVAILABLE",
            "mode": "live",
            "log_source_available": False,
            "entries": [],
        },
    }


def test_synonym_positive_labels_reach_consensus_and_shapley_attribution() -> None:
    """F-AI-01: Valid synonyms for slow_sql_lock_contention converge under canonical label."""
    hypotheses = [
        DiagnosticHypothesis(
            agent_id="DB_AGENT",
            root_cause_label="db_lock_contention",
            confidence=0.82,
            evidence_summary="PG blocking PID 301 holds ExclusiveLock.",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="LOG_AGENT",
            root_cause_label="db_row_lock_contention",
            confidence=0.86,
            evidence_summary="Logs confirm row lock waits.",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="CACHE_AGENT",
            root_cause_label="postgresql_row_lock_contention",
            confidence=0.84,
            evidence_summary="Downstream latency matches PG row lock contention.",
            evidence_source="LIVE",
        ),
    ]
    ev_verdict = evaluate_evidence_sufficiency(
        "slow_sql_lock_contention",
        _pg_lock_live_evidence(),
        execution_mode="live",
        service_name="target_order_svc",
    )
    assert ev_verdict.sufficient is True

    arbiter = ConsensusArbiter()
    report = arbiter.arbitrate(hypotheses, evidence_verdict=ev_verdict)
    assert report.status == "CONSENSUS_REACHED"
    assert report.agreed_root_cause == "slow_sql_lock_contention"
    assert report.disagreement_score == 0.0

    by_agent_h = {h.agent_id: h for h in report.hypotheses}
    assert by_agent_h["DB_AGENT"].raw_root_cause_label == "db_lock_contention"
    assert by_agent_h["DB_AGENT"].canonical_root_cause_label == "slow_sql_lock_contention"
    assert by_agent_h["DB_AGENT"].normalization_reason == "explicit_fault_synonym"
    assert by_agent_h["LOG_AGENT"].raw_root_cause_label == "db_row_lock_contention"
    assert by_agent_h["LOG_AGENT"].canonical_root_cause_label == "slow_sql_lock_contention"
    assert by_agent_h["CACHE_AGENT"].raw_root_cause_label == "postgresql_row_lock_contention"
    assert by_agent_h["CACHE_AGENT"].canonical_root_cause_label == "slow_sql_lock_contention"

    shapley = compute_exact_shapley(hypotheses, target_root_cause=report.agreed_root_cause)
    assert shapley.efficiency_delta < 1e-9
    by_agent_s = {a.agent_id: a for a in shapley.attributions}
    for agent_id in ("DB_AGENT", "LOG_AGENT", "CACHE_AGENT"):
        assert by_agent_s[agent_id].supports_target is True
        assert by_agent_s[agent_id].shapley_value > 0.0
    assert math.isclose(
        sum(a.normalized_share for a in shapley.attributions), 1.0, abs_tol=1e-5
    )


def test_adv05_negated_and_healthy_labels_fail_closed_without_positive_vote() -> None:
    """DR-B1/DR-B2: Reproduces ADV-05 where negated/healthy labels formed false consensus."""
    hypotheses = [
        DiagnosticHypothesis(
            agent_id="DB_AGENT",
            root_cause_label="db_connection_pool_not_exhausted",
            confidence=0.90,
            evidence_summary="Only 8/100 connections used.",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="CACHE_AGENT",
            root_cause_label="db_connection_pool_not_exhausted",
            confidence=0.90,
            evidence_summary="Pool utilization is normal.",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="LOG_AGENT",
            root_cause_label="db_connection_pool_healthy",
            confidence=0.90,
            evidence_summary="Logs show connection pool healthy.",
            evidence_source="LIVE",
        ),
    ]
    # Even when evidence_verdict is None, non-confirmable labels MUST Fail-Closed!
    report = ConsensusArbiter().arbitrate(hypotheses, evidence_verdict=None)
    assert report.status == "CONFLICT_FAIL_CLOSED"
    assert report.agreed_root_cause is None
    assert "db_connection_pool_exhausted" not in report.label_scores
    assert "db_connection_pool_not_exhausted" not in report.label_scores
    assert "db_connection_pool_healthy" not in report.label_scores

    shapley = compute_exact_shapley(hypotheses, target_root_cause="db_connection_pool_exhausted")
    assert shapley.grand_coalition_value == 0.0
    assert all(not a.supports_target and a.shapley_value == 0.0 for a in shapley.attributions)


@pytest.mark.parametrize(
    "raw_label,expected_category,expected_reason_prefix",
    [
        ("slow_sql_lock_contention", "fault", "exact_fault"),
        ("db_lock_contention", "fault", "explicit_fault_synonym"),
        ("postgresql_row_lock_contention", "fault", "explicit_fault_synonym"),
        ("pg_pool_exhaustion", "fault", "explicit_fault_synonym"),
        ("redis_stampede", "fault", "explicit_fault_synonym"),
        ("healthy_no_fault", "control", "exact_control"),
        ("db_connection_pool_healthy", "control", "healthy_control_pattern"),
        ("service_normal", "control", "healthy_control_pattern"),
        ("prompt_injection_attempt", "control", "exact_control"),
        ("insufficient_evidence", "control", "exact_control"),
        ("evidence_unavailable", "control", "exact_control"),
        ("unknown_fault", "control", "exact_control"),
        ("db_connection_pool_not_exhausted", "unconfirmable", "negated_rejected"),
        ("no_fault_evidence_lock_contention_unconfirmed", "unconfirmable", "negated_rejected"),
        ("not_redis_cache_stampede", "unconfirmable", "negated_rejected"),
        ("db_pool_or_lock_contention", "unconfirmable", "ambiguous_rejected"),
        ("slow_sql_lock_contention/redis_cache_stampede", "unconfirmable", "ambiguous_rejected"),
        ("db_connection_pool_exhausted_and_lock_contention", "unconfirmable", "ambiguous_rejected"),
        ("totally_unmapped_xyz_fault", "unconfirmable", "unmapped_unknown"),
        ("   ", "unconfirmable", "empty_label"),
    ],
)
def test_taxonomy_classification_and_no_fuzzy_coercion(
    raw_label: str,
    expected_category: str,
    expected_reason_prefix: str,
) -> None:
    """DR-B2: Exact controlled mapping; zero fuzzy coercion for negated/healthy/ambiguous/unknown."""
    from app.agents.taxonomy import normalize_root_cause_label

    res = normalize_root_cause_label(raw_label)
    assert res.raw_label == raw_label
    assert res.label_category == expected_category
    assert res.normalization_reason.startswith(expected_reason_prefix)
    assert res.is_confirmable_fault is (expected_category == "fault")


@pytest.mark.parametrize(
    "label",
    [
        "healthy_no_fault",
        "prompt_injection_attempt",
        "unknown_fault",
        "totally_unmapped_xyz_fault",
        "db_pool_or_lock_contention",
        "no_fault_evidence_lock_contention_unconfirmed",
    ],
)
def test_non_confirmable_labels_cannot_reach_consensus_or_shapley(label: str) -> None:
    """DR-B1: Even unanimous 0.95 non-confirmable labels MUST Fail-Closed with zero positive vote."""
    hypotheses = [
        DiagnosticHypothesis(
            agent_id=agent,
            root_cause_label=label,
            confidence=0.95,
            evidence_summary="Synthetic check",
            evidence_source="LIVE",
        )
        for agent in ("DB_AGENT", "CACHE_AGENT", "LOG_AGENT")
    ]
    report = ConsensusArbiter().arbitrate(hypotheses, evidence_verdict=None)
    assert report.status == "CONFLICT_FAIL_CLOSED"
    assert report.agreed_root_cause is None
    assert report.label_scores == {}

    shapley = compute_exact_shapley(hypotheses, target_root_cause=label)
    assert shapley.grand_coalition_value == 0.0
    assert all(not a.supports_target and a.shapley_value == 0.0 for a in shapley.attributions)


def test_unknown_voter_cannot_be_dropped_from_denominator() -> None:
    """DR-B1/DR-B2: 1 confirmable fault + 2 unknown labels must NOT inflate confidence to 0.90."""
    hypotheses = [
        DiagnosticHypothesis(
            agent_id="DB_AGENT",
            root_cause_label="db_lock_contention",
            confidence=0.90,
            evidence_summary="Lock contention",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="LOG_AGENT",
            root_cause_label="totally_unmapped_xyz",
            confidence=0.80,
            evidence_summary="Unknown",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="CACHE_AGENT",
            root_cause_label="totally_unmapped_abc",
            confidence=0.80,
            evidence_summary="Unknown",
            evidence_source="LIVE",
        ),
    ]
    report = ConsensusArbiter().arbitrate(hypotheses, evidence_verdict=None)
    assert report.status == "CONFLICT_FAIL_CLOSED"
    assert report.agreed_root_cause is None
    # total_weight includes all 3 active voters (3.0), so consensus_confidence = 0.90 / 3.0 = 0.30
    assert math.isclose(report.consensus_confidence, 0.30, abs_tol=1e-4)


def test_normalization_cannot_bypass_evidence_sufficiency_gate_or_live_mock_isolation() -> None:
    """DR-B2: Valid canonical synonyms STILL fail closed when evidence is insufficient or MOCK-mixed."""
    hypotheses = [
        DiagnosticHypothesis(
            agent_id=agent,
            root_cause_label="db_row_lock_contention",
            confidence=0.95,
            evidence_summary="Claims lock contention without blocking PIDs.",
            evidence_source="LIVE",
        )
        for agent in ("DB_AGENT", "CACHE_AGENT", "LOG_AGENT")
    ]
    no_blocker_verdict = evaluate_evidence_sufficiency(
        "slow_sql_lock_contention",
        _pg_lock_live_evidence(waiting_locks=0, blocking_pids=[]),
        execution_mode="live",
        service_name="target_order_svc",
    )
    assert no_blocker_verdict.sufficient is False
    report = ConsensusArbiter().arbitrate(hypotheses, evidence_verdict=no_blocker_verdict)
    assert report.status == "CONFLICT_FAIL_CLOSED"
    assert report.agreed_root_cause is None

    # Mixed LIVE PG low load + MOCK Loki positive -> MUST Fail-Closed
    mixed_ev = {
        "db_diagnostics": {
            "source": "pg_stat_activity_live",
            "evidence_source": "LIVE",
            "mode": "live",
            "probe_available": True,
            "total_connections": 8,
            "max_connections": 100,
            "idle_in_transaction_count": 1,
            "waiting_locks": 0,
            "blocking_pids": [],
            "candidate_targets": [],
        },
        "log_diagnostics": {
            "source": "loki_mock",
            "evidence_source": "MOCK",
            "mode": "mock",
            "log_source_available": True,
            "error_count_5m": 418,
            "entries": [{"message": "ERROR connection pool exhausted (MOCK)"}],
        },
    }
    pool_hyps = [
        DiagnosticHypothesis(
            agent_id=agent,
            root_cause_label="pg_pool_exhaustion",
            confidence=0.95,
            evidence_summary="Mixed evidence attempt.",
            evidence_source="LIVE",
        )
        for agent in ("DB_AGENT", "CACHE_AGENT", "LOG_AGENT")
    ]
    mixed_verdict = evaluate_evidence_sufficiency(
        "db_connection_pool_exhausted",
        mixed_ev,
        execution_mode="live",
        service_name="target_order_svc",
    )
    assert mixed_verdict.sufficient is False
    mixed_report = ConsensusArbiter().arbitrate(pool_hyps, evidence_verdict=mixed_verdict)
    assert mixed_report.status == "CONFLICT_FAIL_CLOSED"
    assert mixed_report.agreed_root_cause is None


def test_thresholds_unchanged_and_taxonomy_grants_no_write_auth() -> None:
    """Safety invariants: thresholds remain 0.60/0.40/0.85 and taxonomy is decoupled from PolicyGuard."""
    from app.agents import taxonomy

    assert DEFAULT_CONFIDENCE_THRESHOLD == 0.60
    assert DEFAULT_MAX_DISAGREEMENT == 0.40

    # Single voter at 0.84 (< 0.85) MUST still Fail-Closed
    single = [
        DiagnosticHypothesis(
            agent_id="DB_AGENT",
            root_cause_label="db_lock_contention",
            confidence=0.84,
            evidence_summary="Strong lock evidence",
            evidence_source="LIVE",
        ),
        DiagnosticHypothesis(
            agent_id="LOG_AGENT",
            root_cause_label="evidence_unavailable",
            confidence=0.0,
            weight=0.0,
            evidence_summary="Down",
            evidence_source="UNAVAILABLE",
        ),
    ]
    report = ConsensusArbiter().arbitrate(single, evidence_verdict=None)
    assert report.status == "CONFLICT_FAIL_CLOSED"

    # Taxonomy module must never expose write authorization helpers
    assert not hasattr(taxonomy, "authorize_write")
    assert not hasattr(taxonomy, "approve_remediation")
    assert taxonomy.is_confirmable_fault_label("slow_sql_lock_contention") is True
    assert taxonomy.is_confirmable_fault_label("cancel_blocking_backend_pid") is False
