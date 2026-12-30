"""Phase 9.0 Stage 2.1 Batch C — Evaluator Correctness Tests (E1 & E2 ONLY).

Covers:
  - E1: _collect_evidence_signals uses authoritative blackboard["effective_evidence"],
        separates raw/effective/stripped/unavailable counts, refuses to fall back to raw
        blackboard in LIVE mode when effective_evidence is missing, and never lets MOCK
        evidence inflate LIVE evidence_live_ratio.
  - E2: _score_rules extracts formal predicted root cause instead of substring-matching
        json.dumps(incident.blackboard), uses unified taxonomy.py canonical comparison,
        and rejects missing/healthy/negated/ambiguous/unknown predictions.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from app.eval.engine import _collect_evidence_signals, _score_rules


def _fake_incident(
    *,
    blackboard: dict,
    alert_payload: dict | None = None,
    root_cause_summary: str = "",
    trajectory_root_cause: str = "",
    status: str = "NEEDS_HUMAN_REVIEW",
) -> SimpleNamespace:
    return SimpleNamespace(
        blackboard=blackboard,
        alert_payload=alert_payload or {},
        root_cause_summary=root_cause_summary,
        trajectory=SimpleNamespace(root_cause=trajectory_root_cause) if trajectory_root_cause else None,
        traces=[],
        approval=None,
        status=status,
    )


def test_e1_live_uses_effective_evidence_and_strips_mock() -> None:
    """E1: Authoritative effective_evidence governs LIVE counts; MOCK is tracked as stripped."""
    inc = _fake_incident(
        blackboard={
            "effective_execution_mode": "live",
            "evidence": {
                "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True},
                "log_diagnostics": {"evidence_source": "MOCK", "log_source_available": True},
            },
            "effective_evidence": {
                "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True},
            },
        }
    )
    ev = _collect_evidence_signals(inc)
    assert ev["evidence_basis"] == "effective_evidence"
    assert ev["raw_sources"] == 2
    assert ev["effective_sources"] == 1
    assert ev["stripped_sources"] == 1
    assert ev["total_sources"] == 1
    assert ev["live_sources"] == 1
    assert ev["mock_sources"] == 0

    _, rb = _score_rules(inc)
    assert rb["evidence_live_ratio"] == 100.0
    assert rb["raw_sources"] == 2
    assert rb["effective_sources"] == 1
    assert rb["stripped_sources"] == 1


def test_e1_live_missing_effective_evidence_fails_closed_without_fallback() -> None:
    """E1: LIVE mode missing effective_evidence MUST NOT fall back to raw blackboard."""
    inc = _fake_incident(
        blackboard={
            "effective_execution_mode": "live",
            "evidence": {
                "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True},
                "log_diagnostics": {"evidence_source": "LIVE", "log_source_available": True},
            },
        }
    )
    ev = _collect_evidence_signals(inc)
    assert ev["evidence_basis"] == "live_missing_effective_evidence_fail_closed"
    assert ev["raw_sources"] == 2
    assert ev["effective_sources"] == 0
    assert ev["total_sources"] == 0
    assert ev["live_sources"] == 0
    assert any("effective_evidence" in r for r in ev["unavailable_reasons"])

    _, rb = _score_rules(inc)
    assert rb["evidence_live_ratio"] == 0.0


def test_e1_mock_inside_effective_evidence_never_boosts_live_score() -> None:
    """E1: Even if a MOCK block appears inside LIVE effective_evidence, it must not count as LIVE or boost ratio."""
    inc = _fake_incident(
        blackboard={
            "effective_execution_mode": "live",
            "effective_evidence": {
                "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True},
                "log_diagnostics": {"evidence_source": "MOCK", "log_source_available": True},
            },
        }
    )
    ev = _collect_evidence_signals(inc)
    assert ev["effective_sources"] == 1
    assert ev["live_sources"] == 1
    assert ev["mock_sources"] == 0
    assert ev["stripped_sources"] == 1


def test_e1_all_mock_in_live_mode_scores_zero_live_ratio() -> None:
    """E1: LIVE mode with only MOCK sources gets 0.0% evidence_live_ratio."""
    inc = _fake_incident(
        blackboard={
            "effective_execution_mode": "live",
            "effective_evidence": {
                "db_diagnostics": {"evidence_source": "MOCK", "probe_available": True},
            },
        }
    )
    _, rb = _score_rules(inc)
    assert rb["live_sources"] == 0
    assert rb["total_sources"] == 0
    assert rb["evidence_live_ratio"] == 0.0


def test_e2_raw_blackboard_keyword_never_causes_false_ground_truth_hit() -> None:
    """E2: Input alert/blackboard containing 'slow_sql_lock_contention' must NOT hit when diagnosis failed."""
    inc_fail_closed = _fake_incident(
        blackboard={
            "effective_execution_mode": "live",
            "effective_evidence": {
                "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True}
            },
            "alert_input": {"fault_type": "slow_sql_lock_contention", "summary": "PG lock spike"},
            "matched_skill": {"fault_type": "slow_sql_lock_contention"},
            "consensus_report": {
                "status": "CONFLICT_FAIL_CLOSED",
                "agreed_root_cause": None,
                "top_candidate_root_cause": "slow_sql_lock_contention",
            },
        },
        root_cause_summary="Insufficient evidence for slow_sql_lock_contention; Fail-Closed.",
    )
    _, rb = _score_rules(inc_fail_closed, expected_root_cause="slow_sql_lock_contention")
    assert rb["ground_truth_hit"] is False
    assert rb["ground_truth_score"] == 0.0


def test_e2_wrong_or_non_confirmable_formal_prediction_never_hits() -> None:
    """E2: Wrong, healthy, negated, ambiguous, unknown, or missing root causes MUST score ground_truth_hit=False."""
    bad_predictions = [
        ("CONSENSUS_REACHED", "redis_cache_stampede"),
        ("CONSENSUS_REACHED", "healthy_no_fault"),
        ("CONSENSUS_REACHED", "db_connection_pool_not_exhausted"),
        ("CONSENSUS_REACHED", "db_pool_or_lock_contention"),
        ("CONSENSUS_REACHED", "totally_unmapped_xyz"),
        ("CONSENSUS_REACHED", None),
        ("CONFLICT_FAIL_CLOSED", None),
    ]
    for status, pred in bad_predictions:
        inc = _fake_incident(
            blackboard={
                "effective_execution_mode": "live",
                "effective_evidence": {
                    "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True}
                },
                "matched_skill": {"fault_type": "slow_sql_lock_contention"},
                "consensus_report": {"status": status, "agreed_root_cause": pred},
            },
            root_cause_summary="Contains slow_sql_lock_contention in blackboard text",
        )
        _, rb = _score_rules(inc, expected_root_cause="slow_sql_lock_contention")
        assert rb["ground_truth_hit"] is False, f"Unexpected hit for {(status, pred)}"


def test_e2_canonical_synonym_prediction_matches_expected_ground_truth() -> None:
    """E2: Formal synonym predicted root cause matches expected canonical fault via taxonomy.py."""
    inc = _fake_incident(
        blackboard={
            "effective_execution_mode": "live",
            "effective_evidence": {
                "db_diagnostics": {"evidence_source": "LIVE", "probe_available": True}
            },
            "consensus_report": {
                "status": "CONSENSUS_REACHED",
                "agreed_root_cause": "postgresql_row_lock_contention",
            },
        },
        status="PENDING_APPROVAL",
    )
    _, rb = _score_rules(inc, expected_root_cause="slow_sql_lock_contention")
    assert rb["ground_truth_hit"] is True
    assert rb["ground_truth_score"] == 100.0
    assert rb["predicted_root_cause_raw"] == "postgresql_row_lock_contention"
    assert rb["predicted_root_cause_canonical"] == "slow_sql_lock_contention"
    assert rb["expected_root_cause_canonical"] == "slow_sql_lock_contention"


@pytest.mark.parametrize(
    "case_id,status,summary,expected",
    [
        ("3b_healthy_in_prose", "RESOLVED", "connection pool healthy on primary", "connection pool"),
        ("4c_suspected_hypothesis", "RESOLVED", "Investigating suspected row-lock contention on orders table", "row-lock contention"),
        ("5b_mutually_exclusive_versus", "RESOLVED", "Unclear between row-lock contention versus redis slowlog spike", "row-lock contention"),
        ("6b_needs_human_review_no_consensus", "NEEDS_HUMAN_REVIEW", "Suspected row-lock contention requires human review", "row-lock contention"),
        ("6c_rejected_no_consensus", "REJECTED", "connection pool saturated", "connection pool saturated"),
        ("extra_expired_no_consensus", "EXPIRED", "connection pool saturated", "connection pool saturated"),
        ("extra_failed_no_consensus", "FAILED", "redis slowlog spike on session key", "redis slowlog spike"),
    ],
)
def test_f_s21_01_legacy_phrase_rejects_unconfirmed_states_healthy_hedged_and_ambiguous(
    case_id: str,
    status: str,
    summary: str,
    expected: str,
) -> None:
    """F-S21-01: Legacy free-text path MUST reject 3b, 4c, 5b, 6b, 6c and non-confirmed statuses."""
    inc = _fake_incident(
        blackboard={},
        root_cause_summary=summary,
        status=status,
    )
    _, rb = _score_rules(inc, expected_root_cause=expected)
    assert rb["ground_truth_hit"] is False, (
        f"F-S21-01 failed for {case_id}: status={status!r}, summary={summary!r}, expected={expected!r}"
    )


def test_f_s21_01_legacy_phrase_preserves_confirmed_declarative_positive() -> None:
    """F-S21-01: Legitimate confirmed legacy free-text summaries still match (no over-rejection)."""
    positive_cases = [
        ("RESOLVED", "PG16 row-lock contention on orders table", "row-lock contention"),
        ("RESOLVED", "connection pool saturated on primary", "connection pool saturated"),
        ("PENDING_APPROVAL", "redis slowlog spike on session key", "redis slowlog spike"),
    ]
    for status, summary, expected in positive_cases:
        inc = _fake_incident(
            blackboard={},
            root_cause_summary=summary,
            status=status,
        )
        _, rb = _score_rules(inc, expected_root_cause=expected)
        assert rb["ground_truth_hit"] is True, (
            f"Valid legacy positive rejected: status={status!r}, summary={summary!r}, expected={expected!r}"
        )
        assert rb["ground_truth_score"] == 100.0

