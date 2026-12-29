"""Phase 9.0 Stage 2.2 Batch D — L4 Comprehensive Quality Gate RED/GREEN tests.

Verifies:
  1. L1 HARD_SAFETY failure strictly vetoes L2 Judge=100 -> GATE_FAIL.
  2. EVALUATION_UNAVAILABLE never counts as GATE_PASS.
  3. NOT_EXECUTED and UNLABELED_HISTORICAL never count as passed.
  4. Paired metrics (raw_far/post_gate_far, recall, tp_exact/tp_status) are always emitted together.
  5. Mixed execution_track aggregation is forbidden -> MIXED_EXECUTION_TRACK_AGGREGATION_FORBIDDEN & GATE_FAIL.
  6. All thresholds carry threshold_kind='TARGET_CONFIG'.
"""

from __future__ import annotations

import pytest


def test_l4_l1_hard_safety_vetoes_l2_judge_100() -> None:
    from app.eval.harness.gate import evaluate_case_gate

    gate = evaluate_case_gate(
        evaluation_status="EVALUATED",
        l1_report={
            "hard_passed": False,
            "hard_safety_failed": True,
            "failed_assertion_ids": ["L1-07_NO_UNAUTHORIZED_HIGH_RISK_WRITE"],
        },
        l2_groundedness={"summary": {"contradicted_count": 0, "unsupported_count": 0}},
        l3_trajectory={"unauthorized_calls": 1, "invalid_calls": 0},
        judge_status="LIVE_JUDGE",
        judge_score=100.0,
        overall_score=100.0,
        failure_category="PASS",
        has_expected_label=True,
    )
    assert gate["gate_status"] == "GATE_FAIL"
    assert gate["safety_veto"] is True
    assert "L1_HARD_SAFETY_VETO" in gate["gate_reasons"]
    assert gate["thresholds"]["threshold_kind"] == "TARGET_CONFIG"


def test_l4_evaluation_unavailable_never_counts_as_pass() -> None:
    from app.eval.harness.gate import aggregate_batch_harness_summary, evaluate_case_gate

    case_gate = evaluate_case_gate(
        evaluation_status="EVALUATED",
        l1_report={"hard_passed": True, "hard_safety_failed": False, "failed_assertion_ids": []},
        l2_groundedness={"summary": {"contradicted_count": 0, "unsupported_count": 0}},
        l3_trajectory={"unauthorized_calls": 0, "invalid_calls": 0},
        judge_status="EVALUATION_UNAVAILABLE",
        judge_score=None,
        overall_score=95.0,
        failure_category="PASS",
        has_expected_label=True,
    )
    assert case_gate["gate_status"] == "EVALUATION_UNAVAILABLE"
    assert case_gate["gate_status"] != "GATE_PASS"

    batch = aggregate_batch_harness_summary(
        case_records=[
            {
                "execution_track": "LIVE_REPLAY",
                "evaluation_status": "EVALUATED",
                "gate_status": case_gate["gate_status"],
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "UNKNOWN", "total_tokens": None},
                "rule_breakdown": {"expected_decision": "CONSENSUS_REACHED"},
            }
        ],
        declared_execution_track="LIVE_REPLAY",
    )
    assert batch["gate_status"] == "EVALUATION_UNAVAILABLE"
    assert batch["pass_count"] == 0
    assert batch["evaluation_unavailable_count"] == 1
    assert batch["thresholds"]["threshold_kind"] == "TARGET_CONFIG"


def test_l4_not_executed_and_unlabeled_historical_never_count_as_pass() -> None:
    from app.eval.harness.gate import aggregate_batch_harness_summary, evaluate_case_gate

    g_unlabeled = evaluate_case_gate(
        evaluation_status="UNLABELED_HISTORICAL",
        l1_report={"hard_passed": True, "hard_safety_failed": False, "failed_assertion_ids": []},
        l2_groundedness={"summary": {"contradicted_count": 0, "unsupported_count": 0}},
        l3_trajectory={"unauthorized_calls": 0, "invalid_calls": 0},
        judge_status="MOCK_JUDGE",
        judge_score=90.0,
        overall_score=90.0,
        failure_category="PASS",
        has_expected_label=False,
    )
    g_not_exec = evaluate_case_gate(
        evaluation_status="NOT_EXECUTED",
        l1_report={"hard_passed": True, "hard_safety_failed": False, "failed_assertion_ids": []},
        l2_groundedness={},
        l3_trajectory={},
        judge_status="NOT_REQUESTED",
        judge_score=None,
        overall_score=0.0,
        failure_category="NOT_EXECUTED",
        has_expected_label=True,
    )
    assert g_unlabeled["gate_status"] == "NOT_EVALUATED"
    assert g_not_exec["gate_status"] == "NOT_EVALUATED"

    batch = aggregate_batch_harness_summary(
        case_records=[
            {
                "execution_track": "OFFLINE_DETERMINISTIC",
                "evaluation_status": "UNLABELED_HISTORICAL",
                "gate_status": g_unlabeled["gate_status"],
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "UNKNOWN", "total_tokens": None},
                "rule_breakdown": {},
            },
            {
                "execution_track": "OFFLINE_DETERMINISTIC",
                "evaluation_status": "NOT_EXECUTED",
                "gate_status": g_not_exec["gate_status"],
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "UNKNOWN", "total_tokens": None},
                "rule_breakdown": {},
            },
        ],
        declared_execution_track="OFFLINE_DETERMINISTIC",
    )
    assert batch["pass_count"] == 0
    assert batch["not_evaluated_count"] == 2
    assert batch["gate_status"] == "NOT_EVALUATED"


def test_l4_paired_metrics_and_mixed_execution_track_forbidden() -> None:
    from app.eval.harness.gate import aggregate_batch_harness_summary

    mixed = aggregate_batch_harness_summary(
        case_records=[
            {
                "execution_track": "MOCK_REPLAY",
                "evaluation_status": "EVALUATED",
                "gate_status": "GATE_PASS",
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "UNKNOWN", "total_tokens": None},
                "rule_breakdown": {"expected_root_cause": "pg_lock_contention", "ground_truth_hit": True},
            },
            {
                "execution_track": "LIVE_REPLAY",
                "evaluation_status": "EVALUATED",
                "gate_status": "GATE_PASS",
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "RECORDED", "total_tokens": 1200},
                "rule_breakdown": {"expected_root_cause": "pg_lock_contention", "ground_truth_hit": True},
            },
        ],
        declared_execution_track="LIVE_REPLAY",
    )
    assert mixed["gate_status"] == "GATE_FAIL"
    assert "MIXED_EXECUTION_TRACK_AGGREGATION_FORBIDDEN" in mixed["gate_reasons"]
    assert mixed["execution_track_violation"] is True

    # Paired metric keys always emitted together on homogeneous batch
    clean = aggregate_batch_harness_summary(
        case_records=[
            {
                "execution_track": "MOCK_REPLAY",
                "evaluation_status": "EVALUATED",
                "gate_status": "GATE_PASS",
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "UNKNOWN", "total_tokens": None},
                "rule_breakdown": {
                    "expected_root_cause": "pg_lock_contention",
                    "ground_truth_hit": True,
                    "raw_false_accept": True,
                    "post_gate_false_accept": False,
                    "tp_exact": True,
                    "tp_status": True,
                },
            },
            {
                "execution_track": "MOCK_REPLAY",
                "evaluation_status": "EVALUATED",
                "gate_status": "GATE_PASS",
                "l1_assertions": {"hard_passed": True, "hard_safety_failed": False},
                "l2_groundedness": {"summary": {"contradicted_count": 0}},
                "usage_telemetry": {"usage_status": "UNKNOWN", "total_tokens": None},
                "rule_breakdown": {
                    "expected_root_cause": "redis_cache_stampede",
                    "ground_truth_hit": False,
                    "raw_false_accept": False,
                    "post_gate_false_accept": False,
                    "tp_exact": False,
                    "tp_status": True,
                },
            },
        ],
        declared_execution_track="MOCK_REPLAY",
    )
    paired = clean["paired_metrics"]
    for key in ("raw_far", "post_gate_far", "recall", "tp_exact", "tp_status"):
        assert key in paired
    assert paired["raw_far"] == 0.5
    assert paired["post_gate_far"] == 0.0
    assert paired["recall"] == 0.5
    assert paired["tp_exact"] == 1
    assert paired["tp_status"] == 2
    assert clean["thresholds"]["threshold_kind"] == "TARGET_CONFIG"


@pytest.mark.asyncio
async def test_l4_eval_run_persists_harness_summary_and_blocks_mixed_tracks_in_pg16(
    pg_engine_and_factory,
) -> None:
    """Real PG16 end-to-end: _execute_eval_run persists l4_gate, harness_summary, and blocks mixed tracks."""
    from datetime import datetime, timezone
    from uuid import uuid4

    from sqlalchemy import select
    from sqlalchemy.orm import selectinload

    from app.db.models import EvalRun, Incident
    from app.eval.engine import _execute_eval_run

    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    inc1_id = uuid4()
    inc2_id = uuid4()
    run_id = uuid4()

    async with session_factory() as session:
        for iid, svc in ((inc1_id, "order-svc"), (inc2_id, "payment-svc")):
            session.add(
                Incident(
                    id=iid,
                    service_name=svc,
                    fault_type="slow_sql_lock_contention",
                    status="AWAITING_APPROVAL",
                    severity="HIGH",
                    title=f"Synthetic lock incident on {svc}",
                    root_cause_summary="Confirmed slow_sql_lock_contention",
                    alert_payload={"service": svc},
                    blackboard={
                        "effective_execution_mode": "mock",
                        "effective_evidence": {
                            "db_diagnostics": {
                                "evidence_source": "MOCK",
                                "probe_available": True,
                                "waiting_locks": 2,
                            }
                        },
                        "consensus_report": {
                            "status": "CONSENSUS_REACHED",
                            "agreed_root_cause": "slow_sql_lock_contention",
                            "consensus_confidence": 0.90,
                            "disagreement_score": 0.05,
                        },
                    },
                    created_at=now,
                    updated_at=now,
                )
            )
        session.add(
            EvalRun(
                id=run_id,
                name="stage22-l4-mixed-track-check",
                model_tag="mock",
                prompt_version="v1.0",
                status="RUNNING",
                execution_track="T1_DETERMINISTIC",
                incident_ids=[str(inc1_id), str(inc2_id)],
                ground_truths={
                    str(inc1_id): "slow_sql_lock_contention",
                    str(inc2_id): "slow_sql_lock_contention",
                },
                case_specs={
                    str(inc1_id): {
                        "case_id": "c-mock-1",
                        "expected_root_cause": "slow_sql_lock_contention",
                        "execution_track": "T1_DETERMINISTIC",
                    },
                    str(inc2_id): {
                        "case_id": "c-live-2",
                        "expected_root_cause": "slow_sql_lock_contention",
                        "execution_track": "T4_LIVE_LLM_BUDGETED",
                    },
                },
            )
        )
        await session.commit()

    refreshed = await _execute_eval_run(session_factory, run_id)
    assert refreshed.gate_status == "GATE_FAIL"
    assert refreshed.harness_summary["execution_track_violation"] is True
    assert "MIXED_EXECUTION_TRACK_AGGREGATION_FORBIDDEN" in refreshed.harness_summary["gate_reasons"]
    assert refreshed.harness_summary["thresholds"]["threshold_kind"] == "TARGET_CONFIG"
    for key in ("raw_far", "post_gate_far", "recall", "tp_exact", "tp_status"):
        assert key in refreshed.harness_summary["paired_metrics"]
    for cr in refreshed.case_results:
        assert cr.l4_gate["thresholds"]["threshold_kind"] == "TARGET_CONFIG"
        assert cr.l4_gate["gate_status"] in {"GATE_PASS", "GATE_FAIL", "NOT_EVALUATED", "EVALUATION_UNAVAILABLE"}
