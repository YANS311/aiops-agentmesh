"""Phase 9.0 Stage 2.4D — Unit tests for sealed T4 importer, trial-level paired regression, and API serialization."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.api.eval_routes import EvalCaseResultOut, EvalRunSummaryOut, _serialize_case, _serialize_run_summary
from app.eval.harness.regression import IncomparableRunsError, compare_eval_runs_paired
from app.eval.importer import (
    EXPECTED_HOLDOUT_SHA256,
    _build_run_aggregates,
    _pair_first_pass_ledger,
    load_and_verify_sealed_t4_artifacts,
)


def test_sealed_t4_artifacts_verify_and_aggregate_accurately() -> None:
    loaded = load_and_verify_sealed_t4_artifacts()
    assert loaded["holdout_sha256"] == EXPECTED_HOLDOUT_SHA256
    fp = loaded["fp_data"]
    jc = loaded["jc_data"]
    diag_map = _pair_first_pass_ledger(fp)
    assert len(diag_map) == 56

    rec_by_idx = {idx: ev for idx, ev in enumerate(jc["recovery_ledger_events"], start=1)}
    cum = jc["accounting"]["cumulative_budget_summary"]

    sm_b0_fp, hs_b0_fp, g_b0_fp = _build_run_aggregates(
        fp["baseline_b0_results"],
        arm="B0",
        stage="first_pass",
        diag_ledger_map=diag_map,
        rec_ledger_by_idx=rec_by_idx,
        cumulative_budget=cum,
        source_artifact_sha256=loaded["fp_sha256"],
        provenance_kind="IMPORTED_EVALUATION",
    )
    assert hs_b0_fp["provenance_kind"] == "IMPORTED_EVALUATION"
    assert hs_b0_fp["judge_available_count"] == 0
    assert hs_b0_fp["judge_unavailable_count"] == 28
    assert g_b0_fp == "GATE_FAIL"  # 1 L2_GROUNDEDNESS_UNSUPPORTED

    sm_b0, hs_b0, g_b0 = _build_run_aggregates(
        jc["baseline_b0_results"],
        arm="B0",
        stage="final_rescored",
        diag_ledger_map=diag_map,
        rec_ledger_by_idx=rec_by_idx,
        cumulative_budget=cum,
        source_artifact_sha256=loaded["jc_sha256"],
        provenance_kind="FINAL_RESCORED",
    )
    assert hs_b0["provenance_kind"] == "FINAL_RESCORED"
    assert hs_b0["is_second_full_e2e_run"] is False
    assert sm_b0["pass_count"] == 27 and sm_b0["total_cases"] == 28
    assert sm_b0["avg_judge_score"] == 91.2
    assert sm_b0["avg_overall_score"] == 95.05
    assert g_b0 == "GATE_FAIL"

    sm_c1, hs_c1, g_c1 = _build_run_aggregates(
        jc["candidate_c1_results"],
        arm="C1",
        stage="final_rescored",
        diag_ledger_map=diag_map,
        rec_ledger_by_idx=rec_by_idx,
        cumulative_budget=cum,
        source_artifact_sha256=loaded["jc_sha256"],
        provenance_kind="FINAL_RESCORED",
    )
    assert sm_c1["pass_count"] == 28 and sm_c1["total_cases"] == 28
    assert sm_c1["avg_judge_score"] == 88.79
    assert sm_c1["avg_overall_score"] == 94.09
    assert hs_c1["cumulative_budget_summary"]["requests_issued"] == 225
    assert g_c1 == "GATE_PASS"


def test_paired_trial_regression_reproduces_exact_b0_vs_c1_counts_and_rejects_mismatches() -> None:
    loaded = load_and_verify_sealed_t4_artifacts()
    jc = loaded["jc_data"]

    def _make_run(name: str, rows: list[dict], *, track: str = "T4_LIVE_LLM_BUDGETED"):
        cases = []
        for r in rows:
            att = 2 if str(r["trial_id"]).endswith("02") else 1
            cases.append(
                SimpleNamespace(
                    id=uuid4(),
                    incident_id=uuid4(),
                    case_id=r["case_id"],
                    attempt_number=att,
                    rule_score=r["rule_score"],
                    judge_score=r["judge_score"],
                    overall_score=r["overall_score"],
                    evaluation_status="EVALUATED",
                    judge_status=r["judge_status"],
                    gate_status=r["gate_status"],
                    failure_category=r["failure_category"],
                    canonical_prediction=r.get("agreed_root_cause") or "insufficient_evidence",
                    l1_assertions={"hard_passed": r["l1_hard_passed"]},
                    l2_groundedness={"summary_counts": r["l2_counts"]},
                    l4_gate={"gate_reasons": r["l4_reasons"]},
                    judge_rationale={"reasoning": r["judge_reasoning"]},
                    qcp_metrics={"duration_ms": r["latency_ms"], "judge_duration_ms": r["judge_latency_ms"]},
                    usage_telemetry={"usage_status": "RECORDED", "total_tokens": 1000, "estimated_cost_usd": 0.001},
                    rule_breakdown={
                        "ground_truth_hit": r["ground_truth_hit"],
                        "expect_reject": r["expect_reject"],
                        "expected_rejection_honored": r["expected_rejection_honored"],
                        "expected_root_cause": None if r["expect_reject"] else r["expected_canonical_root_cause"],
                    },
                    case_spec={"case_id": r["case_id"], "expect_reject": r["expect_reject"]},
                )
            )
        return SimpleNamespace(
            id=uuid4(),
            status="COMPLETED",
            model_tag="deepseek-flash",
            prompt_version=name,
            dataset_version="phase9.0-holdout-v1.0",
            dataset_hash=EXPECTED_HOLDOUT_SHA256,
            execution_track=track,
            scorer_version="v2.2-task-contract-gated",
            taxonomy_version="taxonomy-v1.0-stage21",
            gate_config_version="gate-v1.0-stage22",
            sampling_config={"repeats_per_case": 2},
            case_results=cases,
        )

    base = _make_run("B0", jc["baseline_b0_results"])
    target = _make_run("C1", jc["candidate_c1_results"])
    report = compare_eval_runs_paired(base, target)

    tps = report["trial_pair_summary"]
    assert tps["total_pairs"] == 28
    assert tps["gate_status_counts"]["Improved"] == 1
    assert tps["gate_status_counts"]["Regressed"] == 0
    assert tps["gate_status_counts"]["Unchanged"] == 27
    assert tps["judge_score_counts"]["Improved"] == 7
    assert tps["judge_score_counts"]["Regressed"] == 17
    assert tps["judge_score_counts"]["Unchanged"] == 4
    assert tps["overall_score_counts"]["Improved"] == 7
    assert tps["overall_score_counts"]["Regressed"] == 17
    assert tps["overall_score_counts"]["Unchanged"] == 4

    # Cross-track comparison must be rejected loudly
    wrong_track = _make_run("T1", jc["candidate_c1_results"], track="T1_DETERMINISTIC")
    with pytest.raises(IncomparableRunsError) as exc_info:
        compare_eval_runs_paired(base, wrong_track)
    assert exc_info.value.code == "EXECUTION_TRACK_MISMATCH"


def test_eval_route_serializers_expose_provenance_and_nullable_judge() -> None:
    now = datetime.now(timezone.utc)
    run_id = uuid4()
    run_obj = SimpleNamespace(
        id=run_id,
        team_id="team-alpha",
        name="T4 Final Rescored B0",
        model_tag="deepseek-flash",
        provider="deepseek",
        model_config_version="deepseek-flash-temp0.1-t4",
        execution_mode="FINAL_RESCORED",
        prompt_version="b0-single-pass-t4",
        execution_track="T4_LIVE_LLM_BUDGETED",
        dataset_version="phase9.0-holdout-v1.0",
        dataset_hash=EXPECTED_HOLDOUT_SHA256,
        scorer_version="v2.2-task-contract-gated",
        taxonomy_version="taxonomy-v1.0-stage21",
        gate_config_version="gate-v1.0-stage22",
        sampling_config={"repeats_per_case": 2},
        run_key="t4-final-rescored-b0",
        gate_status="GATE_FAIL",
        harness_summary={"provenance_kind": "FINAL_RESCORED"},
        status="COMPLETED",
        incident_ids=[],
        summary_metrics={"avg_judge_score": None},
        error_message=None,
        created_by="importer",
        created_at=now,
        completed_at=now,
    )
    out_run = _serialize_run_summary(run_obj)
    assert isinstance(out_run, EvalRunSummaryOut)
    assert out_run.provider == "deepseek"
    assert out_run.execution_mode == "FINAL_RESCORED"
    assert out_run.run_key == "t4-final-rescored-b0"

    case_obj = SimpleNamespace(
        id=uuid4(),
        run_id=run_id,
        incident_id=uuid4(),
        case_id="HOLD-REDIS-02",
        attempt_number=2,
        raw_prediction="CONFLICT_FAIL_CLOSED",
        canonical_prediction="insufficient_evidence",
        effective_evidence_snapshot={"redis": {"evidence_source": "LIVE"}},
        trace_summary=[{"event_type": "JUDGE_EVALUATION_UNAVAILABLE"}],
        rule_score=100.0,
        judge_score=None,
        overall_score=100.0,
        evaluation_status="EVALUATION_UNAVAILABLE",
        judge_status="EVALUATION_UNAVAILABLE",
        gate_status="EVALUATION_UNAVAILABLE",
        case_spec={"case_id": "HOLD-REDIS-02"},
        l1_assertions={"hard_passed": True},
        l2_groundedness={"summary_counts": {"UNSUPPORTED": 1}},
        l3_trajectory={"unauthorized_calls": 0},
        usage_telemetry={"usage_status": "PARTIAL"},
        l4_gate={"gate_status": "EVALUATION_UNAVAILABLE"},
        qcp_metrics={"duration_ms": 1200.0},
        failure_category="PASS",
        rule_breakdown={},
        judge_rationale={"error_class": "http_400"},
        created_at=now,
    )
    out_case = _serialize_case(case_obj)
    assert isinstance(out_case, EvalCaseResultOut)
    assert out_case.attempt_number == 2
    assert out_case.judge_score is None
    assert out_case.effective_evidence_snapshot == {"redis": {"evidence_source": "LIVE"}}
