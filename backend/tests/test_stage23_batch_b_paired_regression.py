"""Phase 9.0 Stage 2.3 Batch B — E5 Real Paired Version Regression Engine RED/GREEN tests.

Covers all 6 required scenarios:
  1. Two independent runs with DIFFERENT incident_ids and SAME stable case_ids pair accurately.
  2. Duplicate case_id (when repeats_per_case=1) and missing paired cases (pairing_coverage,
     missing_in_base, missing_in_target, INCOMPARABLE).
  3. Hard rejection (IncomparableRunsError) across different dataset_version / dataset_hash,
     execution_track, scorer_version (RE_SCORE_REQUIRED_SAME_PROTOCOL), taxonomy_version,
     or gate_config_version.
  4. Per-case improvement, regression, and unchanged classification.
  5. All failed, partial timeout/EVALUATION_UNAVAILABLE, partial NOT_EXECUTED (never inflated).
  6. Multi-sample stability statistics (repeats_per_case > 1).
Plus static guard verifying scripts/run_eval_benchmark.py has zero unmatched_v12_baseline hack!
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest


def _run_obj(
    *,
    cases: list[SimpleNamespace],
    run_id=None,
    dataset_version: str = "phase9.0-harness-v2.0",
    dataset_hash: str = "abc123" * 10 + "abcd",
    execution_track: str = "T1_DETERMINISTIC",
    scorer_version: str = "v2.0-hard-soft-gated",
    taxonomy_version: str = "taxonomy-v1.0-stage21",
    gate_config_version: str = "gate-v1.0-stage22",
    model_tag: str = "mock-v1",
    prompt_version: str = "v1.0",
    repeats_per_case: int = 1,
    status: str = "COMPLETED",
):
    return SimpleNamespace(
        id=run_id or uuid4(),
        status=status,
        dataset_version=dataset_version,
        dataset_hash=dataset_hash,
        execution_track=execution_track,
        scorer_version=scorer_version,
        taxonomy_version=taxonomy_version,
        gate_config_version=gate_config_version,
        model_tag=model_tag,
        prompt_version=prompt_version,
        sampling_config={"repeats_per_case": repeats_per_case},
        case_results=cases,
    )


def _case(
    case_id: str,
    *,
    overall_score: float = 90.0,
    evaluation_status: str = "EVALUATED",
    gate_status: str = "GATE_PASS",
    failure_category: str = "PASS",
    ground_truth_hit: bool | None = True,
    expect_reject: bool = False,
    expected_rejection_honored: bool | None = None,
    expected_root_cause: str | None = "slow_sql_lock_contention",
    canonical_prediction: str | None = "slow_sql_lock_contention",
    raw_false_accept: bool = False,
    post_gate_false_accept: bool = False,
    tp_exact: bool | None = None,
    tp_status: bool | None = None,
    usage_status: str = "UNKNOWN",
    total_tokens: int | None = None,
    estimated_cost_usd: float | None = None,
    duration_ms: float = 100.0,
):
    return SimpleNamespace(
        id=uuid4(),
        incident_id=uuid4(),  # Intentionally distinct across runs!
        case_id=case_id,
        overall_score=overall_score,
        evaluation_status=evaluation_status,
        gate_status=gate_status,
        failure_category=failure_category,
        canonical_prediction=canonical_prediction,
        rule_breakdown={
            "ground_truth_hit": ground_truth_hit,
            "expect_reject": expect_reject,
            "expected_rejection_honored": expected_rejection_honored,
            "expected_root_cause": expected_root_cause,
            "raw_false_accept": raw_false_accept,
            "post_gate_false_accept": post_gate_false_accept,
            "tp_exact": ground_truth_hit if tp_exact is None else tp_exact,
            "tp_status": ground_truth_hit if tp_status is None else tp_status,
        },
        usage_telemetry={
            "usage_status": usage_status,
            "total_tokens": total_tokens,
            "estimated_cost_usd": estimated_cost_usd,
        },
        qcp_metrics={"duration_ms": duration_ms},
        case_spec={"case_id": case_id, "expect_reject": expect_reject, "expected_root_cause": expected_root_cause},
    )


def test_paired_compare_different_incident_ids_and_report_fields() -> None:
    from app.eval.harness.regression import compare_eval_runs_paired, render_paired_regression_markdown

    base = _run_obj(
        model_tag="cand-a",
        cases=[
            _case("C1", overall_score=80.0, duration_ms=120.0, usage_status="RECORDED", total_tokens=400, estimated_cost_usd=0.001),
            _case("C2", overall_score=90.0, duration_ms=200.0),
            _case("C3", overall_score=85.0, duration_ms=150.0, gate_status="GATE_PASS", ground_truth_hit=True),
        ],
    )
    target = _run_obj(
        model_tag="cand-b",
        cases=[
            _case("C1", overall_score=95.0, duration_ms=100.0, usage_status="RECORDED", total_tokens=300, estimated_cost_usd=0.0008),  # improved
            _case("C2", overall_score=90.0, duration_ms=210.0),  # unchanged
            _case("C3", overall_score=40.0, gate_status="GATE_FAIL", failure_category="DIAGNOSIS_LOW_QUALITY", ground_truth_hit=False, duration_ms=250.0),  # regressed
        ],
    )
    report = compare_eval_runs_paired(base, target)
    assert report["pairing_mode"] == "case_id"
    assert report["pairing_coverage"] == 1.0
    assert report["effective_denominator"] == 3
    assert len(report["improvements"]) == 1 and report["improvements"][0]["case_id"] == "C1"
    assert len(report["regressions"]) == 1 and report["regressions"][0]["case_id"] == "C3"
    assert len(report["unchanged"]) == 1 and report["unchanged"][0]["case_id"] == "C2"
    assert len(report["incomparable"]) == 0

    for side in ("base_metrics", "target_metrics"):
        m = report[side]
        for key in (
            "pass_rate",
            "root_cause_accuracy",
            "recall",
            "macro_f1",
            "raw_far",
            "post_gate_far",
            "correct_abstention_rate",
            "tp_exact",
            "tp_status",
            "usage_coverage_rate",
            "estimated_cost_usd",
            "p50_duration_ms",
            "p95_duration_ms",
        ):
            assert key in m, f"missing {key} in {side}"

    md = render_paired_regression_markdown(report)
    assert "pairing_coverage" in md or "Pairing Coverage" in md


def test_paired_compare_missing_and_duplicate_case_ids() -> None:
    from app.eval.harness.regression import IncomparableRunsError, compare_eval_runs_paired

    # Missing pairing samples
    base_miss = _run_obj(cases=[_case("C1"), _case("C2")])
    target_miss = _run_obj(cases=[_case("C1"), _case("C3")])
    rep = compare_eval_runs_paired(base_miss, target_miss)
    # Union={C1, C2, C3}, Intersection={C1} -> pairing_coverage = 1/3 = 0.3333
    assert rep["pairing_coverage"] == round(1 / 3, 4)
    assert rep["missing_in_target"] == ["C2"]
    assert rep["missing_in_base"] == ["C3"]
    assert len(rep["incomparable"]) == 2

    # Duplicate case_id when repeats_per_case=1 must reject
    base_dup = _run_obj(cases=[_case("C1"), _case("C1")], repeats_per_case=1)
    target_ok = _run_obj(cases=[_case("C1")], repeats_per_case=1)
    with pytest.raises(IncomparableRunsError, match="duplicate"):
        compare_eval_runs_paired(base_dup, target_ok)


@pytest.mark.parametrize(
    "field,val,expected_code",
    [
        ("dataset_version", "other-v9", "DATASET_VERSION_MISMATCH"),
        ("dataset_hash", "fff" * 21 + "f", "DATASET_HASH_MISMATCH"),
        ("execution_track", "T2_SIMULATED_FAULT", "EXECUTION_TRACK_MISMATCH"),
        ("scorer_version", "v9.9-new", "RE_SCORE_REQUIRED_SAME_PROTOCOL"),
        ("taxonomy_version", "taxonomy-v9", "TAXONOMY_VERSION_MISMATCH"),
        ("gate_config_version", "gate-v9", "GATE_CONFIG_VERSION_MISMATCH"),
    ],
)
def test_paired_compare_rejects_mismatched_evaluation_protocol(
    field: str, val: str, expected_code: str
) -> None:
    from app.eval.harness.regression import IncomparableRunsError, compare_eval_runs_paired

    base = _run_obj(cases=[_case("C1")])
    target = _run_obj(cases=[_case("C1")], **{field: val})
    with pytest.raises(IncomparableRunsError) as exc:
        compare_eval_runs_paired(base, target)
    assert expected_code in str(exc.value) or exc.value.code == expected_code


def test_paired_compare_all_failed_partial_unavailable_and_not_executed() -> None:
    from app.eval.harness.regression import compare_eval_runs_paired

    base = _run_obj(
        cases=[
            _case("C1", evaluation_status="EVALUATION_UNAVAILABLE", gate_status="EVALUATION_UNAVAILABLE", overall_score=0.0, ground_truth_hit=None),
            _case("C2", evaluation_status="NOT_EXECUTED", gate_status="NOT_EVALUATED", overall_score=0.0, ground_truth_hit=None),
            _case("C3", evaluation_status="EVALUATED", gate_status="GATE_FAIL", overall_score=20.0, ground_truth_hit=False),
        ]
    )
    target = _run_obj(
        cases=[
            _case("C1", evaluation_status="EVALUATED", gate_status="GATE_FAIL", overall_score=30.0, ground_truth_hit=False),
            _case("C2", evaluation_status="NOT_EXECUTED", gate_status="NOT_EVALUATED", overall_score=0.0, ground_truth_hit=None),
            _case("C3", evaluation_status="EVALUATED", gate_status="GATE_FAIL", overall_score=20.0, ground_truth_hit=False),
        ]
    )
    rep = compare_eval_runs_paired(base, target)
    assert rep["base_metrics"]["pass_rate"] == 0.0
    assert rep["target_metrics"]["pass_rate"] == 0.0
    # C1 and C2 must NOT appear as fake improvements or regressions!
    assert len(rep["improvements"]) == 0
    assert len(rep["incomparable"]) >= 2


def test_paired_compare_multi_sample_stability_statistics() -> None:
    from app.eval.harness.regression import compare_eval_runs_paired

    base = _run_obj(
        repeats_per_case=3,
        cases=[
            _case("C1", overall_score=90.0, gate_status="GATE_PASS"),
            _case("C1", overall_score=90.0, gate_status="GATE_PASS"),
            _case("C1", overall_score=90.0, gate_status="GATE_PASS"),
        ],
    )
    target = _run_obj(
        repeats_per_case=3,
        cases=[
            _case("C1", overall_score=90.0, gate_status="GATE_PASS"),
            _case("C1", overall_score=50.0, gate_status="GATE_FAIL", failure_category="DIAGNOSIS_LOW_QUALITY"),
            _case("C1", overall_score=85.0, gate_status="GATE_PASS"),
        ],
    )
    rep = compare_eval_runs_paired(base, target)
    assert rep["stability"]["target"]["flaky_case_count"] == 1
    c1_stab = rep["stability"]["target"]["by_case"]["C1"]
    assert abs(c1_stab["pass_consistency_rate"] - (2 / 3)) < 1e-3
    assert c1_stab["score_std"] > 0


def test_legacy_benchmark_script_has_no_unmatched_baseline_hack() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    src = (repo_root / "scripts" / "run_eval_benchmark.py").read_text(encoding="utf-8")
    assert "unmatched_v12_baseline" not in src
