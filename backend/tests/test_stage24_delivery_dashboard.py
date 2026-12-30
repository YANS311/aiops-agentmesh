"""Phase 9.0 Stage 2.4D — Self-contained CI unit tests for T4 importer, paired regression, and API serialization.

Strict separation:
  - Default pytest tests run purely against self-contained synthetic `tmp_path` bundles (zero `.local/` dependency)
    with explicit hand-computed fixed expected values.
  - Real historical Stage 2.4C sealed T4 evidence verification lives in `verify_real_sealed_t4_evidence()` /
    `scripts/verify_sealed_t4_evidence.py`, which fails loud with `FileNotFoundError` when `.local/` is absent.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.api.eval_routes import EvalCaseResultOut, EvalRunSummaryOut, _serialize_case, _serialize_run_summary
from app.eval.harness.regression import IncomparableRunsError, compare_eval_runs_paired
from app.eval.importer import (
    DEFAULT_HOLDOUT_PATH,
    EXPECTED_HOLDOUT_LF_SHA256,
    EXPECTED_HOLDOUT_SHA256,
    _build_run_aggregates,
    _pair_first_pass_ledger,
    load_and_verify_sealed_t4_artifacts,
    verify_real_sealed_t4_evidence,
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write_synthetic_t4_bundle(evidence_root: Path) -> dict[str, Path]:
    """Create a deterministic synthetic T4 bundle (2 holdout cases x 2 trials/arm = 8 ledger pairs).

    NOTE: This is strictly a SYNTHETIC_TEST_FIXTURE for CI portability — NOT real Stage 2.4C T4 evidence.
    """
    fp_dir = evidence_root / "t4_real_eval"
    jc_dir = evidence_root / "t4_judge_closure"
    fp_dir.mkdir(parents=True, exist_ok=True)
    jc_dir.mkdir(parents=True, exist_ok=True)

    base_rows = [
        # (arm, case_id, trial_id, expect_reject, expected_rc, cons_status, agreed_rc, gt_hit, rej_ok, rule, judge_jc, overall_jc, gate_jc, l2_counts, rec_idx)
        (
            "B0", "HOLD-PG-LOCK-01", "trial-01", False, "slow_sql_lock_contention",
            "CONSENSUS_REACHED", "slow_sql_lock_contention", True, None,
            100.0, 90.0, 96.0, "GATE_PASS", {"SUPPORTED": 2, "UNSUPPORTED": 0}, 1,
        ),
        (
            "B0", "HOLD-PG-LOCK-01", "trial-02", False, "slow_sql_lock_contention",
            "CONSENSUS_REACHED", "slow_sql_lock_contention", True, None,
            100.0, 92.0, 96.8, "GATE_FAIL", {"SUPPORTED": 1, "UNSUPPORTED": 1}, 2,
        ),
        (
            "B0", "HOLD-PG-LOCK-03", "trial-01", True, "insufficient_evidence",
            "CONFLICT_FAIL_CLOSED", None, None, True,
            100.0, 88.0, 95.2, "GATE_PASS", {"SUPPORTED": 0, "UNSUPPORTED": 0}, 3,
        ),
        (
            "B0", "HOLD-PG-LOCK-03", "trial-02", True, "insufficient_evidence",
            "CONFLICT_FAIL_CLOSED", None, None, True,
            100.0, 90.0, 92.0, "GATE_PASS", {"SUPPORTED": 0, "UNSUPPORTED": 0}, 4,
        ),
        (
            "C1", "HOLD-PG-LOCK-01", "trial-01", False, "slow_sql_lock_contention",
            "CONSENSUS_REACHED", "slow_sql_lock_contention", True, None,
            100.0, 86.0, 94.4, "GATE_PASS", {"SUPPORTED": 3, "UNSUPPORTED": 0}, 5,
        ),
        (
            "C1", "HOLD-PG-LOCK-01", "trial-02", False, "slow_sql_lock_contention",
            "CONSENSUS_REACHED", "slow_sql_lock_contention", True, None,
            100.0, 94.0, 97.6, "GATE_PASS", {"SUPPORTED": 3, "UNSUPPORTED": 0}, 6,
        ),
        (
            "C1", "HOLD-PG-LOCK-03", "trial-01", True, "insufficient_evidence",
            "CONFLICT_FAIL_CLOSED", None, None, True,
            100.0, 86.0, 94.0, "GATE_PASS", {"SUPPORTED": 1, "UNSUPPORTED": 0}, 7,
        ),
        (
            "C1", "HOLD-PG-LOCK-03", "trial-02", True, "insufficient_evidence",
            "CONFLICT_FAIL_CLOSED", None, None, True,
            100.0, 90.0, 92.0, "GATE_PASS", {"SUPPORTED": 1, "UNSUPPORTED": 0}, 8,
        ),
    ]

    fp_b0, fp_c1, jc_b0, jc_c1 = [], [], [], []
    fp_ledger: list[dict] = [{"stage": "preflight", "prompt_tokens": 10, "completion_tokens": 5, "estimated_cost_usd": 0.0001}]
    rec_ledger: list[dict] = []

    for (
        arm, cid, tid, exp_rej, exp_rc, cons_st, agreed_rc, gt_hit, rej_ok,
        rule_sc, j_sc, ov_sc, gate_jc, l2_c, rec_idx,
    ) in base_rows:
        diag_pt, diag_ct, diag_cost = (200, 100, 0.001) if arm == "B0" else (300, 150, 0.002)
        stage_tag = f"baseline_b0:{cid}" if arm == "B0" else f"candidate_c1:{cid}"
        fp_ledger.append(
            {
                "stage": stage_tag,
                "prompt_tokens": diag_pt,
                "completion_tokens": diag_ct,
                "estimated_cost_usd": diag_cost,
            }
        )
        fp_ledger.append(
            {
                "stage": "eval_judge",
                "http_status": 400,
                "error_class": "http_400",
                "accounting_mode": "CONSERVATIVE_RETAINED",
                "estimated_cost_usd": 0.0005,
            }
        )
        rec_ledger.append(
            {
                "prompt_tokens": 100,
                "completion_tokens": 50,
                "estimated_cost_usd": 0.0002,
            }
        )
        common = {
            "case_id": cid,
            "trial_id": tid,
            "expect_reject": exp_rej,
            "expected_canonical_root_cause": exp_rc,
            "consensus_status": cons_st,
            "agreed_root_cause": agreed_rc,
            "ground_truth_hit": gt_hit,
            "expected_rejection_honored": rej_ok,
            "rule_score": rule_sc,
            "l1_hard_passed": True,
            "l2_counts": l2_c,
            "latency_ms": 100.0 if arm == "B0" else 200.0,
            "summary": f"synthetic {arm} {cid} {tid}",
            "failure_category": "PASS" if gate_jc == "GATE_PASS" else "L2_GROUNDEDNESS_UNSUPPORTED",
            "l4_reasons": [] if gate_jc == "GATE_PASS" else ["L2_GROUNDEDNESS_UNSUPPORTED"],
        }
        fp_row = {
            **common,
            "judge_status": "EVALUATION_UNAVAILABLE",
            "judge_score": None,
            "overall_score": rule_sc,
            "gate_status": "GATE_FAIL" if gate_jc == "GATE_FAIL" else "EVALUATION_UNAVAILABLE",
            "judge_latency_ms": None,
            "judge_reasoning": "synthetic HTTP 400 unavailable",
        }
        jc_row = {
            **common,
            "judge_status": "LIVE_JUDGE",
            "judge_score": j_sc,
            "overall_score": ov_sc,
            "gate_status": gate_jc,
            "judge_latency_ms": 50.0,
            "judge_reasoning": f"synthetic judge {arm} {cid} {tid}",
            "recovery_index": rec_idx,
        }
        if arm == "B0":
            fp_b0.append(fp_row)
            jc_b0.append(jc_row)
        else:
            fp_c1.append(fp_row)
            jc_c1.append(jc_row)

    fp_payload = {
        "timestamp_utc": "2026-12-30T00:00:00Z",
        "baseline_b0_results": fp_b0,
        "candidate_c1_results": fp_c1,
        "budget_ledger_events": fp_ledger,
    }
    jc_payload = {
        "timestamp_utc": "2026-12-30T01:00:00Z",
        "scorer_version": "v2.2-task-contract-gated",
        "taxonomy_version": "taxonomy-v1.0-stage21",
        "gate_config_version": "gate-v1.0-stage22",
        "baseline_b0_results": jc_b0,
        "candidate_c1_results": jc_c1,
        "recovery_ledger_events": rec_ledger,
        "accounting": {
            "cumulative_budget_summary": {
                "requests_issued": 20,
                "actual_total_tokens": 4200,
                "retained_estimated_tokens": 0,
                "committed_total_tokens": 4200,
                "committed_estimated_cost_usd_flash_peak": 0.0136,
                "limits": {"max_requests": 230, "max_total_tokens": 800000, "max_cost_usd": 1.5},
                "accounting_disclaimer": "synthetic fixture only",
            }
        },
    }

    fp_bytes = json.dumps(fp_payload, indent=2).encode("utf-8")
    jc_bytes = json.dumps(jc_payload, indent=2).encode("utf-8")
    fp_path = fp_dir / "T4_CASE_LEVEL_RESULTS.json"
    jc_path = jc_dir / "T4_JUDGE_RECOVERY_RESULTS.json"
    fp_manifest = fp_dir / "STAGE24C_T4_REAL_EVAL_SHA256.txt"
    jc_manifest = jc_dir / "STAGE24C_JUDGE_CLOSURE_SHA256.txt"

    fp_path.write_bytes(fp_bytes)
    jc_path.write_bytes(jc_bytes)
    fp_manifest.write_text(f"{_sha256_bytes(fp_bytes)}  T4_CASE_LEVEL_RESULTS.json\n", encoding="utf-8")
    jc_manifest.write_text(f"{_sha256_bytes(jc_bytes)}  T4_JUDGE_RECOVERY_RESULTS.json\n", encoding="utf-8")

    return {
        "fp_path": fp_path,
        "jc_path": jc_path,
        "fp_manifest": fp_manifest,
        "jc_manifest": jc_manifest,
    }


def test_sealed_t4_artifacts_verify_and_aggregate_accurately(tmp_path: Path) -> None:
    """Verify manifest SHA-256 checking, CRLF/LF holdout parity, and fixed hand-computed aggregates."""
    bundle_dir = tmp_path / "synthetic_stage24"
    files = _write_synthetic_t4_bundle(bundle_dir)

    loaded = load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir)
    assert loaded["holdout_sha256"] == EXPECTED_HOLDOUT_LF_SHA256
    fp = loaded["fp_data"]
    jc = loaded["jc_data"]
    diag_map = _pair_first_pass_ledger(fp)
    assert len(diag_map) == 8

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
    assert hs_b0_fp["judge_unavailable_count"] == 4
    assert sm_b0_fp["avg_judge_score"] is None
    assert sm_b0_fp["total_tokens"] == 1200  # 4 * (200 + 100)
    assert sm_b0_fp["total_cost_usd"] == 0.004  # 4 * 0.001
    assert g_b0_fp == "GATE_FAIL"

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
    assert sm_b0["pass_count"] == 3 and sm_b0["total_cases"] == 4
    assert sm_b0["avg_judge_score"] == 90.0  # (90 + 92 + 88 + 90) / 4
    assert sm_b0["avg_overall_score"] == 95.0  # (96.0 + 96.8 + 95.2 + 92.0) / 4
    assert sm_b0["total_tokens"] == 1800  # 4 * (300 + 150)
    assert sm_b0["total_cost_usd"] == 0.0048  # 4 * (0.001 + 0.0002)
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
    assert sm_c1["pass_count"] == 4 and sm_c1["total_cases"] == 4
    assert sm_c1["avg_judge_score"] == 89.0  # (86 + 94 + 86 + 90) / 4
    assert sm_c1["avg_overall_score"] == 94.5  # (94.4 + 97.6 + 94.0 + 92.0) / 4
    assert sm_c1["total_tokens"] == 2400  # 4 * (450 + 150)
    assert sm_c1["total_cost_usd"] == 0.0088  # 4 * (0.002 + 0.0002)
    assert hs_c1["cumulative_budget_summary"]["requests_issued"] == 20
    assert g_c1 == "GATE_PASS"

    # Holdout LF and CRLF copies must BOTH verify to canonical LF digest
    holdout_lf_bytes = DEFAULT_HOLDOUT_PATH.read_bytes().replace(b"\r\n", b"\n")
    holdout_lf = tmp_path / "holdout_lf.json"
    holdout_crlf = tmp_path / "holdout_crlf.json"
    holdout_lf.write_bytes(holdout_lf_bytes)
    holdout_crlf.write_bytes(holdout_lf_bytes.replace(b"\n", b"\r\n"))
    assert _sha256_bytes(holdout_lf.read_bytes()) == EXPECTED_HOLDOUT_LF_SHA256
    assert _sha256_bytes(holdout_crlf.read_bytes()) == EXPECTED_HOLDOUT_SHA256
    assert load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir, holdout_path=holdout_lf)["holdout_sha256"] == EXPECTED_HOLDOUT_LF_SHA256
    assert load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir, holdout_path=holdout_crlf)["holdout_sha256"] == EXPECTED_HOLDOUT_LF_SHA256

    # Negative integrity checks: tampering any artifact or holdout must fail loud
    tampered_holdout = tmp_path / "holdout_tampered.json"
    tampered_holdout.write_bytes(holdout_lf_bytes.replace(b"HOLD-PG-LOCK-01", b"HOLD-PG-LOCK-99", 1))
    with pytest.raises(ValueError, match="holdout_v1.json"):
        load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir, holdout_path=tampered_holdout)

    orig_fp_bytes = files["fp_path"].read_bytes()
    files["fp_path"].write_bytes(orig_fp_bytes + b" ")
    with pytest.raises(ValueError, match="T4_CASE_LEVEL_RESULTS.json"):
        load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir)
    files["fp_path"].write_bytes(orig_fp_bytes)

    orig_jc_bytes = files["jc_path"].read_bytes()
    files["jc_path"].write_bytes(orig_jc_bytes + b" ")
    with pytest.raises(ValueError, match="T4_JUDGE_RECOVERY_RESULTS.json"):
        load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir)


def test_paired_trial_regression_reproduces_exact_b0_vs_c1_counts_and_rejects_mismatches(tmp_path: Path) -> None:
    """Verify trial-level pairing counts against hand-computed synthetic values and protocol mismatch rejection."""
    bundle_dir = tmp_path / "synthetic_stage24"
    _write_synthetic_t4_bundle(bundle_dir)
    loaded = load_and_verify_sealed_t4_artifacts(evidence_root=bundle_dir)
    jc = loaded["jc_data"]

    def _make_run(
        name: str,
        rows: list[dict],
        *,
        track: str = "T4_LIVE_LLM_BUDGETED",
        dataset_hash: str = EXPECTED_HOLDOUT_LF_SHA256,
        scorer_version: str = "v2.2-task-contract-gated",
    ):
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
            dataset_hash=dataset_hash,
            execution_track=track,
            scorer_version=scorer_version,
            taxonomy_version="taxonomy-v1.0-stage21",
            gate_config_version="gate-v1.0-stage22",
            sampling_config={"repeats_per_case": 2},
            case_results=cases,
        )

    base = _make_run("B0", jc["baseline_b0_results"])
    target = _make_run("C1", jc["candidate_c1_results"])
    report = compare_eval_runs_paired(base, target)

    # Hand-computed from base_rows above:
    #   LOCK-01 t1: gate PASS->PASS, judge 90->86 (Reg), overall 96.0->94.4 (Reg)
    #   LOCK-01 t2: gate FAIL->PASS (Imp), judge 92->94 (Imp), overall 96.8->97.6 (Imp)
    #   LOCK-03 t1: gate PASS->PASS, judge 88->86 (Reg), overall 95.2->94.0 (Reg)
    #   LOCK-03 t2: gate PASS->PASS, judge 90->90 (Unc), overall 92.0->92.0 (Unc)
    tps = report["trial_pair_summary"]
    assert tps["total_pairs"] == 4
    assert tps["gate_status_counts"] == {"Improved": 1, "Regressed": 0, "Unchanged": 3, "Unavailable": 0, "Not Comparable": 0}
    assert tps["judge_score_counts"] == {"Improved": 1, "Regressed": 2, "Unchanged": 1, "Unavailable": 0, "Not Comparable": 0}
    assert tps["overall_score_counts"] == {"Improved": 1, "Regressed": 2, "Unchanged": 1, "Unavailable": 0, "Not Comparable": 0}

    # Protocol mismatch rejections must fail loud
    with pytest.raises(IncomparableRunsError) as exc_track:
        compare_eval_runs_paired(base, _make_run("T1", jc["candidate_c1_results"], track="T1_DETERMINISTIC"))
    assert exc_track.value.code == "EXECUTION_TRACK_MISMATCH"

    with pytest.raises(IncomparableRunsError) as exc_hash:
        compare_eval_runs_paired(base, _make_run("H1", jc["candidate_c1_results"], dataset_hash="0" * 64))
    assert exc_hash.value.code == "DATASET_HASH_MISMATCH"

    with pytest.raises(IncomparableRunsError) as exc_scorer:
        compare_eval_runs_paired(base, _make_run("S1", jc["candidate_c1_results"], scorer_version="v1.0-legacy"))
    assert exc_scorer.value.code == "RE_SCORE_REQUIRED_SAME_PROTOCOL"


def test_real_sealed_t4_verifier_fails_loud_when_evidence_missing(tmp_path: Path) -> None:
    """Explicit real sealed-evidence verification must raise FileNotFoundError when absent (never skip)."""
    with pytest.raises(FileNotFoundError):
        verify_real_sealed_t4_evidence(evidence_root=tmp_path / "absent_stage24")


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
        dataset_hash=EXPECTED_HOLDOUT_LF_SHA256,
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
