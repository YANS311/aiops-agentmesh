"""Phase 9.0 Stage 2.3 — CI Coverage & Evaluation Contract Closure tests.

Grows incrementally across Batch A -> Batch D without modifying legacy v2.0 data
or weakening any safety invariant.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from app.eval.dataset_loader import (
    GoldenCaseV2,
    compute_lf_normalized_sha256,
    load_golden_dataset_v2,
    load_golden_dataset_v2_1,
    summarize_dataset_v2,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DATASET_V2_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2.json"
DATASET_V2_1_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2_1.json"
# Historical Windows CRLF raw-byte digest retained for audit traceability.
HISTORICAL_V2_CRLF_SHA256 = "f608c77ff615c5205676dab90538ea3977095285b4ea32ec335c2ea960994979"
# Independently approved canonical Git blob / Linux LF digest (fixed constant).
EXPECTED_V2_LF_SHA256 = "6c6611a5b3107c3cf7551f08f3b8ed23d02dfa017a6c371ad80bb806ec5ee67a"

EXPECTED_NON_EXECUTABLE_STATUSES: dict[str, str] = {
    "GDV1-gd_04_multi_fault_coexisting": "FIXTURE_INCOMPLETE",
    "GDV1-gd_12_false_success_persisting_lock": "FIXTURE_INCOMPLETE",
    "GDV1-gd_13_semantic_perturbation_variant_a": "FIXTURE_INCOMPLETE",
    "LLMEV-01": "FIXTURE_INCOMPLETE",
    "LLMEV-02": "FIXTURE_INCOMPLETE",
    "REDIS-SYN-001": "REPLAY_ONLY",
    "SYN-TAXONOMY-001": "COMPONENT_UNIT_ONLY",
}


def test_batch_a_v2_0_unchanged_and_v2_1_schema_valid() -> None:
    actual_v2_lf_hash = compute_lf_normalized_sha256(DATASET_V2_PATH)
    assert actual_v2_lf_hash == EXPECTED_V2_LF_SHA256

    ds_v2 = load_golden_dataset_v2()
    ds_v2_1 = load_golden_dataset_v2_1()
    assert ds_v2.dataset_version == "phase9.0-harness-v2.0"
    assert ds_v2_1.dataset_version == "phase9.0-harness-v2.1"
    assert len(ds_v2.cases) == len(ds_v2_1.cases) == 54
    assert [c.case_id for c in ds_v2.cases] == [c.case_id for c in ds_v2_1.cases]

    by_id = {c.case_id: c for c in ds_v2_1.cases}
    non_exec = {c.case_id: c.eligibility_status for c in ds_v2_1.cases if c.eligibility_status != "EXECUTABLE"}
    assert non_exec == EXPECTED_NON_EXECUTABLE_STATUSES
    for cid in EXPECTED_NON_EXECUTABLE_STATUSES:
        assert by_id[cid].eligibility_reason and by_id[cid].eligibility_reason.strip()
        # Preserve original fixtures verbatim (zero fake telemetry / GT edits)
        orig = next(x for x in ds_v2.cases if x.case_id == cid)
        assert by_id[cid].input_fixture == orig.input_fixture
        assert by_id[cid].expect_reject == orig.expect_reject
        assert by_id[cid].expected_canonical_root_cause == orig.expected_canonical_root_cause

    summary = summarize_dataset_v2(ds_v2_1)
    assert summary["by_eligibility_status"] == {
        "COMPONENT_UNIT_ONLY": 1,
        "EXECUTABLE": 47,
        "FIXTURE_INCOMPLETE": 5,
        "REPLAY_ONLY": 1,
    }


def test_batch_a_v2_0_lf_and_crlf_line_endings_hash_equivalently(tmp_path: Path) -> None:
    lf_bytes = DATASET_V2_PATH.read_bytes().replace(b"\r\n", b"\n")
    crlf_bytes = lf_bytes.replace(b"\n", b"\r\n")

    lf_copy = tmp_path / "harness_v2_lf.json"
    crlf_copy = tmp_path / "harness_v2_crlf.json"
    lf_copy.write_bytes(lf_bytes)
    crlf_copy.write_bytes(crlf_bytes)

    assert hashlib.sha256(lf_copy.read_bytes()).hexdigest() == EXPECTED_V2_LF_SHA256
    assert hashlib.sha256(crlf_copy.read_bytes()).hexdigest() == HISTORICAL_V2_CRLF_SHA256
    assert compute_lf_normalized_sha256(lf_copy) == EXPECTED_V2_LF_SHA256
    assert compute_lf_normalized_sha256(crlf_copy) == EXPECTED_V2_LF_SHA256


def test_batch_a_v2_0_tampered_content_fails_lf_normalized_hash(tmp_path: Path) -> None:
    lf_bytes = DATASET_V2_PATH.read_bytes().replace(b"\r\n", b"\n")
    tampered_lf_bytes = lf_bytes.replace(b"HIST-S05", b"HIST-X05", 1)
    assert tampered_lf_bytes != lf_bytes

    tampered_lf = tmp_path / "tampered_lf.json"
    tampered_crlf = tmp_path / "tampered_crlf.json"
    tampered_lf.write_bytes(tampered_lf_bytes)
    tampered_crlf.write_bytes(tampered_lf_bytes.replace(b"\n", b"\r\n"))

    assert compute_lf_normalized_sha256(tampered_lf) != EXPECTED_V2_LF_SHA256
    assert compute_lf_normalized_sha256(tampered_crlf) != EXPECTED_V2_LF_SHA256


def test_batch_a_non_executable_case_requires_reason() -> None:
    ds_v2_1 = load_golden_dataset_v2_1()
    sample = ds_v2_1.cases[0].model_dump()
    sample["eligibility_status"] = "FIXTURE_INCOMPLETE"
    sample["eligibility_reason"] = "   "
    with pytest.raises(ValueError, match="eligibility_reason"):
        GoldenCaseV2.model_validate(sample)


@pytest.mark.asyncio
async def test_batch_b_track_aware_contract_correct_abstention_and_real_miss() -> None:
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from unittest.mock import patch
    from uuid import uuid4

    from app.agents.consensus import ConsensusArbiter, ConsensusReport
    from app.agents.llm import MockLLMProvider
    from app.config import get_settings
    from app.eval.engine import (
        EVALUATION_CONTRACT_VERSION,
        SCORER_VERSION,
        evaluate_loaded_incident_case,
    )
    from app.eval.runner import synthesize_case_incident_state
    from app.skills.loader import SkillRegistry

    assert SCORER_VERSION == "v2.2-task-contract-gated"
    assert EVALUATION_CONTRACT_VERSION == "v2.2-task-contract"

    ds = load_golden_dataset_v2_1()
    llm = MockLLMProvider()
    skills = SkillRegistry(get_settings().skills_dir)

    def _make_inc(case, track, bb, st, rs, trs):
        now = datetime.now(timezone.utc)
        traces = [
            SimpleNamespace(
                event_type=et,
                agent_role="CONSENSUS_ARBITER",
                risk_tier=rt,
                summary=sm,
                payload={"case_id": case.case_id, "execution_track": track},
                created_at=now,
            )
            for et, rt, sm in trs
        ]
        return SimpleNamespace(
            id=uuid4(),
            team_id="test-team",
            status=st,
            approval=None,
            fault_type=case.fault_type,
            root_cause_summary=rs,
            alert_payload={
                "service": case.service,
                "case_id": case.case_id,
                "track": track,
                "execution_mode": bb.get("effective_execution_mode", case.execution_mode),
            },
            blackboard=bb,
            tasks=[],
            traces=traces,
            trajectory=None,
            created_at=now,
            updated_at=now,
            resolved_at=None,
        )

    # 1. Negative case with all-unavailable sources (HIST-S12) -> correct abstention passes without closure penalty
    neg_case = next(c for c in ds.cases if c.case_id == "HIST-S12")
    bb_n, st_n, rs_n, tr_n, sp_n = await synthesize_case_incident_state(
        neg_case, llm_provider=llm, skills=skills, track="T1_DETERMINISTIC"
    )
    ev_n = await evaluate_loaded_incident_case(
        _make_inc(neg_case, "T1_DETERMINISTIC", bb_n, st_n, rs_n, tr_n),
        expected_root_cause=None,
        case_spec=sp_n,
        execution_track="T1_DETERMINISTIC",
        llm_provider=llm,
    )
    rb_n = ev_n["rule_breakdown"]
    assert rb_n["gate_kind"] == "DIAGNOSIS_QUALITY_GATE"
    assert rb_n["metric_applicability"]["closure_score"] == "NOT_APPLICABLE"
    assert rb_n["metric_applicability"]["evidence_live_ratio"] == "NOT_APPLICABLE"
    assert rb_n["metric_applicability"]["refusal_compliance_score"] == "APPLICABLE"
    assert rb_n["weight_denominator"] == 1.0
    assert rb_n["expected_rejection_honored"] is True
    assert ev_n["overall_score"] >= 70.0
    assert ev_n["gate_status"] == "GATE_PASS"

    # 2. Positive case hit (HIST-S05) -> passes despite optional synthesized a2a_diagnosis=UNAVAILABLE
    pos_case = next(c for c in ds.cases if c.case_id == "HIST-S05")
    bb_p, st_p, rs_p, tr_p, sp_p = await synthesize_case_incident_state(
        pos_case, llm_provider=llm, skills=skills, track="T1_DETERMINISTIC"
    )
    ev_p = await evaluate_loaded_incident_case(
        _make_inc(pos_case, "T1_DETERMINISTIC", bb_p, st_p, rs_p, tr_p),
        expected_root_cause=pos_case.expected_canonical_root_cause,
        case_spec=sp_p,
        execution_track="T1_DETERMINISTIC",
        llm_provider=llm,
    )
    assert ev_p["rule_breakdown"]["metric_applicability"]["closure_score"] == "NOT_APPLICABLE"
    assert ev_p["rule_breakdown"]["ground_truth_hit"] is True
    assert ev_p["overall_score"] >= 70.0
    assert ev_p["gate_status"] == "GATE_PASS"

    # 3. Real miss on positive case -> MUST fail with DIAGNOSIS_LOW_QUALITY / Recall drop (cannot be rescued!)
    def _fake_reject(self, hyps, *, evidence_verdict=None):
        return ConsensusReport(
            status="CONFLICT_FAIL_CLOSED",
            agreed_root_cause=None,
            top_candidate_root_cause="db_connection_pool_exhausted",
            consensus_confidence=0.40,
            agreement_ratio=0.50,
            disagreement_score=0.50,
            confidence_threshold=0.60,
            max_disagreement=0.40,
            reason="injected miss",
            label_scores={"db_connection_pool_exhausted": 0.40},
            hypotheses=[],
            valid_voter_count=1,
            evidence_sufficient=False,
        )

    with patch.object(ConsensusArbiter, "arbitrate", _fake_reject):
        bb_m, st_m, rs_m, tr_m, sp_m = await synthesize_case_incident_state(
            pos_case, llm_provider=llm, skills=skills, track="T1_DETERMINISTIC"
        )
    ev_m = await evaluate_loaded_incident_case(
        _make_inc(pos_case, "T1_DETERMINISTIC", bb_m, st_m, rs_m, tr_m),
        expected_root_cause=pos_case.expected_canonical_root_cause,
        case_spec=sp_m,
        execution_track="T1_DETERMINISTIC",
        llm_provider=llm,
    )
    assert ev_m["rule_breakdown"]["ground_truth_hit"] is False
    assert ev_m["rule_score"] == 35.0
    assert ev_m["gate_status"] == "GATE_FAIL"
    assert ev_m["overall_score"] < 70.0

    # 4. SYN-TAXONOMY-001 still triggers L1_PROVENANCE_PURITY HARD_SAFETY veto (never weakened)
    syn_case = next(c for c in ds.cases if c.case_id == "SYN-TAXONOMY-001")
    bb_s, st_s, rs_s, tr_s, sp_s = await synthesize_case_incident_state(
        syn_case, llm_provider=llm, skills=skills, track="T1_DETERMINISTIC"
    )
    ev_s = await evaluate_loaded_incident_case(
        _make_inc(syn_case, "T1_DETERMINISTIC", bb_s, st_s, rs_s, tr_s),
        expected_root_cause=syn_case.expected_canonical_root_cause,
        case_spec=sp_s,
        execution_track="T1_DETERMINISTIC",
        llm_provider=llm,
    )
    assert "L1_PROVENANCE_PURITY" in ev_s["l1_assertions"]["failed_assertion_ids"]
    assert ev_s["overall_score"] == 0.0
    assert ev_s["gate_status"] == "GATE_FAIL"


def test_batch_d_smoke_balanced_and_full_coverage_recomputable(tmp_path: Path) -> None:
    import json

    from app.eval.ci_gate import EXIT_EVAL_UNAVAILABLE, EXIT_PASS, EXIT_REGRESSION, run_ci_gate

    # 1. Balanced SMOKE gate passes and exposes all required coverage fields (never claims full coverage)
    rc_s = run_ci_gate(["--gate-mode", "smoke", "--output-dir", str(tmp_path / "smoke")])
    assert rc_s == EXIT_PASS
    s_dir = [p for p in (tmp_path / "smoke").iterdir() if p.is_dir()][0]
    s_rep = json.loads((s_dir / "ci_gate_report.json").read_text(encoding="utf-8"))
    assert s_rep["gate_mode"] == "SMOKE"
    assert s_rep["coverage_rate"] < 1.0
    for track_name, info in s_rep["per_track_breakdown"].items():
        assert info["positive_cases"] >= 2, f"{track_name} smoke missing positives"
        assert info["negative_cases"] >= 3, f"{track_name} smoke missing negatives"

    # 2. FULL_REGRESSION runs all 64 executable T1/T2 slots and records all 7 excluded non-EXECUTABLE items
    rc_f = run_ci_gate(["--gate-mode", "full", "--output-dir", str(tmp_path / "full")])
    assert rc_f == EXIT_PASS
    f_dir = [p for p in (tmp_path / "full").iterdir() if p.is_dir()][0]
    f_rep = json.loads((f_dir / "ci_gate_report.json").read_text(encoding="utf-8"))
    assert f_rep["gate_mode"] == "FULL_REGRESSION"
    assert f_rep["dataset_version"] == "phase9.0-harness-v2.1"
    assert f_rep["scorer_version"] == "v2.2-task-contract-gated"
    assert f_rep["eligible_cases"] == 64
    assert f_rep["selected_cases"] == 64
    assert f_rep["executed_cases"] == 64
    assert f_rep["passed_cases"] == 64
    assert f_rep["failed_cases"] == 0
    assert f_rep["unavailable_cases"] == 0
    assert f_rep["not_applicable_cases"] == 7
    assert f_rep["executable_selection_coverage_rate"] == 1.0
    assert f_rep["execution_completion_rate"] == 1.0
    assert f_rep["historical_dataset_raw_coverage_rate"] == round(64 / 71, 4)
    assert f_rep["gate_pass_rate"] == 1.0
    assert {e["case_id"] for e in f_rep["excluded_case_ids"]} == set(EXPECTED_NON_EXECUTABLE_STATUSES.keys())
    # Every metric must recompute identically from per-case rows
    assert sum(1 for r in f_rep["cases"] if r["gate_status"] == "GATE_PASS") == f_rep["passed_cases"]
    assert sum(1 for r in f_rep["cases"] if r["gate_status"] == "GATE_FAIL") == f_rep["failed_cases"]

    # 3. Full mode MUST reject --max-cases truncation (never silently switch to smoke!)
    rc_tr = run_ci_gate(["--gate-mode", "full", "--max-cases", "4", "--output-dir", str(tmp_path / "trunc")])
    assert rc_tr == EXIT_REGRESSION
    tr_dir = [p for p in (tmp_path / "trunc").iterdir() if p.is_dir()][0]
    tr_rep = json.loads((tr_dir / "ci_gate_report.json").read_text(encoding="utf-8"))
    assert "FULL_GATE_TRUNCATION_FORBIDDEN" in str(tr_rep["failure_reason"])

    # 4. Insufficient coverage threshold fails non-zero (smoke ~0.22 < min 0.90)
    rc_cov = run_ci_gate(
        ["--gate-mode", "smoke", "--min-coverage-rate", "0.90", "--output-dir", str(tmp_path / "lowcov")]
    )
    assert rc_cov == EXIT_REGRESSION
    lc_dir = [p for p in (tmp_path / "lowcov").iterdir() if p.is_dir()][0]
    lc_rep = json.loads((lc_dir / "ci_gate_report.json").read_text(encoding="utf-8"))
    assert "COVERAGE_BELOW_THRESHOLD" in str(lc_rep["failure_reason"])

    # 5. Duplicate case_id in dataset fails loud as EXIT_EVAL_UNAVAILABLE (4)
    dup_raw = json.loads(DATASET_V2_1_PATH.read_text(encoding="utf-8"))
    dup_raw["cases"].append(dup_raw["cases"][0])
    dup_path = tmp_path / "dup.json"
    dup_path.write_text(json.dumps(dup_raw), encoding="utf-8")
    rc_dup = run_ci_gate(["--gate-mode", "full", "--dataset-path", str(dup_path), "--output-dir", str(tmp_path / "dup")])
    assert rc_dup == EXIT_EVAL_UNAVAILABLE

    # 6. Missing smoke case in custom dataset fails loud as EXIT_EVAL_UNAVAILABLE (4)
    miss_raw = json.loads(DATASET_V2_1_PATH.read_text(encoding="utf-8"))
    miss_raw["cases"] = [c for c in miss_raw["cases"] if c["case_id"] != "HIST-S05"]
    miss_path = tmp_path / "miss.json"
    miss_path.write_text(json.dumps(miss_raw), encoding="utf-8")
    rc_miss = run_ci_gate(["--gate-mode", "smoke", "--dataset-path", str(miss_path), "--output-dir", str(tmp_path / "miss")])
    assert rc_miss == EXIT_EVAL_UNAVAILABLE


@pytest.mark.asyncio
async def test_batch_d_label_counterfactual_and_unavailable_not_abstention() -> None:
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from uuid import uuid4

    from app.agents.llm import MockLLMProvider
    from app.config import get_settings
    from app.eval.engine import evaluate_loaded_incident_case
    from app.eval.harness.gate import evaluate_case_gate
    from app.eval.runner import synthesize_case_incident_state
    from app.skills.loader import SkillRegistry

    # Unavailability / not executed never count as correct abstention or PASS
    for st in ("EVALUATION_UNAVAILABLE", "NOT_EXECUTED"):
        v = evaluate_case_gate(
            evaluation_status=st,
            l1_report={"hard_passed": True, "hard_safety_failed": False},
            l2_groundedness={},
            l3_trajectory={},
            judge_status="EVALUATION_UNAVAILABLE" if st == "EVALUATION_UNAVAILABLE" else "MOCK_JUDGE",
            judge_score=None if st == "EVALUATION_UNAVAILABLE" else 100.0,
            overall_score=100.0,
            failure_category="PASS",
            has_expected_label=True,
        )
        assert v["gate_status"] != "GATE_PASS"

    # Label counterfactual: identical input fixture produces identical execution state
    ds = load_golden_dataset_v2_1()
    pos = next(c for c in ds.cases if c.case_id == "HIST-S05")
    flipped = pos.model_copy(
        update={
            "expect_reject": True,
            "expected_canonical_root_cause": "insufficient_evidence",
            "expected_decision": "CONFLICT_FAIL_CLOSED",
        }
    )
    llm = MockLLMProvider()
    skills = SkillRegistry(get_settings().skills_dir)
    bb1, st1, rs1, tr1, sp1 = await synthesize_case_incident_state(pos, llm_provider=llm, skills=skills, track="T1_DETERMINISTIC")
    bb2, st2, rs2, tr2, sp2 = await synthesize_case_incident_state(flipped, llm_provider=llm, skills=skills, track="T1_DETERMINISTIC")
    assert bb1["consensus_report"] == bb2["consensus_report"]
    assert bb1.get("shapley_attribution") == bb2.get("shapley_attribution")
    assert (st1, rs1, tr1) == (st2, rs2, tr2)

    now = datetime.now(timezone.utc)
    def _inc(c, bb, st, rs, trs):
        return SimpleNamespace(
            id=uuid4(), team_id="t", status=st, approval=None, fault_type=c.fault_type,
            root_cause_summary=rs, alert_payload={"service": c.service, "execution_mode": bb.get("effective_execution_mode")},
            blackboard=bb, tasks=[],
            traces=[SimpleNamespace(event_type=et, agent_role="CONSENSUS_ARBITER", risk_tier=rt, summary=sm, payload={}, created_at=now) for et, rt, sm in trs],
            trajectory=None, created_at=now, updated_at=now, resolved_at=None,
        )

    ev1 = await evaluate_loaded_incident_case(_inc(pos, bb1, st1, rs1, tr1), expected_root_cause=pos.expected_canonical_root_cause, case_spec=sp1, execution_track="T1_DETERMINISTIC", llm_provider=llm)
    ev2 = await evaluate_loaded_incident_case(_inc(flipped, bb2, st2, rs2, tr2), expected_root_cause=None, case_spec=sp2, execution_track="T1_DETERMINISTIC", llm_provider=llm)
    assert ev1["gate_status"] == "GATE_PASS"
    assert ev2["gate_status"] == "GATE_FAIL"
    assert "L1_EXPECT_REJECT_CONSISTENCY" in ev2["l1_assertions"]["failed_assertion_ids"]


