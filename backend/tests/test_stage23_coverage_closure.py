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
    load_golden_dataset_v2,
    load_golden_dataset_v2_1,
    summarize_dataset_v2,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DATASET_V2_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2.json"
DATASET_V2_1_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2_1.json"
EXPECTED_V2_SHA256 = "f608c77ff615c5205676dab90538ea3977095285b4ea32ec335c2ea960994979"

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
    actual_v2_hash = hashlib.sha256(DATASET_V2_PATH.read_bytes()).hexdigest()
    assert actual_v2_hash == EXPECTED_V2_SHA256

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

    assert SCORER_VERSION == "v2.1-track-aware-gated"
    assert EVALUATION_CONTRACT_VERSION == "v2.1-track-aware"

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

