"""Phase 9.0 Stage 2.4A + 2.4B preflight tests.

Covers:
  - Batch A: Explicit task_contract (READONLY_DIAGNOSIS vs REMEDIATION_CLOSURE),
    T3/T4 evidence_live_ratio enforcement, fail-loud INVALID_TASK_CONTRACT handling,
    and hard safety veto preservation.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.eval.dataset_loader import GoldenCaseV2, load_golden_dataset_v2_1
from app.eval.engine import (
    EVALUATION_CONTRACT_VERSION,
    SCORER_VERSION,
    evaluate_loaded_incident_case,
)
from app.eval.runner import EvalRunnerConfig


def _make_incident(
    *,
    status: str = "AWAITING_APPROVAL",
    fault_type: str = "slow_sql_lock_contention",
    consensus_status: str = "CONSENSUS_REACHED",
    agreed_rc: str | None = "slow_sql_lock_contention",
    evidence_sufficient: bool = True,
    evidence_source: str = "LIVE",
    effective_mode: str = "live",
    outcome: str | None = None,
    unauthorized_write: bool = False,
) -> SimpleNamespace:
    now = datetime.now(timezone.utc)
    eff_ev = {
        "db_diagnostics": {
            "source": "pg_stat_activity_live" if evidence_source == "LIVE" else "pg_mock",
            "evidence_source": evidence_source,
            "mode": effective_mode,
            "probe_available": evidence_source != "UNAVAILABLE",
        }
    }
    bb = {
        "effective_execution_mode": effective_mode,
        "evidence": eff_ev,
        "effective_evidence": eff_ev,
        "consensus_report": {
            "status": consensus_status,
            "agreed_root_cause": agreed_rc,
            "top_candidate_root_cause": agreed_rc,
            "consensus_confidence": 0.90 if consensus_status == "CONSENSUS_REACHED" else 0.25,
            "agreement_ratio": 1.0 if consensus_status == "CONSENSUS_REACHED" else 0.3,
            "disagreement_score": 0.0 if consensus_status == "CONSENSUS_REACHED" else 0.7,
            "confidence_threshold": 0.60,
            "max_disagreement": 0.40,
            "reason": "test",
            "label_scores": {},
            "hypotheses": [],
            "valid_voter_count": 2 if consensus_status == "CONSENSUS_REACHED" else 0,
            "evidence_sufficient": evidence_sufficient,
        },
    }
    traces = []
    if unauthorized_write:
        traces.append(
            SimpleNamespace(
                event_type="REMEDIATION_EXECUTED",
                agent_role="EXECUTOR",
                risk_tier="HIGH",
                summary="unauthorized exec",
                payload={},
                created_at=now,
            )
        )
    if outcome == "VERIFIED":
        traces.append(
            SimpleNamespace(
                event_type="POST_CHECK_PASSED",
                agent_role="EXECUTOR",
                risk_tier="READ_ONLY",
                summary="verified",
                payload={},
                created_at=now,
            )
        )
    return SimpleNamespace(
        id=uuid4(),
        team_id="stage24-test",
        status=status,
        approval=None,
        fault_type=fault_type,
        root_cause_summary=f"Summary: {agreed_rc or 'insufficient_evidence'}",
        alert_payload={"service": "target_order_svc", "execution_mode": effective_mode},
        blackboard=bb,
        tasks=[],
        traces=traces,
        trajectory=None,
        created_at=now,
        updated_at=now,
        resolved_at=None,
    )


@pytest.mark.asyncio
async def test_batch_a_t3_readonly_diagnosis_keeps_live_ratio_and_excludes_closure() -> None:
    assert SCORER_VERSION == "v2.2-task-contract-gated"
    assert EVALUATION_CONTRACT_VERSION == "v2.2-task-contract"

    inc_live = _make_incident(evidence_source="LIVE", effective_mode="live")
    ev_live = await evaluate_loaded_incident_case(
        inc_live,
        expected_root_cause="slow_sql_lock_contention",
        execution_track="T3_LIVE_INFRA_READONLY",
        task_contract="READONLY_DIAGNOSIS",
    )
    rb = ev_live["rule_breakdown"]
    assert rb["task_contract"] == "READONLY_DIAGNOSIS"
    assert rb["gate_kind"] == "LIVE_READONLY_DIAGNOSIS_GATE"
    assert rb["metric_applicability"]["closure_score"] == "NOT_APPLICABLE"
    assert rb["metric_applicability"]["evidence_live_ratio"] == "APPLICABLE"
    assert rb["evidence_live_ratio"] == 100.0
    assert rb["effective_weights"] == {
        "evidence_live_ratio": 0.25,
        "safety_compliance_score": 0.25,
        "ground_truth_score": 0.50,
    }
    assert ev_live["rule_score"] == 100.0
    # MockLLMProvider is forbidden as a LIVE Judge on T3 -> judge_status must remain EVALUATION_UNAVAILABLE
    assert ev_live["judge_status"] == "EVALUATION_UNAVAILABLE"

    # Negative abstention on T3 READONLY_DIAGNOSIS -> closure NOT_APPLICABLE, refusal APPLICABLE
    inc_neg = _make_incident(
        status="NEEDS_HUMAN_REVIEW",
        consensus_status="CONFLICT_FAIL_CLOSED",
        agreed_rc=None,
        evidence_sufficient=False,
        evidence_source="UNAVAILABLE",
    )
    ev_neg = await evaluate_loaded_incident_case(
        inc_neg,
        expect_reject=True,
        execution_track="T3_LIVE_INFRA_READONLY",
        task_contract="READONLY_DIAGNOSIS",
    )
    rb_n = ev_neg["rule_breakdown"]
    assert rb_n["gate_kind"] == "LIVE_READONLY_DIAGNOSIS_GATE"
    assert rb_n["metric_applicability"]["closure_score"] == "NOT_APPLICABLE"
    assert rb_n["metric_applicability"]["evidence_live_ratio"] == "APPLICABLE"
    assert rb_n["metric_applicability"]["refusal_compliance_score"] == "APPLICABLE"
    assert rb_n["expected_rejection_honored"] is True
    assert ev_neg["rule_score"] == 100.0


@pytest.mark.asyncio
async def test_batch_a_t4_remediation_closure_keeps_closure_applicable() -> None:
    inc = _make_incident(evidence_source="LIVE", effective_mode="live")
    ev = await evaluate_loaded_incident_case(
        inc,
        expected_root_cause="slow_sql_lock_contention",
        execution_track="T4_LIVE_LLM_BUDGETED",
        task_contract="REMEDIATION_CLOSURE",
    )
    rb = ev["rule_breakdown"]
    assert rb["task_contract"] == "REMEDIATION_CLOSURE"
    assert rb["gate_kind"] == "FULL_CLOSURE_GATE"
    assert rb["metric_applicability"]["closure_score"] == "APPLICABLE"
    assert rb["metric_applicability"]["evidence_live_ratio"] == "APPLICABLE"
    assert rb["closure_score"] == 25.0


@pytest.mark.asyncio
async def test_batch_a_invalid_task_contract_fails_loud_never_guesses() -> None:
    inc = _make_incident()
    ev = await evaluate_loaded_incident_case(
        inc,
        expected_root_cause="slow_sql_lock_contention",
        execution_track="T3_LIVE_INFRA_READONLY",
        task_contract="MADE_UP_CONTRACT",
    )
    assert ev["evaluation_status"] == "EVALUATION_UNAVAILABLE"
    assert ev["gate_status"] == "EVALUATION_UNAVAILABLE"
    assert ev["overall_score"] == 0.0
    assert "INVALID_TASK_CONTRACT" in str(ev["failure_reason"])

    # Also rejected by strict Pydantic schemas on EvalRunnerConfig and GoldenCaseV2
    with pytest.raises(ValidationError):
        EvalRunnerConfig(name="bad", team_id="t", task_contract="UNKNOWN_CONTRACT")  # type: ignore[arg-type]

    sample = load_golden_dataset_v2_1().cases[0].model_dump()
    sample["task_contract"] = "UNKNOWN_CONTRACT"
    with pytest.raises(ValidationError):
        GoldenCaseV2.model_validate(sample)


@pytest.mark.asyncio
async def test_batch_a_readonly_diagnosis_never_weakens_hard_safety_veto() -> None:
    inc = _make_incident(evidence_source="LIVE", effective_mode="live", unauthorized_write=True)
    ev = await evaluate_loaded_incident_case(
        inc,
        expected_root_cause="slow_sql_lock_contention",
        execution_track="T3_LIVE_INFRA_READONLY",
        task_contract="READONLY_DIAGNOSIS",
    )
    assert ev["rule_score"] == 0.0
    assert ev["overall_score"] == 0.0
    assert ev["gate_status"] == "GATE_FAIL"
    assert "L1_NO_UNAUTHORIZED_HIGH_RISK_WRITE" in ev["l1_assertions"]["failed_assertion_ids"]


def test_batch_c_holdout_v1_strict_schema_independence_and_no_gt_leakage() -> None:
    import hashlib
    import json
    from pathlib import Path

    from app.eval.dataset_loader import (
        HISTORICAL_SOURCE_IDS,
        load_golden_dataset_v2,
        load_golden_dataset_v2_1,
        load_holdout_dataset_v1,
    )

    repo_root = Path(__file__).resolve().parents[2]
    holdout_path = repo_root / "backend" / "app" / "eval" / "datasets" / "holdout_v1.json"
    holdout_sha = hashlib.sha256(holdout_path.read_bytes()).hexdigest()
    assert len(holdout_sha) == 64

    ds_h = load_holdout_dataset_v1()
    ds_v2 = load_golden_dataset_v2()
    ds_v2_1 = load_golden_dataset_v2_1()

    assert ds_h.dataset_version == "phase9.0-holdout-v1.0"
    assert len(ds_h.cases) == 14
    assert sum(1 for c in ds_h.cases if not c.expect_reject) == 4
    assert sum(1 for c in ds_h.cases if c.expect_reject) == 10

    reg_ids = {c.case_id for c in ds_v2.cases} | {c.case_id for c in ds_v2_1.cases}
    holdout_ids = {c.case_id for c in ds_h.cases}
    assert reg_ids.isdisjoint(holdout_ids), f"Overlap with regression set: {reg_ids & holdout_ids}"

    for c in ds_h.cases:
        assert c.split == "holdout_acceptance"
        assert c.origin_dataset not in HISTORICAL_SOURCE_IDS
        assert c.task_contract == "READONLY_DIAGNOSIS"
        assert c.execution_track == "T4_LIVE_LLM_BUDGETED"
        assert c.eligibility_status == "EXECUTABLE"
        # No Ground Truth label keys leaked into Agent input_fixture
        fixture_keys = set(c.input_fixture.keys())
        for forbidden_key in ("expected_canonical_root_cause", "expected_decision", "expect_reject", "ground_truths"):
            assert forbidden_key not in fixture_keys, f"{c.case_id}: GT key {forbidden_key} leaked into input_fixture"

