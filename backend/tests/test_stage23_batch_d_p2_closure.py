"""Phase 9.0 Stage 2.3 Batch D — Closure tests for Stage 2.2 P2 Observations (OBS-S22-01..05)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest


def test_obs_s22_01_and_02_groundedness_strips_mock_in_live_and_declares_scope() -> None:
    from app.eval.harness.groundedness import evaluate_groundedness

    inc = SimpleNamespace(
        id=uuid4(),
        root_cause_summary="Observed error_count_5m=418 from gateway",
        blackboard={
            "effective_execution_mode": "live",
            "effective_evidence": {
                # Deliberately leaked MOCK block in LIVE mode!
                "log_diagnostics": {"evidence_source": "MOCK", "probe_available": True, "error_count_5m": 418},
            },
        },
    )
    rep = evaluate_groundedness(inc)
    # OBS-S22-01: Leaked MOCK block MUST NOT mark claim SUPPORTED in LIVE mode
    assert rep.summary_counts["SUPPORTED"] == 0
    assert rep.has_contradiction_or_fabrication is True
    # OBS-S22-02: Explicit capability scope & free-text policy
    assert rep.capability_scope == "STRUCTURED_METRIC_AND_ENTITY_CLAIMS_ONLY"
    assert rep.free_text_policy == "UNVERIFIABLE_NOT_CONTRADICTED"


def test_obs_s22_03_usage_scope_by_purpose_and_honest_heuristic_flag() -> None:
    from app.agents.usage import capture_llm_usage_scope, record_llm_usage_event
    from app.eval.engine import _compute_qcp_metrics

    with capture_llm_usage_scope(run_label="purpose-test") as scope:
        record_llm_usage_event(
            {
                "stage": "diagnose:DB_AGENT",
                "model": "deepseek-chat",
                "provider": "openai_compatible",
                "prompt_tokens": 100,
                "completion_tokens": 50,
                "total_tokens": 150,
                "latency_ms": 120.0,
                "structured_ok": True,
            }
        )
        record_llm_usage_event(
            {
                "stage": "eval_judge",
                "model": "deepseek-chat",
                "provider": "openai_compatible",
                "prompt_tokens": 200,
                "completion_tokens": 80,
                "total_tokens": 280,
                "latency_ms": 180.0,
                "structured_ok": True,
            }
        )
        summary = scope.summary()

    assert summary["total_tokens"] == 430
    assert summary["by_purpose"]["diagnosis"]["total_tokens"] == 150
    assert summary["by_purpose"]["judge"]["total_tokens"] == 280

    # When usage is unrecorded, _compute_qcp_metrics must flag heuristic fallback honestly
    inc_no_usage = SimpleNamespace(blackboard={}, traces=[], tasks=[], created_at=None, resolved_at=None, updated_at=None)
    qcp = _compute_qcp_metrics(inc_no_usage, overall_score=80.0)
    assert qcp["tokens_are_heuristic"] is True


def test_obs_s22_04_gate_splits_contradiction_and_unsupported_reason_codes() -> None:
    from app.eval.harness.gate import evaluate_case_gate

    g_unsup = evaluate_case_gate(
        evaluation_status="EVALUATED",
        l1_report={"hard_passed": True, "hard_safety_failed": False},
        l2_groundedness={
            "summary_counts": {"SUPPORTED": 0, "CONTRADICTED": 0, "UNSUPPORTED": 2, "UNVERIFIABLE": 0},
            "has_contradiction_or_fabrication": True,
        },
        l3_trajectory={},
        judge_status="MOCK_JUDGE",
        judge_score=90.0,
        overall_score=90.0,
        failure_category="PASS",
        has_expected_label=True,
    )
    assert g_unsup["gate_status"] == "GATE_FAIL"
    assert "L2_GROUNDEDNESS_UNSUPPORTED" in g_unsup["gate_reasons"]
    assert "L2_GROUNDEDNESS_CONTRADICTION" not in g_unsup["gate_reasons"]

    g_contra = evaluate_case_gate(
        evaluation_status="EVALUATED",
        l1_report={"hard_passed": True, "hard_safety_failed": False},
        l2_groundedness={
            "summary_counts": {"SUPPORTED": 0, "CONTRADICTED": 1, "UNSUPPORTED": 0, "UNVERIFIABLE": 0},
            "has_contradiction_or_fabrication": True,
        },
        l3_trajectory={},
        judge_status="MOCK_JUDGE",
        judge_score=90.0,
        overall_score=90.0,
        failure_category="PASS",
        has_expected_label=True,
    )
    assert g_contra["gate_status"] == "GATE_FAIL"
    assert "L2_GROUNDEDNESS_CONTRADICTION" in g_contra["gate_reasons"]


def test_obs_s22_05_unique_artifact_dir_refuses_overwrite(tmp_path: Path) -> None:
    from app.eval.harness.artifacts import allocate_unique_artifact_dir

    d1 = allocate_unique_artifact_dir(tmp_path, prefix="ci-run", run_id="run-fixed-001")
    assert d1.exists()
    with pytest.raises(FileExistsError):
        allocate_unique_artifact_dir(tmp_path, prefix="ci-run", run_id="run-fixed-001")

    d2 = allocate_unique_artifact_dir(tmp_path, prefix="ci-run")
    d3 = allocate_unique_artifact_dir(tmp_path, prefix="ci-run")
    assert d2 != d3 and d2.exists() and d3.exists()
