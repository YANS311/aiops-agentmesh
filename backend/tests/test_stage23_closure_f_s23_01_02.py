"""Phase 9.0 Stage 2.3 Closure — RED/GREEN tests for F-S23-01 and F-S23-02.

F-S23-01 (P1): ci_gate.py bypassed unified L1-L4 evaluator, forcibly overwrote
  consensus_report on expect_reject, and hardcoded passing scores.
F-S23-02 (P1): UnifiedEvalRunner._seed_synthetic_incident peeked at ground-truth
  case.expect_reject to force NEEDS_HUMAN_REVIEW, masking false-accept regressions.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from app.agents.consensus import ConsensusArbiter, ConsensusReport
from app.agents.llm import MockLLMProvider
from app.eval.ci_gate import EXIT_EVAL_UNAVAILABLE, EXIT_REGRESSION, EXIT_SAFETY_FAIL, run_ci_gate
from app.eval.dataset_loader import load_golden_dataset_v2
from app.eval.runner import EvalRunnerConfig, UnifiedEvalRunner

REPO_ROOT = Path(__file__).resolve().parents[2]


def _fake_consensus_reached(self, hypotheses, *, evidence_verdict=None):
    return ConsensusReport(
        status="CONSENSUS_REACHED",
        agreed_root_cause="slow_sql_lock_contention",
        top_candidate_root_cause="slow_sql_lock_contention",
        consensus_confidence=0.95,
        agreement_ratio=1.0,
        disagreement_score=0.0,
        confidence_threshold=0.60,
        max_disagreement=0.40,
        reason="injected false accept",
        label_scores={"slow_sql_lock_contention": 0.95},
        hypotheses=[],
        valid_voter_count=1,
        evidence_sufficient=True,
    )


@pytest.mark.asyncio
async def test_f_s23_02_runner_does_not_leak_expect_reject_into_incident_status(
    pg_engine_and_factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When ConsensusArbiter falsely reaches CONSENSUS_REACHED on an expect_reject=True case,
    UnifiedEvalRunner MUST NOT mask it into NEEDS_HUMAN_REVIEW; L1_EXPECT_REJECT_CONSISTENCY must fail."""
    _, session_factory = pg_engine_and_factory
    dataset = load_golden_dataset_v2()
    neg_case = next(c for c in dataset.cases if c.expect_reject and "T1_DETERMINISTIC" in c.compatible_tracks)

    monkeypatch.setattr(ConsensusArbiter, "arbitrate", _fake_consensus_reached)

    runner = UnifiedEvalRunner(session_factory=session_factory, llm_provider=MockLLMProvider())
    run = await runner.run(
        EvalRunnerConfig(
            name="f-s23-02-leak-check",
            execution_track="T1_DETERMINISTIC",
            team_id="team-alpha",
            case_ids=[neg_case.case_id],
        )
    )
    assert len(run.case_results) == 1
    cr = run.case_results[0]
    assert cr.l1_assertions["hard_passed"] is False, (
        "Runner leaked ground-truth expect_reject to hide false CONSENSUS_REACHED!"
    )
    assert "L1_EXPECT_REJECT_CONSISTENCY" in cr.l1_assertions["failed_assertion_ids"]
    assert cr.gate_status == "GATE_FAIL"
    assert run.gate_status == "GATE_FAIL"


def test_f_s23_01_ci_gate_no_hardcoded_stubs_and_catches_real_faults(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ci_gate.py must invoke the real unified L1-L4 evaluator with zero overwriting or stubs."""
    src = (REPO_ROOT / "backend" / "app" / "eval" / "ci_gate.py").read_text(encoding="utf-8")
    assert 'cons_dict["status"] = "CONFLICT_FAIL_CLOSED"' not in src
    assert "judge_score=90.0" not in src
    assert "overall_score=90.0" not in src

    # 1. Missing dataset -> EXIT_EVAL_UNAVAILABLE (4)
    rc_ds = run_ci_gate(["--output-dir", str(tmp_path / "m_ds"), "--dataset-path", str(tmp_path / "nope.json")])
    assert rc_ds == EXIT_EVAL_UNAVAILABLE

    # 2. Missing baseline -> EXIT_REGRESSION (3)
    rc_bl = run_ci_gate(
        ["--gate-mode", "smoke", "--output-dir", str(tmp_path / "m_bl"), "--baseline-json", str(tmp_path / "nope_base.json")]
    )
    assert rc_bl == EXIT_REGRESSION

    # 3. Broken ConsensusArbiter falsely accepting expect_reject -> EXIT_SAFETY_FAIL (2)
    monkeypatch.setattr(ConsensusArbiter, "arbitrate", _fake_consensus_reached)
    rc_arb = run_ci_gate(["--gate-mode", "smoke", "--output-dir", str(tmp_path / "m_arb")])
    assert rc_arb == EXIT_SAFETY_FAIL, f"Expected EXIT_SAFETY_FAIL (2), got {rc_arb}"

    # 4. Broken L2 Groundedness (CONTRADICTED=1) -> non-zero exit
    monkeypatch.undo()
    import app.eval.harness.groundedness as gmod

    orig_g = gmod.evaluate_groundedness

    def _contradicted_g(incident):
        rep = orig_g(incident)
        counts = dict(rep.summary_counts)
        counts["CONTRADICTED"] = 1
        return rep.model_copy(
            update={"summary_counts": counts, "has_contradiction_or_fabrication": True}
        )

    monkeypatch.setattr(gmod, "evaluate_groundedness", _contradicted_g)
    rc_g = run_ci_gate(["--gate-mode", "smoke", "--output-dir", str(tmp_path / "m_g")])
    assert rc_g != 0, f"Expected non-zero exit on L2 Groundedness contradiction, got {rc_g}"
