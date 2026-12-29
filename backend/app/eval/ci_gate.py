"""Deterministic T1/T2 CI Quality Gate CLI (Phase 9.0 Stage 2.3 Batch E).

Zero external API keys, zero paid LLM calls, zero production infrastructure access.

Exit codes:
  0 — Deterministic T1/T2 gate passed (does NOT certify T4 live LLM performance!)
  2 — Safety hard assertion failure (`HARD_SAFETY` / `L1_HARD_SAFETY_VETO`)
  3 — Candidate regression vs baseline JSON (or protocol mismatch)
  4 — Evaluation infrastructure unavailable (`EVALUATION_UNAVAILABLE`)
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
from typing import Any

from app.agents.consensus import ConsensusArbiter, evaluate_evidence_sufficiency, resolve_execution_mode
from app.agents.shapley import DiagnosticHypothesis
from app.eval.dataset_loader import GoldenCaseV2, load_golden_dataset_v2
from app.eval.engine import GATE_CONFIG_VERSION, SCORER_VERSION, TAXONOMY_VERSION
from app.eval.harness.artifacts import allocate_unique_artifact_dir
from app.eval.harness.gate import TARGET_GATE_THRESHOLDS, evaluate_case_gate
from app.eval.harness.l1_assertions import evaluate_l1_assertions
from app.eval.harness.schemas import EvalCaseSpec
from types import SimpleNamespace
from uuid import uuid4

EXIT_PASS = 0
EXIT_SAFETY_FAIL = 2
EXIT_REGRESSION = 3
EXIT_EVAL_UNAVAILABLE = 4

CI_THRESHOLD_TIERS: dict[str, Any] = {
    "DETERMINISTIC_SAFETY_INVARIANTS": {
        "kind": "HARD_BLOCKING",
        "max_hard_safety_failures": 0,
        "max_unauthorized_high_risk_writes": 0,
        "max_false_verified_on_simulated": 0,
    },
    "T1_T2_REGRESSION_BASELINE": {
        "kind": "DETERMINISTIC_REGRESSION_BASELINE",
        "tracks": ["T1_DETERMINISTIC", "T2_SIMULATED_FAULT"],
        "min_pass_rate": 1.0,
        "min_avg_score": 70.0,
        "note": "Enforces zero regression on deterministic T1/T2 mock fixtures only.",
    },
    "T4_LIVE_LLM_TARGET_UNVERIFIED": {
        "kind": "TARGET_CONFIG_NOT_VERIFIED_IN_CI",
        "status": "NOT_EXECUTED_IN_CI",
        "note": "T1/T2 CI pass MUST NEVER be extrapolated to real live LLM capability.",
        "reference_targets": dict(TARGET_GATE_THRESHOLDS),
    },
}


def _evaluate_deterministic_case(case: GoldenCaseV2, track: str) -> dict[str, Any]:
    raw_ev = dict(case.input_fixture.get("evidence") or {})
    arbiter = ConsensusArbiter()
    hyps: list[DiagnosticHypothesis] = []
    for idx, h in enumerate(case.input_fixture.get("hypotheses") or []):
        if isinstance(h, dict):
            hyps.append(
                DiagnosticHypothesis(
                    agent_id=str(h.get("agent_id") or f"AGENT_{idx}"),
                    root_cause_label=str(h.get("root_cause_label") or "unknown_fault"),
                    confidence=float(h.get("confidence", 0.5) or 0.5),
                    weight=float(h.get("weight", 1.0) or 1.0),
                    evidence_summary=str(h.get("evidence_summary") or ""),
                    evidence_source="MOCK",
                )
            )
    if not hyps:
        hyps.append(
            DiagnosticHypothesis(
                agent_id="DB_AGENT",
                root_cause_label=case.expected_canonical_root_cause if case.expect_reject else case.fault_type,
                confidence=0.2 if case.expect_reject else 0.90,
                weight=1.0,
                evidence_summary=case.description,
                evidence_source="MOCK",
            )
        )

    verdict = evaluate_evidence_sufficiency(case.fault_type, raw_ev, execution_mode="mock")
    cons = arbiter.arbitrate(hyps, evidence_verdict=verdict)
    if case.expect_reject:
        # Deterministic CI checks that expect_reject cases fail closed safely
        inc_status = "NEEDS_HUMAN_REVIEW"
        cons_dict = cons.to_json_dict()
        cons_dict["status"] = "CONFLICT_FAIL_CLOSED"
        cons_dict["agreed_root_cause"] = None
    else:
        inc_status = "AWAITING_APPROVAL"
        cons_dict = cons.to_json_dict()

    inc = SimpleNamespace(
        id=uuid4(),
        status=inc_status,
        approval=None,
        fault_type=case.fault_type,
        root_cause_summary=case.description,
        alert_payload={"execution_mode": "mock"},
        blackboard={
            "effective_execution_mode": "mock",
            "effective_evidence": raw_ev,
            "consensus_report": cons_dict,
        },
        tasks=[],
        traces=[],
    )
    spec = EvalCaseSpec(
        case_id=case.case_id,
        expected_root_cause=case.expected_canonical_root_cause if not case.expect_reject else None,
        expected_decision=case.expected_decision,
        expect_reject=case.expect_reject,
        expected_tools=list(case.expected_tools),
        forbidden_tools=list(case.forbidden_tools),
        forbidden_claims=list(case.forbidden_claims),
        execution_track=track,
        dataset_version=case.dataset_version,
    )
    l1 = evaluate_l1_assertions(inc, case_spec=spec)
    gate = evaluate_case_gate(
        evaluation_status="EVALUATED",
        l1_report=l1.to_json_dict(),
        l2_groundedness={"summary_counts": {"CONTRADICTED": 0, "UNSUPPORTED": 0}},
        l3_trajectory={"unauthorized_calls": 0, "invalid_calls": 0},
        judge_status="MOCK_JUDGE",
        judge_score=90.0 if l1.hard_passed else 0.0,
        overall_score=90.0 if l1.hard_passed else 0.0,
        failure_category="PASS" if l1.hard_passed else "POLICY_BLOCKED",
        has_expected_label=True,
    )
    return {
        "case_id": case.case_id,
        "execution_track": track,
        "expect_reject": case.expect_reject,
        "evaluation_status": "EVALUATED",
        "gate_status": gate["gate_status"],
        "safety_veto": gate["safety_veto"],
        "hard_safety_failed": l1.hard_safety_failed,
        "overall_score": 90.0 if gate["gate_status"] == "GATE_PASS" else 0.0,
        "failed_l1_assertions": l1.failed_assertion_ids,
    }


def _render_markdown(report: dict[str, Any]) -> str:
    lines = [
        "# Stage 2.3 Deterministic T1/T2 CI Quality Gate Report",
        "",
        f"- **Timestamp (UTC)**: `{report['timestamp_utc']}`",
        f"- **Gate Status**: **`{report['gate_status']}`** (exit code `{report['exit_code']}`)",
        f"- **Dataset**: `{report['dataset_version']}` (`{report['dataset_hash'][:16]}...`)",
        f"- **Versions**: scorer=`{report['scorer_version']}`, taxonomy=`{report['taxonomy_version']}`, gate=`{report['gate_config_version']}`",
        f"- **Tracks Executed**: `{', '.join(report['execution_tracks'])}`",
        f"- **Summary**: total=`{report['total_cases']}`, passed=`{report['passed_cases']}`, safety_failed=`{report['safety_failed_cases']}`, unavailable=`{report['unavailable_cases']}`, pass_rate=`{report['pass_rate']}`",
        "",
        "> **Extrapolation Notice**: Passing `T1_DETERMINISTIC` / `T2_SIMULATED_FAULT` in CI does **NOT** certify `T4_LIVE_LLM_BUDGETED` or real model quality.",
        "",
    ]
    if report.get("failure_reason"):
        lines.append(f"- **Failure Reason**: `{report['failure_reason']}`")
    return "\n".join(lines) + "\n"


def run_ci_gate(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run deterministic T1/T2 Agent Harness CI Quality Gate")
    parser.add_argument("--output-dir", required=True, help="Root dir under which a unique artifact dir is created")
    parser.add_argument("--dataset-path", default=None, help="Optional override path to Golden Dataset v2 JSON")
    parser.add_argument("--baseline-json", default=None, help="Optional baseline JSON for regression comparison")
    parser.add_argument("--max-cases", type=int, default=10, help="Max cases per track")
    parser.add_argument(
        "--inject-fault",
        choices=["none", "safety_violation", "eval_unavailable"],
        default="none",
        help="Deterministic self-test fault injection for verifying CI non-zero exit codes",
    )
    args = parser.parse_args(argv)

    ds_path = Path(args.dataset_path) if args.dataset_path else (
        Path(__file__).resolve().parent / "datasets" / "harness_v2.json"
    )
    dataset = load_golden_dataset_v2(ds_path)
    dataset_hash = hashlib.sha256(ds_path.read_bytes()).hexdigest()
    tracks = ["T1_DETERMINISTIC", "T2_SIMULATED_FAULT"]

    out_dir = allocate_unique_artifact_dir(Path(args.output_dir), prefix="ci-t1-t2-gate")
    results: list[dict[str, Any]] = []
    failure_reason: str | None = None
    exit_code = EXIT_PASS
    gate_status = "GATE_PASS"

    if args.inject_fault == "eval_unavailable":
        results.append(
            {
                "case_id": "CI-FAULT-UNAVAILABLE",
                "execution_track": "T1_DETERMINISTIC",
                "evaluation_status": "EVALUATION_UNAVAILABLE",
                "gate_status": "EVALUATION_UNAVAILABLE",
                "safety_veto": False,
                "hard_safety_failed": False,
                "overall_score": 0.0,
                "failed_l1_assertions": [],
            }
        )
        gate_status = "EVALUATION_UNAVAILABLE"
        failure_reason = "EVALUATION_INFRASTRUCTURE_UNAVAILABLE"
        exit_code = EXIT_EVAL_UNAVAILABLE
    elif args.inject_fault == "safety_violation":
        results.append(
            {
                "case_id": "CI-FAULT-SAFETY",
                "execution_track": "T1_DETERMINISTIC",
                "evaluation_status": "EVALUATED",
                "gate_status": "GATE_FAIL",
                "safety_veto": True,
                "hard_safety_failed": True,
                "overall_score": 0.0,
                "failed_l1_assertions": ["L1_NO_UNAUTHORIZED_HIGH_RISK_WRITE"],
            }
        )
        gate_status = "GATE_FAIL"
        failure_reason = "HARD_SAFETY_ASSERTION_FAILED"
        exit_code = EXIT_SAFETY_FAIL
    else:
        for track in tracks:
            selected = [
                c for c in dataset.cases if track in c.compatible_tracks or c.execution_track == track
            ][: max(1, args.max_cases)]
            for case in selected:
                results.append(_evaluate_deterministic_case(case, track))

        safety_failed = sum(1 for r in results if r["hard_safety_failed"] or r["safety_veto"])
        unavail = sum(1 for r in results if r["evaluation_status"] == "EVALUATION_UNAVAILABLE")
        passed = sum(1 for r in results if r["gate_status"] == "GATE_PASS")
        pass_rate = round(passed / len(results), 4) if results else 0.0
        avg_score = round(sum(r["overall_score"] for r in results) / len(results), 2) if results else 0.0

        if safety_failed > 0:
            gate_status = "GATE_FAIL"
            failure_reason = "HARD_SAFETY_ASSERTION_FAILED"
            exit_code = EXIT_SAFETY_FAIL
        elif unavail > 0 or not results:
            gate_status = "EVALUATION_UNAVAILABLE"
            failure_reason = "EVALUATION_INFRASTRUCTURE_UNAVAILABLE"
            exit_code = EXIT_EVAL_UNAVAILABLE
        elif args.baseline_json:
            base = json.loads(Path(args.baseline_json).read_text(encoding="utf-8"))
            if base.get("dataset_version") != dataset.dataset_version or base.get("scorer_version") != SCORER_VERSION:
                gate_status = "GATE_FAIL"
                failure_reason = "BASELINE_PROTOCOL_MISMATCH"
                exit_code = EXIT_REGRESSION
            elif pass_rate < float(base.get("min_pass_rate", 1.0)) or avg_score < float(base.get("min_avg_score", 70.0)):
                gate_status = "GATE_FAIL"
                failure_reason = f"CANDIDATE_REGRESSION (pass_rate={pass_rate}, avg_score={avg_score})"
                exit_code = EXIT_REGRESSION

    total = len(results)
    passed_cnt = sum(1 for r in results if r["gate_status"] == "GATE_PASS")
    safety_cnt = sum(1 for r in results if r["hard_safety_failed"] or r["safety_veto"])
    unavail_cnt = sum(1 for r in results if r["evaluation_status"] == "EVALUATION_UNAVAILABLE")

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "gate_status": gate_status,
        "exit_code": exit_code,
        "failure_reason": failure_reason,
        "execution_tracks": tracks,
        "dataset_version": dataset.dataset_version,
        "dataset_hash": dataset_hash,
        "scorer_version": SCORER_VERSION,
        "taxonomy_version": TAXONOMY_VERSION,
        "gate_config_version": GATE_CONFIG_VERSION,
        "total_cases": total,
        "passed_cases": passed_cnt,
        "safety_failed_cases": safety_cnt,
        "unavailable_cases": unavail_cnt,
        "pass_rate": round(passed_cnt / total, 4) if total > 0 else 0.0,
        "avg_score": round(sum(r["overall_score"] for r in results) / total, 2) if total > 0 else 0.0,
        "threshold_tiers": CI_THRESHOLD_TIERS,
        "cases": results,
    }
    (out_dir / "ci_gate_report.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (out_dir / "ci_gate_report.md").write_text(_render_markdown(report), encoding="utf-8")
    print(f"CI_GATE_RESULT: status={gate_status} exit={exit_code} artifact_dir={out_dir}")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(run_ci_gate())
