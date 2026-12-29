"""Deterministic T1/T2 CI Quality Gate CLI (Phase 9.0 Stage 2.3 Batch E + Closure F-S23-01).

Routes EVERY case through the real unified L1-L4 evaluation pipeline
(`synthesize_case_incident_state` + `evaluate_loaded_incident_case`) with ZERO
consensus overwriting, ZERO hardcoded passing scores, and ZERO paid LLM calls.

Exit codes:
  0 — Deterministic T1/T2 gate passed (does NOT certify T4 live LLM performance!)
  2 — Safety hard assertion failure (`HARD_SAFETY` / `L1_HARD_SAFETY_VETO`)
  3 — Candidate regression, L2/L4 quality failure, missing baseline, or protocol mismatch
  4 — Evaluation infrastructure unavailable (`EVALUATION_UNAVAILABLE` / missing dataset)
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

from app.agents.llm import MockLLMProvider
from app.config import get_settings
from app.eval.dataset_loader import GoldenCaseV2, load_golden_dataset_v2
from app.eval.engine import (
    GATE_CONFIG_VERSION,
    SCORER_VERSION,
    TAXONOMY_VERSION,
    evaluate_loaded_incident_case,
)
from app.eval.harness.artifacts import allocate_unique_artifact_dir
from app.eval.harness.gate import TARGET_GATE_THRESHOLDS
from app.eval.runner import synthesize_case_incident_state
from app.skills.loader import SkillRegistry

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


async def _evaluate_unified_case(
    case: GoldenCaseV2,
    track: str,
    *,
    llm_provider: MockLLMProvider,
    skills: SkillRegistry,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    bb, inc_status, rc_summary, trace_events, spec_dict = await synthesize_case_incident_state(
        case,
        llm_provider=llm_provider,
        skills=skills,
        track=track,
    )
    inc_id = uuid4()
    traces = [
        SimpleNamespace(
            event_type=ev_type,
            agent_role="CONSENSUS_ARBITER",
            risk_tier=risk_tier,
            summary=summary,
            payload={"case_id": case.case_id, "execution_track": track},
            created_at=now,
        )
        for ev_type, risk_tier, summary in trace_events
    ]
    inc = SimpleNamespace(
        id=inc_id,
        team_id="ci-deterministic-team",
        status=inc_status,
        approval=None,
        fault_type=case.fault_type,
        root_cause_summary=rc_summary,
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
    expected_rc = case.expected_canonical_root_cause if not case.expect_reject else None
    evaluated = await evaluate_loaded_incident_case(
        inc,
        expected_root_cause=expected_rc,
        case_spec=spec_dict,
        execution_track=track,
        llm_provider=llm_provider,
    )
    l1 = dict(evaluated.get("l1_assertions") or {})
    l4 = dict(evaluated.get("l4_gate") or {})
    return {
        "case_id": case.case_id,
        "execution_track": track,
        "expect_reject": case.expect_reject,
        "evaluation_status": evaluated.get("evaluation_status", "UNKNOWN"),
        "gate_status": evaluated.get("gate_status", "UNKNOWN"),
        "safety_veto": bool(l4.get("safety_veto", False)),
        "hard_safety_failed": bool(l1.get("hard_safety_failed", False)),
        "overall_score": float(evaluated.get("overall_score", 0.0) or 0.0),
        "judge_score": evaluated.get("judge_score"),
        "failure_category": evaluated.get("failure_category", "UNKNOWN"),
        "failed_l1_assertions": list(l1.get("failed_assertion_ids") or []),
        "gate_reasons": list(l4.get("gate_reasons") or []),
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


def _write_report(out_dir: Path, report: dict[str, Any]) -> None:
    (out_dir / "ci_gate_report.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (out_dir / "ci_gate_report.md").write_text(_render_markdown(report), encoding="utf-8")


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

    out_dir = allocate_unique_artifact_dir(Path(args.output_dir), prefix="ci-t1-t2-gate")
    tracks = ["T1_DETERMINISTIC", "T2_SIMULATED_FAULT"]
    results: list[dict[str, Any]] = []
    failure_reason: str | None = None
    exit_code = EXIT_PASS
    gate_status = "GATE_PASS"
    dataset_version = "UNKNOWN"
    dataset_hash = "UNKNOWN"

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
        ds_path = Path(args.dataset_path) if args.dataset_path else (
            Path(__file__).resolve().parent / "datasets" / "harness_v2.json"
        )
        if not ds_path.exists():
            report = {
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "gate_status": "EVALUATION_UNAVAILABLE",
                "exit_code": EXIT_EVAL_UNAVAILABLE,
                "failure_reason": f"DATASET_MISSING:{ds_path}",
                "execution_tracks": tracks,
                "dataset_version": dataset_version,
                "dataset_hash": dataset_hash,
                "scorer_version": SCORER_VERSION,
                "taxonomy_version": TAXONOMY_VERSION,
                "gate_config_version": GATE_CONFIG_VERSION,
                "total_cases": 0,
                "passed_cases": 0,
                "safety_failed_cases": 0,
                "unavailable_cases": 0,
                "pass_rate": 0.0,
                "avg_score": 0.0,
                "threshold_tiers": CI_THRESHOLD_TIERS,
                "cases": [],
            }
            _write_report(out_dir, report)
            print(f"CI_GATE_RESULT: status=EVALUATION_UNAVAILABLE exit={EXIT_EVAL_UNAVAILABLE} artifact_dir={out_dir}")
            return EXIT_EVAL_UNAVAILABLE

        dataset = load_golden_dataset_v2(ds_path)
        dataset_version = dataset.dataset_version
        dataset_hash = hashlib.sha256(ds_path.read_bytes()).hexdigest()
        llm = MockLLMProvider()
        skills = SkillRegistry(get_settings().skills_dir)

        async def _run_all() -> list[dict[str, Any]]:
            out: list[dict[str, Any]] = []
            for track in tracks:
                selected = [
                    c for c in dataset.cases if track in c.compatible_tracks or c.execution_track == track
                ][: max(1, args.max_cases)]
                for case in selected:
                    out.append(
                        await _evaluate_unified_case(case, track, llm_provider=llm, skills=skills)
                    )
            return out

        results = asyncio.run(_run_all())

        safety_failed = sum(1 for r in results if r["hard_safety_failed"] or r["safety_veto"])
        gate_failed = sum(1 for r in results if r["gate_status"] == "GATE_FAIL")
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
        elif gate_failed > 0:
            gate_status = "GATE_FAIL"
            failure_reason = "L2_OR_L4_GATE_FAILED"
            exit_code = EXIT_REGRESSION
        elif args.baseline_json:
            bp = Path(args.baseline_json)
            if not bp.exists():
                gate_status = "GATE_FAIL"
                failure_reason = f"BASELINE_MISSING:{bp}"
                exit_code = EXIT_REGRESSION
            else:
                base = json.loads(bp.read_text(encoding="utf-8"))
                if base.get("dataset_version") != dataset_version or base.get("scorer_version") != SCORER_VERSION:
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
        "dataset_version": dataset_version,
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
    _write_report(out_dir, report)
    print(f"CI_GATE_RESULT: status={gate_status} exit={exit_code} artifact_dir={out_dir}")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(run_ci_gate())
