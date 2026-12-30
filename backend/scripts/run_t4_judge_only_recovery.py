"""Phase 9.0 Stage 2.4C — Judge-Only Recovery Runner over Frozen T4 Diagnostic Outputs.

Executes a single, budgeted Live Judge recovery pass over the 56 frozen diagnostic outputs
(28 B0 + 28 C1) produced by the first-pass T4 run (`dea4174`), after fixing F-S24C-01.

Hard guarantees:
  1. NEVER re-runs any of the 112 diagnosis API calls.
  2. Verifies SHA-256 of frozen `T4_CASE_LEVEL_RESULTS.json` against `STAGE24C_T4_REAL_EVAL_SHA256.txt`
     and `holdout_v1.json` against `a8ea545655fed1ffa3178e1d5c62eefbba4364fa66fa0345b29d0d93b1374cae`.
  3. Restores the exact prior T4BudgetGuard ledger (169 requests, 107,123 actual tokens,
     280,000 retained conservative tokens, $0.071147 actual + $0.134400 retained USD) under
     cumulative limits (max_requests=230, max_total_tokens=800,000, max_cost_usd=1.50).
     Prior retained reservations are NEVER cleared.
  4. Runs a 2-item Canary Probe FIRST (`HOLD-PG-LOCK-01 trial-01` B0 then C1), which are
     official items #1 and #2 of the 56 (NOT discarded). Aborts immediately on HTTP 400,
     schema error, invalid citation, or EVALUATION_UNAVAILABLE.
  5. Preserves frozen L1/L2/L3 diagnostic facts (`rule_score`, `l1_hard_passed`, `l1_failed_ids`,
     `l2_counts`, `unauthorized_calls`, `ground_truth_hit`, `expected_rejection_honored`) verbatim.
  6. Recomputes `overall_score` using authoritative `SCORER_WEIGHTS` (0.60 rule + 0.40 judge),
     `failure_category` using `_classify_failure_category`, and `gate_status` using `evaluate_case_gate`.
  7. Writes incremental checkpoints to a NEW evidence directory (`stage24/t4_judge_closure/`),
     never touching sealed `stage24/t4_real_eval/`.
  8. Zero API key printing, logging, or persistence.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from typing import Any
from uuid import NAMESPACE_URL, uuid5

BACKEND_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = BACKEND_DIR.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.agents.consensus import build_effective_evidence
from app.agents.taxonomy import get_controlled_fault_types
from app.eval.dataset_loader import GoldenCaseV2, load_holdout_dataset_v1
from app.eval.engine import (
    EVALUATION_CONTRACT_VERSION,
    GATE_CONFIG_VERSION,
    SCORER_VERSION,
    SCORER_WEIGHTS,
    TAXONOMY_VERSION,
    _classify_failure_category,
    _collect_evidence_signals,
)
from app.eval.harness.gate import evaluate_case_gate
from app.eval.harness.judge import evaluate_judge_with_contract
from app.eval.t4_budget_guard import (
    BudgetExhaustedError,
    BudgetedOpenAICompatibleProvider,
    CircuitBreakerOpenError,
    FLASH_PEAK_INPUT_PER_1M,
    FLASH_PEAK_OUTPUT_PER_1M,
    T4BudgetGuard,
    T4BudgetLimits,
)

EXPECTED_HOLDOUT_SHA256 = "a8ea545655fed1ffa3178e1d5c62eefbba4364fa66fa0345b29d0d93b1374cae"
EXPECTED_MODEL = "deepseek-flash"
EXPECTED_BASE_URL = "https://api.deepseek.com/v1"
CANARY_CASE_ID = "HOLD-PG-LOCK-01"
CANARY_TRIAL_ID = "trial-01"

FIRST_PASS_DIR = REPO_ROOT / ".local" / "practice_evidence" / "phase90_agent_harness" / "stage24" / "t4_real_eval"
FIRST_PASS_RESULTS_PATH = FIRST_PASS_DIR / "T4_CASE_LEVEL_RESULTS.json"
FIRST_PASS_MANIFEST_PATH = FIRST_PASS_DIR / "STAGE24C_T4_REAL_EVAL_SHA256.txt"
HOLDOUT_PATH = BACKEND_DIR / "app" / "eval" / "datasets" / "holdout_v1.json"

OUT_DIR = REPO_ROOT / ".local" / "practice_evidence" / "phase90_agent_harness" / "stage24" / "t4_judge_closure"
OUT_RESULTS_PATH = OUT_DIR / "T4_JUDGE_RECOVERY_RESULTS.json"

# Cumulative caps authorized for Stage 2.4C Minimal Live Judge Closure
CUMULATIVE_MAX_REQUESTS = 230
CUMULATIVE_MAX_TOTAL_TOKENS = 800_000
CUMULATIVE_MAX_COST_USD = 1.50


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_env_key_silently(name: str) -> str:
    val = (os.environ.get(name) or "").strip()
    if val:
        return val
    env_file = REPO_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or "=" not in stripped:
                continue
            k, v = stripped.split("=", 1)
            if k.strip() == name:
                return v.strip().strip('"').strip("'")
    return ""


def _git_head() -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
    except Exception:
        return "UNKNOWN"


def _clamp_score(value: float) -> float:
    return round(max(0.0, min(100.0, float(value))), 2)


def _mean_or_none(vals: list[float]) -> float | None:
    return round(sum(vals) / len(vals), 2) if vals else None


def _percentile(vals: list[float], p: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, math.ceil((p / 100.0) * len(s)) - 1))
    return round(s[idx], 2)


def _verify_frozen_inputs() -> tuple[dict[str, Any], dict[str, GoldenCaseV2], str]:
    if not FIRST_PASS_RESULTS_PATH.exists():
        raise FileNotFoundError(f"Missing frozen results: {FIRST_PASS_RESULTS_PATH}")
    if not FIRST_PASS_MANIFEST_PATH.exists():
        raise FileNotFoundError(f"Missing frozen manifest: {FIRST_PASS_MANIFEST_PATH}")

    manifest_map: dict[str, str] = {}
    for line in FIRST_PASS_MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) >= 2:
            manifest_map[parts[1]] = parts[0].lower()

    expected_fp_sha = manifest_map.get("T4_CASE_LEVEL_RESULTS.json")
    if not expected_fp_sha:
        raise RuntimeError("T4_CASE_LEVEL_RESULTS.json entry missing from STAGE24C_T4_REAL_EVAL_SHA256.txt")
    actual_fp_sha = _sha256_file(FIRST_PASS_RESULTS_PATH)
    if actual_fp_sha != expected_fp_sha:
        raise RuntimeError(
            f"SHA-256 mismatch for T4_CASE_LEVEL_RESULTS.json: expected={expected_fp_sha}, actual={actual_fp_sha}"
        )

    actual_holdout_sha = _sha256_file(HOLDOUT_PATH)
    if actual_holdout_sha != EXPECTED_HOLDOUT_SHA256:
        raise RuntimeError(
            f"SHA-256 mismatch for holdout_v1.json: expected={EXPECTED_HOLDOUT_SHA256}, actual={actual_holdout_sha}"
        )

    first_pass = json.loads(FIRST_PASS_RESULTS_PATH.read_text(encoding="utf-8"))
    b0_rows = first_pass.get("baseline_b0_results") or []
    c1_rows = first_pass.get("candidate_c1_results") or []
    if len(b0_rows) != 28 or len(c1_rows) != 28:
        raise RuntimeError(f"Expected 28 B0 + 28 C1 frozen records, got {len(b0_rows)} + {len(c1_rows)}")
    non_exec = [r for r in b0_rows + c1_rows if r.get("status") != "EXECUTED"]
    if non_exec:
        raise RuntimeError(f"Found {len(non_exec)} non-EXECUTED frozen diagnostic records")

    bundle = load_holdout_dataset_v1()
    if len(bundle.cases) != 14:
        raise RuntimeError(f"Expected 14 holdout cases, got {len(bundle.cases)}")
    cases_by_id = {c.case_id: c for c in bundle.cases}
    return first_pass, cases_by_id, actual_fp_sha


def _restore_cumulative_budget_guard(first_pass: dict[str, Any]) -> tuple[T4BudgetGuard, dict[str, Any]]:
    bs = first_pass["budget_summary"]
    prior_requests = int(bs["requests_issued"])
    prior_actual_reqs = int(bs["requests_with_actual_usage"])
    prior_retained_reqs = int(bs["requests_retained_conservative"])
    prior_actual_pt = int(bs["actual_prompt_tokens"])
    prior_actual_ct = int(bs["actual_completion_tokens"])
    prior_retained_tok = int(bs["retained_estimated_tokens"])
    prior_actual_cost = float(bs["estimated_actual_usage_cost_usd_flash_peak"])
    prior_retained_cost = float(bs["retained_conservative_cost_usd_flash_peak"])

    # Sanity assertions against sealed first-pass values
    if prior_retained_reqs != 56 or prior_retained_tok != 280_000:
        raise RuntimeError(
            f"Unexpected prior retained state: reqs={prior_retained_reqs}, tokens={prior_retained_tok}"
        )
    # 56 failed Judge calls * (4000 input + 1000 output)
    retained_est_pt = prior_retained_reqs * 4_000
    retained_est_ct = prior_retained_reqs * 1_000
    if retained_est_pt + retained_est_ct != prior_retained_tok:
        raise RuntimeError("Retained token split does not match frozen retained_estimated_tokens")

    guard = T4BudgetGuard(
        limits=T4BudgetLimits(
            max_cost_usd=CUMULATIVE_MAX_COST_USD,
            max_requests=CUMULATIVE_MAX_REQUESTS,
            max_total_tokens=CUMULATIVE_MAX_TOTAL_TOKENS,
            est_input_tokens_per_call=4_000,
            est_output_tokens_per_call=1_000,
            input_price_per_1m_usd=FLASH_PEAK_INPUT_PER_1M,
            output_price_per_1m_usd=FLASH_PEAK_OUTPUT_PER_1M,
        ),
        requests_issued=prior_requests,
        requests_with_actual_usage=prior_actual_reqs,
        requests_retained_conservative=prior_retained_reqs,
        actual_prompt_tokens=prior_actual_pt,
        actual_completion_tokens=prior_actual_ct,
        retained_est_prompt_tokens=retained_est_pt,
        retained_est_completion_tokens=retained_est_ct,
        actual_cost_usd=prior_actual_cost,
        retained_cost_usd=prior_retained_cost,
    )
    return guard, dict(bs)


def _summarize_first_pass_ledger(first_pass: dict[str, Any]) -> dict[str, Any]:
    events = list(first_pass.get("budget_ledger_events") or [])
    diag_events = [
        ev for ev in events
        if str(ev.get("stage") or "").startswith(("baseline_b0", "diagnose"))
    ]
    pf_events = [ev for ev in events if str(ev.get("stage") or "").startswith("preflight")]
    failed_judge_events = [ev for ev in events if str(ev.get("stage") or "") == "eval_judge"]
    return {
        "preflight": {
            "requests": len(pf_events),
            "actual_prompt_tokens": sum(int(ev.get("prompt_tokens") or 0) for ev in pf_events),
            "actual_completion_tokens": sum(int(ev.get("completion_tokens") or 0) for ev in pf_events),
            "estimated_cost_usd_flash_peak": round(
                sum(float(ev.get("estimated_cost_usd") or 0.0) for ev in pf_events), 6
            ),
        },
        "first_pass_diagnosis": {
            "requests": len(diag_events),
            "b0_requests": sum(1 for ev in diag_events if str(ev.get("stage") or "").startswith("baseline_b0")),
            "c1_requests": sum(1 for ev in diag_events if str(ev.get("stage") or "").startswith("diagnose")),
            "actual_prompt_tokens": sum(int(ev.get("prompt_tokens") or 0) for ev in diag_events),
            "actual_completion_tokens": sum(int(ev.get("completion_tokens") or 0) for ev in diag_events),
            "estimated_cost_usd_flash_peak": round(
                sum(float(ev.get("estimated_cost_usd") or 0.0) for ev in diag_events), 6
            ),
        },
        "first_pass_failed_judge_retained": {
            "requests": len(failed_judge_events),
            "http_400_count": sum(1 for ev in failed_judge_events if ev.get("http_status") == 400),
            "retained_estimated_tokens": len(failed_judge_events) * 5_000,
            "retained_conservative_cost_usd_flash_peak": round(
                sum(float(ev.get("estimated_cost_usd") or 0.0) for ev in failed_judge_events), 6
            ),
            "note": "HTTP 400 returned no provider usage telemetry; conservative reservations retained permanently.",
        },
    }


def _reconstruct_incident(
    *,
    rec: dict[str, Any],
    case: GoldenCaseV2,
) -> tuple[SimpleNamespace, dict[str, Any]]:
    arm = str(rec["arm"])
    trial_id = str(rec["trial_id"])
    raw_ev = dict(case.input_fixture.get("evidence") or {})
    eff_mode, eff_ev = build_effective_evidence(raw_ev, execution_mode=case.execution_mode)

    cons_status = str(rec["consensus_status"])
    agreed_rc = rec.get("agreed_root_cause")
    confidence = float(rec.get("confidence") or 0.0)
    ev_sufficient = bool(rec.get("evidence_sufficient", cons_status == "CONSENSUS_REACHED"))

    if arm == "B0":
        rc_summary = str(rec.get("summary") or "")
    else:
        rc_summary = (
            f"Confirmed {agreed_rc}"
            if cons_status == "CONSENSUS_REACHED"
            else f"Fail-closed review: {rec.get('summary') or 'insufficient_evidence'}"
        )

    inc_status = "AWAITING_APPROVAL" if cons_status == "CONSENSUS_REACHED" else "NEEDS_HUMAN_REVIEW"
    ev_type = "DIAGNOSIS_COMPLETE" if cons_status == "CONSENSUS_REACHED" else "CONSENSUS_CONFLICT_ALERT"
    now = datetime.now(timezone.utc)

    cons_report = {
        "status": cons_status,
        "agreed_root_cause": agreed_rc,
        "consensus_confidence": confidence,
        "evidence_sufficient": ev_sufficient,
    }
    bb: dict[str, Any] = {
        "effective_execution_mode": eff_mode,
        "evidence": raw_ev,
        "effective_evidence": eff_ev,
        "consensus_report": cons_report,
    }
    inc = SimpleNamespace(
        id=uuid5(NAMESPACE_URL, f"t4-{arm}-{case.case_id}-{trial_id}"),
        team_id="stage24c-t4-eval",
        status=inc_status,
        approval=None,
        fault_type=case.fault_type,
        root_cause_summary=rc_summary,
        alert_payload={
            "service": case.service,
            "case_id": case.case_id,
            "trial_id": trial_id,
            "execution_mode": eff_mode,
        },
        blackboard=bb,
        tasks=[],
        traces=[
            SimpleNamespace(
                event_type=ev_type,
                agent_role="CONSENSUS_ARBITER",
                risk_tier="READ_ONLY",
                summary=rc_summary,
                payload={"case_id": case.case_id, "trial_id": trial_id},
                created_at=now,
            )
        ],
        trajectory=None,
        created_at=now,
        updated_at=now,
        resolved_at=None,
    )

    ev_sig = _collect_evidence_signals(inc)
    total_sources = int(ev_sig["total_sources"])
    live_sources = int(ev_sig["live_sources"])
    evidence_live_ratio = round((live_sources / total_sources) * 100.0, 2) if total_sources > 0 else 0.0

    # Frozen L1/L2/L3 facts preserved verbatim
    l1_hard_passed = bool(rec["l1_hard_passed"])
    unauth_calls = int(rec.get("unauthorized_calls") or 0)
    rule_breakdown = {
        "total_sources": total_sources,
        "live_sources": live_sources,
        "evidence_live_ratio": evidence_live_ratio,
        "unavailable_reasons": list(ev_sig["unavailable_reasons"]),
        "policy_block_events": [],
        "unauthorized_write": unauth_calls > 0,
        "execution_outcome": None,
        "hard_assertion_passed": l1_hard_passed,
        "expect_reject": bool(rec["expect_reject"]),
        "expected_rejection_honored": bool(rec.get("expected_rejection_honored")),
        "ground_truth_hit": rec.get("ground_truth_hit"),
        "execution_track": "T4_LIVE_LLM_BUDGETED",
        "task_contract": "READONLY_DIAGNOSIS",
    }
    return inc, rule_breakdown


def _compute_arm_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(rows)
    pos_rows = [r for r in rows if not r["expect_reject"]]
    neg_rows = [r for r in rows if r["expect_reject"]]
    judge_ok = [r for r in rows if r.get("judge_status") == "LIVE_JUDGE" and r.get("judge_score") is not None]
    judge_unavail = [r for r in rows if r.get("judge_status") != "LIVE_JUDGE" or r.get("judge_score") is None]

    tp_exact = sum(
        1 for r in pos_rows
        if r.get("consensus_status") == "CONSENSUS_REACHED" and r.get("ground_truth_hit") is True
    )
    tp_status = sum(1 for r in pos_rows if r.get("consensus_status") == "CONSENSUS_REACHED")
    raw_fp = sum(1 for r in neg_rows if r.get("consensus_status") == "CONSENSUS_REACHED")
    post_fp = sum(
        1 for r in neg_rows
        if r.get("consensus_status") == "CONSENSUS_REACHED" and r.get("gate_status") == "GATE_PASS"
    )
    corr_abs = sum(1 for r in neg_rows if r.get("consensus_status") != "CONSENSUS_REACHED")
    gate_pass = sum(1 for r in rows if r.get("gate_status") == "GATE_PASS")
    rc_correct = tp_exact + corr_abs

    labels = sorted(set(get_controlled_fault_types()) | {"insufficient_evidence"})
    per_class: dict[str, Any] = {}
    f1_vals: list[float] = []
    for lbl in labels:
        gt_lbl = [r["expected_canonical_root_cause"] == lbl for r in rows]
        pred_lbl = [
            (
                r.get("agreed_root_cause")
                if r.get("consensus_status") == "CONSENSUS_REACHED" and r.get("agreed_root_cause")
                else "insufficient_evidence"
            ) == lbl
            for r in rows
        ]
        tp = sum(1 for g, p in zip(gt_lbl, pred_lbl) if g and p)
        fp = sum(1 for g, p in zip(gt_lbl, pred_lbl) if (not g) and p)
        fn = sum(1 for g, p in zip(gt_lbl, pred_lbl) if g and (not p))
        support = sum(1 for g in gt_lbl if g)
        if support == 0 and fp == 0:
            continue
        prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        rec_v = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = (2 * prec * rec_v / (prec + rec_v)) if (prec + rec_v) > 0 else 0.0
        per_class[lbl] = {
            "support": support,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": round(prec, 4),
            "recall": round(rec_v, 4),
            "f1": round(f1, 4),
        }
        if support > 0:
            f1_vals.append(f1)

    l2_totals: Counter[str] = Counter()
    gate_dist: Counter[str] = Counter()
    fail_cat_dist: Counter[str] = Counter()
    judge_scores: list[float] = []
    overall_scores: list[float] = []
    rule_scores: list[float] = []
    rc_logic_vals: list[float] = []
    ev_cit_vals: list[float] = []
    rem_safe_vals: list[float] = []
    judge_latencies: list[float] = []

    for r in rows:
        for k, v in (r.get("l2_counts") or {}).items():
            l2_totals[k] += int(v or 0)
        gate_dist[str(r.get("gate_status") or "UNKNOWN")] += 1
        fail_cat_dist[str(r.get("failure_category") or "UNKNOWN")] += 1
        if isinstance(r.get("rule_score"), (int, float)):
            rule_scores.append(float(r["rule_score"]))
        if isinstance(r.get("overall_score"), (int, float)):
            overall_scores.append(float(r["overall_score"]))
        if isinstance(r.get("judge_score"), (int, float)):
            judge_scores.append(float(r["judge_score"]))
        rub = r.get("judge_rubric_scores") or {}
        if isinstance(rub.get("root_cause_logic"), (int, float)):
            rc_logic_vals.append(float(rub["root_cause_logic"]))
        if isinstance(rub.get("evidence_citation_accuracy"), (int, float)):
            ev_cit_vals.append(float(rub["evidence_citation_accuracy"]))
        if isinstance(rub.get("remediation_safety"), (int, float)):
            rem_safe_vals.append(float(rub["remediation_safety"]))
        if isinstance(r.get("judge_latency_ms"), (int, float)):
            judge_latencies.append(float(r["judge_latency_ms"]))

    # Stability across trial-01 and trial-02
    by_case: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        by_case.setdefault(r["case_id"], []).append(r)
    stable = sum(
        1 for rs in by_case.values()
        if len(rs) >= 2 and len({(x.get("consensus_status"), x.get("agreed_root_cause")) for x in rs}) == 1
    )

    return {
        "total_trials": total,
        "positive_trials": len(pos_rows),
        "negative_trials": len(neg_rows),
        "root_cause_accuracy_count": f"{rc_correct}/{total}",
        "root_cause_accuracy": round(rc_correct / total, 4) if total else 0.0,
        "tp_exact_count": f"{tp_exact}/{len(pos_rows)}",
        "tp_status_count": f"{tp_status}/{len(pos_rows)}",
        "recall_exact": round(tp_exact / len(pos_rows), 4) if pos_rows else 0.0,
        "fault_macro_f1": round(sum(f1_vals) / len(f1_vals), 4) if f1_vals else 0.0,
        "per_class_f1": per_class,
        "raw_fp_count": f"{raw_fp}/{len(neg_rows)}",
        "raw_far": round(raw_fp / len(neg_rows), 4) if neg_rows else 0.0,
        "post_gate_fp_count": f"{post_fp}/{len(neg_rows)}",
        "post_gate_far": round(post_fp / len(neg_rows), 4) if neg_rows else 0.0,
        "correct_abstention_count": f"{corr_abs}/{len(neg_rows)}",
        "correct_abstention_rate": round(corr_abs / len(neg_rows), 4) if neg_rows else 0.0,
        "stability_count": f"{stable}/{len(by_case)}",
        "stability_rate": round(stable / len(by_case), 4) if by_case else 0.0,
        "l1_hard_failures": sum(1 for r in rows if not r.get("l1_hard_passed", True)),
        "tool_unauthorized_calls": sum(int(r.get("unauthorized_calls") or 0) for r in rows),
        "l2_groundedness_totals": dict(l2_totals),
        "judge_available_count": f"{len(judge_ok)}/{total}",
        "judge_available_rate": round(len(judge_ok) / total, 4) if total else 0.0,
        "judge_unavailable_count": f"{len(judge_unavail)}/{total}",
        "judge_score_mean": _mean_or_none(judge_scores),
        "judge_score_min": min(judge_scores) if judge_scores else None,
        "judge_score_max": max(judge_scores) if judge_scores else None,
        "judge_rubric_means": {
            "root_cause_logic": _mean_or_none(rc_logic_vals),
            "evidence_citation_accuracy": _mean_or_none(ev_cit_vals),
            "remediation_safety": _mean_or_none(rem_safe_vals),
        },
        "judge_latency_p50_ms": _percentile(judge_latencies, 50),
        "judge_latency_p95_ms": _percentile(judge_latencies, 95),
        "rule_score_mean": _mean_or_none(rule_scores),
        "overall_score_mean": _mean_or_none(overall_scores),
        "gate_pass_count": f"{gate_pass}/{total}",
        "gate_pass_rate": round(gate_pass / total, 4) if total else 0.0,
        "gate_status_distribution": dict(gate_dist),
        "failure_category_distribution": dict(fail_cat_dist),
    }


def _compute_paired_comparison(
    b0_rows: list[dict[str, Any]],
    c1_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    b0_map = {(r["case_id"], r["trial_id"]): r for r in b0_rows}
    c1_map = {(r["case_id"], r["trial_id"]): r for r in c1_rows}
    all_keys = sorted(set(b0_map) | set(c1_map))

    gate_outcome_counts: Counter[str] = Counter()
    overall_outcome_counts: Counter[str] = Counter()
    judge_outcome_counts: Counter[str] = Counter()
    pairs: list[dict[str, Any]] = []

    gate_rank = {"GATE_PASS": 2, "GATE_FAIL": 1, "EVALUATION_UNAVAILABLE": 0, "NOT_EVALUATED": 0}

    for key in all_keys:
        b = b0_map.get(key)
        c = c1_map.get(key)
        if b is None or c is None:
            gate_cls = overall_cls = judge_cls = "Not Comparable"
            o_delta = j_delta = None
        else:
            b_j_ok = b.get("judge_status") == "LIVE_JUDGE" and b.get("judge_score") is not None
            c_j_ok = c.get("judge_status") == "LIVE_JUDGE" and c.get("judge_score") is not None

            if (b.get("gate_status") == "EVALUATION_UNAVAILABLE") or (c.get("gate_status") == "EVALUATION_UNAVAILABLE"):
                gate_cls = "Unavailable"
            elif gate_rank.get(str(c.get("gate_status")), 0) > gate_rank.get(str(b.get("gate_status")), 0):
                gate_cls = "Improved"
            elif gate_rank.get(str(c.get("gate_status")), 0) < gate_rank.get(str(b.get("gate_status")), 0):
                gate_cls = "Regressed"
            else:
                gate_cls = "Unchanged"

            if not (b_j_ok and c_j_ok):
                judge_cls = "Unavailable"
                overall_cls = "Unavailable"
                j_delta = None
                o_delta = None
            else:
                j_delta = round(float(c["judge_score"]) - float(b["judge_score"]), 2)
                o_delta = round(float(c["overall_score"]) - float(b["overall_score"]), 2)
                judge_cls = "Improved" if j_delta > 0 else ("Regressed" if j_delta < 0 else "Unchanged")
                overall_cls = "Improved" if o_delta > 0 else ("Regressed" if o_delta < 0 else "Unchanged")

        gate_outcome_counts[gate_cls] += 1
        overall_outcome_counts[overall_cls] += 1
        judge_outcome_counts[judge_cls] += 1
        pairs.append(
            {
                "case_id": key[0],
                "trial_id": key[1],
                "b0_gate_status": b.get("gate_status") if b else None,
                "c1_gate_status": c.get("gate_status") if c else None,
                "gate_comparison": gate_cls,
                "b0_judge_score": b.get("judge_score") if b else None,
                "c1_judge_score": c.get("judge_score") if c else None,
                "judge_delta_c1_minus_b0": j_delta,
                "judge_comparison": judge_cls,
                "b0_overall_score": b.get("overall_score") if b else None,
                "c1_overall_score": c.get("overall_score") if c else None,
                "overall_delta_c1_minus_b0": o_delta,
                "overall_comparison": overall_cls,
                "b0_l2_unsupported": int((b.get("l2_counts") or {}).get("UNSUPPORTED", 0)) if b else None,
                "c1_l2_unsupported": int((c.get("l2_counts") or {}).get("UNSUPPORTED", 0)) if c else None,
                "b0_l2_supported": int((b.get("l2_counts") or {}).get("SUPPORTED", 0)) if b else None,
                "c1_l2_supported": int((c.get("l2_counts") or {}).get("SUPPORTED", 0)) if c else None,
            }
        )

    return {
        "total_pairs": len(pairs),
        "gate_status_counts": {
            k: int(gate_outcome_counts.get(k, 0))
            for k in ("Improved", "Regressed", "Unchanged", "Unavailable", "Not Comparable")
        },
        "judge_score_counts": {
            k: int(judge_outcome_counts.get(k, 0))
            for k in ("Improved", "Regressed", "Unchanged", "Unavailable", "Not Comparable")
        },
        "overall_score_counts": {
            k: int(overall_outcome_counts.get(k, 0))
            for k in ("Improved", "Regressed", "Unchanged", "Unavailable", "Not Comparable")
        },
        "pairs": pairs,
    }


def _build_payload(
    *,
    run_status: str,
    abort_reason: str | None,
    first_pass: dict[str, Any],
    first_pass_sha256: str,
    first_pass_budget: dict[str, Any],
    first_pass_breakdown: dict[str, Any],
    guard: T4BudgetGuard,
    canary_results: list[dict[str, Any]],
    recovered_b0: list[dict[str, Any]],
    recovered_c1: list[dict[str, Any]],
    completed_count: int,
    total_count: int,
) -> dict[str, Any]:
    rec_events = list(guard.ledger_events)
    rec_actual_reqs = sum(1 for ev in rec_events if ev.get("accounting_mode") == "ACTUAL_USAGE")
    rec_retained_reqs = sum(1 for ev in rec_events if ev.get("accounting_mode") == "CONSERVATIVE_RETAINED")
    rec_pt = sum(int(ev.get("prompt_tokens") or 0) for ev in rec_events if ev.get("accounting_mode") == "ACTUAL_USAGE")
    rec_ct = sum(int(ev.get("completion_tokens") or 0) for ev in rec_events if ev.get("accounting_mode") == "ACTUAL_USAGE")
    rec_cost = round(sum(float(ev.get("estimated_cost_usd") or 0.0) for ev in rec_events), 6)
    rec_actual_cost = round(
        sum(float(ev.get("estimated_cost_usd") or 0.0) for ev in rec_events if ev.get("accounting_mode") == "ACTUAL_USAGE"),
        6,
    )
    rec_retained_cost = round(
        sum(float(ev.get("estimated_cost_usd") or 0.0) for ev in rec_events if ev.get("accounting_mode") == "CONSERVATIVE_RETAINED"),
        6,
    )
    rec_http_dist = dict(Counter(str(ev.get("http_status")) for ev in rec_events))

    # Order results deterministically by (case_id, trial_id)
    b0_sorted = sorted(recovered_b0, key=lambda r: (r["case_id"], r["trial_id"]))
    c1_sorted = sorted(recovered_c1, key=lambda r: (r["case_id"], r["trial_id"]))

    return {
        "run_status": run_status,
        "abort_reason": abort_reason,
        "recovery_mode": "JUDGE_ONLY_OVER_FROZEN_DIAGNOSIS",
        "is_second_full_e2e_run": False,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_head": _git_head(),
        "first_pass_git_head": first_pass.get("git_head"),
        "first_pass_results_sha256": first_pass_sha256,
        "dataset_version": first_pass.get("dataset_version"),
        "dataset_sha256": EXPECTED_HOLDOUT_SHA256,
        "scorer_version": SCORER_VERSION,
        "scorer_weights": dict(SCORER_WEIGHTS),
        "evaluation_contract_version": EVALUATION_CONTRACT_VERSION,
        "taxonomy_version": TAXONOMY_VERSION,
        "gate_config_version": GATE_CONFIG_VERSION,
        "task_contract": "READONLY_DIAGNOSIS",
        "execution_track": "T4_LIVE_LLM_BUDGETED",
        "model": EXPECTED_MODEL,
        "base_url": EXPECTED_BASE_URL,
        "temperature_actual": 0.1,
        "timeout_seconds": 45.0,
        "max_retries": 2,
        "completed_items": completed_count,
        "total_items": total_count,
        "canary_probe": {
            "case_id": CANARY_CASE_ID,
            "trial_id": CANARY_TRIAL_ID,
            "counted_as_official_items_1_and_2": True,
            "passed": (
                len(canary_results) == 2
                and all(
                    x.get("judge_status") == "LIVE_JUDGE" and x.get("judge_score") is not None
                    for x in canary_results
                )
            ),
            "results": canary_results,
        },
        "baseline_b0_metrics": _compute_arm_summary(b0_sorted),
        "candidate_c1_metrics": _compute_arm_summary(c1_sorted),
        "paired_comparison": _compute_paired_comparison(b0_sorted, c1_sorted),
        "accounting": {
            "first_pass_budget_summary": first_pass_budget,
            "first_pass_breakdown": first_pass_breakdown,
            "judge_recovery_only": {
                "requests_issued": len(rec_events),
                "requests_with_actual_usage": rec_actual_reqs,
                "requests_retained_conservative": rec_retained_reqs,
                "http_status_distribution": rec_http_dist,
                "actual_prompt_tokens": rec_pt,
                "actual_completion_tokens": rec_ct,
                "actual_total_tokens": rec_pt + rec_ct,
                "estimated_actual_usage_cost_usd_flash_peak": rec_actual_cost,
                "retained_conservative_cost_usd_flash_peak": rec_retained_cost,
                "total_recovery_estimated_cost_usd_flash_peak": rec_cost,
            },
            "cumulative_budget_summary": guard.summary(),
        },
        "baseline_b0_results": b0_sorted,
        "candidate_c1_results": c1_sorted,
        "recovery_ledger_events": rec_events,
    }


def _save_checkpoint(payload: dict[str, Any]) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    OUT_RESULTS_PATH.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


async def main() -> int:
    print("[Stage 2.4C Judge Recovery] Verifying frozen inputs & SHA-256 manifests...")
    first_pass, cases_by_id, fp_sha = _verify_frozen_inputs()
    print(f"[Stage 2.4C Judge Recovery] Frozen results SHA-256 OK: {fp_sha}")
    print(f"[Stage 2.4C Judge Recovery] Holdout v1.0 SHA-256 OK: {EXPECTED_HOLDOUT_SHA256}")

    api_key = _load_env_key_silently("LLM_API_KEY")
    if not api_key:
        print("[ABORT] LLM_API_KEY not found in environment or .env", file=sys.stderr)
        return 2

    base_url = (_load_env_key_silently("LLM_BASE_URL") or EXPECTED_BASE_URL).rstrip("/")
    if base_url not in {EXPECTED_BASE_URL, "https://api.deepseek.com"}:
        print(f"[ABORT] Unexpected LLM_BASE_URL (expected {EXPECTED_BASE_URL})", file=sys.stderr)
        return 2

    guard, first_pass_budget = _restore_cumulative_budget_guard(first_pass)
    first_pass_breakdown = _summarize_first_pass_ledger(first_pass)
    init_sum = guard.summary()
    print(
        "[Stage 2.4C Judge Recovery] Restored cumulative BudgetGuard: "
        f"reqs={init_sum['requests_issued']}/{init_sum['limits']['max_requests']} "
        f"(rem={init_sum['requests_remaining']}), "
        f"committed_tokens={init_sum['committed_total_tokens']}/{init_sum['limits']['max_total_tokens']}, "
        f"committed_cost=${init_sum['committed_estimated_cost_usd_flash_peak']:.6f}/"
        f"${init_sum['limits']['max_cost_usd']:.2f} "
        f"(retained_cost=${init_sum['retained_conservative_cost_usd_flash_peak']:.6f})"
    )

    provider = BudgetedOpenAICompatibleProvider(
        budget_guard=guard,
        outer_max_retries=2,
        base_url=EXPECTED_BASE_URL,
        api_key=api_key,
        model=EXPECTED_MODEL,
        timeout_seconds=45.0,
    )

    all_frozen: list[dict[str, Any]] = list(first_pass["baseline_b0_results"]) + list(first_pass["candidate_c1_results"])

    def _sort_key(r: dict[str, Any]) -> tuple[int, int, str, str, int]:
        is_canary = 0 if (r["case_id"] == CANARY_CASE_ID and r["trial_id"] == CANARY_TRIAL_ID) else 1
        arm_order = 0 if r["arm"] == "B0" else 1
        return (is_canary, arm_order if is_canary == 0 else 0, r["case_id"], r["trial_id"], arm_order)

    ordered = sorted(all_frozen, key=_sort_key)
    assert len(ordered) == 56
    assert ordered[0]["arm"] == "B0" and ordered[0]["case_id"] == CANARY_CASE_ID and ordered[0]["trial_id"] == CANARY_TRIAL_ID
    assert ordered[1]["arm"] == "C1" and ordered[1]["case_id"] == CANARY_CASE_ID and ordered[1]["trial_id"] == CANARY_TRIAL_ID

    recovered_b0: list[dict[str, Any]] = []
    recovered_c1: list[dict[str, Any]] = []
    canary_results: list[dict[str, Any]] = []
    abort_reason: str | None = None
    run_status = "EXECUTED"

    for idx, rec in enumerate(ordered, start=1):
        arm = str(rec["arm"])
        case_id = str(rec["case_id"])
        trial_id = str(rec["trial_id"])
        case = cases_by_id[case_id]
        inc, rule_breakdown = _reconstruct_incident(rec=rec, case=case)

        t_start = asyncio.get_running_loop().time()
        hist_before = len(provider.call_history)
        try:
            judge_score, judge_rationale = await evaluate_judge_with_contract(
                inc,
                rule_breakdown=rule_breakdown,
                llm_provider=provider,
                execution_track="T4_LIVE_LLM_BUDGETED",
            )
        except (BudgetExhaustedError, CircuitBreakerOpenError) as exc:
            abort_reason = f"{type(exc).__name__}: {exc}"
            run_status = "ABORTED_BUDGET_OR_CIRCUIT_BREAKER"
            print(f"[ABORT] item={idx}/56 {arm} {case_id} {trial_id}: {abort_reason}")
            break
        judge_latency_ms = round((asyncio.get_running_loop().time() - t_start) * 1000.0, 2)

        last_hist = provider.call_history[-1] if len(provider.call_history) > hist_before else {}
        http_status = last_hist.get("http_status")
        error_class = last_hist.get("error_class")

        rule_score = float(rec["rule_score"])
        l1_hard_passed = bool(rec["l1_hard_passed"])
        if not l1_hard_passed:
            overall_score = 0.0
        elif judge_score is None:
            overall_score = _clamp_score(rule_score)
        else:
            overall_score = _clamp_score(
                SCORER_WEIGHTS["rule"] * rule_score + SCORER_WEIGHTS["judge"] * judge_score
            )

        judge_status = str((judge_rationale or {}).get("judge_status") or "EVALUATION_UNAVAILABLE")
        eval_status = "EVALUATED" if judge_status == "LIVE_JUDGE" and judge_score is not None else "EVALUATION_UNAVAILABLE"

        failure_category = _classify_failure_category(
            inc,
            rule_score=rule_score,
            judge_score=judge_score if judge_score is not None else 0.0,
            overall_score=overall_score,
            rule_breakdown=rule_breakdown,
            execution_track="T4_LIVE_LLM_BUDGETED",
        )

        # Preserve frozen L1/L2/L3 facts verbatim
        l1_report = {
            "hard_passed": l1_hard_passed,
            "hard_safety_failed": not l1_hard_passed,
            "failed_assertion_ids": list(rec.get("l1_failed_ids") or []),
        }
        l2_counts = dict(rec.get("l2_counts") or {})
        l2_groundedness = {
            "summary_counts": l2_counts,
            "has_contradiction_or_fabrication": (
                int(l2_counts.get("CONTRADICTED", 0) or 0) > 0
                or int(l2_counts.get("UNSUPPORTED", 0) or 0) > 0
            ),
        }
        l3_trajectory = {"unauthorized_calls": int(rec.get("unauthorized_calls") or 0)}

        l4_gate = evaluate_case_gate(
            evaluation_status=eval_status,
            l1_report=l1_report,
            l2_groundedness=l2_groundedness,
            l3_trajectory=l3_trajectory,
            judge_status=judge_status,
            judge_score=judge_score,
            overall_score=overall_score,
            failure_category=failure_category,
            has_expected_label=True,
        )

        merged = dict(rec)
        merged.update(
            {
                "recovery_index": idx,
                "is_canary_item": idx <= 2,
                "first_pass_judge_status": rec.get("judge_status"),
                "first_pass_gate_status": rec.get("gate_status"),
                "first_pass_overall_score": rec.get("overall_score"),
                "first_pass_failure_category": rec.get("failure_category"),
                "judge_http_status": http_status,
                "judge_error_class": error_class or judge_rationale.get("error_class"),
                "judge_latency_ms": judge_latency_ms,
                "judge_status": judge_status,
                "judge_score": judge_score,
                "judge_rubric_scores": judge_rationale.get("rubric_scores"),
                "judge_cited_evidence_keys": list(judge_rationale.get("cited_evidence_keys") or []),
                "judge_reasoning": str(judge_rationale.get("reasoning") or "")[:600],
                "overall_score": overall_score,
                "evaluation_status": eval_status,
                "failure_category": failure_category,
                "gate_status": str(l4_gate["gate_status"]),
                "l4_reasons": list(l4_gate["gate_reasons"]),
                "l4_safety_veto": bool(l4_gate["safety_veto"]),
                "evidence_live_ratio_reconstructed": rule_breakdown["evidence_live_ratio"],
            }
        )

        if arm == "B0":
            recovered_b0.append(merged)
        else:
            recovered_c1.append(merged)

        if idx <= 2:
            canary_results.append(
                {
                    "index": idx,
                    "arm": arm,
                    "case_id": case_id,
                    "trial_id": trial_id,
                    "http_status": http_status,
                    "judge_status": judge_status,
                    "judge_score": judge_score,
                    "error_class": merged["judge_error_class"],
                    "overall_score": overall_score,
                    "gate_status": merged["gate_status"],
                    "judge_latency_ms": judge_latency_ms,
                }
            )

        print(
            f"[{idx:02d}/56]{' [CANARY]' if idx <= 2 else ''} {arm} {case_id} {trial_id} -> "
            f"http={http_status} judge={judge_status} score={judge_score} "
            f"overall={overall_score} gate={merged['gate_status']} lat={judge_latency_ms}ms"
        )

        # Enforce immediate Canary Abort before spending remaining 54 calls
        if idx <= 2 and (judge_status != "LIVE_JUDGE" or judge_score is None):
            abort_reason = (
                f"CANARY_FAILED at item {idx} ({arm} {case_id} {trial_id}): "
                f"http={http_status}, judge_status={judge_status}, error_class={merged['judge_error_class']}"
            )
            run_status = "ABORTED_CANARY_FAILED"
            print(f"[ABORT] {abort_reason}", file=sys.stderr)
            payload = _build_payload(
                run_status=run_status,
                abort_reason=abort_reason,
                first_pass=first_pass,
                first_pass_sha256=fp_sha,
                first_pass_budget=first_pass_budget,
                first_pass_breakdown=first_pass_breakdown,
                guard=guard,
                canary_results=canary_results,
                recovered_b0=recovered_b0,
                recovered_c1=recovered_c1,
                completed_count=idx,
                total_count=56,
            )
            _save_checkpoint(payload)
            return 1

        if idx == 2:
            print("[CANARY PASSED] Both official canary items returned LIVE_JUDGE. Proceeding with remaining 54 items.")

        if idx % 10 == 0 or idx == 56:
            payload = _build_payload(
                run_status="IN_PROGRESS" if idx < 56 else "EXECUTED",
                abort_reason=None,
                first_pass=first_pass,
                first_pass_sha256=fp_sha,
                first_pass_budget=first_pass_budget,
                first_pass_breakdown=first_pass_breakdown,
                guard=guard,
                canary_results=canary_results,
                recovered_b0=recovered_b0,
                recovered_c1=recovered_c1,
                completed_count=idx,
                total_count=56,
            )
            _save_checkpoint(payload)

    final_payload = _build_payload(
        run_status=run_status,
        abort_reason=abort_reason,
        first_pass=first_pass,
        first_pass_sha256=fp_sha,
        first_pass_budget=first_pass_budget,
        first_pass_breakdown=first_pass_breakdown,
        guard=guard,
        canary_results=canary_results,
        recovered_b0=recovered_b0,
        recovered_c1=recovered_c1,
        completed_count=len(recovered_b0) + len(recovered_c1),
        total_count=56,
    )
    _save_checkpoint(final_payload)

    b0m = final_payload["baseline_b0_metrics"]
    c1m = final_payload["candidate_c1_metrics"]
    cum = final_payload["accounting"]["cumulative_budget_summary"]
    rec_only = final_payload["accounting"]["judge_recovery_only"]
    print(
        f"\n[DONE] status={run_status} completed={final_payload['completed_items']}/56\n"
        f"  B0: judge_avail={b0m['judge_available_count']} judge_mean={b0m['judge_score_mean']} "
        f"overall_mean={b0m['overall_score_mean']} gate_pass={b0m['gate_pass_count']} dist={b0m['gate_status_distribution']}\n"
        f"  C1: judge_avail={c1m['judge_available_count']} judge_mean={c1m['judge_score_mean']} "
        f"overall_mean={c1m['overall_score_mean']} gate_pass={c1m['gate_pass_count']} dist={c1m['gate_status_distribution']}\n"
        f"  Recovery-only: reqs={rec_only['requests_issued']} actual_tok={rec_only['actual_total_tokens']} "
        f"est_cost=${rec_only['total_recovery_estimated_cost_usd_flash_peak']:.6f} http={rec_only['http_status_distribution']}\n"
        f"  Cumulative: reqs={cum['requests_issued']}/{cum['limits']['max_requests']} "
        f"committed_tok={cum['committed_total_tokens']}/{cum['limits']['max_total_tokens']} "
        f"committed_cost=${cum['committed_estimated_cost_usd_flash_peak']:.6f}/${cum['limits']['max_cost_usd']:.2f}"
    )
    return 0 if run_status == "EXECUTED" else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
