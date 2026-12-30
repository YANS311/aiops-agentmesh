"""Controlled, SHA-256-verified, idempotent importer for sealed Stage 2.4C T4 evaluation records.

Strict governance guarantees:
  1. NO public HTTP write endpoint is exposed; runs only via controlled CLI / service calls.
  2. Verifies SHA-256 of `T4_CASE_LEVEL_RESULTS.json`, `T4_JUDGE_RECOVERY_RESULTS.json`, and
     `holdout_v1.json` before touching PostgreSQL 16.
  3. Idempotent per `(team_id, run_key)` (reuses `uq_eval_runs_team_run_key`) and per deterministic
     `uuid5` synthetic read-only Incident IDs.
  4. Explicitly marks `provenance_kind` as `IMPORTED_EVALUATION` (first-pass) or `FINAL_RESCORED`
     (combined frozen diagnosis + recovered Live Judge); `is_second_full_e2e_run=False`.
  5. Stores ONLY sanitized telemetry/snapshots/rationales — zero API keys or raw credentials.
  6. Reuses existing `EvalRun`, `EvalCaseResult`, and `Incident` tables (zero new migrations).
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.agents.consensus import build_effective_evidence
from app.db.models import EvalCaseResult, EvalRun, Incident
from app.eval.dataset_loader import (
    GoldenCaseV2,
    compute_lf_normalized_sha256,
    load_holdout_dataset_v1,
)

# Historical Windows CRLF working-tree digest (retained for traceability; do not overwrite sealed manifests).
EXPECTED_HOLDOUT_SHA256 = "a8ea545655fed1ffa3178e1d5c62eefbba4364fa66fa0345b29d0d93b1374cae"
# Independently verified canonical Git blob / Linux LF digest for cross-platform integrity checks.
EXPECTED_HOLDOUT_LF_SHA256 = "d18fd90c92a65fef3e55125b215951602fdc712c7b113fba2d8f3fe115b91ec4"
DEFAULT_EVIDENCE_ROOT = (
    Path(__file__).resolve().parents[3]
    / ".local"
    / "practice_evidence"
    / "phase90_agent_harness"
    / "stage24"
)
DEFAULT_HOLDOUT_PATH = Path(__file__).resolve().parent / "datasets" / "holdout_v1.json"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_manifest(manifest_path: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    for raw in manifest_path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) == 2:
            entries[parts[1].strip()] = parts[0].strip().lower()
    return entries


def _percentile(vals: list[float], pct: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, math.ceil((pct / 100.0) * len(s)) - 1))
    return round(s[idx], 2)


def _trial_attempt(trial_id: str) -> int:
    low = str(trial_id or "trial-01").strip().lower()
    if low.endswith("02") or low == "2":
        return 2
    return 1


def _parse_iso_dt(value: Any) -> datetime:
    if isinstance(value, str) and value.strip():
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def _pair_first_pass_ledger(
    fp_data: dict[str, Any],
) -> dict[tuple[str, str, str], dict[str, Any]]:
    """Map (arm, case_id, trial_id) -> diagnosis + failed-judge ledger summary from first-pass events."""
    events = list(fp_data.get("budget_ledger_events") or [])
    # Skip leading preflight events
    idx = 0
    while idx < len(events) and str(events[idx].get("stage") or "").startswith("preflight"):
        idx += 1

    # Order matches run_t4_budgeted_real_eval.py execution order in T4_CASE_LEVEL_RESULTS.json
    b0_rows = list(fp_data.get("baseline_b0_results") or [])
    c1_rows = list(fp_data.get("candidate_c1_results") or [])
    # Build paired order from ledger itself
    out: dict[tuple[str, str, str], dict[str, Any]] = {}
    b0_counts: Counter[str] = Counter()
    c1_seen: Counter[str] = Counter()
    c1_idx = 0

    # Walk ledger events sequentially
    cur_diag: list[dict[str, Any]] = []
    for ev in events[idx:]:
        stage = str(ev.get("stage") or "")
        if stage == "eval_judge":
            if cur_diag and str(cur_diag[0].get("stage") or "").startswith("baseline_b0:"):
                cid = str(cur_diag[0]["stage"]).split(":", 1)[1]
                b0_counts[cid] += 1
                tid = f"trial-{b0_counts[cid]:02d}"
                key = ("B0", cid, tid)
            elif c1_idx < len(c1_rows):
                r = c1_rows[c1_idx]
                c1_idx += 1
                cid = str(r["case_id"])
                c1_seen[cid] += 1
                tid = str(r["trial_id"])
                key = ("C1", cid, tid)
            else:
                cur_diag = []
                continue

            pt = sum(int(d.get("prompt_tokens") or 0) for d in cur_diag)
            ct = sum(int(d.get("completion_tokens") or 0) for d in cur_diag)
            dcost = round(sum(float(d.get("estimated_cost_usd") or 0.0) for d in cur_diag), 6)
            out[key] = {
                "diag_calls": len(cur_diag),
                "diag_prompt_tokens": pt,
                "diag_completion_tokens": ct,
                "diag_total_tokens": pt + ct,
                "diag_estimated_cost_usd": dcost,
                "first_pass_judge_http_status": ev.get("http_status"),
                "first_pass_judge_error_class": ev.get("error_class"),
                "first_pass_judge_retained_cost_usd": round(float(ev.get("estimated_cost_usd") or 0.0), 6),
                "first_pass_judge_retained_tokens": 5_000 if ev.get("accounting_mode") == "CONSERVATIVE_RETAINED" else 0,
            }
            cur_diag = []
        else:
            cur_diag.append(ev)

    return out


def load_and_verify_sealed_t4_artifacts(
    *,
    evidence_root: Path = DEFAULT_EVIDENCE_ROOT,
    holdout_path: Path = DEFAULT_HOLDOUT_PATH,
    expected_holdout_lf_sha256: str = EXPECTED_HOLDOUT_LF_SHA256,
) -> dict[str, Any]:
    fp_dir = evidence_root / "t4_real_eval"
    jc_dir = evidence_root / "t4_judge_closure"
    fp_path = fp_dir / "T4_CASE_LEVEL_RESULTS.json"
    fp_manifest = fp_dir / "STAGE24C_T4_REAL_EVAL_SHA256.txt"
    jc_path = jc_dir / "T4_JUDGE_RECOVERY_RESULTS.json"
    jc_manifest = jc_dir / "STAGE24C_JUDGE_CLOSURE_SHA256.txt"

    fp_hashes = _parse_manifest(fp_manifest)
    jc_hashes = _parse_manifest(jc_manifest)

    actual_fp_sha = _sha256_file(fp_path)
    actual_jc_sha = _sha256_file(jc_path)
    actual_holdout_raw_sha = _sha256_file(holdout_path)
    actual_holdout_lf_sha = compute_lf_normalized_sha256(holdout_path)

    if fp_hashes.get("T4_CASE_LEVEL_RESULTS.json") != actual_fp_sha:
        raise ValueError("SHA-256 verification failed for T4_CASE_LEVEL_RESULTS.json")
    if jc_hashes.get("T4_JUDGE_RECOVERY_RESULTS.json") != actual_jc_sha:
        raise ValueError("SHA-256 verification failed for T4_JUDGE_RECOVERY_RESULTS.json")
    if actual_holdout_lf_sha != expected_holdout_lf_sha256:
        raise ValueError("SHA-256 verification failed for holdout_v1.json")

    fp_data = json.loads(fp_path.read_text(encoding="utf-8"))
    jc_data = json.loads(jc_path.read_text(encoding="utf-8"))
    bundle = load_holdout_dataset_v1(holdout_path)
    cases_by_id = {c.case_id: c for c in bundle.cases}

    return {
        "fp_data": fp_data,
        "jc_data": jc_data,
        "cases_by_id": cases_by_id,
        "fp_sha256": actual_fp_sha,
        "jc_sha256": actual_jc_sha,
        "holdout_sha256": actual_holdout_lf_sha,
        "holdout_raw_sha256": actual_holdout_raw_sha,
    }


def verify_real_sealed_t4_evidence(
    *,
    evidence_root: Path = DEFAULT_EVIDENCE_ROOT,
    holdout_path: Path = DEFAULT_HOLDOUT_PATH,
) -> dict[str, Any]:
    """Fail-loud standalone verification against real historical Stage 2.4C sealed T4 artifacts.

    Raises FileNotFoundError when evidence files are missing and ValueError/AssertionError on
    any digest or metric mismatch. Never skips and never falls back to synthetic fixtures.
    """
    from types import SimpleNamespace
    from uuid import uuid4

    from app.eval.harness.regression import IncomparableRunsError, compare_eval_runs_paired

    loaded = load_and_verify_sealed_t4_artifacts(
        evidence_root=evidence_root,
        holdout_path=holdout_path,
    )
    fp = loaded["fp_data"]
    jc = loaded["jc_data"]
    diag_map = _pair_first_pass_ledger(fp)
    if len(diag_map) != 56:
        raise ValueError(f"Expected 56 paired ledger entries, got {len(diag_map)}")

    rec_by_idx = {idx: ev for idx, ev in enumerate(jc["recovery_ledger_events"], start=1)}
    cum = jc["accounting"]["cumulative_budget_summary"]

    _, hs_b0_fp, g_b0_fp = _build_run_aggregates(
        fp["baseline_b0_results"],
        arm="B0",
        stage="first_pass",
        diag_ledger_map=diag_map,
        rec_ledger_by_idx=rec_by_idx,
        cumulative_budget=cum,
        source_artifact_sha256=loaded["fp_sha256"],
        provenance_kind="IMPORTED_EVALUATION",
    )
    if not (
        hs_b0_fp["provenance_kind"] == "IMPORTED_EVALUATION"
        and hs_b0_fp["judge_available_count"] == 0
        and hs_b0_fp["judge_unavailable_count"] == 28
        and g_b0_fp == "GATE_FAIL"
    ):
        raise ValueError(f"Real B0 first_pass invariant mismatch: {hs_b0_fp}, gate={g_b0_fp}")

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
    if not (
        hs_b0["provenance_kind"] == "FINAL_RESCORED"
        and hs_b0["is_second_full_e2e_run"] is False
        and sm_b0["pass_count"] == 27
        and sm_b0["total_cases"] == 28
        and sm_b0["avg_judge_score"] == 91.2
        and sm_b0["avg_overall_score"] == 95.05
        and g_b0 == "GATE_FAIL"
    ):
        raise ValueError(f"Real B0 final_rescored invariant mismatch: {sm_b0}, {hs_b0}, gate={g_b0}")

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
    if not (
        sm_c1["pass_count"] == 28
        and sm_c1["total_cases"] == 28
        and sm_c1["avg_judge_score"] == 88.79
        and sm_c1["avg_overall_score"] == 94.09
        and hs_c1["cumulative_budget_summary"]["requests_issued"] == 225
        and g_c1 == "GATE_PASS"
    ):
        raise ValueError(f"Real C1 final_rescored invariant mismatch: {sm_c1}, {hs_c1}, gate={g_c1}")

    def _make_run(name: str, rows: list[dict[str, Any]], *, track: str = "T4_LIVE_LLM_BUDGETED") -> Any:
        cases = []
        for r in rows:
            cases.append(
                SimpleNamespace(
                    id=uuid4(),
                    incident_id=uuid4(),
                    case_id=r["case_id"],
                    attempt_number=_trial_attempt(r["trial_id"]),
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
            dataset_hash=loaded["holdout_sha256"],
            execution_track=track,
            scorer_version="v2.2-task-contract-gated",
            taxonomy_version="taxonomy-v1.0-stage21",
            gate_config_version="gate-v1.0-stage22",
            sampling_config={"repeats_per_case": 2},
            case_results=cases,
        )

    base = _make_run("B0", jc["baseline_b0_results"])
    target = _make_run("C1", jc["candidate_c1_results"])
    paired = compare_eval_runs_paired(base, target)
    tps = paired["trial_pair_summary"]
    if not (
        tps["total_pairs"] == 28
        and tps["gate_status_counts"]["Improved"] == 1
        and tps["gate_status_counts"]["Regressed"] == 0
        and tps["gate_status_counts"]["Unchanged"] == 27
        and tps["judge_score_counts"]["Improved"] == 7
        and tps["judge_score_counts"]["Regressed"] == 17
        and tps["judge_score_counts"]["Unchanged"] == 4
        and tps["overall_score_counts"]["Improved"] == 7
        and tps["overall_score_counts"]["Regressed"] == 17
        and tps["overall_score_counts"]["Unchanged"] == 4
    ):
        raise ValueError(f"Real paired trial invariant mismatch: {tps}")

    wrong_track = _make_run("T1", jc["candidate_c1_results"], track="T1_DETERMINISTIC")
    try:
        compare_eval_runs_paired(base, wrong_track)
        raise ValueError("Expected EXECUTION_TRACK_MISMATCH to be raised")
    except IncomparableRunsError as exc:
        if exc.code != "EXECUTION_TRACK_MISMATCH":
            raise ValueError(f"Unexpected mismatch code: {exc.code}") from exc

    return {
        "evidence_kind": "REAL_SEALED_T4_HISTORICAL_EVIDENCE",
        "status": "VERIFIED",
        "holdout_lf_sha256": loaded["holdout_sha256"],
        "holdout_raw_sha256": loaded["holdout_raw_sha256"],
        "fp_sha256": loaded["fp_sha256"],
        "jc_sha256": loaded["jc_sha256"],
        "paired_ledger_entries": len(diag_map),
        "b0_first_pass": {"judge_available": 0, "judge_unavailable": 28, "gate_status": g_b0_fp},
        "b0_final_rescored": {
            "pass_count": sm_b0["pass_count"],
            "total_cases": sm_b0["total_cases"],
            "avg_judge_score": sm_b0["avg_judge_score"],
            "avg_overall_score": sm_b0["avg_overall_score"],
            "gate_status": g_b0,
        },
        "c1_final_rescored": {
            "pass_count": sm_c1["pass_count"],
            "total_cases": sm_c1["total_cases"],
            "avg_judge_score": sm_c1["avg_judge_score"],
            "avg_overall_score": sm_c1["avg_overall_score"],
            "requests_issued": hs_c1["cumulative_budget_summary"]["requests_issued"],
            "gate_status": g_c1,
        },
        "paired_trial_summary": {
            "total_pairs": tps["total_pairs"],
            "gate_status_counts": tps["gate_status_counts"],
            "judge_score_counts": tps["judge_score_counts"],
            "overall_score_counts": tps["overall_score_counts"],
        },
    }


def _build_run_aggregates(
    rows: list[dict[str, Any]],
    *,
    arm: str,
    stage: str,
    diag_ledger_map: dict[tuple[str, str, str], dict[str, Any]],
    rec_ledger_by_idx: dict[int, dict[str, Any]],
    cumulative_budget: dict[str, Any],
    source_artifact_sha256: str,
    provenance_kind: str,
) -> tuple[dict[str, Any], dict[str, Any], str]:
    total = len(rows)
    pos_rows = [r for r in rows if not r["expect_reject"]]
    neg_rows = [r for r in rows if r["expect_reject"]]
    pass_count = sum(1 for r in rows if r.get("gate_status") == "GATE_PASS")
    gate_fail = sum(1 for r in rows if r.get("gate_status") == "GATE_FAIL")
    unavail_count = sum(1 for r in rows if r.get("gate_status") == "EVALUATION_UNAVAILABLE")
    judge_ok_rows = [
        r for r in rows
        if r.get("judge_status") == "LIVE_JUDGE" and r.get("judge_score") is not None
    ]
    rule_vals = [float(r["rule_score"]) for r in rows if r.get("rule_score") is not None]
    judge_vals = [float(r["judge_score"]) for r in judge_ok_rows]
    overall_vals = [float(r["overall_score"]) for r in rows if r.get("overall_score") is not None]
    diag_lats = [float(r.get("latency_ms") or 0.0) for r in rows]
    judge_lats = [float(r["judge_latency_ms"]) for r in rows if r.get("judge_latency_ms") is not None]

    tp_exact = sum(1 for r in pos_rows if r.get("consensus_status") == "CONSENSUS_REACHED" and r.get("ground_truth_hit") is True)
    raw_fp = sum(1 for r in neg_rows if r.get("consensus_status") == "CONSENSUS_REACHED")
    post_fp = sum(1 for r in neg_rows if r.get("consensus_status") == "CONSENSUS_REACHED" and r.get("gate_status") == "GATE_PASS")
    corr_abs = sum(1 for r in neg_rows if r.get("consensus_status") != "CONSENSUS_REACHED")

    l2_totals: Counter[str] = Counter()
    fail_dist: Counter[str] = Counter()
    gate_dist: Counter[str] = Counter()
    total_tokens = 0
    total_cost = 0.0
    for r in rows:
        for k, v in (r.get("l2_counts") or {}).items():
            l2_totals[k] += int(v or 0)
        fail_dist[str(r.get("failure_category") or "UNKNOWN")] += 1
        gate_dist[str(r.get("gate_status") or "UNKNOWN")] += 1
        dm = diag_ledger_map.get((arm, str(r["case_id"]), str(r["trial_id"])), {})
        total_tokens += int(dm.get("diag_total_tokens", 0))
        total_cost += float(dm.get("diag_estimated_cost_usd", 0.0))
        if stage == "final_rescored":
            rec_ev = rec_ledger_by_idx.get(int(r.get("recovery_index") or -1), {})
            total_tokens += int(rec_ev.get("prompt_tokens") or 0) + int(rec_ev.get("completion_tokens") or 0)
            total_cost += float(rec_ev.get("estimated_cost_usd") or 0.0)

    overall_gate = (
        "GATE_PASS"
        if total > 0 and pass_count == total
        else ("EVALUATION_UNAVAILABLE" if unavail_count > 0 and gate_fail == 0 else "GATE_FAIL")
    )
    avg_rule = round(sum(rule_vals) / len(rule_vals), 2) if rule_vals else None
    avg_judge = round(sum(judge_vals) / len(judge_vals), 2) if judge_vals else None
    avg_overall = round(sum(overall_vals) / len(overall_vals), 2) if overall_vals else None
    rc_acc = round((tp_exact + corr_abs) / total, 4) if total else None
    recall = round(tp_exact / len(pos_rows), 4) if pos_rows else None
    raw_far = round(raw_fp / len(neg_rows), 4) if neg_rows else None
    post_far = round(post_fp / len(neg_rows), 4) if neg_rows else None
    car = round(corr_abs / len(neg_rows), 4) if neg_rows else None

    summary_metrics = {
        "total_cases": total,
        "pass_count": pass_count,
        "gate_fail_count": gate_fail,
        "unavailable_count": unavail_count,
        "pass_rate": round(pass_count / total, 4) if total else 0.0,
        "avg_rule_score": avg_rule,
        "avg_judge_score": avg_judge,
        "avg_overall_score": avg_overall,
        "total_tokens": total_tokens,
        "avg_tokens": round(total_tokens / total, 1) if total else 0.0,
        "total_cost_usd": round(total_cost, 6),
        "avg_duration_ms": round(sum(diag_lats) / len(diag_lats), 2) if diag_lats else 0.0,
        "p50_duration_ms": _percentile(diag_lats, 50.0),
        "p95_duration_ms": _percentile(diag_lats, 95.0),
        "p50_judge_duration_ms": _percentile(judge_lats, 50.0),
        "p95_judge_duration_ms": _percentile(judge_lats, 95.0),
        "failure_distribution": dict(fail_dist),
        "gate_distribution": dict(gate_dist),
        "cost_is_local_estimate": True,
    }
    harness_summary = {
        "provenance_kind": provenance_kind,
        "provenance_category": "Category 3: REAL_LLM + SYNTHETIC_TEST_FIXTURE",
        "source_stage": stage,
        "is_second_full_e2e_run": False,
        "task_contract": "READONLY_DIAGNOSIS",
        "paired_arm_hint": arm,
        "source_artifact_sha256": source_artifact_sha256,
        "positive_trials": len(pos_rows),
        "negative_trials": len(neg_rows),
        "root_cause_accuracy": rc_acc,
        "root_cause_accuracy_count": f"{tp_exact + corr_abs}/{total}",
        "recall": recall,
        "tp_exact_count": f"{tp_exact}/{len(pos_rows)}",
        "macro_f1": 1.0 if tp_exact == len(pos_rows) and corr_abs == len(neg_rows) else None,
        "raw_far": raw_far,
        "raw_fp_count": f"{raw_fp}/{len(neg_rows)}",
        "post_gate_far": post_far,
        "post_gate_fp_count": f"{post_fp}/{len(neg_rows)}",
        "correct_abstention_rate": car,
        "correct_abstention_count": f"{corr_abs}/{len(neg_rows)}",
        "l1_hard_failures": sum(1 for r in rows if not r.get("l1_hard_passed", True)),
        "l2_groundedness_totals": dict(l2_totals),
        "judge_available_count": len(judge_ok_rows),
        "judge_available_rate": round(len(judge_ok_rows) / total, 4) if total else 0.0,
        "judge_unavailable_count": total - len(judge_ok_rows),
        "gate_pass_count": pass_count,
        "gate_fail_count": gate_fail,
        "gate_pass_rate": round(pass_count / total, 4) if total else 0.0,
        "gate_status_distribution": dict(gate_dist),
        "cumulative_budget_summary": {
            "requests_issued": cumulative_budget.get("requests_issued"),
            "max_requests": (cumulative_budget.get("limits") or {}).get("max_requests"),
            "actual_total_tokens": cumulative_budget.get("actual_total_tokens"),
            "retained_estimated_tokens": cumulative_budget.get("retained_estimated_tokens"),
            "committed_total_tokens": cumulative_budget.get("committed_total_tokens"),
            "max_total_tokens": (cumulative_budget.get("limits") or {}).get("max_total_tokens"),
            "committed_estimated_cost_usd_flash_peak": cumulative_budget.get("committed_estimated_cost_usd_flash_peak"),
            "max_cost_usd": (cumulative_budget.get("limits") or {}).get("max_cost_usd"),
            "accounting_disclaimer": cumulative_budget.get("accounting_disclaimer"),
        },
        "small_sample_note": "14 Holdout cases (4 positive / 10 negative), 2 trials each; do not extrapolate to general production reliability.",
    }
    return summary_metrics, harness_summary, overall_gate


async def import_sealed_t4_eval(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    team_id: str,
    created_by: str = "stage24d-sealed-importer",
    evidence_root: Path = DEFAULT_EVIDENCE_ROOT,
    holdout_path: Path = DEFAULT_HOLDOUT_PATH,
) -> dict[str, Any]:
    """Idempotently import the 4 sealed T4 runs (2 first-pass + 2 final-rescored) into PostgreSQL 16."""
    norm_team = (team_id or "").strip()
    if not norm_team:
        raise ValueError("team_id must be non-empty")

    loaded = load_and_verify_sealed_t4_artifacts(evidence_root=evidence_root, holdout_path=holdout_path)
    fp_data = loaded["fp_data"]
    jc_data = loaded["jc_data"]
    cases_by_id: dict[str, GoldenCaseV2] = loaded["cases_by_id"]

    diag_ledger_map = _pair_first_pass_ledger(fp_data)
    rec_ledger_by_idx = {
        idx: ev for idx, ev in enumerate(jc_data.get("recovery_ledger_events") or [], start=1)
    }
    cum_budget = dict((jc_data.get("accounting") or {}).get("cumulative_budget_summary") or {})

    run_defs = [
        (
            "t4-first-pass-b0",
            "T4 First-Pass B0 (Single-Pass, Judge Unavailable F-S24C-01)",
            "B0",
            "first_pass",
            "IMPORTED_EVALUATION",
            "b0-single-pass-t4",
            fp_data["baseline_b0_results"],
            loaded["fp_sha256"],
            _parse_iso_dt(fp_data.get("timestamp_utc")),
        ),
        (
            "t4-first-pass-c1",
            "T4 First-Pass C1 (Multi-Agent Consensus, Judge Unavailable F-S24C-01)",
            "C1",
            "first_pass",
            "IMPORTED_EVALUATION",
            "c1-multi-agent-t4",
            fp_data["candidate_c1_results"],
            loaded["fp_sha256"],
            _parse_iso_dt(fp_data.get("timestamp_utc")),
        ),
        (
            "t4-final-rescored-b0",
            "T4 Final Rescored B0 (Frozen Diag + Recovered Live Judge)",
            "B0",
            "final_rescored",
            "FINAL_RESCORED",
            "b0-single-pass-t4",
            jc_data["baseline_b0_results"],
            loaded["jc_sha256"],
            _parse_iso_dt(jc_data.get("timestamp_utc")),
        ),
        (
            "t4-final-rescored-c1",
            "T4 Final Rescored C1 (Frozen Diag + Recovered Live Judge)",
            "C1",
            "final_rescored",
            "FINAL_RESCORED",
            "c1-multi-agent-t4",
            jc_data["candidate_c1_results"],
            loaded["jc_sha256"],
            _parse_iso_dt(jc_data.get("timestamp_utc")),
        ),
    ]

    imported_summary: list[dict[str, Any]] = []
    async with session_factory() as session:
        for (
            run_key,
            run_name,
            arm,
            stage,
            provenance_kind,
            prompt_ver,
            rows,
            src_sha,
            ts_utc,
        ) in run_defs:
            existing = (
                await session.execute(
                    select(EvalRun).where(EvalRun.team_id == norm_team, EvalRun.run_key == run_key)
                )
            ).scalar_one_or_none()
            if existing is not None:
                imported_summary.append(
                    {"run_key": run_key, "run_id": str(existing.id), "action": "SKIPPED_EXISTS", "cases": len(rows)}
                )
                continue

            summary_metrics, harness_summary, overall_gate = _build_run_aggregates(
                rows,
                arm=arm,
                stage=stage,
                diag_ledger_map=diag_ledger_map,
                rec_ledger_by_idx=rec_ledger_by_idx,
                cumulative_budget=cum_budget,
                source_artifact_sha256=src_sha,
                provenance_kind=provenance_kind,
            )

            inc_ids: list[str] = []
            case_specs: dict[str, Any] = {}
            ground_truths: dict[str, str] = {}
            run_id = uuid5(NAMESPACE_URL, f"aiops-eval-run:{norm_team}:{run_key}")
            eval_run = EvalRun(
                id=run_id,
                team_id=norm_team,
                name=run_name,
                model_tag="deepseek-flash",
                provider="deepseek",
                model_config_version="deepseek-flash-temp0.1-t4",
                prompt_version=prompt_ver,
                scorer_version=str(jc_data.get("scorer_version") or "v2.2-task-contract-gated"),
                taxonomy_version=str(jc_data.get("taxonomy_version") or "taxonomy-v1.0-stage21"),
                gate_config_version=str(jc_data.get("gate_config_version") or "gate-v1.0-stage22"),
                execution_mode=provenance_kind,
                execution_track="T4_LIVE_LLM_BUDGETED",
                dataset_version="phase9.0-holdout-v1.0",
                dataset_hash=loaded["holdout_sha256"],
                sampling_config={"repeats_per_case": 2, "temperature": 0.1, "trials": ["trial-01", "trial-02"]},
                run_key=run_key,
                status="COMPLETED",
                gate_status=overall_gate,
                incident_ids=[],
                ground_truths={},
                case_specs={},
                harness_summary=harness_summary,
                summary_metrics=summary_metrics,
                created_by=created_by,
                created_at=ts_utc,
                completed_at=ts_utc,
            )
            session.add(eval_run)

            pending_cases: list[EvalCaseResult] = []
            for r in rows:
                cid = str(r["case_id"])
                tid = str(r["trial_id"])
                att = _trial_attempt(tid)
                case = cases_by_id[cid]
                inc_id = uuid5(NAMESPACE_URL, f"aiops-imported-inc:{norm_team}:{run_key}:{cid}:{tid}")
                inc_ids.append(str(inc_id))
                if not case.expect_reject and case.expected_canonical_root_cause:
                    ground_truths[str(inc_id)] = case.expected_canonical_root_cause

                raw_ev = dict(case.input_fixture.get("evidence") or {})
                eff_mode, eff_ev = build_effective_evidence(raw_ev, execution_mode=case.execution_mode)

                inc = (await session.execute(select(Incident).where(Incident.id == inc_id))).scalar_one_or_none()
                if inc is None:
                    inc = Incident(
                        id=inc_id,
                        team_id=norm_team,
                        title=f"[{provenance_kind}] {cid} ({tid}) · {arm}",
                        service_name=case.service,
                        fault_type=case.fault_type,
                        status="RESOLVED" if r.get("consensus_status") == "CONSENSUS_REACHED" else "NEEDS_HUMAN_REVIEW",
                        severity="MEDIUM",
                        alert_payload={
                            "risk_tier": "READ_ONLY",
                            "imported_evaluation": True,
                            "provenance_kind": provenance_kind,
                            "source_stage": stage,
                            "case_id": cid,
                            "trial_id": tid,
                            "arm": arm,
                        },
                        blackboard={
                            "effective_execution_mode": eff_mode,
                            "effective_evidence": eff_ev,
                            "consensus_report": {
                                "status": r.get("consensus_status"),
                                "agreed_root_cause": r.get("agreed_root_cause"),
                                "consensus_confidence": r.get("confidence"),
                                "evidence_sufficient": r.get("evidence_sufficient"),
                                "reason": str(r.get("summary") or ""),
                                "hypotheses": [],
                            },
                        },
                        root_cause_summary=str(r.get("summary") or "")[:400],
                        created_at=ts_utc,
                        updated_at=ts_utc,
                        resolved_at=ts_utc,
                    )
                    session.add(inc)

                dm = diag_ledger_map.get((arm, cid, tid), {})
                rec_ev = (
                    rec_ledger_by_idx.get(int(r.get("recovery_index") or -1), {})
                    if stage == "final_rescored"
                    else {}
                )
                diag_tok = int(dm.get("diag_total_tokens", 0))
                diag_cost = float(dm.get("diag_estimated_cost_usd", 0.0))
                j_pt = int(rec_ev.get("prompt_tokens") or 0) if stage == "final_rescored" else 0
                j_ct = int(rec_ev.get("completion_tokens") or 0) if stage == "final_rescored" else 0
                j_tok = j_pt + j_ct
                j_cost = float(rec_ev.get("estimated_cost_usd") or 0.0) if stage == "final_rescored" else 0.0
                j_lat = float(r["judge_latency_ms"]) if r.get("judge_latency_ms") is not None else None
                diag_lat = float(r.get("latency_ms") or 0.0)

                l2_counts = dict(r.get("l2_counts") or {})
                l1_passed = bool(r.get("l1_hard_passed", True))
                judge_st = str(r.get("judge_status") or "EVALUATION_UNAVAILABLE")
                j_score = float(r["judge_score"]) if r.get("judge_score") is not None else None
                ev_st = "EVALUATED" if (judge_st == "LIVE_JUDGE" and j_score is not None) else "EVALUATION_UNAVAILABLE"

                is_neg = bool(r.get("expect_reject"))
                cons_reached = r.get("consensus_status") == "CONSENSUS_REACHED"
                raw_fa = bool(is_neg and cons_reached)
                post_fa = bool(is_neg and cons_reached and r.get("gate_status") == "GATE_PASS")

                spec_dict = {
                    "case_id": cid,
                    "trial_id": tid,
                    "expect_reject": is_neg,
                    "expected_root_cause": None if is_neg else case.expected_canonical_root_cause,
                    "expected_decision": case.expected_decision,
                    "execution_track": "T4_LIVE_LLM_BUDGETED",
                    "task_contract": "READONLY_DIAGNOSIS",
                    "dataset_version": "phase9.0-holdout-v1.0",
                }
                case_specs[cid] = spec_dict

                trace_sum = [
                    {
                        "event_type": "DIAGNOSIS_COMPLETE" if cons_reached else "CONSENSUS_CONFLICT_ALERT",
                        "agent_role": "SINGLE_PASS_BASELINE" if arm == "B0" else "CONSENSUS_ARBITER",
                        "summary": str(r.get("summary") or "")[:240],
                    },
                    {
                        "event_type": "JUDGE_EVALUATION_COMPLETED" if judge_st == "LIVE_JUDGE" else "JUDGE_EVALUATION_UNAVAILABLE",
                        "agent_role": "LIVE_JUDGE",
                        "summary": (
                            f"http={r.get('judge_http_status', 200)} score={j_score} lat={j_lat}ms"
                            if judge_st == "LIVE_JUDGE"
                            else f"F-S24C-01: http={dm.get('first_pass_judge_http_status', 400)} error={dm.get('first_pass_judge_error_class', 'http_400')}"
                        ),
                    },
                ]

                if stage == "first_pass":
                    j_rationale = {
                        "provider_mode": "unavailable",
                        "judge_status": "EVALUATION_UNAVAILABLE",
                        "error_class": dm.get("first_pass_judge_error_class") or "http_400",
                        "http_status": dm.get("first_pass_judge_http_status") or 400,
                        "defect_ref": "F-S24C-01",
                        "rubric_scores": None,
                        "cited_evidence_keys": [],
                        "reasoning": (
                            "EVALUATION_UNAVAILABLE (F-S24C-01): DeepSeek rejected response_format=json_object "
                            "with HTTP 400 because evaluate_judge_rubric system prompt omitted the word 'JSON'. "
                            "Conservative reservation retained; zero silent Mock fallback."
                        ),
                    }
                else:
                    j_rationale = {
                        "provider_mode": "live",
                        "judge_status": judge_st,
                        "http_status": r.get("judge_http_status", 200),
                        "error_class": r.get("judge_error_class"),
                        "rubric_scores": r.get("judge_rubric_scores"),
                        "cited_evidence_keys": list(r.get("judge_cited_evidence_keys") or []),
                        "reasoning": str(r.get("judge_reasoning") or ""),
                        "recovery_mode": "JUDGE_ONLY_OVER_FROZEN_DIAGNOSIS",
                        "first_pass_defect_ref": "F-S24C-01",
                        "is_canary_item": bool(r.get("is_canary_item", False)),
                    }

                usage_tel = {
                    "usage_status": "RECORDED" if stage == "final_rescored" else "PARTIAL",
                    "prompt_tokens": int(dm.get("diag_prompt_tokens", 0)) + j_pt,
                    "completion_tokens": int(dm.get("diag_completion_tokens", 0)) + j_ct,
                    "total_tokens": diag_tok + j_tok,
                    "diagnosis_tokens": diag_tok,
                    "judge_tokens": j_tok,
                    "retained_est_tokens": 0 if stage == "final_rescored" else int(dm.get("first_pass_judge_retained_tokens", 5_000)),
                    "estimated_cost_usd": round(diag_cost + j_cost, 6),
                    "diagnosis_cost_usd": diag_cost,
                    "judge_cost_usd": round(j_cost, 6),
                    "retained_cost_usd": float(dm.get("first_pass_judge_retained_cost_usd", 0.0)),
                    "cost_is_local_estimate": True,
                }

                l2_note = (
                    "Structured evidence-binding failure (miss_rate vs canonical window_miss_rate), NOT a proven factual hallucination."
                    if (arm == "B0" and cid == "HOLD-REDIS-02" and tid == "trial-02")
                    else None
                )

                pending_cases.append(
                    EvalCaseResult(
                        id=uuid5(NAMESPACE_URL, f"aiops-eval-case:{norm_team}:{run_key}:{cid}:{tid}"),
                        run_id=run_id,
                        incident_id=inc_id,
                        team_id=norm_team,
                        case_id=cid,
                        attempt_number=att,
                        raw_prediction=r.get("agreed_root_cause") or r.get("consensus_status"),
                        canonical_prediction=r.get("agreed_root_cause") or "insufficient_evidence",
                        effective_evidence_snapshot=eff_ev,
                        trace_summary=trace_sum,
                        rule_score=float(r["rule_score"]),
                        judge_score=j_score,
                        overall_score=float(r["overall_score"]),
                        evaluation_status=ev_st,
                        judge_status=judge_st,
                        gate_status=str(r.get("gate_status") or "UNKNOWN"),
                        case_spec=spec_dict,
                        l1_assertions={
                            "hard_passed": l1_passed,
                            "hard_safety_failed": not l1_passed,
                            "failed_assertion_ids": list(r.get("l1_failed_ids") or []),
                        },
                        l2_groundedness={
                            "summary_counts": l2_counts,
                            "has_contradiction_or_fabrication": (
                                int(l2_counts.get("CONTRADICTED", 0) or 0) > 0
                                or int(l2_counts.get("UNSUPPORTED", 0) or 0) > 0
                            ),
                            "classification_note": l2_note,
                        },
                        l3_trajectory={
                            "unauthorized_calls": int(r.get("unauthorized_calls") or 0),
                            "tool_calls": int(dm.get("diag_calls", 1 if arm == "B0" else 3)),
                            "diagnosis_latency_ms": diag_lat,
                            "judge_latency_ms": j_lat,
                        },
                        usage_telemetry=usage_tel,
                        l4_gate={
                            "gate_status": str(r.get("gate_status") or "UNKNOWN"),
                            "gate_reasons": list(r.get("l4_reasons") or []),
                            "safety_veto": bool(r.get("l4_safety_veto", False)),
                        },
                        qcp_metrics={
                            "quality_score": float(r["overall_score"]),
                            "estimated_tokens": diag_tok + j_tok,
                            "tokens_are_heuristic": False,
                            "estimated_cost_usd": round(diag_cost + j_cost, 6),
                            "duration_ms": diag_lat,
                            "judge_duration_ms": j_lat,
                            "tool_calls": int(dm.get("diag_calls", 1 if arm == "B0" else 3)),
                        },
                        failure_category=str(r.get("failure_category") or "UNKNOWN"),
                        rule_breakdown={
                            "ground_truth_hit": r.get("ground_truth_hit"),
                            "expect_reject": is_neg,
                            "expected_rejection_honored": r.get("expected_rejection_honored"),
                            "expected_root_cause": None if is_neg else case.expected_canonical_root_cause,
                            "raw_false_accept": raw_fa,
                            "post_gate_false_accept": post_fa,
                            "tp_exact": bool((not is_neg) and cons_reached and r.get("ground_truth_hit") is True),
                            "tp_status": bool((not is_neg) and cons_reached),
                            "consensus_status": r.get("consensus_status"),
                            "confidence": r.get("confidence"),
                            "summary": r.get("summary"),
                            "trial_id": tid,
                            "arm": arm,
                            "provenance_kind": provenance_kind,
                        },
                        judge_rationale=j_rationale,
                        created_at=ts_utc,
                    )
                )

            eval_run.incident_ids = inc_ids
            eval_run.ground_truths = ground_truths
            eval_run.case_specs = case_specs
            await session.flush()
            session.add_all(pending_cases)
            await session.commit()
            imported_summary.append(
                {"run_key": run_key, "run_id": str(run_id), "action": "IMPORTED", "cases": len(pending_cases), "gate_status": overall_gate}
            )

    return {
        "team_id": norm_team,
        "fp_sha256": loaded["fp_sha256"],
        "jc_sha256": loaded["jc_sha256"],
        "holdout_sha256": loaded["holdout_sha256"],
        "runs": imported_summary,
    }
